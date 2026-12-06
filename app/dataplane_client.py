"""Subprocess lifecycle manager & loopback control client for the Go dataplane binary."""

import logging
import os
from pathlib import Path
import socket
import subprocess
import time

import httpx


log = logging.getLogger(__name__)
DEFAULT_BIN = '/usr/local/bin/sbtg-dataplane'


def find_dataplane_binary():
    override = os.environ.get('SBTG_DATAPLANE_BIN', '').strip()
    if override.lower() in ('0', 'off', 'false', 'none'):
        return None
    candidate = Path(override) if override else Path(DEFAULT_BIN)
    if candidate.is_file() and os.access(candidate, os.X_OK):
        return str(candidate)
    return None


def _pick_loopback_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


class GoDataplaneClient:
    """Manages an optional local sbtg-dataplane Go process for CD2 compat and play routing."""

    def __init__(self, cache_path, state_db_path='', binary_path=None):
        self.cache_path = str(cache_path)
        self.state_db_path = str(state_db_path) if state_db_path else ''
        self.binary_path = binary_path if binary_path is not None else find_dataplane_binary()
        self._proc = None
        self._base_url = ''
        self._http = httpx.Client(trust_env=False, timeout=httpx.Timeout(120.0, connect=2.0))

    @property
    def active(self):
        return bool(self._proc is not None and self._proc.poll() is None and self._base_url)

    def start(self):
        if not self.binary_path:
            return False
        port = _pick_loopback_port()
        addr = f'127.0.0.1:{port}'
        self._base_url = f'http://{addr}'
        cmd = [self.binary_path, '-control-addr', addr, '-cache-path', self.cache_path]
        if self.state_db_path:
            cmd.extend(['-state-db', self.state_db_path])
        try:
            self._proc = subprocess.Popen(
                cmd,
                stdout=None,
                stderr=None,
            )
        except OSError as exc:
            log.warning('Failed to launch Go dataplane (%s), falling back to Python: %s', self.binary_path, exc)
            self._proc = None
            self._base_url = ''
            return False

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if self._proc.poll() is not None:
                break
            try:
                resp = self._http.get(f'{self._base_url}/healthz')
                if resp.status_code == 200:
                    log.info('Go dataplane ready at %s (pid=%s)', self._base_url, self._proc.pid)
                    return True
            except httpx.HTTPError:
                time.sleep(0.05)

        log.warning('Go dataplane did not become healthy in time; falling back to Python')
        self.stop()
        return False

    def stop(self):
        proc = self._proc
        self._proc = None
        self._base_url = ''
        if proc is not None and proc.poll() is None:
            try:
                proc.terminate()
                proc.wait(timeout=5.0)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=2.0)
            except OSError:
                pass
        try:
            self._http.close()
        except Exception:
            pass

    def post(self, path, payload):
        if not self.active:
            raise RuntimeError('Go dataplane is not active')
        resp = self._http.post(f'{self._base_url}{path}', json=payload)
        data = resp.json()
        if resp.status_code >= 400:
            raise ValueError(data.get('detail') or f'Go dataplane error ({resp.status_code})')
        return data

    def get(self, path):
        if not self.active:
            raise RuntimeError('Go dataplane is not active')
        resp = self._http.get(f'{self._base_url}{path}')
        resp.raise_for_status()
        return resp.json()
