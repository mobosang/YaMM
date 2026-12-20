"""Subprocess lifecycle manager & loopback control client for the Go dataplane binary."""

import asyncio
import logging
import os
from pathlib import Path
import secrets
import socket
import subprocess
import threading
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
    """Manages an optional local sbtg-dataplane Go process for CD2 compat, play routing, traffic & STRM IO."""

    def __init__(self, cache_path, state_db_path='', binary_path=None):
        self.cache_path = str(cache_path)
        self.state_db_path = str(state_db_path) if state_db_path else ''
        self.binary_path = binary_path if binary_path is not None else find_dataplane_binary()
        self.configured = bool(self.binary_path)
        self._lock = threading.Lock()
        self._proc = None
        self._base_url = ''
        self.instance_id = 0
        self.strm_files_enabled = False
        self._stopped = False
        self._http = httpx.Client(trust_env=False, timeout=httpx.Timeout(5.0, connect=2.0))

    @property
    def active(self):
        proc = self._proc
        return bool(not self._stopped and proc is not None and proc.poll() is None and self._base_url)

    @property
    def pid(self):
        proc = self._proc
        if self._stopped or proc is None or proc.poll() is not None:
            return None
        return getattr(proc, 'pid', None)

    def start(self):
        if not self.binary_path:
            return False
        with self._lock:
            self._stopped = False
            if self._proc is not None and self._proc.poll() is None and self._base_url:
                return True
            self._cleanup_proc_locked()
            self.instance_id += 1
            port = _pick_loopback_port()
            addr = f'127.0.0.1:{port}'
            self._base_url = f'http://{addr}'
            cmd = [self.binary_path, '-control-addr', addr, '-cache-path', self.cache_path]
            if self.state_db_path:
                cmd.extend(['-state-db', self.state_db_path])
            try:
                self._strm_token = secrets.token_hex(32)
                self._proc = subprocess.Popen(cmd, stdout=None, stderr=None,
                                              env={**os.environ, 'SBTG_STRM_IO_TOKEN': self._strm_token})
            except OSError as exc:
                log.warning('Failed to launch Go dataplane (%s): %s', self.binary_path, exc)
                self._proc = None
                self._base_url = ''
                return False

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            proc = self._proc
            if proc is None or proc.poll() is not None:
                break
            try:
                resp = self._http.get(f'{self._base_url}/healthz', timeout=1.0)
                if resp.status_code == 200:
                    self.strm_files_enabled = resp.json().get('strm_files') is True
                    log.info('Go dataplane ready at %s (pid=%s)', self._base_url, proc.pid)
                    return True
            except httpx.HTTPError:
                time.sleep(0.05)

        log.warning('Go dataplane did not become healthy in time')
        with self._lock:
            self._cleanup_proc_locked()
        return False

    def _cleanup_proc_locked(self):
        self.strm_files_enabled = False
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

    def restart(self):
        with self._lock:
            if self._stopped or not self.binary_path:
                return False
            self._cleanup_proc_locked()
        return self.start()

    async def supervise(self, on_recovered, interval=2.0, on_check=None):
        """Watch the Go dataplane subprocess, auto-restart on exit, and reconcile listeners on each tick."""
        if not self.configured:
            return
        while not self._stopped:
            await asyncio.sleep(interval)
            if self._stopped:
                return
            if not self.active:
                log.warning('Go dataplane exited unexpectedly; attempting automatic recovery')
                ok = await asyncio.to_thread(self.restart)
                if ok:
                    try:
                        await on_recovered()
                        log.info('Go dataplane recovered and all enabled services restored')
                    except Exception:
                        log.exception('Failed to restore configs after Go dataplane restart')
            elif on_check is not None:
                try:
                    await on_check()
                except Exception:
                    log.exception('Go dataplane listener reconciliation failed')

    def stop(self):
        with self._lock:
            self._stopped = True
            self._cleanup_proc_locked()
        try:
            self._http.close()
        except Exception:
            pass

    def post(self, path, payload, *, timeout=None):
        if not self.active:
            raise RuntimeError('Go dataplane is not active')
        base = self._base_url
        kwargs = {'timeout': timeout} if timeout is not None else {}
        if path in ('/control/strm/files', '/control/startup/index', '/control/strm/download-to-file'):
            kwargs['headers'] = {'X-STRM-Token': self._strm_token}
        resp = self._http.post(f'{base}{path}', json=payload, **kwargs)
        data = resp.json()
        if resp.status_code >= 400:
            raise ValueError(data.get('detail') or f'Go dataplane error ({resp.status_code})')
        return data

    def get(self, path, *, timeout=None):
        if not self.active:
            raise RuntimeError('Go dataplane is not active')
        base = self._base_url
        kwargs = {'timeout': timeout} if timeout is not None else {}
        resp = self._http.get(f'{base}{path}', **kwargs)
        resp.raise_for_status()
        return resp.json()
