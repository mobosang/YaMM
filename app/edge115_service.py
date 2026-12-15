"""Lifecycle of the optional local 115 accelerator. No public listener."""
import asyncio
import logging
import os
from pathlib import Path
import sys
import tempfile
import time


class Edge115Service:
    def __init__(self):
        self.process = self.directory = None
        self.origin = self.socket = ''
        self.retry_at = self.failures = self.started = 0

    def _failed(self):
        self.failures = min(7, self.failures + 1)
        self.retry_at = time.monotonic() + min(300, 5 * 2 ** (self.failures - 1))

    def needs_apply(self, cfg, applied_socket):
        if not cfg.get('enabled') or not cfg.get('startup_115'):
            return bool(applied_socket or self.process)
        live = self.endpoint(cfg)
        return live != applied_socket or (not live and time.monotonic() >= self.retry_at)

    def endpoint(self, cfg):
        if (cfg.get('enabled') and cfg.get('startup_115') and self.process
                and self.process.returncode is None and self.origin == cfg.get('default_upstream')):
            if self.socket and Path(self.socket).is_socket():
                return self.socket
        return ''

    async def configure(self, cfg, store):
        if self.endpoint(cfg):
            return
        enabled = cfg.get('enabled') and cfg.get('startup_115') and cfg.get('default_upstream')
        if not enabled or self.origin != cfg.get('default_upstream'):
            self.retry_at = self.failures = 0
        elif self.process:
            if time.monotonic() - self.started >= 60:
                self.failures = 0
            self._failed()
        await self.stop()
        if not enabled or time.monotonic() < self.retry_at:
            return
        self.origin = cfg['default_upstream']
        try:
            self.directory = tempfile.TemporaryDirectory(prefix='yamm115-')
            address = Path(self.directory.name) / 'edge.sock'
            database = store.path.parent / 'startup115.sqlite3'
            self.process = await asyncio.create_subprocess_exec(
                sys.executable, '-B', '-m', 'app.edge115', str(address), str(database),
                env={**os.environ, 'YAMM_115_ORIGIN': self.origin})
            async with asyncio.timeout(5):
                while self.process.returncode is None:
                    if address.is_socket():
                        self.started = time.monotonic()
                        self.socket = str(address)
                        return
                    await asyncio.sleep(.025)
            raise RuntimeError('worker exited')
        except asyncio.CancelledError:
            await self.stop()
            raise
        except (OSError, RuntimeError, TimeoutError) as exc:
            self._failed()
            logging.getLogger(__name__).warning('115 加速启动失败，使用默认上游 (%s)', type(exc).__name__)
            await self.stop()

    async def stop(self):
        self.socket = ''
        if self.process and self.process.returncode is None:
            try:
                self.process.terminate()
                await asyncio.wait_for(self.process.wait(), 8)
            except asyncio.TimeoutError:
                self.process.kill()
                await self.process.wait()
            except ProcessLookupError:
                pass
        self.process = None
        if self.directory:
            self.directory.cleanup()
            self.directory = None
