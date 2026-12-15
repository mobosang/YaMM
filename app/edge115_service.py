"""Lifecycle of the optional local 115 accelerator. No public listener."""
import asyncio
import logging
import os
from pathlib import Path
import sys
import tempfile


class Edge115Service:
    def __init__(self):
        self.process = self.directory = None
        self.origin = self.socket = ''

    def endpoint(self, cfg):
        if (cfg.get('enabled') and cfg.get('startup_115') and self.process
                and self.process.returncode is None and self.origin == cfg.get('default_upstream')):
            return self.socket
        return ''

    async def configure(self, cfg, store):
        if self.endpoint(cfg):
            return
        await self.stop()
        if not cfg.get('enabled') or not cfg.get('startup_115') or not cfg.get('default_upstream'):
            return
        try:
            self.directory = tempfile.TemporaryDirectory(prefix='yamm115-', dir='/tmp')
            address = Path(self.directory.name) / 'edge.sock'
            self.origin = cfg['default_upstream']
            database = store.path.parent / 'startup115.sqlite3'
            self.process = await asyncio.create_subprocess_exec(
                sys.executable, '-B', '-m', 'app.edge115', str(address), str(database),
                env={**os.environ, 'YAMM_115_ORIGIN': self.origin})
            async with asyncio.timeout(5):
                while self.process.returncode is None:
                    if address.is_socket():
                        self.socket = str(address)
                        return
                    await asyncio.sleep(.025)
            raise RuntimeError('worker exited')
        except (OSError, RuntimeError, TimeoutError) as exc:
            logging.getLogger(__name__).warning('115 加速启动失败，使用默认上游 (%s)', type(exc).__name__)
            await self.stop()

    async def stop(self):
        self.socket = ''
        if self.process and self.process.returncode is None:
            try:
                self.process.terminate()
                await asyncio.wait_for(self.process.wait(), 3)
            except asyncio.TimeoutError:
                self.process.kill()
                await self.process.wait()
            except ProcessLookupError:
                pass
        self.process = None
        if self.directory:
            self.directory.cleanup()
            self.directory = None
