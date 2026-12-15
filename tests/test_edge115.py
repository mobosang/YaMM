import asyncio
import socket
import sqlite3
import tempfile
import unittest

import httpx
from pydantic import ValidationError

from app.nova_play_router import NovaPlayRouterService, NovaPlayRouterSettings
from app.store import Store


class Edge115Tests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.store = Store(folder.name)
        self.addCleanup(self.store.db.close)
        self.router = NovaPlayRouterService(self.store, None)
        self.addAsyncCleanup(self.router.stop)

    async def test_prefetch_only_next_two_and_skip_ambiguous_versions(self):
        from app.edge115 import Episode, next_rows, signed
        eps = [Episode(1, i, str(i), ("src", "mp4"), False, 0, "") for i in range(1, 5)]
        self.assertEqual(next(next_rows(eps))[1], tuple(eps[1:3]))
        self.assertEqual(next(next_rows(eps + [eps[1]]))[1], ())
        eps[1] = eps[1]._replace(source=None)
        self.assertEqual(next(next_rows(eps))[1], ())
        self.assertTrue(signed('https://video.115cdn.net/file'))
        self.assertFalse(signed('https://video.115cdn.net.example.org/file'))

    async def test_independent_defaults_and_validation(self):
        self.assertFalse(self.router.config()['startup_115'])
        self.assertTrue(self.router.config()['startup_acceleration'])
        with self.assertRaises(ValidationError):
            NovaPlayRouterSettings(startup_115='false')
        with self.assertRaises(ValueError):
            self.router.validate(NovaPlayRouterSettings(startup_115=True, default_upstream='http://localhost/path'))

    @unittest.skipUnless(hasattr(socket, "AF_UNIX"), "requires Unix sockets")
    async def test_worker_proxy_switch_and_cache_retention(self):
        async def resource(reader, writer):
            await reader.readuntil(b'\r\n\r\n')
            writer.write(b'HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}')
            await writer.drain()
            writer.close()

        server = await asyncio.start_server(resource, '127.0.0.1', 0)
        self.addCleanup(server.close)
        upstream = 'http://127.0.0.1:' + str(server.sockets[0].getsockname()[1])
        cfg = dict(enabled=True, startup_115=True, startup_acceleration=False,
                   default_upstream=upstream, direct_upstream=upstream, nova_api_key="fixture", auto_sync_strm_prefixes=False)
        edge = self.router.edge115
        await edge.configure(cfg, self.store)
        address = edge.endpoint(cfg)
        self.assertTrue(address)
        self.assertEqual(self.router._build_dataplane_payload(cfg)['edge115_socket'], address)
        self.assertEqual(self.router._build_dataplane_payload(cfg)['startup_port'], 0)
        transport = httpx.AsyncHTTPTransport(uds=address)
        async with httpx.AsyncClient(transport=transport) as client:
            response = await client.get(upstream + '/emby/Items/42')
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), {})
        db = sqlite3.connect(self.store.path.parent / 'startup115.sqlite3')
        self.addCleanup(db.close)
        with db:
            db.execute("INSERT INTO parts(k,n) VALUES('fixture',0)")
        await edge.configure(cfg, self.store)
        self.assertEqual(edge.endpoint(cfg), address)
        off = dict(cfg, startup_115=False)
        await edge.configure(off, self.store)
        self.assertEqual(self.router._build_dataplane_payload(off)['edge115_socket'], '')
        self.assertIsNone(edge.process)
        await edge.configure(cfg, self.store)
        self.assertTrue(edge.endpoint(cfg))
        self.assertEqual(db.execute("SELECT COUNT(*) FROM parts WHERE k='fixture'").fetchone()[0], 1)

        edge.process.kill()
        await edge.process.wait()
        self.assertTrue(edge.needs_apply(cfg, address))
        await edge.configure(cfg, self.store)
        self.assertFalse(edge.needs_apply(cfg, ''))
        edge.retry_at = 0
        await edge.configure(cfg, self.store)
        self.assertTrue(edge.endpoint(cfg))
        self.assertFalse(edge.needs_apply(cfg, edge.endpoint(cfg)))
