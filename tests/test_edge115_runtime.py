"""Offline regression tests for the 115 worker and control plane."""
import asyncio
import sqlite3
import struct
import tempfile
import unittest
from contextlib import ExitStack
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx

from app import edge115 as edge
from app.edge115_cache import MIB, SegmentCache, cachekey
from app.edge115_mp4 import predicted
from app.edge115_service import Edge115Service
from app.nova_play_router import NovaPlayRouterService


def mp4_index(offset, kind):
    def box(tag, data):
        return struct.pack(">I4s", len(data) + 8, tag) + data

    def table(tag, fmt, *row):
        return box(tag, struct.pack(">II" + fmt, 0, 1, *row))

    tables = (table(b"stss", "I", 1) + table(b"stts", "II", 1, 1000)
              + table(b"stsc", "III", 1, 1, 1) + table(kind, "Q" if kind == b"co64" else "I", offset)
              + box(b"stsz", struct.pack(">III", 0, 4, 1)))
    media = (box(b"hdlr", bytes(8) + b"vide") + box(b"mdhd", bytes(12) + struct.pack(">I", 1000))
             + box(b"minf", box(b"stbl", tables)))
    return box(b"moov", box(b"trak", box(b"mdia", media)))


class EdgeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.stack = ExitStack()
        self.addCleanup(self.stack.close)
        root = Path(self.stack.enter_context(tempfile.TemporaryDirectory()))
        self.path = root / "test.db"
        self.cache = SegmentCache(self.path, limit=8)
        self.stack.enter_context(patch.multiple(edge, create=True, cache=self.cache,
                                                database=self.path, origin="http://rt"))
        self.stack.enter_context(patch.object(edge, "state", edge.WorkerState()))

    async def test_hills_reuses_original_115_bytes_without_senplayer_cut(self):
        result = (4096, '"v1"', (b"abcdefgh", b"end", 4))
        ctx = {"item": "42", "src": "movie"}
        with patch.object(edge, "resolve", AsyncMock(return_value=result)):
            resp = await edge.serve("https://fixture.115cdn.net/movie", "Hills/1.10.1",
                                    0, 4095, edge.time.monotonic(), ctx, "viewer", "session", "video/mp4")
        self.assertEqual(ctx["route"], "original-bytes")
        self.assertEqual(bytes(resp.body), b"abcdefgh")
        self.assertEqual(resp.headers["content-range"], "bytes 0-7/4096")

    def test_sqlite_close_rollback_lru_and_integrity(self):
        with self.assertRaises(ValueError):
            with self.cache.connect() as db:
                db.execute("INSERT INTO parts(k,n) VALUES('broken',1)")
                raise ValueError()
        with self.assertRaises(sqlite3.ProgrammingError):
            db.execute("SELECT 1")
        for key in ("a", "b"):
            self.assertTrue(self.cache.save(key, b"ab", b"cd", None))
        with self.cache.connect() as db:
            db.execute("UPDATE parts SET used=0 WHERE k='b'")
        self.assertEqual(self.cache.load_cache("a")[:2], (b"ab", b"cd"))
        self.cache.save("c", b"xy", b"zw", None)
        self.assertIsNone(self.cache.load_cache("b"))
        with self.cache.connect() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM parts").fetchone()[0], 2)
            db.execute("UPDATE parts SET h=x'01' WHERE k='c'")
        self.assertIsNone(self.cache.load_cache("c"))

    def test_large_mp4_offsets(self):
        for pos, tag in [(123, b"stco"), (2**32 + 456, b"co64")]:
            self.assertEqual(predicted(mp4_index(pos, tag), 1000), pos)

    async def test_client_budget_stop_and_windows_independent(self):
        a, b = (b"phone", "42"), (b"tablet", "42")
        edge.state.ledger[a].append((edge.clock(), edge.BLOCK))
        self.assertGreater(edge.wait_for_budget(a), 0)
        self.assertEqual(edge.wait_for_budget(b), 0)
        for slot in (a, b, a):
            edge.replace_stop((*slot, "v"), 1000, "SenPlayer", {}, {})
        self.assertEqual(edge.state.generation, {a: 2, b: 1})
        self.assertEqual(set(edge.state.pending_stop), {a, b})
        for task in list(edge.state.jobs):
            task.cancel()
        await asyncio.gather(*edge.state.jobs, return_exceptions=True)
        row = (bytes(4) + b"ftyp", mp4_index(2**32 + 100, b"co64"), 8)
        hit = (2**33, "tag", row)
        edge.state.ledger.clear()
        with patch.object(edge, "fetch", AsyncMock(side_effect=[b"aaa", b"bbb"])):
            for slot in (a, b):
                await edge.prepare_range("unused", "ua", slot, hit, 1, why="stop")
        pos = 2**32 + 100 - 262144
        for slot, expected in ((a, b"aaa"), (b, b"bbb")):
            self.assertEqual(edge.resume_response(slot, hit, pos, pos + 2, {}).body, expected)
            self.assertFalse(edge.resume_window(slot, "other-version"))

    async def test_302_requires_matching_head_and_preserves_url(self):
        tag = '"0123456789abcdef"'
        self.cache.save(cachekey(8 * MIB, tag), b"abcd", b"tail", None)
        calls = []

        def upstream(request):
            calls.append(request)
            if request.method == "HEAD":
                return httpx.Response(200, headers={"Content-Length": str(8*MIB), "ETag": tag})
            return httpx.Response(302, headers={"Location": "https://test.115cdn.net/example"})

        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            with patch.multiple(edge, create=True, rt=client, cdn=client):
                scope = {"type": "http", "method": "GET", "scheme": "http", "server": ("rt", 80),
                         "path": "/videos/42/original.mkv", "raw_path": b"/videos/42/original.mkv",
                         "query_string": "name=手机&x=%2B".encode(), "headers": [(b"range", b"bytes=0-3")]}
                send = AsyncMock()
                await edge.proxy(scope, AsyncMock(return_value={"type": "http.request","body": b""}), send)
                self.assertEqual([r.method for r in calls], ["GET", "HEAD"])
                self.assertIn(b"%E6%89%8B%E6%9C%BA&x=%2B", calls[0].url.raw_path)
                self.assertEqual(send.await_args_list[0].args[0]["status"], 206)
                self.assertEqual(bytes(send.await_args_list[1].args[0]["body"]), b"abcd")
                tag = 'W/"0123456789abcdef"'
                self.assertIsNone(await edge.resolve("https://test.115cdn.net/weak", "ua", b"user", False))

    async def test_shutdown_drains_work_and_closes_clients(self):
        clients = [AsyncMock(), AsyncMock()]
        async def send(message):
            if message["type"] == "lifespan.startup.complete":
                edge.addjob(asyncio.sleep(60))
        with patch.object(edge, "client", side_effect=clients):
            await edge.lifespan(AsyncMock(side_effect=[{"type":"lifespan.startup"}, {"type":"lifespan.shutdown"}]), send)
        self.assertFalse(edge.state.jobs)
        for client in clients:
            client.aclose.assert_awaited_once()

    async def test_stale_apply_does_not_start_worker(self):
        router = NovaPlayRouterService(None, None, SimpleNamespace(active=True))
        router.edge115.configure = AsyncMock()
        async with router._lock:
            stale = asyncio.create_task(router.apply({"enabled": True, "startup_115": True}, config_ver=1))
            await asyncio.sleep(0)
            router._config_ver = 2
        await stale
        router.edge115.configure.assert_not_awaited()

    async def test_crashed_process_backoff(self):
        service = Edge115Service()
        service.origin = "http://rt"
        cfg = dict(enabled=True, startup_115=True, default_upstream=service.origin)
        service.process = SimpleNamespace(returncode=1)
        self.assertTrue(service.needs_apply(cfg, "old.sock"))
        await service.configure(cfg, None)
        self.assertFalse(service.needs_apply(cfg, ""))
        service.retry_at = 0
        self.assertTrue(service.needs_apply(cfg, ""))
