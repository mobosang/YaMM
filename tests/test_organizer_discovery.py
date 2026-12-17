import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from app.cd2 import Entry
from app.organizer import ScanRun
from app.organizer_discovery import DirectoryReads, walk_targeted
from app.organizer_triggers import OrganizerTriggers


class DiscoveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.release = asyncio.Event()
        self.started = asyncio.Event()
        self.entries = [Entry('/in/1.mkv', '1', size=1), Entry('/in/2.mkv', '2', size=2)]

        async def read(path, refresh):
            self.started.set()
            await self.release.wait()
            return list(self.entries)

        self.drive = AsyncMock()
        self.drive.children.side_effect = read
        self.reads = DirectoryReads(self.drive)

    async def test_concurrent_targets_share_listing_but_next_scan_is_fresh(self):
        async def lookup(path):
            root = Entry('/in', 'root', directory=True)
            return [e.path async for e in walk_targeted(self.reads, root, [path])]

        pair = asyncio.gather(lookup('/in/1.mkv'), lookup('/in/2.mkv'))
        await self.started.wait()
        self.release.set()
        self.assertEqual(await pair, [['/in/1.mkv'], ['/in/2.mkv']])
        self.drive.children.assert_awaited_once_with('/in', refresh=True)
        self.entries.clear()
        self.assertEqual(await lookup('/in/1.mkv'), [])
        self.assertEqual(self.drive.children.await_count, 2)

    async def test_refresh_and_other_paths_never_join(self):
        self.release.set()
        await asyncio.gather(self.reads.children('/in'), self.reads.children('/in', True),
                             self.reads.children('/other'))
        self.assertEqual(self.drive.children.await_count, 3)

    async def test_transfer_and_backlog_share_refresh_without_mixing_candidates(self):
        triggers = OrganizerTriggers(SimpleNamespace(store=None), {'.mkv'}, set(), set())
        root = Entry('/in', 'root', directory=True)
        run = ScanRun(1, 1, batch=[dict(path='/in/1.mkv', reason='transfer', attempts=0)])

        async def backlog():
            return [e async for e in walk_targeted(self.reads, root, ['/in/2.mkv'], run)]

        pair = asyncio.gather(triggers.resolve(self.reads, root, run), backlog())
        await self.started.wait()
        self.release.set()
        cursor, pending = await pair
        self.assertEqual(cursor.entries, self.entries[:1])
        self.assertEqual(pending, self.entries[1:])
        self.drive.children.assert_awaited_once_with('/in', refresh=True)

    async def test_one_cancel_keeps_sibling_alive_last_cancel_drains(self):
        first, second = [asyncio.create_task(self.reads.children('/in')) for _ in range(2)]
        await self.started.wait()
        first.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await first
        self.assertFalse(second.done())
        second.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await second
        self.assertFalse(self.reads.pending)
        self.release.set()
        self.assertEqual(await self.reads.children('/in'), self.entries)
        self.assertEqual(self.drive.children.await_count, 2)

    async def test_shared_error_does_not_poison_retry(self):
        self.drive.children.side_effect = OSError('offline')
        errors = await asyncio.gather(self.reads.children('/in'), self.reads.children('/in'),
                                      return_exceptions=True)
        self.assertTrue(all(isinstance(e, OSError) for e in errors))
        self.drive.children.assert_awaited_once()
        self.drive.children.side_effect = None
        self.drive.children.return_value = []
        self.assertEqual(await self.reads.children('/in'), [])
