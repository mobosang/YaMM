import asyncio
from pathlib import Path
import tempfile
import unittest

from app.cd2 import DriveError, Entry
from app.organizer_lookup import LookupError
from app.organizer_checks import CheckInput, OrderedChecks
from app.organizer import Organizer, ScanCursor, ScanRun, ScanStopped
from app.store import Store
from tests.organizer_fixtures import CountingFakeDrive, configure_pipeline


SOURCE, ARCHIVE = '/光鸭云盘/in', '/光鸭云盘/Media'


class RecognitionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.store = Store(Path(root.name))
        self.addCleanup(self.store.db.close)
        self.organizer = Organizer(self.store, asyncio.Lock())
        self.addAsyncCleanup(self.organizer.close)
        self.entries = [Entry(f'{SOURCE}/{i}.mkv', str(i), size=5000, modified='1') for i in range(5)]
        self.drive = CountingFakeDrive({SOURCE: self.entries, ARCHIVE: []})
        configure_pipeline(self.organizer, self.drive, SOURCE, ARCHIVE, 0)
        self.identify = self.organizer.identify_candidate

    async def test_same_series_waits_for_previous_publication(self):
        release = asyncio.Event()
        events = []

        async def worker(check, entry, fresh, replay):
            events.append(('start', entry.id))
            await release.wait()
            events.append(('finish', entry.id))

        window = OrderedChecks(SOURCE, worker, lambda active: None)
        self.addAsyncCleanup(window.close)
        first, second = [CheckInput(Entry(f'{SOURCE}/Show/S01/{i}.mkv', str(i)), True, False)
                         for i in (1, 2)]
        await window.submit(first)
        task = asyncio.create_task(window.submit(second))
        try:
            for _ in range(4):
                await asyncio.sleep(0)
            self.assertEqual(events, [('start', '1')])
        finally:
            release.set()
            await asyncio.wait_for(task, 2)
            await window.drain()
        self.assertEqual(events[1:], [('finish', '1'), ('start', '2'), ('finish', '2')])

    async def test_stability_queue_backpressure_and_resume(self):
        from app.organizer import MOVE_QUEUE_SIZE

        entries = [Entry(f'{SOURCE}/{i}.mkv', str(i), size=5000, modified='1')
                   for i in range(MOVE_QUEUE_SIZE + 6)]
        self.drive.tree[SOURCE] = list(entries)
        run = ScanRun(0, 1)
        run.cursor = ScanCursor([], set())
        run.stability_due = {entry.path: 0 for entry in entries}
        release = asyncio.Event()
        move = self.drive.move

        async def blocked(*args, **kwargs):
            await release.wait()
            return await move(*args, **kwargs)

        self.drive.move = blocked
        task = asyncio.create_task(self.organizer.scan(run=run, finish_stability=True))
        try:
            async with asyncio.timeout(4):
                while not run.progress.queues or not run.progress.queues[1].full():
                    await asyncio.sleep(.01)
            self.assertLessEqual(len(run.progress.active_checks), 1)
            self.assertTrue(run.stability_due)
        finally:
            release.set()
            await asyncio.wait_for(task, 5)
        self.assertEqual([p for p, _ in self.drive.move_calls], [e.path for e in entries])
        self.assertFalse(run.pending_entries)
        self.assertFalse(run.stability_due)

    async def test_due_stability_batch_overlaps_identification_after_resume(self):
        saved = ScanRun(0, 1)
        saved.cursor = ScanCursor([], set())
        saved.stability_due = {entry.path: 0 for entry in self.entries}
        run = ScanRun(0, 1)
        run.restore(saved.checkpoint())
        second = asyncio.Event()

        async def identify(lookup, rules, config, entry):
            if entry.id == '0':
                await asyncio.wait_for(second.wait(), 1)
            elif entry.id == '1':
                second.set()
            return await self.identify(lookup, rules, config, entry)

        self.organizer.identify_candidate = identify
        await asyncio.wait_for(self.organizer.scan(run=run, finish_stability=True), 4)
        self.assertEqual([p for p, _ in self.drive.move_calls], [e.path for e in self.entries])
        self.assertFalse(run.stability_due)
        self.assertFalse(run.pending_entries)

    async def test_fast_second_result_cannot_overtake_slow_first(self):
        first = asyncio.Event()
        second = asyncio.Event()
        started = []
        run = ScanRun(0, 1)

        async def identify(lookup, rules, config, entry):
            started.append(entry.id)
            if entry.id == '0':
                await first.wait()
            elif entry.id == '1':
                second.set()
            return await self.identify(lookup, rules, config, entry)

        self.organizer.identify_candidate = identify
        task = asyncio.create_task(self.organizer.scan(run=run))
        try:
            await asyncio.wait_for(second.wait(), 3)
            self.assertEqual(started, ['0', '1'])
            self.assertFalse(self.drive.move_calls)
            status = run.status({'name': 'fixture'})
            self.assertEqual(status['pipeline']['active_checks'], 2)
            self.assertEqual(status['pipeline']['checking_file'], self.entries[0].name)
        finally:
            first.set()
            await asyncio.wait_for(task, 5)
        self.assertEqual([p for p, _ in self.drive.move_calls], [e.path for e in self.entries])
        self.assertFalse(run.pending_entries)

    async def test_pause_releases_both_workers_and_replays_in_order(self):
        run = ScanRun(0, 1)
        started, released = set(), set()

        async def identify(lookup, rules, config, entry):
            started.add(entry.id)
            if len(started) == 2:
                run.stop.set()
            try:
                await asyncio.Event().wait()
            finally:
                released.add(entry.id)

        self.organizer.identify_candidate = identify
        with self.assertRaises(ScanStopped):
            await asyncio.wait_for(self.organizer.scan(run=run), 3)
        self.assertEqual(released, {'0', '1'})
        self.assertFalse(run.progress.active_checks)
        self.assertFalse(self.drive.move_calls)
        self.organizer.identify_candidate = self.identify
        resumed = ScanRun(0, 1)
        resumed.restore(run.checkpoint())
        await asyncio.wait_for(self.organizer.scan(run=resumed), 5)
        self.assertEqual([p for p, _ in self.drive.move_calls], [e.path for e in self.entries])

    async def test_head_failure_cancels_queued_result_without_moving(self):
        ready = asyncio.Event()

        async def identify(lookup, rules, config, entry):
            if entry.id == '0':
                await ready.wait()
                raise RuntimeError('lookup stopped')
            ready.set()
            return await self.identify(lookup, rules, config, entry)

        self.organizer.identify_candidate = identify
        with self.assertRaisesRegex(RuntimeError, 'lookup stopped'):
            await asyncio.wait_for(self.organizer.scan(), 3)
        self.assertFalse(self.drive.move_calls)

    async def test_pause_before_first_finishes_does_not_publish_second_error(self):
        for error in (DriveError('offline'), LookupError('lookup failed')):
            run = ScanRun(1, 1)
            failed = asyncio.Event()

            async def identify(lookup, rules, config, entry):
                if entry.id == '0':
                    await asyncio.Event().wait()
                failed.set()
                raise error

            self.organizer.identify_candidate = identify
            task = asyncio.create_task(self.organizer.scan(run=run))
            try:
                await asyncio.wait_for(failed.wait(), 2)
                for _ in range(30):
                    if len(run.progress.active_checks) < 2 or run.progress.active_checks[1].action.startswith('等待'):
                        break
                    await asyncio.sleep(0)
            finally:
                run.stop.set()
                with self.assertRaises(ScanStopped):
                    await asyncio.wait_for(task, 3)
            self.assertFalse(run.results)
            self.assertFalse(self.store.rows('SELECT id FROM organizer_files WHERE message=?', (str(error),)))
