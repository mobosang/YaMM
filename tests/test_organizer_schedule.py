import asyncio
import unittest
from unittest.mock import patch

from app.cloud import OperationLock
from app.organizer_schedule import WriteGate
from scripts.benchmark_organizer_async import exercise


class DirectorySchedulingTests(unittest.IsolatedAsyncioTestCase):
    async def test_slow_first_lookup_yields_to_independent_directory(self):
        result = await exercise('slow', count=6)
        self.assertNotEqual(result['first'], '5')
        self.assertEqual(result['completed'], 6)

    async def test_independent_sends_overlap_and_stay_bounded(self):
        result = await exercise('send', count=6)
        self.assertEqual(result['peak']['send'], 2)

    async def test_receipt_can_lag_more_than_one_other_directory(self):
        # Make overlap depend on actual arrivals, not Windows timer granularity.
        result = await exercise('receipt', count=6, receipt_overlap=3)
        self.assertIn(result['peak']['receipt'], (3, 4))

    async def test_shared_destination_is_serial_through_receipt(self):
        result = await exercise('shared', count=5, delay=.01)
        self.assertEqual(result['peak'], {'send': 1, 'receipt': 1})
        self.assertEqual(result['combined'], 1)

    async def test_external_cleanup_cannot_enter_during_overlapping_receipts(self):
        lock = asyncio.Lock()
        gate = WriteGate(lock)
        entered, release = asyncio.Event(), asyncio.Event()

        async def second():
            async with gate.enter() as ticket:
                ticket.start_landing('/b/2', '/y/2')
                entered.set()
                await release.wait()

        async with gate.enter() as first:
            first.start_landing('/a/1', '/x/1')
            waiter = asyncio.create_task(lock.acquire())
            task = asyncio.create_task(second())
            await asyncio.wait_for(entered.wait(), 1)
        try:
            await asyncio.sleep(0)
            self.assertTrue(lock.locked())
            self.assertFalse(waiter.done())
        finally:
            release.set()
            await task
        await asyncio.wait_for(waiter, 1)
        lock.release()
        self.assertFalse(gate.active)

    async def test_cancel_planner_keeps_external_lock_owned_by_caller(self):
        lock = asyncio.Lock()
        gate = WriteGate(lock)

        async def planner():
            async with gate.enter():
                self.fail('entered while locked')

        async with lock:
            task = asyncio.create_task(planner())
            await asyncio.sleep(0)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
            self.assertTrue(lock.locked())
        async with asyncio.timeout(1), gate.enter():
            self.assertTrue(lock.locked())

    async def test_sliding_gate_yields_when_cleanup_is_waiting(self):
        lock = OperationLock()
        gate = WriteGate(lock)
        async with gate.enter() as first:
            first.start_landing('/a/1', '/x/1')
            for i in range(6):
                async with asyncio.timeout(1), gate.enter() as ticket:
                    ticket.start_landing(f'/b{i}/2', f'/y{i}/2')
            waiter = asyncio.create_task(lock.acquire())
            await asyncio.sleep(0)
            self.assertEqual(lock.waiting, 1)
            joined = asyncio.Event()

            async def join():
                async with gate.enter():
                    joined.set()

            queued = asyncio.create_task(join())
            await asyncio.sleep(0)
            self.assertFalse(joined.is_set())
        await asyncio.wait_for(waiter, 1)
        self.assertFalse(joined.is_set())
        lock.release()
        await asyncio.wait_for(queued, 1)
        self.assertTrue(joined.is_set())

    async def test_verified_season_is_bounded_and_publishes_in_order(self):
        from app.organizer_checks import OrderedChecks, CheckInput
        from app.cd2 import Entry
        evidence = {}
        peak = active = 0
        completed = []
        cohort_ready = asyncio.Event()
        def key(series, entry):
            if series in evidence:
                return 1, 1, (int(entry.id),)

        async def identify(check, entry, fresh, replay):
            nonlocal peak, active
            active += 1
            peak = max(peak, active)
            if entry.id != '1':
                self.assertIn(check.series, evidence)
            if active == 4:
                cohort_ready.set()
            if entry.id != '1':
                await asyncio.wait_for(cohort_ready.wait(), 3)
            await asyncio.sleep(0)
            active -= 1
            evidence[check.series] = 1
            await check.wait_turn()
            completed.append(entry.id)

        window = OrderedChecks('/in', identify, lambda _: None, limit=8, episode_key=key)
        self.addAsyncCleanup(window.close)
        for i in range(1, 14):
            await window.submit(CheckInput(Entry(f'/in/show/S01/{i}.mkv', str(i)), True, False))
        await window.drain()
        self.assertEqual(completed, [str(i) for i in range(1, 14)])
        self.assertEqual(peak, 4)

    async def test_archive_before_recycle_preserves_conflicts_and_fifo_turn(self):
        from types import SimpleNamespace as NS
        from app.cd2 import Entry
        from app.organizer import EmptyFolderMove, MoveQueue, ReadyMove

        def move(folder, key, hints=None):
            item = None if hints is None else NS(relative=folder, duplicate_paths=hints, clues=NS(tmdb=None))
            return ReadyMove(Entry(f'/{folder}/{key}.mkv', key), {}, item, folder, asyncio.Event())

        queue = MoveQueue(32)
        empty = EmptyFolderMove('/clips/empty', '123')
        queue.put_nowait(empty)
        self.assertIs(queue.available({}), empty)
        clip, duplicate = move('clips', '1'), move('other', '2', ('/archive',))
        archive = move('show', '3', ())
        for job in (clip, duplicate, move('clips', '4', ()), move('different', '2', ()), archive):
            queue.put_nowait(job)
        self.assertIs(queue.available({}), archive)
        self.assertIs(queue.available({}, prefer_archive=False), clip)
        queue.take(archive)
        self.assertIs(queue.available({}), clip)

    async def test_priority_turns_cancel_and_bound_recycle_wait(self):
        from app.organizer_schedule import MAX_BYPASSES
        gate = WriteGate(OperationLock())
        order = []

        async def work(name, **kw):
            async with gate.enter(**kw):
                order.append(name)

        async with gate.enter():
            low = asyncio.create_task(work('recycle', recycle=True))
            cancelled = asyncio.create_task(work('cancelled', finishing=True))
            normal = asyncio.create_task(work('archive'))
            high = [asyncio.create_task(work(i, finishing=True)) for i in range(MAX_BYPASSES + 2)]
            await asyncio.sleep(0)
            cancelled.cancel()
            await asyncio.gather(cancelled, return_exceptions=True)
        await asyncio.wait_for(asyncio.gather(low, normal, *high), 2)
        self.assertEqual(order[:MAX_BYPASSES], list(range(MAX_BYPASSES)))
        self.assertEqual(order[MAX_BYPASSES], 'recycle')
        self.assertEqual(order[-1], 'archive')
        self.assertFalse(gate.turn.waiting)
        self.assertFalse(gate.external.locked())

    async def test_finishing_slice_delays_recycle_but_allows_other_archive(self):
        gate = WriteGate(OperationLock())
        entered = asyncio.Event()

        async def cleanup():
            async with gate.enter(recycle=True):
                entered.set()

        async with gate.resume('/a/x', '/b/x'):
            task = asyncio.create_task(cleanup())
            await asyncio.sleep(0)
            async with asyncio.timeout(1), gate.enter():
                self.assertFalse(entered.is_set())
        await asyncio.wait_for(task, 1)
        self.assertTrue(entered.is_set())

    async def test_cross_season_prefix_keeps_batches_but_respects_hash_conflict(self):
        from types import SimpleNamespace as NS
        from app.organizer import MoveQueue
        from app.organizer_schedule import DirectoryPrefix

        def move(season, episode):
            name = f'/show/S{season}/{episode}.mkv'
            entry = NS(path=name, id=name, optical_hash=name, size=123)
            item = NS(relative=f'Show/Season {season}', clues=NS(tmdb=1, season=season))
            return NS(entry=entry, identified=item, series='/show')

        q = MoveQueue(32, lambda m: (1, m.identified.clues.season))
        gate = WriteGate(OperationLock())
        active = {}
        for season in (1, 2):
            first = move(season, 1)
            active[DirectoryPrefix(q, first, active, gate)] = first
        a, b = active
        for ep in range(2, 17):
            for season in (1, 2):
                q.put_nowait(move(season, ep))
        self.assertIs(q.available({a: active[a]}), q.pending()[1])
        self.assertEqual([len(owner.upcoming()) for owner in active], [15, 15])
        q.pending()[4].entry.optical_hash = active[b].entry.optical_hash
        self.assertEqual(len(a.upcoming()), 2)

    async def test_resume_overlaps_independent_receipt_and_waits_for_alias(self):
        lock = OperationLock()
        gate = WriteGate(lock)
        joined = asyncio.Event()

        async def resume():
            async with gate.resume('/b/a', '/DEST/b'):
                joined.set()

        async with gate.enter() as landing:
            landing.start_landing('/a/a', '/dest/a')
            async with asyncio.timeout(1):
                async with gate.resume('/c/c', '/other/c'):
                    self.assertTrue(lock.locked())
            alias = asyncio.create_task(resume())
            await asyncio.sleep(0)
            self.assertFalse(joined.is_set())
        await asyncio.wait_for(alias, 1)
        self.assertTrue(joined.is_set())
        self.assertFalse(lock.locked())

    async def test_cancel_resume_waiting_on_alias_wakes_recycle_once(self):
        gate = WriteGate(OperationLock())
        recycled = asyncio.Event()

        async def resume():
            async with gate.resume('/b/y', '/DEST/y'):
                self.fail('alias still occupied')

        async def recycle():
            async with gate.enter(recycle=True):
                recycled.set()

        async with gate.enter() as landing:
            landing.start_landing('/a/x', '/dest/x')
            waiter = asyncio.create_task(resume())
            await asyncio.sleep(0)
            self.assertEqual(gate.turn.finishing, 1)
            pending = asyncio.create_task(recycle())
            await asyncio.sleep(0)
            self.assertFalse(recycled.is_set())
            with patch.object(gate.turn, 'notify', wraps=gate.turn.notify) as notify:
                waiter.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await waiter
                await asyncio.wait_for(pending, 1)
                self.assertEqual(notify.call_count, 2)  # One cancellation, one recycle exit.
            self.assertTrue(recycled.is_set())
            self.assertEqual(gate.turn.finishing, 0)
            self.assertTrue(gate.external.locked())
        self.assertFalse(gate.external.locked())
        self.assertFalse(gate.turn.busy)
        self.assertFalse(gate.active)

    def test_idle_planner_has_no_selected_waiter(self):
        self.assertIsNone(WriteGate(OperationLock()).turn.selected())

    async def test_intervening_cloud_writer_invalidates_batch_inventory(self):
        lock = OperationLock()
        gate = WriteGate(lock)
        async with gate.enter():
            epoch = gate.epoch
        async with gate.resume('/a/a', '/dest/a'):
            self.assertEqual(gate.epoch, epoch)
        async with lock:
            pass
        async with gate.resume('/a/a', '/dest/a'):
            self.assertGreater(gate.epoch, epoch)
