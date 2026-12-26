"""Regression checks for the replay counters and mixed archive/recycle batches."""
import asyncio
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from app.organizer import IdentifiedCandidate, ReadyMove, ScanRun
from app.organizer_local.planner import VirtualArchive
from app.organizer_local.scheduler import LocalScheduler
from app.organizer_rules import Clues, Review
from scripts.benchmark_organizer_local import Traffic, interleave_duplicates, measure, populate, rolling_peak
from tests.local_pack import DEST, Pack, SHOW


class ReplayTests(unittest.IsolatedAsyncioTestCase):
    def test_rolling_second_includes_concurrent_starts_not_exact_boundary(self):
        self.assertEqual(rolling_peak([]), 0)
        self.assertEqual(rolling_peak([0, 0, .25, .5, .75, 1.0]), 5)
        self.assertEqual(rolling_peak([0, 0, .25, .5, .75, .999]), 6)

    async def test_replacement_writes_are_not_extra_episodes(self):
        pipeline = await measure('pipeline', 3, 3, False)
        indexed = await measure('local_index', 3, 3, False)
        self.assertEqual((pipeline['archive_writes'], indexed['archive_writes']), (9, 3))
        self.assertIsNone(pipeline['move_fill'])
        self.assertIsNone(pipeline['episodes_per_min'])
        self.assertEqual(indexed['first_done_seconds'], indexed['first_winner_seconds'])
        self.assertEqual(indexed['move_fill'], round(3 / 32 * 100, 1))
        self.assertEqual(indexed['calls']['move_many'], 1)
        for result in (pipeline, indexed):
            self.assertEqual(sum(result['recycle_sizes']), 6)
            self.assertEqual(result['requests_per_100'], round(sum(result['calls'].values()) * 100 / 3, 1))
            self.assertLessEqual(result['first_done_seconds'], result['first_winner_seconds'])

    async def test_best_first_and_sidecars(self):
        best = await measure('pipeline', 3, 3, False, 'best-first')
        self.assertEqual(best['archive_writes'], 3)
        self.assertEqual(sum(best['recycle_sizes']), 6)
        subs = await measure('local_index', 4, 1, False, 'subtitles')
        self.assertEqual((subs['archive_writes'], subs['calls']['rename']), (4, 8))
        self.assertEqual(subs['calls']['move'], 4)
        self.assertEqual(subs['batches'], [4])

    async def test_cross_season_and_fallback_use_real_slot_counts(self):
        grouped = await measure('local_index', 12, 1, False, 'mixed')
        self.assertEqual(grouped['batches'], [3] * 4)
        self.assertEqual(grouped['move_slots'], 4 * 32)
        fallback = await measure('local_index', 8, 1, False, 'no-hash')
        self.assertEqual(fallback['move_slots'], len(fallback['batches']) * 16)

    async def test_recovery_excludes_initial_write_even_for_singleton_tail(self):
        result = await measure('local_index', 33, 1, False, 'recovery')
        self.assertEqual(result['index']['local_receipt_files'], 32)
        self.assertEqual(result['calls']['rename'], 33)
        self.assertNotIn('move', result['calls'])
        self.assertNotIn('move_many', result['calls'])
        self.assertIsNone(result['move_fill'])
        self.assertFalse(result['recycle_sizes'])

    async def test_only_local_index_batches_across_independent_duplicate_hints(self):
        for strategy in ('pipeline', 'local_index'):
            mixed = await measure(strategy, 6, 1, False, 'duplicates')
            grouped = await measure(strategy, 6, 1, False, 'grouped')
            for result in (mixed, grouped):
                self.assertEqual(result['archive_writes'], 6)
                self.assertEqual(sum(result['recycle_sizes']), 6)
            if strategy == 'pipeline':
                self.assertLess(len(grouped['recycle_sizes']), len(mixed['recycle_sizes']))
                self.assertLess(grouped['requests_per_100'], mixed['requests_per_100'])
            else:
                self.assertEqual(mixed['batches'], [6])
                self.assertEqual(mixed['recycle_sizes'], [6])
                self.assertEqual(mixed['archived_before_recycle'], [6])
                self.assertEqual(mixed['calls'], grouped['calls'])

    async def test_full_mixed_pack_prefers_all_new_episodes_before_recycle(self):
        result = await measure('local_index', 100, 1, False, 'duplicates')
        self.assertEqual(result['batches'], [32, 32, 32, 4])
        self.assertEqual(result['recycle_sizes'], [32, 32, 32, 4])
        self.assertEqual(result['archived_before_recycle'], [100] * 4)
        self.assertLess(result['requests_per_100'], 300)

    async def test_mixed_first_episode_commits_before_second_rename(self):
        with tempfile.TemporaryDirectory() as root:
            pack = Pack(Path(root))
            try:
                expected, _ = populate(pack.drive, 18, 1, 'duplicates')
                interleave_duplicates(pack)
                rename = pack.drive.rename

                async def observe(source, name, *, before_send):
                    if len(pack.drive.rename_calls) == 1:
                        self.assertEqual(pack.rows()[next(iter(expected))]['state'], 'done')
                        self.assertFalse(pack.deleted)
                    return await rename(source, name, before_send=before_send)

                pack.drive.rename = observe
                run = await pack.run()
                self.assertEqual(run.index_counts['local_first_receipt'], 1)
                self.assertEqual(len(pack.drive.rename_calls), 18)
                self.assertEqual({e.id for e in pack.drive.tree[DEST]}, set(expected))
            finally:
                await pack.close()

    async def test_post_listing_identity_change_on_either_side_blocks_recycling(self):
        for strategy in ('pipeline', 'local_index'):
            for side in ('source', 'archive'):
                with self.subTest(strategy=strategy, side=side), tempfile.TemporaryDirectory() as temp:
                    pack = Pack(Path(temp), strategy)
                    try:
                        populate(pack.drive, 1, 1, 'duplicates')
                        existing, originals = interleave_duplicates(pack)

                        async def changed(url, payload):
                            listing = await pack.listing(url, payload)
                            if side == 'source':
                                pack.drive.change_hash(SHOW, 'copy-1')
                            else:
                                pack.drive.change_hash(existing, originals[0].id)
                            return listing

                        pack.cloud.pages.side_effect = changed
                        await pack.run()
                        pack.cloud.pages.assert_awaited()
                        pack.cloud.delete_cleanup_targets.assert_not_awaited()
                        self.assertEqual([e.id for e in pack.drive.tree[SHOW]], ['copy-1'])
                        self.assertEqual([e.id for e in pack.drive.tree[existing]], ['old-1'])
                    finally:
                        await pack.close()

    async def test_playback_wins_a_queued_turn_and_only_counts_towards_global_peak(self):
        traffic = Traffic(True, 'playback', 1)

        async def lookup():
            return True

        send = traffic.counted('stat', lookup)
        await send()
        await send()
        result = traffic.summary(1)
        self.assertEqual(len(result['playback_ms']), 1)
        self.assertEqual(result['requests_per_100'], 200)
        self.assertEqual(len(traffic.times), 3)
        self.assertEqual(len(traffic.cd2), 2)

    async def test_playback_wins_a_native_recycle_turn(self):
        traffic = Traffic(True, 'duplicates-playback', 1)

        async def request():
            return True

        await traffic.counted('stat', request)()
        await traffic.counted('children', request)()
        await traffic.counted('recycle', request)()
        result = traffic.summary(1)
        self.assertEqual(result['playback_tasks'], ['children', 'recycle'])
        self.assertEqual(result['requests_per_100'], 300)
        self.assertEqual(len(traffic.times), 5)

    async def test_invalid_scenarios_rejected_before_scanning(self):
        for scenario, versions in (('playback', 1), ('recovery', 2), ('unknown', 1)):
            with self.assertRaises(ValueError):
                await measure('pipeline', 3, versions, False, scenario)


class MixedOrderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.pack = pack = Pack(Path(temp.name))
        self.addAsyncCleanup(pack.close)
        populate(pack.drive, 3, 1, 'duplicates')
        self.existing, self.originals = interleave_duplicates(pack)
        config = pack.org.config()
        ctx = SimpleNamespace(config=config, rules=pack.org.rules(config), state=ScanRun(0, 1))
        index = SimpleNamespace(db=pack.store.db, key=(1, 'test'), generation=lambda e: 1)
        self.archive = VirtualArchive(ctx, index, None)
        self.scheduler = LocalScheduler(ctx, self.archive)
        self.new, self.copies = [], []
        for pos, entry in enumerate(pack.drive.tree[SHOW]):
            row = dict(id=pos, review_action='', cursor=0, plan='')
            if pos % 2:
                item = IdentifiedCandidate(Clues(), {}, '', '', '', {}, (self.originals[pos//2].path,))
                group = self.copies
            else:
                clue = Clues('SampleShow', 2024, 'tv', 241, 1, (1 + pos//2,))
                item = IdentifiedCandidate(clue, {}, DEST[len(config['archive'])+1:], entry.name, '', {})
                group = self.new
            group.append(ReadyMove(entry, row, item, SHOW, asyncio.Event()))

    async def test_conflicts_and_unverified_entries_keep_their_position(self):
        hint, new = self.copies[0], self.new[0]
        same_slot = replace(new.identified.clues, season=2)
        for first, second in (
            (hint, replace(new, identified=replace(new.identified, clues=same_slot))),
            (hint, replace(new, entry=replace(new.entry, optical_hash=hint.entry.optical_hash, size=hint.entry.size))),
            (replace(hint, record={**hint.record, 'review_action': 'reprocess'}), new),
            (replace(hint, identified=replace(hint.identified, duplicate_paths=(self.originals[1].path,))), new),
            (replace(hint, entry=replace(hint.entry, path=SHOW + '/unknown.mkv')), new),
        ):
            ordered, waiting = self.archive.write_order([first, second], lookahead=True)
            self.assertEqual([m.entry for m in ordered], [first.entry, second.entry])
            self.assertFalse(waiting)
        for generation in (None, 2):
            self.archive.index.generation = lambda e: generation if e is hint.entry else 1
            ordered, waiting = self.archive.write_order([hint, new], lookahead=True)
            self.assertEqual([m.entry for m in ordered], [hint.entry, new.entry])
            self.assertFalse(waiting)

    async def test_only_native_independent_editions_can_group_across_a_repeated_episode(self):
        first, later, second = self.new
        later = replace(later, identified=replace(later.identified, clues=first.identified.clues))

        def order(middle):
            moves, pending = self.archive.write_order([first, middle, second])
            self.assertFalse(pending)
            return [move.entry.id for move in moves]

        unchanged = [m.entry.id for m in (first, later, second)]
        self.assertEqual(order(later), unchanged)
        self.archive.config['guangya_native'] = True
        self.assertEqual(order(later), [first.entry.id, second.entry.id, later.entry.id])
        for conflict in (
            replace(later, entry=replace(later.entry, optical_hash=first.entry.optical_hash, size=first.entry.size)),
            replace(later, identified=replace(later.identified, final_name=first.identified.final_name)),
            replace(later, record={**later.record, 'depends_on_id': 9}),
        ):
            self.assertEqual(order(conflict), unchanged)
        self.archive.index.generation = lambda e: 2 if e is later.entry else 1
        self.assertEqual(order(later), unchanged)

    async def test_one_lookahead_only_and_no_speculative_recycle_plan(self):
        submitted = []

        async def publish(move):
            submitted.append(move.entry.id)

        for n in range(2):
            await self.scheduler.dispatch([self.copies[n], self.new[n]], publish, self.fail, lookahead=True)
            if not n:
                self.assertEqual(submitted, [self.new[0].entry.id])
                self.assertEqual(self.scheduler.duplicates, [self.copies[0]])
                self.assertFalse(self.copies[0].record['plan'])
        self.assertEqual(submitted, [m.entry.id for m in (*self.new[:2], *self.copies[:2])])
        self.assertFalse(self.scheduler.duplicates)
        await self.scheduler.dispatch([self.new[2], self.copies[2]], publish, self.fail, lookahead=True)
        await self.scheduler.flush_duplicates(publish)
        await self.scheduler.flush_duplicates(publish)
        self.assertEqual(submitted[-2:], [self.new[2].entry.id, self.copies[2].entry.id])

    async def test_changed_second_duplicate_stays_out_of_the_verified_prefix(self):
        pack = self.pack

        async def change_source(url, payload):
            listing = await pack.listing(url, payload)
            pack.drive.change_hash(SHOW, 'copy-2')
            return listing

        pack.cloud.pages.side_effect = change_source
        await pack.run()
        self.assertEqual(pack.deleted[0], {'copy-1'})
        self.assertFalse(any('copy-2' in ids for ids in pack.deleted))
        self.assertIn('copy-2', {e.id for e in pack.drive.tree[SHOW]})
        self.assertEqual(pack.drive.tree[self.existing], self.originals)

    async def test_lost_archive_hint_reenters_recognition_after_new_episodes(self):
        pack = self.pack
        recognize = pack.org._identify_media
        fallback = []

        async def identify(lookup, rules, config, entry, **kwargs):
            if entry.id == 'copy-2':
                self.assertFalse(pack.org.operation_lock.locked())
                self.assertEqual(len(pack.drive.tree[DEST]), 3)
                fallback.append(entry.id)
                raise Review('stale archive hint')
            return await recognize(lookup, rules, config, entry, **kwargs)

        pack.drive.change_hash(self.existing, 'old-2')
        pack.org._identify_media = identify
        await pack.run()
        self.assertEqual(fallback, ['copy-2'])
        self.assertEqual(pack.rows()['copy-2']['state'], 'review')
        self.assertEqual([e.id for e in pack.drive.tree[SHOW]], ['copy-2'])
        self.assertEqual(set.union(*pack.deleted), {'copy-1', 'copy-3'})
