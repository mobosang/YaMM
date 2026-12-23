"""Exercise both the virtual ranking and the original live executor without network access."""
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from app.organizer import ScanRun, ScanStopped, organizer_scope
from app.organizer_local.scheduler import proof
from app.organizer_rules import Review
from tests.local_pack import Pack, SHOW, DEST, RULES
from tests.organizer_fixtures import SOURCE


class LocalPreplanTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.pack = Pack(Path(temp.name))
        self.addAsyncCleanup(self.pack.close)
        self.org, self.drive = self.pack.org, self.pack.drive
        self.store = self.pack.store

    def versions(self, ep=1):
        return [self.drive.add(ep, resolution) for resolution in (720, 1080, 2160)]

    async def test_only_winners_enter_archive_and_rejects_batch_after_receipt(self):
        sets = [self.versions(ep) for ep in range(1, 5)]
        run = await self.pack.run()
        self.assertEqual(len(self.drive.move_calls), 4)
        self.assertEqual(len(self.drive.rename_calls), 4)
        self.assertEqual({e.id for e in self.drive.tree[DEST]}, {c.id for _, _, c in sets})
        self.assertEqual(self.pack.deleted, [{e.id for a, b, _ in sets for e in (a, b)}])
        self.assertEqual(run.index_counts['local_deferred'], 8)
        self.assertEqual(self.pack.requests['/3/search/tv'], 1)
        self.assertEqual(self.pack.requests['/3/tv/241/season/1'], 1)
        for a, b, c in sets:
            rows = self.pack.rows()
            self.assertEqual(rows[c.id]['state'], 'done')
            for entry in (a, b):
                self.assertEqual(rows[entry.id]['state'], 'retired')
                self.assertEqual(json.loads(rows[entry.id]['plan'])['local_winner']['file_id'], c.id)

    async def test_movie_versions_with_same_final_name_move_only_once(self):
        self.drive.tree[SHOW] = [
            replace(entry, path=f'{SHOW}/SampleFilm.2024.[tmdbid-242].{resolution}p.mkv')
            for entry, resolution in zip(self.versions(), (720, 1080, 2160))]
        a, b, c = self.drive.tree[SHOW]
        run = await self.pack.run()
        self.assertEqual(run.index_counts['local_deferred'], 2)
        self.assertEqual([src for src, _ in self.drive.move_calls], [c.path])
        self.assertEqual(self.pack.rows()[c.id]['state'], 'done')
        self.assertEqual(self.pack.deleted, [{a.id, b.id}])

    async def test_prefer_confirmed_series_anchor_but_recheck_each_episode(self):
        self.drive.add(1, 1080)
        self.drive.add(2, 1080, ' [tmdbid-241]')
        bad = self.drive.add(101, 1080)
        run = await self.pack.run()
        self.assertEqual(self.pack.requests['/3/search/tv'], 0)
        self.assertEqual(run.index_counts['local_series'], 1)
        self.assertEqual(self.pack.rows()[bad.id]['state'], 'review')
        self.assertEqual(len(self.drive.tree[DEST]), 2)
        self.assertFalse(self.pack.deleted)

    async def test_failed_winner_promotes_best_remaining_not_first_seen(self):
        a, b, c = self.versions()
        original = self.org.plan

        async def reject(*args, **kwargs):
            if args[4].id == c.id:
                rows = self.pack.rows()
                self.assertEqual(rows[a.id]['depends_on_id'], rows[c.id]['id'])
                raise Review('166 无英文名')
            return await original(*args, **kwargs)

        self.org.plan = reject
        run = await self.pack.run()
        rows = self.pack.rows()
        self.assertEqual([rows[e.id]['state'] for e in (a, b, c)], ['retired', 'done', 'review'])
        self.assertEqual(self.drive.move_calls, [(b.path, DEST)])
        self.assertEqual(self.pack.deleted, [{a.id}])
        self.assertEqual(run.index_counts['local_replanned'], 2)

    async def test_stale_generation_releases_waiters_for_a_live_replan(self):
        a, b, c = self.versions()
        original = self.org.move_candidate

        async def invalidate(ctx, move, queue):
            batch = await original(ctx, move, queue)
            if move.entry == c:
                self.store.execute("UPDATE organizer_files SET plan_generation=9999 WHERE id=?", (move.record['id'],))
            return batch

        self.org.move_candidate = invalidate
        run = await self.pack.run()
        self.assertGreaterEqual(run.index_counts['local_replanned'], 2)
        self.assertNotIn('local_winner', json.loads(self.pack.rows()[b.id]['plan']))
        self.assertFalse(self.store.rows("SELECT 1 FROM organizer_files WHERE depends_on_id IS NOT NULL"))
        self.assertIn(c.id, {e.id for e in self.drive.tree[DEST]})

    async def test_dispatch_holds_waiters_if_generation_changes_while_winner_is_moving(self):
        a, b, c = self.versions()

        async def in_flight(ctx, move, queue):
            self.assertEqual(move.entry, c)
            self.org.update(move.record['id'], state='moving', plan_generation=None)

        self.org.move_candidate = in_flight
        run = await self.pack.run()
        rows = self.pack.rows()
        self.assertEqual(run.index_counts['local_held'], 2)
        self.assertEqual([rows[e.id]['depends_on_id'] for e in (a, b)], [rows[c.id]['id']] * 2)

    async def test_broken_winner_cannot_authorize_wash_or_abort_scan(self):
        a, b, c = self.versions()
        original = self.org.move_candidate

        async def corrupt(ctx, move, queue):
            result = await original(ctx, move, queue)
            if move.entry == c:
                self.org.update(move.record['id'], plan='{')
            return result

        self.org.move_candidate = corrupt
        await self.pack.run()
        rows = self.pack.rows()
        for raw in ('{', '{}', '{"incoming":null}', '{"incoming":{}}'):
            self.assertIsNone(proof(dict(rows[c.id], plan=raw)))
        self.assertFalse(self.pack.deleted)
        self.assertEqual([rows[e.id]['state'] for e in (a, b)], ['review', 'review'])

    async def test_legacy_dependency_never_bypasses_check_in_mp_wash(self):
        self.org.save({'mode': 'mp_wash'})
        scope = organizer_scope(self.org.config(), await self.drive.stat(SOURCE), 1)
        movie = self.drive.add(1, 720)
        row = self.org.discover(scope, movie)
        self.org.update(row['id'], depends_on_id=99, plan_generation=7)
        run = await self.pack.run()
        self.assertEqual(run.index_counts['local_held'], 1)
        self.assertEqual(self.pack.rows()[movie.id]['state'], 'waiting')
        self.assertFalse(self.drive.move_calls)
        self.assertFalse(self.pack.deleted)

    async def test_ineligible_occupant_blocks_virtual_election_at_same_target(self):
        a, b, c = self.versions()
        identify = self.org.identify_candidate

        async def colliding(*args, **kwargs):
            candidate = await identify(*args, **kwargs)
            if args[3].id == b.id:
                candidate = replace(candidate, clues=replace(candidate.clues, episodes=(1, 2)))
            return replace(candidate, final_name='Same.mkv')

        self.org.identify_candidate = colliding
        run = await self.pack.run()
        self.assertEqual(run.index_counts['local_name_conflicts'], 1)
        self.assertEqual(run.index_counts['local_deferred'], 0)

    async def test_dependency_guards_source_and_archive_after_native_lookup(self):
        a, b, c = self.versions()

        async def mutate(url, payload):
            rows = await self.pack.listing(url, payload)
            self.drive.change_hash(DEST, c.id)
            return rows

        self.pack.cloud.pages.side_effect = mutate
        await self.pack.run()
        self.assertFalse(self.pack.deleted)
        self.assertEqual({e.id for e in self.drive.tree[SHOW]}, {a.id, b.id})

    async def test_wash_disabled_does_not_collapse_versions(self):
        self.org.save({'wash': False})
        a, b, c = self.versions()
        await self.pack.run()
        self.assertEqual([self.pack.rows()[e.id]['state'] for e in (a, b, c)], ['done', 'review', 'review'])
        self.assertFalse(self.pack.deleted)

    async def test_preserve_separate_quality_slots(self):
        self.store.set('organizer_remote_rules', {'texts': [RULES.replace(
            '    scoring:', '    version: {enabled: true, dimensions: [resolution]}\n    scoring:')], 'at': 1})
        self.versions()
        await self.pack.run()
        self.assertFalse(self.pack.deleted)
        self.assertEqual(len(self.drive.tree[DEST]), 3)

    async def test_no_preselection_if_a_fingerprint_is_missing(self):
        a, b, c = self.versions()
        self.drive.tree[SHOW][1] = replace(b, optical_hash=None)
        run = await self.pack.run()
        self.assertEqual(run.index_counts['local_deferred'], 0)
        self.assertEqual([src for src, _ in self.drive.move_calls], [a.path, b.path, c.path])

    async def test_source_hash_changes_before_batch_verification(self):
        a, b, c = self.versions()
        original = self.org.move_candidate

        async def mutate(ctx, move, queue):
            result = await original(ctx, move, queue)
            if move.entry == c:
                self.drive.change_hash(SHOW, a.id)
            return result

        self.org.move_candidate = mutate
        await self.pack.run()
        self.assertEqual(self.pack.rows()[a.id]['state'], 'review')
        self.assertIn(a.id, {e.id for e in self.drive.tree[SHOW]})
        self.assertEqual(self.pack.deleted, [{b.id}])

    async def test_native_paging_changes_a_later_member_before_recycling(self):
        a, b, c = self.versions()

        async def changed(url, payload):
            listing = await self.pack.listing(url, payload)
            self.drive.change_hash(SHOW, b.id)
            return listing

        self.pack.cloud.pages.side_effect = changed
        await self.pack.run()
        self.assertEqual(self.pack.deleted, [{a.id}])
        self.assertEqual([e.id for e in self.drive.tree[SHOW]], [b.id])
        self.assertEqual([e.id for e in self.drive.tree[DEST]], [c.id])
        self.assertEqual(self.pack.rows()[b.id]['state'], 'review')

    async def test_new_archive_hash_changes_during_native_listing_preserves_old_copy(self):
        old = self.drive.add(1, 1080)
        self.drive.tree[SHOW].clear()
        self.drive.tree[DEST].append(replace(old, path=DEST + '/SampleShow - S01E01.1080p.mkv'))
        new = self.drive.add(1, 2160)

        async def changed(url, payload):
            listing = await self.pack.listing(url, payload)
            self.drive.change_hash(DEST, new.id)
            return listing

        self.pack.cloud.pages.side_effect = changed
        await self.pack.run()
        self.pack.cloud.pages.assert_awaited()
        self.pack.cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertEqual({e.id for e in self.drive.tree[DEST]}, {old.id, new.id})

    async def test_stale_generation_at_submission_blocks_delete(self):
        a, b, c = self.versions()

        async def invalidate(url, payload):
            self.store.execute("UPDATE organizer_files SET plan_generation=NULL WHERE file_id=?", (c.id,))
            return await self.pack.listing(url, payload)

        self.pack.cloud.pages.side_effect = invalidate
        await self.pack.run()
        self.assertFalse(self.pack.deleted)
        self.assertEqual({e.id for e in self.drive.tree[SHOW]}, {a.id, b.id})

    async def test_same_folder_stale_sibling_leaves_verified_prefix_recyclable(self):
        first = self.drive.add(1, 720)
        self.drive.add(1, 2160)
        second = self.drive.add(2, 720)
        winner = self.drive.add(2, 2160)
        verify = self.org.verify_wash_batch

        async def invalidate_second(batch, *args):
            await verify(batch, *args)
            self.assertEqual([m.entry.id for m, _ in batch.members], [first.id, second.id])
            self.store.execute('UPDATE organizer_files SET plan_generation=NULL WHERE file_id=?', (winner.id,))

        self.org.verify_wash_batch = invalidate_second
        await self.pack.run()
        self.assertEqual(self.pack.deleted, [{first.id}])
        self.assertEqual(self.pack.rows()[first.id]['state'], 'retired')
        self.assertEqual(self.pack.rows()[second.id]['state'], 'review')
        self.assertEqual(self.drive.tree[SHOW], [second])

    async def test_non_native_rejection_rechecks_source_hash_on_resume(self):
        mount = SOURCE.rsplit('/', 1)[0]
        self.org.save({'retired': mount + '/retired'})
        low, high = self.drive.add(1, 720), self.drive.add(1, 2160)
        await self.pack.run()
        row = self.pack.rows()[low.id]
        plan = json.loads(row['plan'])
        self.assertEqual(plan['local_winner']['file_id'], high.id)
        self.drive.tree[SHOW] = [low]
        self.drive.change_hash(SHOW, low.id)
        self.drive.tree[mount] = []
        await self.drive.mkdir(mount, 'retired')
        step = plan['steps'][0]
        plan['destination'] = mount + '/retired/' + low.name
        step.update(mode='move', destination=plan['destination'])
        self.org.update(row['id'], state='planned', plan=json.dumps(plan), cursor=0, destination=plan['destination'])
        with patch.object(self.org, 'native_recycle', return_value=False):
            await self.org.apply(self.drive, self.pack.rows()[low.id], self.org.config())
        self.assertEqual(self.drive.move_calls, [(high.path, DEST)])
        self.assertEqual(self.pack.rows()[low.id]['state'], 'review')
        self.assertIn('预选', self.pack.rows()[low.id]['message'])

    async def _terminal_winner(self, terminal):
        a, b, c = self.versions()
        original = self.org.move_candidate

        async def terminal_first(ctx, move, queue):
            if move.entry == c:
                self.org.update(move.record['id'], state=terminal)
                return None
            return await original(ctx, move, queue)

        self.org.move_candidate = terminal_first
        await self.pack.run()
        self.assertEqual(self.drive.move_calls, [(b.path, DEST)])
        self.assertEqual(self.pack.deleted, [{a.id}])
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_files WHERE depends_on_id IS NOT NULL'))

    async def test_skipped_winner_releases_both_waiters(self):
        await self._terminal_winner('skipped')

    async def test_retired_winner_releases_both_waiters(self):
        await self._terminal_winner('retired')

    async def test_unknown_winner_holds_until_terminal_then_replans_on_resume(self):
        a, b, c = self.versions()
        original = self.org.move_candidate

        async def uncertain(ctx, move, queue):
            self.org.update(move.record['id'], state='uncertain', plan='{"receipt_hold":true}')

        self.org.move_candidate = uncertain
        run = await self.pack.run()
        self.assertEqual(run.index_counts['local_held'], 2)
        rows = self.pack.rows()
        self.assertEqual([rows[e.id]['depends_on_id'] for e in (a, b)], [rows[c.id]['id']] * 2)
        self.org.move_candidate = original
        await self.pack.run()
        self.assertFalse(self.drive.move_calls)
        self.assertFalse(self.pack.deleted)
        self.org.update(rows[c.id]['id'], state='review', message='人工核验')
        await self.pack.run()
        self.assertEqual(self.drive.move_calls, [(b.path, DEST)])
        self.assertEqual(self.pack.deleted, [{a.id}])

    async def test_stop_while_waiting_for_winner_keeps_checkpoint(self):
        a, b, c = self.versions()
        original = self.org.move_candidate
        run = ScanRun(0, 1)

        async def pause(ctx, move, queue):
            ctx.state.stop.set()
            raise ScanStopped()

        self.org.move_candidate = pause
        with self.assertRaises(ScanStopped):
            await self.org.scan(run=run)
        self.assertEqual(set(run.pending_entries), {a.path, b.path, c.path})
        self.assertFalse(self.pack.deleted)
        resumed = ScanRun(0, 1)
        resumed.restore(run.checkpoint())
        self.org.move_candidate = original
        await self.org.scan(run=resumed)
        self.assertEqual(self.drive.move_calls, [(c.path, DEST)])
        self.assertEqual(self.pack.deleted, [{a.id, b.id}])

    async def test_separated_releases_grouped_across_queue_boundary(self):
        for res in (720, 1080, 2160):
            for episode in range(1, 45):
                self.drive.add(episode, res)
        run = await self.pack.run()
        self.assertEqual(len(self.drive.move_calls), 44)
        self.assertTrue(all('2160p' in src for src, _ in self.drive.move_calls))
        self.assertEqual(run.index_counts['local_deferred'], 88)
        self.assertTrue(all(len(batch) <= 32 for batch in self.pack.deleted))

    async def test_later_hdr_does_not_change_inflight_or_recycle_the_unconfirmed_archive(self):
        first = self.drive.add(1, 1080)
        scope = organizer_scope(self.org.config(), await self.drive.stat(SOURCE), 1)
        row = self.org.discover(scope, first)
        self.drive.tree[SHOW].remove(first)
        landed = replace(first, path=DEST + '/' + first.name)
        self.drive.tree[DEST].append(landed)
        self.org.update(row['id'], state='uncertain', destination=landed.path, cursor=1,
                        plan='{"receipt_hold":true}', plan_generation=32)
        before = self.pack.rows()[first.id]
        higher = self.drive.add(1, 2160, '.HDR')
        await self.pack.run()
        self.assertEqual(self.pack.rows()[first.id], before)
        self.assertEqual(self.pack.rows()[higher.id]['state'], 'review')
        self.assertFalse(self.pack.deleted)
        self.assertFalse(self.drive.move_calls)
        self.assertEqual(self.drive.tree[DEST], [landed])
