"""End-to-end regression for the bounded local writer, including lost receipts."""
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path

from app.cd2 import DriveError
from app.organizer import ScanRun, ScanStopped
from app.organizer_moves import recovery_prefix
from tests.local_pack import Pack, SHOW, DEST


class LocalWritebackTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        root = tempfile.TemporaryDirectory()
        self.addCleanup(root.cleanup)
        self.pack = Pack(Path(root.name))
        self.addAsyncCleanup(self.pack.close)
        self.drive = self.pack.drive

    def populate(self, n):
        return [self.drive.add(i + 1, 2160) for i in range(n)]

    async def test_mixed_seasons_move_in_four_groups(self):
        expected = self.drive.interleave(12)
        await self.pack.run()
        self.assertEqual([len(b) for b in self.drive.batches], [3] * 4)
        for fid, (folder, code) in expected.items():
            files = [e for e in self.drive.tree[folder] if e.id == fid]
            self.assertEqual(len(files), 1)
            self.assertIn(code, files[0].name)

    async def test_complete_pack_uses_bounded_batch_and_reports_real_capacity(self):
        self.populate(35)
        original = self.drive.rename

        async def observe(source, name, *, before_send):
            if len(self.drive.rename_calls) == 4:
                self.assertEqual(sum(r['state'] == 'done' for r in self.pack.rows().values()), 4)
            return await original(source, name, before_send=before_send)

        self.drive.rename = observe
        run = await self.pack.run()
        self.assertEqual(run.index_counts['local_first_receipt'], 1)
        self.assertEqual([len(b) for b in self.drive.batches], [32, 3])
        self.assertEqual(run.progress.throughput()['move_fill'], 54.7)
        self.assertEqual(len(self.drive.rename_calls), 35)
        self.assertEqual(len(self.drive.tree[DEST]), 35)

    async def test_lost_early_confirmation_isolated_from_later_slices(self):
        self.populate(20)
        original = self.drive.children
        failed = False

        async def lose_first(path, refresh=False):
            nonlocal failed
            if not failed and len(self.drive.rename_calls) == 4 and path == DEST and refresh:
                failed = True
                raise DriveError('first slice confirmation lost')
            return await original(path, refresh)

        self.drive.children = lose_first
        await self.pack.run()
        self.drive.children = original
        states = [row['state'] for row in self.pack.rows().values()]
        self.assertTrue(failed)
        self.assertEqual(states.count('uncertain'), 4)
        self.assertEqual(states.count('done'), 16)
        await self.pack.run()
        self.assertEqual({r['state'] for r in self.pack.rows().values()}, {'done'})
        self.assertEqual(len(self.drive.rename_calls), 20)
        self.assertEqual(len(self.drive.batches), 1)

    async def test_non_indexed_episodes_never_expand_batch_limit(self):
        self.drive.tree[SHOW] = [replace(e, optical_hash=None) for e in self.populate(18)]
        run = await self.pack.run()
        self.assertEqual([len(b) for b in self.drive.batches], [16, 2])
        self.assertEqual(run.progress.throughput()['move_fill'], 56.2)
        self.assertTrue(all('indexed_move' not in json.loads(r['plan']) for r in self.pack.rows().values()))

    async def test_interleaved_without_wash_keeps_all_seasons(self):
        self.pack.org.save({'wash': False})
        self.drive.interleave(8)
        await self.pack.run()
        self.assertEqual([len(b) for b in self.drive.batches], [2] * 4)
        self.assertEqual(len(self.drive.move_calls), 8)
        self.assertFalse(self.pack.deleted)

    async def lose_moves(self, n=6):
        original = self.drive.children
        winners = self.populate(n)

        async def lose(path, refresh=False):
            if self.drive.batches and path == DEST and refresh:
                raise DriveError('CD2 move receipt lost')
            return await original(path, refresh)

        self.drive.children = lose
        await self.pack.run()
        self.drive.children = original
        rows = self.pack.rows()
        self.assertEqual({rows[e.id]['state'] for e in winners}, {'uncertain'})
        self.drive.children_calls.clear()

    async def test_recovery_groups_move_confirmation_and_rename_receipt(self):
        await self.lose_moves()
        run = ScanRun(self.pack.org.start(1), 1)
        await self.pack.org.scan(run=run)
        self.assertEqual(len(self.drive.batches), 1)
        self.assertEqual(len(self.drive.rename_calls), 6)
        self.assertEqual(self.drive.children_calls.count((DEST, True)), 1 + 6 + 1)
        self.assertEqual({r['state'] for r in self.pack.rows().values()}, {'done'})
        self.assertEqual(run.progress.metrics['archived'], 6)
        self.assertEqual(run.index_counts['local_receipt_files'], 6)
        self.assertEqual((run.scanned, run.processed), (0, 0))

    async def test_missing_source_snapshot_refreshes_before_subtitle_handoff(self):
        first, _ = self.populate(2)
        subtitle = replace(first, id='sub', path=first.path[:-4] + '.srt')
        self.drive.tree[SHOW].append(subtitle)
        confirm = self.pack.org.confirm_archive_steps

        async def missing(ctx, group, payloads, *, cursor, **kwargs):
            recorded, snapshots = await confirm(ctx, group, payloads, cursor=cursor, **kwargs)
            if not cursor:
                snapshots.pop(SHOW)
            return recorded, snapshots

        self.pack.org.confirm_archive_steps = missing
        await self.pack.run()
        self.assertTrue(any(e.id == 'sub' and e.path.endswith('.srt') for e in self.drive.tree[DEST]))

    async def test_new_listing_cannot_release_waiters_during_receipt_backoff(self):
        waiters = [self.drive.add(ep, 720) for ep in range(1, 4)]
        await self.lose_moves(3)
        before = self.pack.rows()
        self.pack.store.execute("UPDATE organizer_files SET retry_at=4102444800 WHERE state='uncertain'")
        run = await self.pack.run()  # Moved winners are absent from the new source listing.
        after = self.pack.rows()
        self.assertEqual(run.index_counts['local_held'], 3)
        for entry in waiters:
            row = after[entry.id]
            self.assertEqual((row['state'], row['depends_on_id']), ('waiting', before[entry.id]['depends_on_id']))
            self.assertIsNotNone(row['depends_on_id'])
        self.assertEqual(len(self.drive.move_calls), 3)
        self.assertFalse(self.pack.deleted)

    async def test_recovery_stale_hash_defers_only_one_member(self):
        await self.lose_moves()
        bad = self.drive.tree[DEST][2]
        self.drive.change_hash(DEST, bad.id)
        await self.pack.run()
        rows = self.pack.rows()
        self.assertEqual(rows[bad.id]['state'], 'uncertain')
        self.assertEqual(rows[bad.id]['retry_count'], 1)
        self.assertGreater(rows[bad.id]['retry_at'], 0)
        self.assertEqual(sum(r['state'] == 'done' for r in rows.values()), 5)
        self.assertEqual(len(self.drive.rename_calls), 5)
        self.assertEqual(len(self.drive.batches), 1)
        self.assertFalse(self.pack.deleted)

    async def test_lost_winner_receipts_do_not_authorize_early_recycling(self):
        others = {self.drive.add(ep, res).id for ep in range(1, 4) for res in (720, 1080)}
        await self.lose_moves(3)
        self.assertFalse(self.pack.deleted)
        self.assertTrue(all(self.pack.rows()[fid]['state'] == 'waiting' for fid in others))
        await self.pack.run()
        self.assertEqual(len(self.drive.move_calls), 3)
        self.assertEqual(len(self.drive.rename_calls), 3)
        self.assertEqual(set().union(*self.pack.deleted), others)
        self.assertEqual(sum(map(len, self.pack.deleted)), len(others))

    async def test_repeated_group_recovery_preserves_each_members_backoff(self):
        await self.lose_moves(3)
        first, second, last = self.drive.tree[DEST]
        self.drive.change_hash(DEST, first.id)
        self.drive.change_hash(DEST, second.id)
        self.pack.org.update(self.pack.rows()[first.id]['id'], retry_count=3)
        await self.pack.run()
        rows = self.pack.rows()
        self.assertEqual(rows[first.id]['retry_count'], 4)
        self.assertEqual(rows[second.id]['retry_count'], 1)
        self.assertEqual(rows[first.id]['retry_at'] - rows[second.id]['retry_at'], 7200 - 900)
        self.assertEqual(rows[last.id]['state'], 'done')
        self.assertEqual(len(self.drive.batches), 1)

    async def test_old_receipt_does_not_override_newer_plan_or_retry(self):
        await self.lose_moves()
        one, two, *_ = self.pack.rows().values()
        changed = json.loads(one['plan'])
        changed['receipt_hold'] = True
        original = self.drive.children

        async def drift(path, refresh=False):
            if path == DEST and refresh and not self.drive.rename_calls:
                self.pack.org.update(one['id'], plan=json.dumps(changed))
                self.pack.org.update(two['id'], retry_count=4, retry_at=4102444800)
            return await original(path, refresh)

        self.drive.children = drift
        await self.pack.run()
        rows = self.pack.rows()
        self.assertEqual(rows[one['file_id']]['plan'], json.dumps(changed))
        self.assertEqual(rows[two['file_id']]['retry_count'], 4)
        self.assertEqual(rows[two['file_id']]['retry_at'], 4102444800)
        self.assertEqual(len(self.drive.rename_calls), 4)
        self.assertEqual(sum(r['state'] == 'uncertain' for r in rows.values()), 2)

    async def test_recovery_barriers_keep_neighbouring_rows_out_of_batch(self):
        await self.lose_moves(3)
        first, second, third = self.pack.rows().values()
        plan = json.loads(second['plan'])
        settings = plan['settings']
        for changes in (dict(cursor=1), dict(review_action='remove'), dict(file_id=first['file_id']),
                        dict(plan=json.dumps(dict(plan, receipt_hold=True))),
                        dict(plan=json.dumps(dict(plan, fallback_name_tried=True))),
                        dict(plan=json.dumps(dict(plan, batch_move=False))),
                        dict(plan=json.dumps(dict(plan, settings={})))):
            with self.subTest(change=next(iter(changes))):
                other = {**second, **changes}
                self.assertEqual(recovery_prefix(first, [other, third], settings), [])

    async def test_lost_hash_on_restart_cannot_finalize_indexed_move(self):
        await self.lose_moves(3)
        old = self.drive.tree[DEST][0]
        self.drive.tree[DEST][0] = replace(old, optical_hash=None)
        await self.pack.run()
        self.assertEqual(self.pack.rows()[old.id]['state'], 'uncertain')
        self.pack.org.update(self.pack.rows()[old.id]['id'], retry_at=0)
        await self.pack.run()  # Last remaining member uses ordinary single-step recovery.
        self.assertEqual(self.pack.rows()[old.id]['state'], 'uncertain')
        self.assertEqual(len(self.drive.rename_calls), 2)
        self.assertEqual(len(self.drive.batches), 1)
        self.assertFalse(self.pack.deleted)

    async def test_rename_partial_timeout_is_never_reissued_on_group_restart(self):
        self.populate(4)
        original = self.drive.rename

        async def timeout(source, name, *, before_send):
            if 'E02.' in source or 'E03.' in source:
                before_send()
                raise DriveError('CD2 rename timed out')
            return await original(source, name, before_send=before_send)

        self.drive.rename = timeout
        await self.pack.run()
        self.drive.rename = original
        await self.pack.run()
        self.assertEqual(len(self.drive.rename_calls), 2)
        self.assertEqual(len(self.drive.batches), 1)
        self.assertEqual(sum(r['state'] == 'uncertain' for r in self.pack.rows().values()), 2)
        self.assertEqual(sum(r['state'] == 'done' for r in self.pack.rows().values()), 2)

    async def test_rename_receipts_are_shared_without_any_repeat_writes(self):
        self.populate(6)
        original = self.drive.children

        async def lose(path, refresh=False):
            if len(self.drive.rename_calls) == 6 and path == DEST and refresh:
                raise DriveError('CD2 rename receipt lost')
            return await original(path, refresh)

        self.drive.children = lose
        await self.pack.run()
        self.drive.children = original
        self.assertEqual({(r['state'], r['cursor']) for r in self.pack.rows().values()}, {('uncertain', 1)})
        self.drive.children_calls.clear()
        await self.pack.run()
        self.assertEqual(self.drive.children_calls.count((DEST, True)), 1)
        self.assertEqual({r['state'] for r in self.pack.rows().values()}, {'done'})
        self.assertEqual(len(self.drive.rename_calls), 6)
        self.assertEqual(len(self.drive.batches), 1)

    async def test_pause_after_move_resumes_per_file_rename_guards(self):
        self.populate(5)
        run = ScanRun(0, 1)
        self.drive.after = run.stop.set
        with self.assertRaises(ScanStopped):
            await self.pack.org.scan(run=run)
        self.assertEqual({(r['state'], r['cursor']) for r in self.pack.rows().values()}, {('planned', 1)})
        self.drive.after = None
        bad = self.drive.tree[DEST][1]
        self.drive.change_hash(DEST, bad.id)
        resume = ScanRun(0, 1)
        resume.restore(run.checkpoint())
        await self.pack.org.scan(run=resume)
        self.assertEqual(len(self.drive.batches), 1)
        self.assertEqual(len(self.drive.rename_calls), 4)
        self.assertEqual(self.pack.rows()[bad.id]['state'], 'review')
        self.assertFalse(self.pack.deleted)
