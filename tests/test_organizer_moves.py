import asyncio
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from app.cd2 import DriveError, Entry
from app.organizer import Organizer, ScanRun, ScanStopped
from app.organizer_lookup import TMDBUnavailable
from app.organizer_schedule import WriteGate
from app.store import Store
from tests.organizer_fixtures import EpisodeDrive, configure, SOURCE, TARGET


class EpisodeMoveTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = Store(Path(tmp.name))
        self.addCleanup(self.store.db.close)
        self.org = Organizer(self.store, asyncio.Lock())
        self.addAsyncCleanup(self.org.close)
        self.drive = EpisodeDrive(4)
        configure(self.org, self.drive)

    def states(self):
        return [r['state'] for r in self.store.rows('SELECT state FROM organizer_files ORDER BY id')]

    async def test_shared_receipts_and_individual_handoffs(self):
        with patch('app.organizer.strm_queue.handoff') as handoff:
            await self.org.scan()
        self.assertEqual([len(b) for b in self.drive.batches], [4])
        self.assertEqual(self.states(), ['done'] * 4)
        self.assertEqual(handoff.call_count, 4)
        self.assertEqual(self.drive.children_calls.count((TARGET, True)), 2)

    async def test_evidence_logged_once_for_every_reserved_member(self):
        identify = self.org.identify_candidate
        memory = self.store.save_name_memory('show', 'Show', dict(
            media_type='tv', tmdb_id=1, title='Show', original_title='Show', year=2020))

        async def evidence(*args, **kwargs):
            candidate = await identify(*args, **kwargs)
            candidate.media['reused_evidence'] = dict(records=[10], episodes=candidate.clues.episodes,
                                                       season=1, tmdb=1)
            candidate.media['memory_hit'] = dict(mode='exact', id=memory['id'], version=memory['version'],
                                                 raw_alias='Show', title='Show', tmdb=1)
            return candidate

        self.org.identify_candidate = evidence
        await self.org.scan(run=ScanRun(1, 1))
        for prefix in ('复用同批%', '命中识别记忆库%'):
            rows = self.store.rows('SELECT message FROM organizer_events WHERE message LIKE ?', (prefix,))
            self.assertEqual(len({row['message'] for row in rows}), 4)
            self.assertEqual(len(rows), 4)
        self.assertEqual(len(self.drive.batches), 1)

    async def test_archive_lookahead_tmdb_failure_pauses_before_move(self):
        original = self.org.plan
        attempts = []

        async def plan(*args, **kwargs):
            if args[4].id == '2':
                attempts.append(args[4].id)
                raise TMDBUnavailable('TMDB 请求超时')
            return await original(*args, **kwargs)

        run_id = self.org.start(1)
        with patch.object(self.org, 'plan', plan):
            await self.org.execute_run(self.org.ready_run())
        self.assertEqual(attempts, ['2'])
        self.assertFalse(self.drive.batches)
        self.assertNotIn('done', self.states())
        self.assertEqual(self.org.start(1), run_id)
        await self.org.execute_run(self.org.ready_run())
        self.assertEqual(self.states(), ['done'] * 4)


    async def test_batch_holds_turn_until_reservation_succeeds(self):
        from app.organizer_schedule import WriteTicket
        released = []
        original = WriteTicket.start_landing

        def observe(ticket, *args):
            released.append(self.states())
            return original(ticket, *args)

        with patch.object(WriteTicket, 'start_landing', observe):
            await self.org.scan()
        self.assertEqual(released, [['moving'] * 4])

    async def test_single_holds_turn_until_moving_is_durable(self):
        from app.organizer_schedule import WriteTicket
        drive = EpisodeDrive(1)
        configure(self.org, drive)
        released = []
        original = WriteTicket.start_landing

        def observe(ticket, *args):
            released.append((self.states(), self.store.db.in_transaction))
            return original(ticket, *args)

        with patch.object(WriteTicket, 'start_landing', observe):
            await self.org.scan()
        self.assertEqual(released, [(['moving'], False)])

    async def test_batch_subtitles_without_video_renames_share_target_receipt(self):
        for n in range(1, 5):
            self.drive.tree[SOURCE].append(Entry(f'{SOURCE}/Show.S01E{n:02}.srt', f'sub{n}', size=12))
        await self.org.scan()
        self.assertEqual(self.drive.children_calls.count((TARGET, True)), 2)
        self.assertEqual(len(self.drive.tree[TARGET]), 8)
        self.assertFalse(self.drive.tree[SOURCE])

    async def test_batch_subtitle_receipt_skips_existing_name(self):
        configure(self.org, self.drive, rename=True)
        self.drive.tree[TARGET].append(Entry(TARGET + '/Final.Show.S01E02.srt', 'existing', size=2))
        for n in range(1, 5):
            self.drive.tree[SOURCE].append(Entry(f'{SOURCE}/Show.S01E{n:02}.srt', f'sub{n}', size=12))
        await self.org.scan()
        self.assertEqual(self.drive.children_calls.count((TARGET, True)), 7)
        self.assertEqual([e.id for e in self.drive.tree[SOURCE]], ['sub2'])
        self.assertEqual({e.id for e in self.drive.tree[TARGET] if e.name.endswith('.srt')},
                         {'sub1', 'existing', 'sub3', 'sub4'})

    async def test_batch_subtitles_reuse_receipts_and_refresh_on_failure(self):
        configure(self.org, self.drive, rename=True)
        for n in range(1, 5):
            self.drive.tree[SOURCE].append(Entry(f'{SOURCE}/Show.S01E{n:02}.srt', f'sub{n}', size=12))
        move = self.drive.move
        calls = []

        async def subtitle(path, dest, **kwargs):
            if path.endswith('.srt'):
                calls.append(len(self.drive.children_calls))
                if path.endswith('E02.srt'):
                    raise DriveError('timeout')
            return await move(path, dest, **kwargs)

        self.drive.move = subtitle
        await self.org.scan()
        self.assertEqual(self.states(), ['done'] * 4)
        self.assertEqual(len(calls), 4)
        self.assertEqual(calls[0], calls[1])
        self.assertGreater(calls[2], calls[1])
        self.assertEqual(calls[2], calls[3])
        self.assertEqual({e.id for e in self.drive.tree[TARGET] if e.name.endswith('.srt')},
                         {'sub1', 'sub3', 'sub4'})

    async def test_nested_subtitle_inventory_shared_until_failure(self):
        configure(self.org, self.drive, rename=True)
        folder = SOURCE + '/Subs'
        self.drive.tree[SOURCE].append(Entry(folder, 'subs', directory=True))
        self.drive.tree[folder] = [Entry(f'{folder}/Show.S01E{n:02}.srt', f'sub{n}', size=12)
                                   for n in range(1, 5)]
        move = self.drive.move

        async def fail_second(source, *args, **kwargs):
            if source.endswith('E02.srt'):
                raise DriveError('unavailable')
            return await move(source, *args, **kwargs)

        self.drive.move = fail_second
        await self.org.scan()
        self.assertEqual(self.states(), ['done'] * 4)
        self.assertEqual([e.id for e in self.drive.tree[folder]], ['sub2'])
        self.assertEqual({e.id for e in self.drive.tree[TARGET] if e.name.endswith('.srt')},
                         {'sub1', 'sub3', 'sub4'})
        self.assertEqual(self.drive.children_calls.count((folder, True)), 1)

    async def test_changed_batch_plan_stops_before_renaming_another_member(self):
        configure(self.org, self.drive, rename=True)
        rename = self.drive.rename

        async def change(*args, **kwargs):
            accepted = await rename(*args, **kwargs)
            self.store.execute("UPDATE organizer_files SET destination='/other' WHERE file_id='2'")
            return accepted

        self.drive.rename = change
        with self.assertRaises(ScanStopped):
            await self.org.scan(run=ScanRun(0, 1))
        self.assertEqual(len(self.drive.rename_calls), 1)
        self.assertNotIn('done', self.states())

    async def test_batch_move_then_individual_rename(self):
        configure(self.org, self.drive, rename=True)
        await self.org.scan()
        self.assertEqual([len(b) for b in self.drive.batches], [4])
        self.assertEqual(len(self.drive.rename_calls), 4)
        self.assertEqual(self.states(), ['done'] * 4)

    async def test_rename_batch_keeps_individual_preflight_and_one_final_listing(self):
        configure(self.org, self.drive, rename=True)
        await self.org.scan()
        # Initial archive and landing, four rename preflights, one receipt.
        self.assertEqual(self.drive.children_calls.count((TARGET, True)), 7)
        self.assertEqual(self.states(), ['done'] * 4)

    async def test_lost_rename_receipt_skips_all_finish_slices(self):
        drive = EpisodeDrive(9)
        configure(self.org, drive, rename=True)
        listing = drive.children

        async def lost_receipt(path, refresh=False):
            if path == TARGET and len(drive.rename_calls) == 9:
                raise DriveError('timeout')
            return await listing(path, refresh=refresh)

        drive.children = lost_receipt
        with patch.object(WriteGate, 'resume', autospec=True, side_effect=WriteGate.resume) as resume:
            await self.org.scan()
        self.assertEqual(self.states(), ['uncertain'] * 9)
        self.assertEqual(resume.call_count, 4)  # Three rename slices and one receipt.
        drive.children = listing
        await self.org.scan()
        self.assertEqual(self.states(), ['done'] * 9)
        self.assertEqual(len(drive.rename_calls), 9)

    async def test_partial_rename_receipt_uses_first_confirmed_member_and_live_progress(self):
        drive = EpisodeDrive(9)
        configure(self.org, drive, rename=True)
        run = ScanRun(0, 1)
        rename = drive.rename
        progress = []

        async def replace_first_five(*args, **kwargs):
            ok = await rename(*args, **kwargs)
            if len(drive.rename_calls) == 9:
                drive.tree[TARGET] = [replace(e, id='other-' + e.id) if int(e.id) <= 5 else e
                                      for e in drive.tree[TARGET]]
            return ok

        async def observe(drive, source, *args, **kwargs):
            progress.append((Path(source).name, run.progress.moving_file))

        drive.rename = replace_first_five
        with patch.object(WriteGate, 'resume', autospec=True, side_effect=WriteGate.resume) as resume, \
                patch.object(self.org, 'archive_companion_subtitles', observe):
            await self.org.scan(run=run)
        self.assertEqual(self.states(), ['uncertain'] * 5 + ['done'] * 4)
        self.assertEqual([Path(c.args[1]).name for c in resume.call_args_list[4:]],
                         ['Show.S01E06.mkv', 'Show.S01E09.mkv'])
        self.assertEqual(progress, [(name, name) for name in (f'Show.S01E{i:02}.mkv' for i in range(6, 10))])

    async def test_rename_batch_replaced_target_is_uncertain(self):
        configure(self.org, self.drive, rename=True)
        rename = self.drive.rename
        async def change(*args, **kwargs):
            ok = await rename(*args, **kwargs)
            if len(self.drive.rename_calls) == 4:
                files = self.drive.tree[TARGET]
                files[0] = replace(files[0], id='changed')
            return ok
        self.drive.rename = change
        await self.org.scan()
        self.assertEqual(self.states(), ['uncertain', 'done', 'done', 'done'])
        await self.org.scan()
        self.assertEqual(len(self.drive.rename_calls), 4)

    async def test_pause_during_rename_batch_never_resends_accepted_rename(self):
        configure(self.org, self.drive, rename=True)
        run = ScanRun(0, 1)
        rename = self.drive.rename
        async def pause(*args, **kwargs):
            ok = await rename(*args, **kwargs)
            run.stop.set()
            return ok
        self.drive.rename = pause
        with self.assertRaises(ScanStopped):
            await self.org.scan(run=run)
        self.assertEqual(self.states(), ['moving', 'planned', 'planned', 'planned'])
        self.drive.rename = rename
        resumed = ScanRun(0, 1)
        resumed.restore(run.checkpoint())
        await self.org.scan(run=resumed)
        self.assertEqual(self.states(), ['done'] * 4)
        self.assertEqual(len(self.drive.rename_calls), 4)

    async def test_second_member_subtitle_follows_final_name(self):
        configure(self.org, self.drive, rename=True)
        self.drive.tree[SOURCE].append(Entry(SOURCE + '/Show.S01E02.srt', 'sub', size=60))
        await self.org.scan()
        self.assertEqual(len(self.drive.batches), 1)
        self.assertIn('Final.Show.S01E02.srt', [e.name for e in self.drive.tree[TARGET]])

    async def test_second_member_166_retries_only_its_rename(self):
        configure(self.org, self.drive, rename=True)
        rename = self.drive.rename

        async def rejected(source, name, *, before_send=None):
            if name == 'Final.Show.S01E02.mkv':
                before_send()
                raise DriveError('166', operation='RenameFile', upstream_code=166)
            return await rename(source, name, before_send=before_send)

        self.drive.rename = rejected
        with patch('app.organizer.TMDB.english_title', return_value='Alternate'):
            await self.org.scan()
        self.assertEqual(self.states(), ['done'] * 4)
        self.assertEqual(len(self.drive.batches), 1)
        self.assertEqual(len(self.drive.move_calls), 4)
        self.assertIn('Final.Alternate.S01E02.mkv', [e.name for e in self.drive.tree[TARGET]])

    async def test_rename_timeout_keeps_only_second_member_uncertain(self):
        configure(self.org, self.drive, rename=True)
        rename = self.drive.rename

        async def timeout(source, name, *, before_send=None):
            if name == 'Final.Show.S01E02.mkv':
                before_send()
                raise DriveError('deadline')
            return await rename(source, name, before_send=before_send)

        self.drive.rename = timeout
        await self.org.scan()
        self.assertEqual(self.states(), ['done', 'uncertain', 'done', 'done'])
        self.assertEqual(len(self.drive.batches), 1)

    async def test_case_only_and_cross_member_renames_stop_batch(self):
        configure(self.org, self.drive, rename=True)
        identify = self.org.identify_candidate

        async def conflicting(lookup, rules, config, entry):
            candidate = await identify(lookup, rules, config, entry)
            names = {'1': 'show.S01E01.mkv', '2': 'Show.S01E03.mkv'}
            return replace(candidate, final_name=names.get(entry.id, candidate.final_name))

        self.org.identify_candidate = conflicting
        await self.org.scan()
        for group in self.drive.batches:
            self.assertNotIn(SOURCE + '/Show.S01E01.mkv', group)
            self.assertNotIn(SOURCE + '/Show.S01E02.mkv', group)

    async def test_partial_timeout_never_replays_unknown_members(self):
        self.drive.limit = 2
        self.drive.timeout = True
        await self.org.scan()
        self.assertEqual(self.states(), ['done', 'done', 'uncertain', 'uncertain'])
        await self.org.scan()
        self.assertEqual(len(self.drive.batches), 1)
        self.assertEqual(len(self.drive.move_calls), 2)
        self.assertEqual(self.states(), ['done', 'done', 'uncertain', 'uncertain'])

    async def test_same_episode_not_grouped(self):
        configure(self.org, self.drive, overlap=True)
        await self.org.scan()
        self.assertFalse(self.drive.batches)

    async def test_stale_sibling_rolls_back_all_reservations(self):
        def change():
            self.store.execute("UPDATE organizer_files SET state='review' WHERE file_id='2'")
        self.drive.before = change
        await self.org.scan()
        self.assertEqual(self.states()[:2], ['planned', 'review'])
        self.assertNotIn(SOURCE + '/Show.S01E01.mkv', [p for p, _ in self.drive.move_calls])

    async def test_bad_target_identity_only_blocks_one_receipt(self):
        def replace_one():
            files = self.drive.tree[TARGET]
            files[1] = replace(files[1], id='different')
        self.drive.after = replace_one
        await self.org.scan()
        self.assertEqual(self.states(), ['done', 'uncertain', 'done', 'done'])

    async def test_bounded_fifo_prefix(self):
        drive = EpisodeDrive(20)
        configure(self.org, drive)
        await self.org.scan()
        self.assertEqual([len(b) for b in drive.batches], [16, 4])
        self.assertEqual(self.states(), ['done'] * 20)

    async def test_pause_after_submission_resumes_only_renames(self):
        configure(self.org, self.drive, rename=True)
        run = ScanRun(0, 1)
        self.drive.after = run.stop.set
        with self.assertRaises(ScanStopped):
            await self.org.scan(run=run)
        self.assertEqual(self.states(), ['planned'] * 4)
        self.assertEqual([row['cursor'] for row in self.store.rows('SELECT cursor FROM organizer_files')], [1] * 4)
        resumed = ScanRun(0, 1)
        resumed.restore(run.checkpoint())
        await self.org.scan(run=resumed)
        self.assertEqual(self.states(), ['done'] * 4)
        self.assertEqual(len(self.drive.batches), 1)
        self.assertEqual(len(self.drive.rename_calls), 4)

    async def test_receipt_failure_and_recovery_do_not_repeat_move(self):
        original = self.drive.children

        async def fail(path, refresh=False):
            if self.drive.batches and path == TARGET:
                raise DriveError('receipt unavailable')
            return await original(path, refresh=refresh)

        self.drive.children = fail
        await self.org.scan()
        self.assertEqual(self.states(), ['uncertain'] * 4)
        self.drive.children = original
        await self.org.scan()
        self.assertEqual(self.states(), ['done'] * 4)
        self.assertEqual(len(self.drive.batches), 1)

    async def test_known_hash_mismatch_remains_uncertain_after_restart(self):
        files = self.drive.tree[SOURCE]
        files[1] = replace(files[1], optical_hash=(3, 'a' * 40))

        def corrupt():
            targets = self.drive.tree[TARGET]
            targets[1] = replace(targets[1], optical_hash=(3, 'b' * 40))
        self.drive.after = corrupt
        await self.org.scan()
        await self.org.scan()
        self.assertEqual(self.states(), ['done', 'uncertain', 'done', 'done'])
