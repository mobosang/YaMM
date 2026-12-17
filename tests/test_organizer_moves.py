import asyncio
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from app.cd2 import DriveError, Entry
from app.organizer import Organizer, ScanRun, ScanStopped
from app.organizer_lookup import TMDBUnavailable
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

    async def test_batch_move_then_individual_rename(self):
        configure(self.org, self.drive, rename=True)
        await self.org.scan()
        self.assertEqual([len(b) for b in self.drive.batches], [4])
        self.assertEqual(len(self.drive.rename_calls), 4)
        self.assertEqual(self.states(), ['done'] * 4)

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
        drive = EpisodeDrive(12)
        configure(self.org, drive)
        await self.org.scan()
        self.assertEqual([len(b) for b in drive.batches], [8, 4])
        self.assertEqual(self.states(), ['done'] * 12)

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
