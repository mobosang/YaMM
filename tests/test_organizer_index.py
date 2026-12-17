import asyncio
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock

from app.cd2 import DriveError, Entry
from app.organizer import Organizer, ScanCursor, ScanRun
from app.organizer_rules import Review
from app.store import Store
from tests.organizer_fixtures import CountingFakeDrive, configure_pipeline


SOURCE, ARCHIVE = '/光鸭云盘/in', '/光鸭云盘/Media'


class DirectoryIndexTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.folder = Entry(SOURCE + '/show', 'd', directory=True, modified='1')
        self.movie = Entry(self.folder.path + '/one.mkv', 'f', size=50, modified='1')
        self.drive = CountingFakeDrive({SOURCE: [self.folder], self.folder.path: [self.movie], ARCHIVE: []})
        self.open()

    def open(self):
        self.store = Store(self.root)
        self.addCleanup(self.store.db.close)
        self.organizer = Organizer(self.store, asyncio.Lock())
        self.addAsyncCleanup(self.organizer.close)
        configure_pipeline(self.organizer, self.drive, SOURCE, ARCHIVE, 0)
        self.organizer.identify_candidate = AsyncMock(side_effect=Review('manual'))
        self.verify = AsyncMock(wraps=self.organizer.verify_entry)
        self.organizer.verify_entry = self.verify

    async def scan(self, **kwargs):
        self.verify.reset_mock()
        self.drive.children_calls.clear()
        await self.organizer.scan(**kwargs)
        return [c.args[1].path for c in self.verify.await_args_list]

    async def test_restart_and_deep_change_without_parent_timestamp_change(self):
        self.assertEqual(await self.scan(), [self.movie.path])
        await self.organizer.close()
        self.store.db.close()
        self.open()
        self.assertEqual(await self.scan(), [])
        another = replace(self.movie, path=self.folder.path + '/two.mp4', id='2')
        self.drive.tree[self.folder.path].append(another)
        self.assertEqual(await self.scan(), [another.path])
        self.drive.tree[self.folder.path] = [replace(self.movie, modified='2')]
        self.assertEqual(await self.scan(), [self.movie.path])
        self.assertFalse(self.drive.move_calls)

    async def test_duplicate_history_never_hides_new_file_in_either_order(self):
        await self.scan()
        for i in range(2):
            fresh = replace(self.movie, id=f'new{i}')
            self.drive.tree[self.folder.path] = [fresh, self.movie][::1 if i else -1]
            await self.scan()
            rows = self.store.rows('SELECT state,message FROM organizer_files WHERE file_id=?', (fresh.id,))
            self.assertTrue(rows, fresh.id)
            self.assertEqual(rows[0]['state'], 'review')
            self.assertIn('重名', rows[0]['message'])
        self.assertFalse(self.drive.move_calls)

    async def test_conflicting_directory_never_skips_by_history(self):
        await self.scan()
        self.drive.tree[self.folder.path].append(replace(
            self.movie, path=self.folder.path + '/ONE.mkv', id='dir', directory=True))
        self.drive.tree[self.folder.path + '/ONE.mkv'] = []
        run = ScanRun(0, 1)
        await self.scan(run=run)
        self.assertEqual(run.index_counts['skipped'], 0)
        self.assertFalse(self.drive.move_calls)

    async def test_targeted_duplicates_are_recorded_separately_without_identifying(self):
        self.drive.tree[self.folder.path].append(replace(self.movie, id='another'))
        await self.scan(only_paths={self.movie.path})
        self.assertEqual({r['file_id'] for r in self.store.rows(
            "SELECT file_id FROM organizer_files WHERE state='review'")}, {'f', 'another'})
        self.organizer.identify_candidate.assert_not_awaited()

    async def test_resumed_scan_preserves_unvisited_index(self):
        await self.scan()
        self.drive.tree[SOURCE] = []
        resumed = ScanRun(0, 1)
        resumed.restore(ScanRun(0, 1).checkpoint())
        await self.scan(run=resumed)
        self.assertTrue(self.store.rows('SELECT path FROM organizer_directory_index WHERE path=?',
                                        (self.folder.path,)))

    async def test_checkpoint_keeps_conflict_after_first_duplicate_was_consumed(self):
        saved = ScanRun(0, 1)
        saved.cursor = ScanCursor([], set(), entries=[self.movie, replace(self.movie, id='later')],
                                  offset=1, ambiguous=frozenset({'one.mkv'}))
        resumed = ScanRun(0, 1)
        resumed.restore(saved.checkpoint())
        await self.scan(run=resumed)
        self.assertEqual(self.store.rows('SELECT file_id,state FROM organizer_files'),
                         [{'file_id': 'later', 'state': 'review'}])
        self.organizer.identify_candidate.assert_not_awaited()

    async def test_changed_folder_refreshes_once_and_replaced_folder_invalidates(self):
        await self.scan()
        self.drive.tree[SOURCE] = [replace(self.folder, modified='2')]
        self.drive.tree[self.folder.path] = [replace(self.movie, size=99)]
        self.assertEqual(await self.scan(), [self.movie.path])
        self.assertEqual(self.drive.children_calls, [(SOURCE, True), (self.folder.path, True)])
        self.drive.tree[SOURCE] = [replace(self.folder, id='replacement')]
        self.assertEqual(await self.scan(), [self.movie.path])

    def media_folder(self, name):
        folder = replace(self.folder, path=f'{SOURCE}/{name}')
        movie = replace(self.movie, path=folder.path + '/one.mkv')
        self.drive.tree[SOURCE] = [folder]
        self.drive.tree[folder.path] = [movie]
        return folder, movie

    async def test_new_media_folder_uses_one_fresh_listing_then_normal_index(self):
        for name in ('Season 01', '电影 (2026) {tmdb-123}', '第2季'):
            with self.subTest(name=name):
                folder, movie = self.media_folder(name)
                self.assertEqual(await self.scan(), [movie.path])
                self.assertEqual(self.drive.children_calls, [(SOURCE, True), (folder.path, True)])
                self.assertEqual(await self.scan(), [])
                self.assertEqual(self.drive.children_calls, [(SOURCE, True), (folder.path, False)])

    async def test_first_refresh_does_not_hide_case_conflicts(self):
        folder, movie = self.media_folder('S02')
        self.drive.tree[folder.path].append(replace(movie, id='other', path=folder.path + '/ONE.mkv'))
        await self.scan()
        self.organizer.identify_candidate.assert_not_awaited()
        self.assertFalse(self.drive.move_calls)

    async def test_no_speculative_refresh_while_waiting_for_stability(self):
        folder, movie = self.media_folder('S03')
        self.organizer.save(dict(self.organizer.config(), stable_seconds=300))
        self.assertEqual(await self.scan(), [movie.path])
        self.assertEqual(self.drive.children_calls, [(SOURCE, True), (folder.path, False)])
        self.organizer.identify_candidate.assert_not_awaited()

    async def test_targeted_scan_waiting_and_recovered_history_are_never_suppressed(self):
        await self.scan()
        self.assertEqual(await self.scan(only_paths={self.movie.path}), [self.movie.path])
        self.store.execute("UPDATE organizer_files SET state='waiting',review_action='reprocess'")
        self.assertIn(self.movie.path, await self.scan())
        self.store.execute("UPDATE organizer_files SET scope=scope||':completed:1'")
        self.assertIn(self.movie.path, await self.scan())

    async def test_missing_history_is_not_completion_and_scope_reset_clears_index(self):
        await self.scan()
        self.store.execute('DELETE FROM organizer_files')
        self.assertEqual(await self.scan(), [self.movie.path])
        with self.store.db:
            self.organizer.triggers.reset(1)
        self.assertFalse(self.store.rows('SELECT * FROM organizer_directory_index'))

    async def test_failed_read_preserves_previous_snapshot_only_full_success_prunes(self):
        await self.scan()
        old = self.store.rows('SELECT * FROM organizer_directory_index ORDER BY path')
        original = self.drive.children

        async def fail(path, refresh=False):
            if path == self.folder.path:
                raise DriveError('offline')
            return await original(path, refresh)

        self.drive.children = fail
        with self.assertRaises(DriveError):
            await self.scan()
        self.assertEqual(old, self.store.rows('SELECT * FROM organizer_directory_index ORDER BY path'))
        self.drive.children = original
        self.drive.tree[SOURCE] = []
        await self.scan(only_paths={SOURCE + '/absent.mp4'})
        self.assertEqual(old, self.store.rows('SELECT * FROM organizer_directory_index ORDER BY path'))
        await self.scan()
        self.assertEqual(self.store.rows('SELECT path FROM organizer_directory_index'), [dict(path=SOURCE)])

    async def test_incremental_folder_diff_and_checkpoint_counters(self):
        await self.scan()
        self.drive.tree[self.folder.path].append(replace(self.movie, path=self.folder.path + '/new.mkv', id='n'))
        run = ScanRun(0, 1, batch=[dict(path=self.folder.path, reason='push', attempts=0)])
        self.assertEqual(await self.scan(run=run), [self.folder.path + '/new.mkv'])
        self.assertEqual((run.scanned, run.history_skipped, run.index_counts['added']), (2, 1, 1))
        resumed = ScanRun(0, 1)
        resumed.restore(run.checkpoint())
        self.assertEqual(resumed.index_counts, run.index_counts)
        legacy = json.loads(run.checkpoint())
        legacy.pop('directory_index')
        resumed.restore(json.dumps(legacy))
        self.assertFalse(resumed.index_counts)

    async def test_incremental_same_name_in_distinct_parents_is_not_a_conflict(self):
        other = replace(self.movie, path=SOURCE + '/ShowB/one.mkv', id='b')
        self.drive.tree[SOURCE + '/ShowB'] = [other]
        batch = [dict(path=e.path, reason='push', attempts=0) for e in (self.movie, other)]
        run = ScanRun(0, 1, batch=batch)
        self.assertCountEqual(await self.scan(run=run), [self.movie.path, other.path])
        self.assertEqual(self.organizer.identify_candidate.await_count, 2)
        self.assertEqual(len(self.drive.children_calls), 2)

    async def test_incremental_duplicate_ids_conflict_only_in_their_own_parent(self):
        self.drive.tree[self.folder.path].append(replace(self.movie, id='second'))
        other = replace(self.movie, path=SOURCE + '/ShowB/ONE.mkv', id='b')
        self.drive.tree[SOURCE + '/ShowB'] = [other]
        batch = [dict(path=e.path, reason='transfer', attempts=0) for e in (self.movie, other)]
        self.assertEqual(await self.scan(run=ScanRun(0, 1, batch=batch)), [other.path])
        conflicts = self.store.rows("SELECT file_id FROM organizer_files WHERE message LIKE '%重名%'")
        self.assertEqual({r['file_id'] for r in conflicts}, {'f', 'second'})

    async def test_incremental_unselected_directory_blocks_only_conflicting_video(self):
        sibling = replace(self.movie, path=self.folder.path + '/ONE.mkv', id='dir', directory=True)
        self.drive.tree[self.folder.path].append(sibling)
        run = ScanRun(0, 1, batch=[dict(path=self.movie.path, reason='push', attempts=0)])
        self.assertEqual(await self.scan(run=run), [])
        self.assertEqual(self.drive.children_calls, [(self.folder.path, True)])
        self.organizer.identify_candidate.assert_not_awaited()

    async def test_resume_after_duplicate_does_not_block_same_name_in_another_parent(self):
        other = replace(self.movie, path=SOURCE + '/showB/one.mkv', id='b')
        self.drive.tree[SOURCE + '/showB'] = [other]
        self.drive.tree[self.folder.path].append(replace(self.movie, id='another'))
        batch = [dict(path=e.path, reason='push', attempts=0) for e in (self.movie, other)]
        saved = ScanRun(0, 1, batch=batch)
        root = await self.drive.stat(SOURCE)
        saved.cursor = await self.organizer.triggers.resolve(self.drive, root, saved)
        self.assertEqual([entry.id for entry in saved.cursor.entries], ['f', 'another', 'b'])
        saved.cursor.offset = 1
        resumed = ScanRun(0, 1, batch=batch)
        resumed.restore(saved.checkpoint())
        self.assertEqual(await self.scan(run=resumed), [other.path])
        self.assertEqual(self.store.rows("SELECT file_id FROM organizer_files WHERE message LIKE '%重名%'"),
                         [{'file_id': 'another'}])

    async def test_original_destination_history_must_still_check_for_return(self):
        await self.scan()
        self.store.execute("UPDATE organizer_files SET state='done',destination=?", (ARCHIVE + '/old.mkv',))
        self.assertEqual(await self.scan(), [self.movie.path])
        self.assertIn(ARCHIVE + '/old.mkv', self.drive.stat_calls)

    async def test_account_change_and_hash_change_invalidate_fast_path(self):
        await self.scan()
        self.drive.tree[self.folder.path] = [replace(self.movie, optical_hash=(3, 'a' * 40))]
        self.assertEqual(await self.scan(), [self.movie.path])
        self.assertEqual(await self.scan(), [])
        self.store.execute("UPDATE organizer_directory_index SET scope='other-account'")
        self.assertEqual(await self.scan(), [self.movie.path])
