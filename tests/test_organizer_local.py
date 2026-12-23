"""Offline acceptance cases for the opt-in local directory index."""
import asyncio
import json
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import AsyncMock

from pydantic import ValidationError

from app.cd2 import DriveError, Entry
from app.main import OrganizerProfileForm
from app.organizer import Organizer, ScanCursor, ScanRun, ScanStopped, checkpoint_settings, is_subtitle
from app.organizer_local.index import FileIndex, INDEX_BATCH
from app.organizer_rules import Review
from app.store import Store
from tests.organizer_fixtures import ARCHIVE, SOURCE, CountingFakeDrive, configure_pipeline


class LocalOrganizerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = Store(Path(tmp.name))
        self.addCleanup(self.store.db.close)
        self.org = Organizer(self.store, asyncio.Lock())
        self.addAsyncCleanup(self.org.close)
        self.folder = Entry(SOURCE + '/show', 'show', directory=True)
        self.movie = Entry(self.folder.path + '/one.mkv', 'a', size=50, modified='1',
                           optical_hash=(3, 'A' * 40))
        self.drive = CountingFakeDrive({SOURCE: [self.folder], self.folder.path: [self.movie], ARCHIVE: []})
        configure_pipeline(self.org, self.drive, SOURCE, ARCHIVE, 0)
        self.org.identify_candidate = AsyncMock(side_effect=Review('manual'))

    def local(self):
        self.org.save({'organizer_strategy': 'local_index'})

    async def test_default_legacy_checkpoint_and_profile_copy(self):
        config = self.org.config()
        legacy = [config[k] for k in ('cd2_url', 'source', 'archive', 'retired', 'processed_dir', 'mode')]
        self.assertEqual(checkpoint_settings(config), legacy)
        self.assertEqual(self.org.profile_config({'settings': '{}'})['organizer_strategy'], 'pipeline')
        await self.org.scan()
        self.assertFalse(self.store.rows('SELECT * FROM organizer_index_generations'))
        form = OrganizerProfileForm(name='大包', copy_from=1, organizer_strategy='local_index')
        pid = self.org.create(form.name, form.model_dump(exclude_unset=True), form.copy_from)
        self.assertFalse(self.org.config(pid)['enabled'])
        self.assertEqual(self.org.config(pid)['mode'], 'builtin')
        self.assertNotEqual(checkpoint_settings(self.org.config(pid)), legacy)
        self.assertEqual([p['organizer_strategy'] for p in self.org.profiles()], ['pipeline', 'local_index'])
        del self.org.rules  # Use real settings serialization instead of the drive fixture's rule stub.
        self.assertEqual(self.org.status(profile_id=pid)['settings']['organizer_strategy'], 'local_index')
        with self.assertRaises(ValidationError):
            OrganizerProfileForm(organizer_strategy='unknown')
        with self.assertRaises(ValueError):
            self.org.save({'mode': 'external', 'organizer_strategy': 'local_index'})

    async def test_switch_guard_rejects_active_paused_and_unresolved_writes(self):
        rid = self.org.start(1)
        with self.assertRaisesRegex(ValueError, '排队'):
            self.local()
        self.store.execute("UPDATE organizer_runs SET state='paused' WHERE id=?", (rid,))
        self.store.execute("INSERT INTO organizer_scan_checkpoints VALUES (1,?,'{}',0,0,1,0)", (rid,))
        with self.assertRaisesRegex(ValueError, '断点'):
            self.local()
        self.store.execute('DELETE FROM organizer_scan_checkpoints')
        job = self.org.discover('scope', self.movie)
        for state in ('planned', 'moving', 'uncertain', 'review'):
            self.org.update(job['id'], state=state, plan='{"receipt_hold":true}')
            with self.assertRaisesRegex(ValueError, '回执'):
                self.local()
        self.assertEqual(self.org.config()['organizer_strategy'], 'pipeline')
        self.org.update(job['id'], state='done')
        self.local()
        self.assertEqual(self.org.config()['organizer_strategy'], 'local_index')

    async def test_same_rpc_and_executor_as_pipeline(self):
        self.org.identify_candidate.reset_mock()
        await self.org.scan()
        calls = list(self.drive.children_calls)
        self.store.execute('DELETE FROM organizer_files')
        self.drive.children_calls.clear()
        self.local()
        await self.org.scan()
        self.assertEqual(self.drive.children_calls, calls)
        self.assertEqual(self.org.identify_candidate.await_count, 2)
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files'), [{'state': 'review'}])
        self.assertEqual(self.store.rows("SELECT file_id FROM organizer_index_entries WHERE kind='video'"),
                         [{'file_id': 'a'}])
        self.assertFalse(self.drive.move_calls)

    async def test_dry_run_does_not_publish_and_real_run_uses_shared_writer(self):
        configure_pipeline(self.org, self.drive, SOURCE, ARCHIVE, 0)
        self.local()
        await self.org.scan(preview=True)
        self.assertFalse(self.store.rows("SELECT * FROM organizer_index_generations"))
        self.assertFalse(self.drive.move_calls)
        await self.org.scan()
        self.assertEqual(self.drive.move_calls, [(self.movie.path, ARCHIVE)])
        self.assertEqual(self.store.rows("SELECT state FROM organizer_files"), [{'state': 'done'}])
        self.org.save({'organizer_strategy': 'pipeline'})
        self.assertFalse(self.store.rows('SELECT * FROM organizer_index_entries'))
        self.assertFalse(self.store.rows('SELECT * FROM organizer_index_generations'))
        self.assertEqual(self.store.rows("SELECT state FROM organizer_files"), [{'state': 'done'}])

    async def test_duplicate_paths_survive_by_id_and_conflicts_route_to_review(self):
        self.local()
        self.drive.tree[self.folder.path] += [
            replace(self.movie, id='b', optical_hash=(2, 'A' * 40)),
            replace(self.movie, id='c', path=self.folder.path + '/ONE.mkv', optical_hash=None),
            Entry(self.folder.path + '/one.ass', 'sub', size=12),
        ]
        await self.org.scan()
        rows = self.store.rows('SELECT * FROM organizer_index_entries WHERE parent_id=? ORDER BY file_id', ('show',))
        self.assertEqual([(r['file_id'], r['kind'], r['hash_type']) for r in rows],
                         [('a', 'video', 3), ('b', 'video', 2), ('c', 'video', None), ('sub', 'subtitle', None)])
        self.assertEqual(rows[0]['sha1'], 'a' * 40)
        self.assertEqual([r['ambiguous'] for r in rows], [1, 1, 1, 0])
        self.assertEqual({tuple(r.values()) for r in self.store.rows('SELECT file_id,state FROM organizer_files')},
                         {('a', 'review'), ('b', 'review'), ('c', 'review')})
        self.org.identify_candidate.assert_not_awaited()
        self.assertFalse(self.drive.move_calls)

    async def test_incremental_reuse_failure_targeted_and_full_prune(self):
        self.local()
        await self.org.scan()

        def folders():
            return self.store.rows("SELECT subtree,generation FROM organizer_index_generations WHERE status='complete' ORDER BY subtree")

        old = folders()
        self.assertEqual(len(old), 2)
        await self.org.scan()
        self.assertEqual(folders(), old)
        self.drive.tree[self.folder.path].append(Entry(self.folder.path + '/new.ass', 'sub', size=2))
        await self.org.scan()
        self.assertEqual(folders()[0], old[0])
        self.assertNotEqual(folders()[1], old[1])
        old = folders()
        children = self.drive.children

        async def fail(path, refresh=False):
            if path == self.folder.path:
                raise DriveError('offline')
            return await children(path, refresh)

        self.drive.children = fail
        with self.assertRaises(DriveError):
            await self.org.scan()
        self.assertEqual(folders(), old)
        self.drive.children = children
        self.drive.tree[SOURCE] = []
        await self.org.scan(only_paths={SOURCE + '/absent.mp4'})
        self.assertEqual(folders()[-1], old[1])
        await self.org.scan()
        self.assertEqual([r['subtree'] for r in folders()], [SOURCE])
        self.assertFalse(self.store.rows('SELECT * FROM organizer_index_entries'))

    async def test_resume_uses_pending_folder_identity_and_keeps_unvisited_directories(self):
        self.local()
        await self.org.scan()
        first = ScanRun(0, 1)
        first.cursor = ScanCursor([self.folder.path], {'show'}, pending_directory_ids={self.folder.path: 'show'})
        resumed = ScanRun(0, 1)
        resumed.restore(first.checkpoint())
        self.drive.tree[self.folder.path] = [replace(self.movie, id='changed')]
        await self.org.scan(run=resumed)
        self.assertEqual({(r['file_id'], r['parent_id']) for r in self.store.rows('SELECT * FROM organizer_index_entries')},
                         {('changed', 'show'), ('show', 'dir-' + SOURCE)})
        self.assertEqual(resumed.index_counts['indexed_entries'], 1)

    async def test_new_generation_never_mutates_submitted_work(self):
        self.local()
        await self.org.scan()
        row = self.store.rows('SELECT * FROM organizer_files')[0]
        self.org.update(row['id'], state='uncertain', plan=json.dumps({'receipt_hold': True}), cursor=1)
        old = self.store.rows('SELECT * FROM organizer_files')[0]
        higher = replace(self.movie, id='hdr', path=self.folder.path + '/one.2160p.HDR.mkv')
        self.drive.tree[self.folder.path].append(higher)
        await self.org.scan()
        self.assertEqual(self.store.rows('SELECT * FROM organizer_files WHERE id=?', (old['id'],))[0], old)
        self.assertEqual(self.org.identify_candidate.await_args.args[3].id, 'hdr')

    async def test_late_arrival_does_not_replace_moving_intent(self):
        self.local()
        scope = 'drive'
        row = self.org.discover(scope, self.movie)
        self.org.update(row['id'], state='moving', plan='{"steps":[]}', cursor=1)
        old = self.store.rows('SELECT * FROM organizer_files')[0]
        later = replace(self.movie, path=self.folder.path + '/one.2160p.mkv', id='higher')
        self.assertEqual(self.org.discover(scope, later)['state'], 'waiting')
        self.assertEqual(self.org.discover(scope, replace(self.movie, modified='new')), old)
        self.assertEqual(self.store.rows('SELECT * FROM organizer_files WHERE id=?', (row['id'],))[0], old)

    async def test_identical_listing_under_replaced_root_requires_new_generation(self):
        state = ScanRun(0, 1)
        for root in ('old', 'new'):
            index = FileIndex(self.store, 1, 'scope', root, 'config', state.index_counts, is_subtitle)
            await index.capture(self.folder.path, 'show', [self.movie], state.check)
            self.assertIsNotNone(index.generation(self.movie))
        self.assertEqual(state.index_counts['index_reused'], 0)
        self.assertEqual(self.store.rows('SELECT root_id FROM organizer_index_ready'), [{'root_id': 'new'}])
        hint = FileIndex(self.store, 1, 'scope', 'third', 'config', state.index_counts, is_subtitle)
        await hint.capture(self.folder.path, '', [self.movie], state.check)
        self.assertFalse(self.store.rows('SELECT * FROM organizer_index_ready'))

    async def test_index_upgrade_keeps_published_rows_and_primary_lookup(self):
        state = ScanRun(0, 1)
        index = FileIndex(self.store, 1, 'scope', 'root', 'config', state.index_counts, is_subtitle)
        await index.capture(self.folder.path, 'show', [self.movie], state.check)
        previous = index.generation(self.movie)
        self.store.db.executescript("""
            CREATE INDEX IF NOT EXISTS organizer_index_parent ON organizer_index_entries(profile_id,scope,parent_id);
            CREATE INDEX IF NOT EXISTS organizer_index_fingerprint
              ON organizer_index_entries(profile_id,scope,hash_type,sha1,size);
        """)
        upgraded = Store(self.store.path.parent)
        self.addCleanup(upgraded.db.close)
        names = {row['name'] for row in upgraded.rows('PRAGMA index_list(organizer_index_entries)')}
        self.assertTrue(names.isdisjoint({'organizer_index_parent', 'organizer_index_fingerprint'}))
        restored = FileIndex(upgraded, 1, 'scope', 'root', 'config', state.index_counts, is_subtitle)
        self.assertIsNotNone(previous)
        self.assertEqual(restored.generation(self.movie), previous)

    async def test_switch_local_mode_preserves_pending_receipts_then_resets_dependencies(self):
        self.local()
        winner = self.org.discover('scope', self.movie)
        other = self.org.discover('scope', replace(self.movie, path=self.folder.path + '/two.mkv', id='b'))
        self.org.update(winner['id'], state='uncertain', plan_generation=10)
        self.org.update(other['id'], depends_on_id=winner['id'], plan_generation=10)
        with self.assertRaisesRegex(ValueError, '回执'):
            self.org.save({'mode': 'mp_wash'})
        self.assertEqual(self.org.config()['mode'], 'builtin')
        self.assertEqual(self.store.rows("SELECT depends_on_id FROM organizer_files WHERE file_id='b'"),
                         [{'depends_on_id': winner['id']}])
        self.org.update(winner['id'], state='done')
        self.org.save({'mode': 'mp_wash'})
        self.assertEqual(self.org.config()['organizer_strategy'], 'local_index')
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_files WHERE depends_on_id IS NOT NULL'))

    async def test_partial_generation_invisible_and_cancellation_preserves_previous(self):
        state = ScanRun(0, 1)
        index = FileIndex(self.store, 1, 'scope', 'root', 'config', state.index_counts, is_subtitle)
        await index.capture(self.folder.path, 'show', [self.movie], state.check)
        rows = [replace(self.movie, id=str(i), path=self.folder.path + f'/{i}.mkv') for i in range(260)]
        task = asyncio.create_task(index.capture(self.folder.path, 'show', rows, state.check))
        while not task.done():
            await asyncio.sleep(0)
            staging = self.store.rows("SELECT cursor FROM organizer_index_generations WHERE status='building'")
            if staging:
                self.assertEqual(staging, [{'cursor': INDEX_BATCH}])
                self.assertFalse(self.store.db.in_transaction)
                self.assertEqual(self.store.rows('SELECT file_id FROM organizer_index_ready'), [{'file_id': 'a'}])
                state.stop.set()
                break
        with self.assertRaises(ScanStopped):
            await task
        self.assertEqual(self.store.rows("SELECT file_id FROM organizer_index_entries"), [{'file_id': 'a'}])
        self.assertEqual(self.store.rows("SELECT status FROM organizer_index_generations"), [{'status': 'complete'}])
        state.stop.clear()
        await index.capture(self.folder.path, 'show', rows, state.check)
        self.assertEqual(self.store.rows('SELECT cursor FROM organizer_index_generations'), [{'cursor': 260}])
        self.assertEqual(state.index_counts['index_batches'], 4)
        self.assertEqual(len(self.store.rows('SELECT file_id FROM organizer_index_entries')), 260)

    async def test_progress_before_subtree_scan_finishes(self):
        self.local()
        self.org.save({'scan_concurrency': 1})
        self.drive.tree[SOURCE].insert(0, replace(self.movie, id='first', path=SOURCE + '/first.mkv'))
        first_identified = asyncio.Event()
        children = self.drive.children

        async def identify(*args, **kwargs):
            if args[3].id == 'first':
                self.assertTrue(self.store.rows("SELECT * FROM organizer_index_entries WHERE file_id='first'"))
                first_identified.set()
            raise Review('manual')

        async def hold_nested(path, refresh=False):
            if path == self.folder.path:
                await asyncio.wait_for(first_identified.wait(), 2)
            return await children(path, refresh)

        self.drive.children = hold_nested
        self.org.identify_candidate = identify
        await self.org.scan()
        self.assertTrue(first_identified.is_set())

    async def test_scope_and_late_directory_receipt_are_isolated(self):
        self.local()
        await self.org.scan()
        scope = self.store.rows("SELECT scope FROM organizer_index_generations")[0]['scope']
        self.drive.tree[SOURCE] = [replace(self.folder, id='replacement')]
        await self.org.scan()
        self.store.forget_organizer_directory(1, scope, self.folder.path, 'show')
        self.store.forget_organizer_directory(1, 'other-account', self.folder.path, 'replacement')
        self.assertTrue(self.store.rows("SELECT 1 FROM organizer_index_entries WHERE parent_id='replacement'"))
        self.store.forget_organizer_directory(1, scope, self.folder.path, 'replacement')
        self.assertFalse(self.store.rows("SELECT 1 FROM organizer_index_entries WHERE parent_id='replacement'"))
        with self.store.db:
            self.org.triggers.reset(1)
        self.assertFalse(self.store.rows("SELECT 1 FROM organizer_index_entries"))

    async def test_incremental_transfer_hint_does_not_invent_an_id_or_list_again(self):
        self.local()
        run = ScanRun(0, 1)
        run.batch = [{'reason': 'transfer', 'path': self.movie.path, 'attempts': 0}]
        await self.org.scan(run=run)
        self.assertEqual(self.drive.children_calls, [(self.folder.path, True)])
        self.assertEqual(self.store.rows('SELECT parent_id,status FROM organizer_index_generations'),
                         [{'parent_id': '', 'status': 'partial'}])
        self.assertFalse(self.store.rows('SELECT * FROM organizer_index_ready'))
        await self.org.scan()
        self.assertEqual(self.store.rows('SELECT parent_id,status FROM organizer_index_generations WHERE subtree=?',
                                         (self.folder.path,)), [{'parent_id': 'show', 'status': 'complete'}])

    async def test_changed_targeted_listing_without_folder_id_invalidates_old_snapshot(self):
        self.local()
        await self.org.scan()
        self.drive.tree[self.folder.path] = [replace(self.movie, id='new')]
        self.drive.children_calls.clear()
        await self.org.scan(only_paths={self.movie.path})
        self.assertEqual(self.drive.children_calls, [(self.folder.path, True)])
        self.assertEqual(self.store.rows("SELECT status FROM organizer_index_generations WHERE parent_id='show'"),
                         [{'status': 'partial'}])
        self.assertFalse(self.store.rows("SELECT 1 FROM organizer_index_ready WHERE parent_id='show'"))
        await self.org.scan()
        self.assertEqual(self.store.rows("SELECT file_id FROM organizer_index_ready WHERE parent_id='show'"),
                         [{'file_id': 'new'}])

    async def test_bad_or_missing_id_cannot_replace_the_last_snapshot(self):
        self.local()
        await self.org.scan()
        self.drive.tree[self.folder.path] = [replace(self.movie, id='')]
        await self.org.scan()
        self.assertEqual(self.store.rows("SELECT file_id FROM organizer_index_entries WHERE parent_id='show'"),
                         [{'file_id': 'a'}])
        self.assertEqual(self.store.rows("SELECT status FROM organizer_index_generations WHERE parent_id='show'"),
                         [{'status': 'partial'}])
