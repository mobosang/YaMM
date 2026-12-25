"""Deletion decisions must remain valid across retries, paging and profile changes."""
import json
import unittest
from unittest.mock import AsyncMock

from app.cd2 import Entry
from app.cloud import Cloud, CloudError
from app.directory_clear import DirectoryClear
from app.organizer import organizer_scope
from app.worker import Worker
from tests import test_organizer as fixtures
from tests.test_organizer import SOURCE


class RecycleGuards(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.OrganizerTests.asyncSetUp
    tmdb_route = fixtures.OrganizerTests.tmdb_route
    native_cloud = fixtures.OrganizerTests.native_cloud
    old_movie = fixtures.OrganizerTests.old_movie
    stabilize = fixtures.OrganizerTests.stabilize

    async def interrupted_upgrade(self, title):
        cloud = self.native_cloud()
        old = self.old_movie()
        new = SOURCE + '/' + title + ' (1989) 2160p.mkv'
        self.drive.add(new, 'new')
        self.drive.fail_after = new
        await self.stabilize()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'uncertain')
        cloud.delete_cleanup_targets.assert_not_awaited()
        return cloud, old

    async def test_rejected_memory_after_lost_move_receipt_retains_resident(self):
        alias = '测试别名'
        work = dict(title='哥斯拉vs碧奥兰蒂', original_title='A', media_type='movie', tmdb_id=18289, year=1989)
        row = self.store.save_name_memory(alias, alias, work)
        cloud, old = await self.interrupted_upgrade(alias)
        self.store.delete_name_memory(row['id'], row['version'])
        await self.scan.scan()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'review')
        self.assertIn(old, self.drive.entries)
        cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_accepted_upgrade_rechecks_rule_after_move_recovery(self):
        cloud, old = await self.interrupted_upgrade('哥斯拉vs碧奥兰蒂')
        self.scan.import_rules('quality:\n  - {id: balanced, exclude: {resolutions: [2160p]}}\n')
        await self.scan.scan()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'review')
        self.assertIn(old, self.drive.entries)
        cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_recheck_does_not_discard_an_existing_delete_receipt(self):
        cloud = self.native_cloud()
        cloud.task.side_effect = [False, True]
        self.old_movie()
        self.drive.add(SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'new')
        await self.stabilize()
        self.scan.import_rules('quality:\n  - {id: balanced, exclude: {resolutions: [2160p]}}\n')
        await self.scan.scan()
        self.assertEqual(cloud.task.await_count, 2)
        cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')

    async def test_short_page_cannot_authorize_folder_deletion(self):
        self.store.set('auto_cleanup', True)
        cloud = Cloud(self.store)
        self.addAsyncCleanup(cloud.http.aclose)
        cloud.folders = AsyncMock(return_value=[dict(id='folder', name='film')])
        cloud.delete_cleanup_folder = AsyncMock(return_value='123')
        worker = Worker(self.store, cloud, organizer=self.scan)
        job = dict(id=1, cleanup_state='pending', status='success', cleanup_enabled=True,
                   completed_at=1, cleanup_targets='', target_id='root', target_name='/',
                   cleanup_folder='folder', cleanup_name='film',
                   cleanup_manifest=json.dumps([['folder', 'vid', 1, 'movie.mkv', 10, None, None, None]]))
        for data in ({'total': 1, 'list': []}, {'hasMore': True, 'list': []},
                     {'total': 2, 'list': [{'fileId': 'vid', 'fileName': 'movie.mkv', 'resType': 1, 'fileSize': 10}]}):
            cloud.call = AsyncMock(return_value=data)
            with self.assertRaises(CloudError):
                await cloud.pages('/file/get_file_list', {})
            await worker.cleanup(job)
            cloud.delete_cleanup_folder.assert_not_awaited()
        full = [{'fileId': str(i)} for i in range(100)]
        cloud.call = AsyncMock(side_effect=[{'total': 101, 'list': full}, {}])
        with self.assertRaises(CloudError):
            await cloud.pages('/file/get_file_list', {})

    async def test_profile_removal_preserves_outstanding_empty_directory_receipt(self):
        cloud = self.native_cloud()
        self.scan.create('二', {}, copy_from=1)
        run_id = self.scan.start(1)
        self.store.execute("UPDATE organizer_runs SET state='done' WHERE id=?", (run_id,))
        clear = self.scan.directory_clear
        self.assertTrue(clear.queue_organizer_empty(run_id, SOURCE + '/空', 'dir1',
                                                  self.drive.entries[SOURCE], 'scope', 'http://cd2:19798'))
        self.store.execute("UPDATE directory_clear_parts SET state='submitted',task='known'")
        with self.assertRaisesRegex(ValueError, '回收任务'):
            self.scan.delete(1)
        await clear.step_organizer_empty(self.scan)
        cloud.task.assert_awaited_once_with('known', owner='owner')
        self.scan.delete(1)

    async def test_profile_removal_cancels_unsubmitted_task_before_run_id_reuse(self):
        cloud = self.native_cloud()
        other = self.scan.create('二', {}, copy_from=1)
        run_id = self.scan.start(1)
        self.store.execute("UPDATE organizer_runs SET state='done' WHERE id=?", (run_id,))
        clear = self.scan.directory_clear
        clear.queue_organizer_empty(run_id, SOURCE + '/空', 'dir1',
                                    self.drive.entries[SOURCE], 'scope', 'http://cd2:19798')
        self.scan.delete(1)
        self.store.execute("""INSERT INTO organizer_runs(id,profile_id,trigger,state,created)
                              VALUES (?,?,'manual','done',0)""", (run_id, other))
        await clear.step_organizer_empty(self.scan)
        self.assertEqual(self.store.rows('SELECT state FROM directory_clears'), [{'state': 'blocked'}])
        self.assertFalse(self.store.rows('SELECT * FROM organizer_events'))
        cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_missing_waiter_is_closed_only_after_successful_listing_and_can_return(self):
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        missing = Entry(SOURCE + '/gone.mkv', 'gone', size=100)
        offline = Entry(SOURCE + '/offline/pending.mkv', 'pending', size=100)
        for entry in (missing, offline):
            self.scan.discover(scope, entry)
        self.scan.start(1)
        await self.scan.execute_run(self.scan.ready_run())
        states = self.store.rows('SELECT state FROM organizer_files ORDER BY id')
        self.assertEqual([row['state'] for row in states], ['skipped', 'waiting'])
        self.assertEqual(self.scan.discover(scope, missing)['state'], 'waiting')

    async def test_explicit_reprocess_missing_is_kept_for_review(self):
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        entry = Entry(SOURCE + '/gone.mkv', 'gone', size=100)
        row = self.scan.discover(scope, entry)
        self.scan.update(row['id'], review_action='reprocess')
        self.scan.start(1)
        await self.scan.execute_run(self.scan.ready_run())
        self.assertEqual(self.scan.discover(scope, entry)['state'], 'review')

    async def test_incremental_reconciliation_requires_all_parts_and_matching_parent(self):
        clear = DirectoryClear(self.store, None)
        self.store.enqueue({'share_id': 'a', 'url': 'https://example.com', 'code': ''},
                           {'id': 1, 'target_id': 'p', 'target_name': '/p'}, 1)
        self.store.update_job(1, status='success', cleanup_enabled=1, cleanup_state='blocked',
                              cleanup_targets=json.dumps([{'id': 'a'}, {'id': 'b'}]))
        def state():
            return self.store.rows('SELECT cleanup_state FROM jobs')[0]['cleanup_state']
        with self.store.db as db:
            db.execute("""INSERT INTO directory_clears(id,parent_id,parent_name,items,state,created)
                          VALUES ('t','p','/p','[]','running',0)""")
            db.executemany("INSERT INTO directory_clear_claims VALUES (?,'t')", [('a',), ('b',)])
            db.executemany("INSERT INTO directory_clear_parts(clear_id,part,ids,state) VALUES ('t',?,?,?)",
                           [(0, '["a"]', 'done'), (1, '["b"]', 'submitted')])
        clear.reconcile_completed('p', ['a'])
        self.assertEqual(state(), 'blocked')
        self.store.execute("UPDATE directory_clear_parts SET state='done' WHERE part=1")
        clear.reconcile_completed('other', ['b'])
        clear.reconcile_completed('p', ['unrelated'])
        self.assertEqual(state(), 'blocked')
        clear.reconcile_completed('p', ['b'])
        self.assertEqual(state(), 'done')
