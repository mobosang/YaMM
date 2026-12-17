import json
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch
import httpx
from fastapi.testclient import TestClient
from app.cloud import Cloud
from app.cd2 import Entry
from app.store import Store
from app.directory_clear import DirectoryClear
from app.organizer import Organizer
from app.worker import Worker


class ClearTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.store=Store(self.tmp.name)
        self.store.set('target',{'id':'parent','name':'/Media'})
        self.cloud=Cloud(self.store)
        self.rows=[{'fileId':'a','fileName':'movie','resType':1,'fileSize':10},
                   {'fileId':'b','fileName':'series','resType':2}]
        self.cloud.pages=AsyncMock(return_value=self.rows)
        self.cloud.delete_cleanup_targets=AsyncMock(return_value='task')
        self.cloud.task=AsyncMock(return_value=True)
        self.clear=DirectoryClear(self.store,self.cloud)

    async def asyncTearDown(self):
        await self.cloud.http.aclose()
        self.store.db.close()
        self.tmp.cleanup()

    async def test_preview_confirm_preserves_parent_and_new_top_level_items(self):
        preview=await self.clear.preview('parent')
        self.assertEqual((preview['files'],preview['folders']),(1,1))
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        self.clear.confirm(preview['id'])
        self.clear.confirm(preview['id'])
        self.cloud.pages.return_value=self.rows+[{'fileId':'new','fileName':'new','resType':1}]
        await self.clear.step()
        self.cloud.delete_cleanup_targets.assert_awaited_once_with(['a','b'])
        self.store.execute('UPDATE directory_clear_parts SET next_at=0')
        await self.clear.step()
        await self.clear.step()
        self.assertEqual(self.clear.latest()['state'],'done')
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        with self.assertRaises(ValueError):
            await self.clear.preview('parent')

    async def test_confirmed_clear_settles_only_fully_covered_cleanup(self):
        for key, ids in [('one',['a']),('two',['b','outside']),('three',['a'])]:
            self.store.enqueue({'share_id':key,'url':'https://example.com','code':''},
                               {'id':1,'target_id':'parent','target_name':'/Media'},1,key)
            jid = len(self.store.rows('SELECT id FROM jobs'))
            self.store.update_job(jid,status='success',cleanup_enabled=1,cleanup_state='blocked',
                                  cleanup_targets=json.dumps([{'id':x} for x in ids]))
        self.store.update_job(3,cleanup_state='uncertain')
        preview=await self.clear.preview('parent')
        self.clear.confirm(preview['id'])
        await self.clear.step()
        self.assertEqual(self.store.rows('SELECT cleanup_state FROM jobs WHERE id=1')[0]['cleanup_state'],'blocked')
        self.store.execute('UPDATE directory_clear_parts SET next_at=0')
        await self.clear.step()
        self.assertEqual([x['cleanup_state'] for x in self.store.rows('SELECT cleanup_state FROM jobs ORDER BY id')],
                         ['done','blocked','uncertain'])
        self.store.update_job(1,cleanup_state='blocked')
        DirectoryClear(self.store,self.cloud)
        self.assertEqual(self.store.rows('SELECT cleanup_state FROM jobs WHERE id=1')[0]['cleanup_state'],'done')
        self.assertIsNotNone(self.store.rows('SELECT cleanup_completed_at FROM jobs WHERE id=1')[0]['cleanup_completed_at'])
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_preview_timeout_does_not_queue_deletion(self):
        self.cloud.pages.side_effect = TimeoutError()
        with self.assertRaisesRegex(ValueError, '读取目录超时'):
            await self.clear.preview('parent')
        self.assertEqual(self.store.rows('SELECT * FROM directory_clears'), [])
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_empty_root_and_unknown_destinations(self):
        for parent in ('','unknown'):
            with self.assertRaises(ValueError):
                await self.clear.preview(parent)
        self.cloud.pages.assert_not_awaited()
        self.cloud.pages.return_value=[]
        preview=await self.clear.preview('parent')
        self.clear.confirm(preview['id'])
        self.assertEqual(self.clear.latest()['state'],'done')
        self.assertFalse(await self.clear.step())
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_changed_directory_blocks_whole_batch(self):
        preview=await self.clear.preview('parent')
        self.clear.confirm(preview['id'])
        self.cloud.pages.return_value=[]
        await self.clear.step()
        self.assertEqual(self.clear.latest()['state'],'blocked')
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_timeout_and_restart_never_resubmit(self):
        preview=await self.clear.preview('parent')
        self.clear.confirm(preview['id'])
        self.cloud.delete_cleanup_targets.side_effect=httpx.ReadTimeout('private')
        await self.clear.step()
        await self.clear.step()
        self.assertEqual(self.clear.latest()['state'],'uncertain')
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        self.store.execute("UPDATE directory_clears SET state='running'")
        self.store.db.close()
        self.store=Store(self.tmp.name)
        self.clear=DirectoryClear(self.store,self.cloud)
        self.assertEqual(self.clear.latest()['state'],'uncertain')
        self.assertFalse(await self.clear.step())

    async def test_chunking_and_confirmation_expiry(self):
        self.cloud.pages.return_value=[{'fileId':str(i),'fileName':str(i),'resType':1} for i in range(201)]
        preview=await self.clear.preview('parent')
        self.store.execute('UPDATE directory_clears SET created=?',(time.time()-301,))
        with self.assertRaises(ValueError):
            self.clear.confirm(preview['id'])
        preview=await self.clear.preview('parent')
        self.clear.confirm(preview['id'])
        self.assertEqual(self.clear.latest()['total'],3)
        await self.clear.step()
        self.assertEqual(len(self.cloud.delete_cleanup_targets.call_args.args[0]),100)

    async def test_mutation_lock_blocks_preview(self):
        async with self.cloud.operation_lock:
            with self.assertRaises(ValueError):
                await self.clear.preview('parent')
        self.cloud.pages.assert_not_awaited()

    async def test_custom_delay_rechecks_pending_jobs_locally(self):
        self.store.set('auto_cleanup',True)
        self.store.enqueue({'share_id':'share','url':'https://www.guangyapan.com/s/share','code':''},
                           {'id':1,'target_id':'parent','target_name':'/Media'},1)
        self.store.update_job(1,status='success',completed_at=time.time()-600,cleanup_state='pending')
        worker=Worker(self.store,self.cloud)
        worker.cleanup=AsyncMock()
        self.store.set('cleanup_minutes',600)
        await worker.cleanup_due()
        worker.cleanup.assert_not_awaited()
        self.store.set('cleanup_minutes',5)
        await worker.cleanup_due()
        worker.cleanup.assert_awaited_once()


class OrganizerEmptyClearTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.store = Store(directory.name)
        self.addCleanup(self.store.db.close)
        self.store.set('cloud_cache_owner', 'owner')
        self.cloud = Cloud(self.store)
        self.addAsyncCleanup(self.cloud.http.aclose)
        self.organizer = Organizer(self.store, self.cloud.operation_lock)
        self.addAsyncCleanup(self.organizer.close)
        self.source = Entry('/光鸭云盘/待整理', 'source-id', directory=True)
        self.path = self.source.path + '/旧片名'
        self.config = {'enabled': True, 'mode': 'mp_wash', 'source': self.source.path,
                       'archive': '/光鸭云盘/归档', 'retired': '/光鸭云盘/淘汰', 'cd2_url': 'http://cd2:19798',
                       'cd2_token': 'test'}
        self.organizer.save(self.config)
        self.run_id = self.organizer.start(1)
        self.store.execute("UPDATE organizer_runs SET state='done' WHERE id=?", (self.run_id,))
        self.clear = DirectoryClear(self.store, self.cloud)
        self.live = {'': [{'id': self.source.id, 'name': self.source.name}],
                     self.source.id: [{'id': 'folder-id', 'name': '旧片名'}]}
        self.cloud.folders = AsyncMock(side_effect=lambda parent: self.live[parent])
        self.cloud.call = AsyncMock(return_value={})
        self.cloud.delete_cleanup_targets = AsyncMock(return_value='task')
        self.queue()

    def queue(self):
        self.clear.queue_organizer_empty(self.run_id, self.path, 'folder-id', self.source, 'scope', self.config['cd2_url'])

    async def test_confirmed_empty_receipt_invalidates_only_matching_directory_index(self):
        await self.clear.step_organizer_empty(self.organizer)
        self.cloud.task = AsyncMock(return_value=True)
        self.store.execute("UPDATE directory_clear_parts SET next_at=0")
        for profile, fid in [(1, 'folder-id'), (2, 'other')]:
            self.store.execute("INSERT INTO organizer_directory_index VALUES(?,?,'scope',?,'','{}')",
                               (profile, self.path, fid))
        with patch.object(self.organizer, 'scan_drive', side_effect=RuntimeError('parent unavailable')):
            await self.clear.step_organizer_empty(self.organizer)
        self.assertEqual(self.store.rows('SELECT directory_id FROM organizer_directory_index'),
                         [{'directory_id': 'other'}])

    async def test_blocks_replaced_id_without_opening_its_contents(self):
        self.live[self.source.id][0]['id'] = 'replacement'
        await self.clear.step_organizer_empty(self.organizer)
        self.assertEqual(self.store.rows('SELECT state FROM directory_clears'), [{'state': 'blocked'}])
        self.cloud.call.assert_not_awaited()
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_retains_nonempty_and_inconsistent_empty_lists(self):
        rejected = ({'list': [{'fileName': '新到字幕.srt'}]}, {'list': [], 'total': 1}, {'list': [], 'hasMore': True})
        for result in rejected:
            with self.subTest(response=result):
                self.cloud.call.return_value = result
                await self.clear.step_organizer_empty(self.organizer)
                self.assertFalse(self.store.rows("SELECT 1 FROM directory_clears WHERE state!='blocked'"))
                self.queue()
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_pause_during_preflight_leaves_one_job_for_original_run(self):
        def pause(*args):
            self.store.execute("UPDATE organizer_runs SET state='paused' WHERE id=?", (self.run_id,))
            return {}

        self.cloud.call.side_effect = pause
        await self.clear.step_organizer_empty(self.organizer)
        await self.clear.step_organizer_empty(self.organizer)
        self.cloud.call.assert_awaited_once()
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        self.store.execute("UPDATE organizer_runs SET state='running' WHERE id=?", (self.run_id,))
        self.cloud.call.side_effect = None
        self.queue()
        await self.clear.step_organizer_empty(self.organizer)
        self.cloud.delete_cleanup_targets.assert_awaited_once_with(['folder-id'], expected_owner='owner')
        self.assertEqual(self.store.rows('SELECT state,task FROM directory_clear_parts'), [{'state': 'submitted', 'task': 'task'}])

    async def test_account_change_during_preflight_cannot_submit(self):
        def switch_account(*args):
            self.store.set('cloud_cache_owner', 'other')
            return {}

        self.cloud.call.side_effect = switch_account
        await self.clear.step_organizer_empty(self.organizer)
        self.assertEqual(self.store.rows('SELECT state FROM directory_clears'), [{'state': 'blocked'}])
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_lost_native_delete_receipt_does_not_resubmit(self):
        self.cloud.delete_cleanup_targets.side_effect = httpx.ReadTimeout('private')
        await self.clear.step_organizer_empty(self.organizer)
        self.queue()
        await self.clear.step_organizer_empty(self.organizer)
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertEqual(self.store.rows('SELECT state FROM directory_clears'), [{'state': 'uncertain'}])

class ClearWebTests(unittest.TestCase):
    def test_cleanup_interval_validation_and_persistence(self):
        from app import main
        with tempfile.TemporaryDirectory() as tmp, patch.object(main,'DATA',Path(tmp)):
            headers={'X-Sbtg-Client':'web'}
            with TestClient(main.app) as client:
                self.assertEqual(client.get('/api/state',headers=headers).json()['cleanup_interval_seconds'],30)
                for value in (4,601,5.5,'30',True):
                    self.assertEqual(client.post('/api/cleanup/interval',headers=headers,json={'seconds':value}).status_code,422)
                for value in (5,600,10):
                    self.assertEqual(client.post('/api/cleanup/interval',headers=headers,json={'seconds':value}).status_code,200)
                    state=client.get('/api/state',headers=headers).json()
                    self.assertEqual(state['cleanup_interval_seconds'],value)
                    self.assertEqual(state['cleanup_minutes'],60)
            with TestClient(main.app) as client:
                self.assertEqual(client.get('/api/state',headers=headers).json()['cleanup_interval_seconds'],10)

    def test_delay_validation_and_clear_api(self):
        from app import main
        with tempfile.TemporaryDirectory() as tmp, patch.object(main,'DATA',Path(tmp)):
            with TestClient(main.app) as client:
                headers={'X-Sbtg-Client':'web'}
                self.assertEqual(client.get('/api/state',headers=headers).json()['cleanup_minutes'],60)
                for value in (4,601,5.5,'60',True):
                    self.assertEqual(client.post('/api/cleanup/delay',headers=headers,json={'minutes':value}).status_code,422)
                for value in (5,600):
                    self.assertEqual(client.post('/api/cleanup/delay',headers=headers,json={'minutes':value}).status_code,200)
                    self.assertEqual(client.get('/api/state',headers=headers).json()['cleanup_minutes'],value)
                client.portal.call(main.app.state.store.set,'target',{'id':'parent','name':'/Media'})
                main.app.state.cloud.pages=AsyncMock(return_value=[{'fileId':'a','fileName':'movie','resType':1}])
                self.assertEqual(client.get('/api/clear/targets',headers=headers).json(),[{'id':'parent','name':'/Media'}])
                preview=client.post('/api/clear/preview',headers=headers,json={'id':'parent'}).json()
                self.assertEqual(client.post('/api/clear/'+preview['id']+'/confirm',headers=headers,json={}).status_code,200)
                self.assertEqual(client.get('/api/state',headers=headers).json()['directory_clear']['state'],'queued')
