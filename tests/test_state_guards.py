"""State-machine counterexamples. All network and drive operations use local fixtures."""
import asyncio
from dataclasses import replace
import json
import sqlite3
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import httpx
from fastapi.testclient import TestClient

from app.cloud import Cloud, CloudError
from app.directory_clear import DirectoryClear
from app.strm_queue import enqueue_paths
from app.worker import Worker
from tests import test_organizer as org, test_strm as st


class OrganizerGuards(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = org.OrganizerTests.asyncSetUp
    tmdb_route = org.OrganizerTests.tmdb_route
    native_cloud = org.OrganizerTests.native_cloud

    def file(self):
        return self.store.rows('SELECT * FROM organizer_files')[0]

    async def uncertain_move(self):
        self.scan.save({'stable_seconds': 0})
        path = org.SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(path, 'same')
        self.drive.fail_before = path
        await self.scan.scan()
        self.assertEqual(self.file()['state'], 'uncertain')
        return path

    async def remove_plan(self):
        cloud = self.native_cloud()
        path = org.SOURCE + '/selected.mp4'
        self.drive.add(path, 'selected')
        scope = org.organizer_scope(self.scan.config(), self.drive.entries[org.SOURCE], 1)
        row = self.scan.discover(scope, self.drive.entries[path])
        self.scan.update(row['id'], state='review')
        record = self.scan.review_records(1, 1, '')['items'][0]
        await self.scan.queue_review_action(row['id'], 1, 'remove', record['updated'])
        return cloud

    async def test_sm01_stop_external_does_not_schedule(self):
        self.scan.save({'mode': 'external'})
        self.scan.stop(1)
        self.assertIsNone(self.store.rows('SELECT next_scan FROM organizer_profiles')[0]['next_scan'])

    async def test_sm01_finish_after_mode_switch(self):
        self.scan.start(1)

        async def change(*args, **kwargs):
            self.scan.save({'mode': 'external'})

        self.scan.scan = change
        await self.scan.execute_run(self.scan.ready_run())
        self.assertIsNone(self.store.rows('SELECT next_scan FROM organizer_profiles')[0]['next_scan'])

    async def test_sm01_stale_due_external_keeps_scheduler_alive(self):
        self.scan.save({'mode': 'external'})
        self.store.execute('UPDATE organizer_profiles SET next_scan=0')
        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(self.scan.run(), .1)
        self.assertIsNone(self.store.rows('SELECT next_scan FROM organizer_profiles')[0]['next_scan'])

    async def test_sm02_modified_drift_does_not_repeat_move(self):
        path = await self.uncertain_move()
        await self.scan.scan()
        self.drive.entries[path] = replace(self.drive.entries[path], modified='time2')
        await self.scan.scan()
        self.assertEqual(len([w for w in self.drive.writes if w[0] == 'move']), 1)
        self.assertEqual(len(self.store.rows('SELECT id FROM organizer_files')), 1)

    async def test_sm03_settings_skip_does_not_charge_backoff(self):
        await self.uncertain_move()
        self.scan.save({'wash': True})
        with patch.object(self.scan, 'applying_entries', wraps=self.scan.applying_entries) as check:
            await self.scan.scan()
            check.assert_not_awaited()
            self.assertEqual(self.file()['retry_count'], 0)
            self.scan.save({'wash': False})
            await self.scan.scan()
            check.assert_awaited()
            self.assertEqual(self.file()['retry_count'], 1)

    async def test_sm05_missing_unsent_batch_returns_to_review(self):
        cloud = await self.remove_plan()
        row = self.file()
        plan = json.loads(row['plan'])
        plan['steps'][0].update(clear_id='missing', owner='owner')
        self.scan.update(row['id'], state='moving', plan=json.dumps(plan))
        await self.scan.apply(self.drive, self.file(), self.scan.config())
        cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertEqual(self.file()['state'], 'review')

    async def test_sm05_legacy_queued_batch_is_actionable(self):
        cloud = await self.remove_plan()
        row = self.file()
        plan = json.loads(row['plan'])
        plan['steps'][0].update(clear_id='old', owner='owner')
        self.scan.update(row['id'], state='uncertain', plan=json.dumps(plan))
        with self.store.db:
            self.scan.directory_clear.queue_files('old', 'parent', '/', [{'id': 'selected'}], None)
        await self.scan.apply(self.drive, self.file(), self.scan.config())
        self.assertTrue(self.scan.can_review_action(self.file()))
        self.assertEqual(self.store.rows('SELECT state FROM directory_clears')[0]['state'], 'blocked')
        cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_sm05_rollback_before_send_leaves_no_orphan(self):
        cloud = await self.remove_plan()
        self.store.execute("""CREATE TRIGGER abort_claim BEFORE INSERT ON directory_clear_claims
            BEGIN SELECT RAISE(ABORT, 'crash'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, 'crash'):
            await self.scan.apply(self.drive, self.file(), self.scan.config())
        self.assertEqual(self.file()['state'], 'planned')
        self.assertNotIn('clear_id', self.file()['plan'])
        for table in ('directory_clears', 'directory_clear_parts', 'directory_clear_claims'):
            self.assertFalse(self.store.rows(f'SELECT * FROM {table}'))
        cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_sm05_lost_task_is_held_without_polling(self):
        cloud = await self.remove_plan()
        cloud.delete_cleanup_targets.side_effect = TimeoutError()
        await self.scan.apply(self.drive, self.file(), self.scan.config())
        self.assertEqual(self.file()['state'], 'uncertain')
        with patch.object(self.scan, 'apply', wraps=self.scan.apply) as apply:
            await self.scan.scan()
            apply.assert_not_awaited()
        self.assertIn('人工', self.file()['message'])
        cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_sm05_stale_snapshot_cannot_reopen_completed_recycle(self):
        cloud = await self.remove_plan()
        stale = self.file()
        await self.scan.apply(self.drive, stale, self.scan.config())
        self.assertEqual(self.file()['state'], 'retired')
        with self.assertRaisesRegex(ValueError, '回收步骤已变化'):
            await self.scan.apply(self.drive, stale, self.scan.config())
        self.assertEqual(self.file()['state'], 'retired')
        cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_sm06_submitted_receipt_survives_source_change(self):
        cloud = await self.remove_plan()
        cloud.task.side_effect = [False, True]
        await self.scan.apply(self.drive, self.file(), self.scan.config())
        self.assertEqual(self.store.rows('SELECT state FROM directory_clear_parts')[0]['state'], 'submitted')
        self.store.execute('UPDATE directory_clear_parts SET next_at=0')
        self.scan.save({'source': org.SOURCE + '2'})
        await self.scan.directory_clear.step()
        self.assertEqual(self.store.rows('SELECT state FROM directory_clear_parts')[0]['state'], 'done')
        self.assertEqual(self.file()['state'], 'retired')
        cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_sm06_detached_receipt_waits_for_owner_and_due_time(self):
        cloud = await self.remove_plan()
        cloud.task.side_effect = [False, False, True]
        await self.scan.apply(self.drive, self.file(), self.scan.config())
        self.store.execute('UPDATE directory_clear_parts SET next_at=0')
        self.scan.save({'source': org.SOURCE + '2'})
        self.store.set('cloud_cache_owner', 'other')
        await self.scan.directory_clear.step()
        self.assertEqual(cloud.task.await_count, 1)
        self.store.set('cloud_cache_owner', 'owner')
        await self.scan.directory_clear.step()
        await self.scan.directory_clear.step()
        self.assertEqual(cloud.task.await_count, 2)
        self.store.execute('UPDATE directory_clear_parts SET next_at=0')
        await self.scan.directory_clear.step()
        self.assertEqual(self.file()['state'], 'retired')
        cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_sm19_unconfirmed_move_blocks_profile_delete(self):
        await self.uncertain_move()
        self.scan.create('B', {})
        with self.assertRaisesRegex(ValueError, '回执'):
            self.scan.delete(1)
        self.assertEqual(self.file()['state'], 'uncertain')


class TransferGuards(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = org.OrganizerTests.asyncSetUp
    tmdb_route = org.OrganizerTests.tmdb_route

    def queue(self):
        return self.store.enqueue(dict(share_id='share', url='local', code=''),
                                  dict(target_id=None, target_name=None, id=1), 0)

    def job(self):
        return self.store.rows('SELECT * FROM jobs')[0]

    def transfer(self):
        return SimpleNamespace(share_size=AsyncMock(return_value=125),
                               prepare=AsyncMock(return_value=('ok', ['id'], 'item')),
                               submit=AsyncMock(return_value='task'))

    async def test_sm07_old_refresh_cannot_replace_qr_login(self):
        cloud = Cloud(self.store)
        self.addAsyncCleanup(cloud.http.aclose)
        started, finish = asyncio.Event(), asyncio.Event()
        self.store.set('cloud_cache_owner', 'first')
        self.store.set('cloud_token', dict(access_token='old', refresh_token='refreshOld', expires_at=0))

        async def raw(url, data, token=''):
            if data.get('grant_type') == 'refresh_token':
                return {'access_token': 'oldNew', 'refresh_token': 'refreshed'}
            started.set()
            await finish.wait()
            return {'access_token': 'second', 'refresh_token': 'refreshB', 'expires_in': 3600}

        cloud._raw = raw
        login = asyncio.create_task(cloud.poll_qr('fixture'))
        await started.wait()
        refresh = asyncio.create_task(cloud.token())
        await asyncio.sleep(0)
        finish.set()
        await login
        await refresh
        self.assertNotEqual(self.store.get('cloud_cache_owner'), 'first')
        self.assertEqual(self.store.get('cloud_token')['access_token'], 'second')

    async def test_sm08_uncertain_auto_cleanup_blocks_clear(self):
        self.store.set('target', dict(id='parent', name='/parent'))
        self.store.set('auto_cleanup', True)
        job = self.queue()
        manifest = json.dumps([json.dumps(['file', 'name', 1, 1, 0, 'sha'])])
        self.store.update_job(job, status='success', completed_at=1, cleanup_state='pending',
                              cleanup_targets='[{"id":"file"}]', cleanup_manifest=manifest)
        self.store.claim_cleanup(job, ['file'])
        cloud = SimpleNamespace(history_cache={}, operation_lock=asyncio.Lock(),
                                pages=AsyncMock(return_value=[dict(id='file', name='A', resType=1, size=1)]),
                                delete_cleanup_targets=AsyncMock(side_effect=[httpx.ReadTimeout('fixture'), 'task']))
        clear = DirectoryClear(self.store, cloud)
        worker = Worker(self.store, cloud, directory_clear=clear)
        with patch('app.worker.targets_manifest', new=AsyncMock(return_value=manifest)):
            await worker.cleanup(self.job())
        self.assertEqual(self.job()['cleanup_state'], 'uncertain')
        with self.assertRaisesRegex(ValueError, '回执'):
            await clear.preview('parent')
        cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_sm08_claim_after_confirm_blocks_send(self):
        self.store.set('target', dict(id='parent', name='/parent'))
        job = self.queue()
        cloud = SimpleNamespace(operation_lock=asyncio.Lock(), history_cache={},
                                pages=AsyncMock(return_value=[dict(id='file', name='A', resType=1, size=1)]),
                                delete_cleanup_targets=AsyncMock(return_value='task'))
        clear = DirectoryClear(self.store, cloud)
        preview = await clear.preview('parent')
        clear.confirm(preview['id'])
        self.store.claim_cleanup(job, ['file'])
        self.store.update_job(job, status='success', cleanup_state='uncertain')
        await clear.step()
        self.assertEqual(self.store.rows('SELECT state FROM directory_clears')[0]['state'], 'blocked')
        self.assertEqual(self.store.rows('SELECT job_id FROM cleanup_claims')[0]['job_id'], job)
        cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_sm18_queued_transfer_cannot_cross_account(self):
        self.store.set('cloud_cache_owner', 'A')
        self.queue()
        self.store.set('cloud_cache_owner', 'B')
        cloud = self.transfer()
        await Worker(self.store, cloud).process(self.job())
        cloud.submit.assert_not_awaited()
        self.assertEqual(self.job()['status'], 'failed')
        self.assertIn('账号', self.job()['error'])

    async def test_sm18_switch_in_prepare_preserves_quota(self):
        self.store.set('cloud_cache_owner', 'A')
        self.queue()
        cloud = self.transfer()

        async def switch(*args):
            self.store.set('cloud_cache_owner', 'B')
            return 'access', ['id'], 'title'

        cloud.prepare.side_effect = switch
        await Worker(self.store, cloud).process(self.job())
        cloud.submit.assert_not_awaited()
        self.assertFalse(self.store.rows('SELECT * FROM daily_transfer_usage'))

    async def test_sm18_auth_retry_never_uses_other_account(self):
        cloud = Cloud(self.store)
        self.addAsyncCleanup(cloud.http.aclose)
        self.store.set('cloud_cache_owner', 'A')

        async def token(force=False, *, stale_token=None):
            if force or stale_token is not None:
                self.store.set('cloud_cache_owner', 'B')
            return self.store.get('cloud_cache_owner')

        cloud.token = token
        cloud.raw = AsyncMock(side_effect=CloudError('expired', login=True))
        with self.assertRaisesRegex(CloudError, '账号'):
            await cloud.submit('access', ['id'], '')
        cloud.raw.assert_awaited_once()

    async def test_sm20_old_confirmation_cannot_authorize_next_timeout(self):
        job = self.queue()
        cloud = self.transfer()
        cloud.submit.side_effect = httpx.ReadTimeout('fixture')
        worker = Worker(self.store, cloud)
        await worker.process(self.job())
        self.store.retry_jobs([job], True)
        await worker.process(self.job())
        with self.assertRaisesRegex(ValueError, '确认'):
            self.store.retry_jobs([job], True)
        self.assertEqual(self.job()['status'], 'uncertain')
        self.assertEqual(cloud.submit.await_count, 2)

    async def test_sm20_reused_wall_clock_does_not_revive_confirmation(self):
        job = self.queue()
        cloud = self.transfer()
        cloud.submit.side_effect = httpx.ReadTimeout('fixture')
        worker = Worker(self.store, cloud)
        with patch('app.store.time.time', return_value=1800000000.0):
            await worker.process(self.job())
            tag = self.store.retry_tag([self.job()])
            self.store.retry_jobs([job], True, expected=tag)
            await worker.process(self.job())
            with self.assertRaisesRegex(ValueError, '确认'):
                self.store.retry_jobs([job], True, expected=tag)

    async def test_sm20_batch_validation_is_atomic(self):
        first = self.queue()
        other = self.store.enqueue(dict(share_id='other', url='local', code=''),
                                   dict(target_id=None, target_name=None, id=1), 0)
        self.store.update_job(first, status='uncertain')
        self.store.update_job(other, status='failed')
        tag = self.store.retry_tag(self.store.actionable_jobs(versioned=True))
        self.store.retry_jobs([first], True)
        self.store.update_job(first, status='uncertain')
        with self.assertRaisesRegex(ValueError, '确认'):
            self.store.retry_jobs([other, first], True, expected=tag)
        self.assertEqual(len(self.store.actionable_jobs()), 2)
        fresh = self.store.retry_tag(self.store.actionable_jobs(versioned=True))
        self.assertEqual(self.store.retry_jobs([other, first], True, expected=fresh), 2)


class RetryGuards(unittest.TestCase):
    def test_sm20_reject_stale_single_and_batch_allow_fresh(self):
        from app import main
        with tempfile.TemporaryDirectory() as tmp, patch.object(main, 'DATA', Path(tmp)), TestClient(main.app) as client:
            client.headers['X-Sbtg-Client'] = 'web'
            store = main.app.state.store

            def timeout():
                store.update_job(1, status='submitting')
                store.update_job(1, status='uncertain')

            client.portal.call(lambda: store.enqueue(dict(share_id='test', url='local', code=''),
                                                     dict(target_id=None, target_name=None, id=1), 0))
            client.portal.call(timeout)
            single = '/api/jobs/1/retry'
            batch = '/api/jobs/retry-batch'
            preview = '/api/jobs/retry-preview'
            body = {'confirm_uncertain': True}
            old = client.get(preview).headers.get('etag', '')
            self.assertTrue(old)
            self.assertEqual(client.post(single, json=body, headers={'If-Match': old}).status_code, 200)
            client.portal.call(timeout)
            self.assertEqual(client.post(single, json=body, headers={'If-Match': old}).status_code, 409)
            self.assertEqual(client.post(batch, json=dict(body, ids=[1]), headers={'If-Match': old}).status_code, 409)
            fresh = client.get(preview).headers['etag']
            self.assertNotEqual(old, fresh)
            result = client.post(batch, json=dict(body, ids=[1]), headers={'If-Match': fresh})
            self.assertEqual(result.json()['retried'], 1)


class PushGuard(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = st.StrmTests.asyncSetUp
    upstream = st.StrmTests.upstream
    scan = st.StrmTests.scan

    async def test_sm17_missing_child_survives_parent_push(self):
        await self.check_delayed_listing(time.time())

    async def test_sm17_backlogged_child_needs_exact_followup(self):
        await self.check_delayed_listing(time.time() - 120)

    async def check_delayed_listing(self, archived_at):
        self.strm.save(self.settings.model_copy(update={'mode': 'push'}), self.plan)
        path, parent = st.SOURCE + '/' + st.FILE, st.SOURCE + '/' + st.MOVIE
        item = self.drive.records.pop(path)
        with self.store.db as db:
            db.execute("""INSERT INTO organizer_files(scope,source,file_id,size,modified,state,destination,created,updated,profile_id)
                          VALUES('s','/in','file-id',100000,'1','done',?,0,?,1)""", (path, archived_at))
            enqueue_paths(db, self.plan, st.SOURCE, [path, parent], 0)
        await self.scan(paths=[parent])
        self.assertIn(path, self.strm.pending.get(self.plan, {}))
        self.assertGreater(self.strm.pending[self.plan][path], 0)
        self.store.execute('UPDATE strm_push_pending SET due=0')
        self.drive.records[path] = item
        await self.scan(paths=[path])
        self.assertNotIn(path, self.strm.pending.get(self.plan, {}))
        self.assertEqual(len(self.store.rows('SELECT * FROM strm_items')), 1)
