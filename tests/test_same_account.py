import asyncio
import tempfile
import unittest
from unittest.mock import AsyncMock

from app.cloud import Cloud, CloudError
from app.store import Store
from app.worker import Worker


class ReauthorizeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.store = Store(directory.name)
        self.addCleanup(self.store.db.close)
        self.cloud = Cloud(self.store)
        self.addAsyncCleanup(self.cloud.http.aclose)
        self.worker = Worker(self.store, self.cloud)
        self.token = dict(access_token='fixture', refresh_token='fixture', sub='account-a')
        self.cloud.save_token(self.token, new_session=True)
        self.owner = self.store.get('cloud_cache_owner')
        self.jid = self.store.enqueue(dict(share_id='share', url='fixture', code=''),
                                      dict(id=None, target_id=None, target_name=None), 0)

    def job(self):
        return self.store.rows('SELECT * FROM jobs WHERE id=?', (self.jid,))[0]

    async def test_same_subject_qr_keeps_owner_and_native_binding(self):
        self.store.set('nova_cd2_compat', {'_native_owner': self.owner})
        self.cloud.expire_login()
        self.cloud.raw = AsyncMock(return_value=dict(self.token, access_token='renewed'))
        self.assertEqual(await self.cloud.poll_qr('fixture'), 'authorized')
        self.assertEqual(self.store.get('cloud_cache_owner'), self.owner)
        self.assertTrue(self.worker.transfer_owner_matches(self.job()))
        self.assertEqual(self.store.get('nova_cd2_compat')['_native_owner'], self.owner)
        self.assertFalse(self.cloud.login_expired)

    async def test_refresh_omitting_sub_retains_known_identity(self):
        self.cloud.raw = AsyncMock(return_value=dict(access_token='fresh', refresh_token='r'))
        await self.cloud.token(force=True)
        self.assertEqual(self.store.get('cloud_token')['sub'], 'account-a')
        self.cloud.save_token(self.token, new_session=True)
        self.assertEqual(self.store.get('cloud_cache_owner'), self.owner)

    async def test_refresh_subject_change_rejected(self):
        self.cloud.raw = AsyncMock(return_value=dict(self.token, sub='different'))
        with self.assertRaises(CloudError):
            await self.cloud.token(force=True)
        self.assertTrue(self.cloud.login_expired)
        self.assertEqual(self.store.get('cloud_token')['sub'], 'account-a')

    async def test_switch_or_unverified_identity_keeps_old_jobs_isolated(self):
        for sub in ('account-b', None, '', ' ', 123, 'account-a ', 'account-a'):
            self.cloud.save_token(dict(self.token, sub=sub), new_session=True)
            self.assertNotEqual(self.store.get('cloud_cache_owner'), self.owner)
            self.assertFalse(self.worker.transfer_owner_matches(self.job()))
            self.assertEqual(self.job()['transfer_owner'], self.owner)

    async def test_login_failure_before_submission_recovers_once(self):
        self.cloud.expire_login()
        self.cloud.share_size = AsyncMock(side_effect=CloudError('expired', login=True))
        self.cloud.submit = AsyncMock()
        await self.worker.process(self.job())
        self.cloud.submit.assert_not_called()
        self.cloud.save_token(self.token, new_session=True)
        self.assertEqual(self.job()['status'], 'queued')
        self.cloud.share_size = AsyncMock(return_value=1024)
        self.cloud.prepare = AsyncMock(return_value=('access', ['id'], 'title'))
        self.cloud.submit.return_value = 'receipt'
        await self.worker.process(self.job())
        self.cloud.save_token(self.token, new_session=True)
        self.cloud.submit.assert_awaited_once()
        self.assertEqual(self.job()['status'], 'submitted')
        self.assertEqual(self.job()['remote_task'], 'receipt')

    async def test_restart_waits_for_scan_and_polls_existing_receipt_only(self):
        self.store.update_job(self.jid, status='submitted', remote_task='receipt')
        self.cloud.expire_login()
        restarted = Cloud(self.store)
        self.addAsyncCleanup(restarted.http.aclose)
        self.assertTrue(restarted.login_expired)
        restarted.task = AsyncMock(return_value=True)
        restarted.submit = AsyncMock()
        restarted.save_token(self.token, new_session=True)
        await Worker(self.store, restarted).process(self.job())
        restarted.task.assert_awaited_once_with('receipt')
        restarted.submit.assert_not_called()
        self.assertEqual(self.job()['status'], 'success')

    async def test_partial_transfer_is_not_resumed_on_scan(self):
        self.store.update_job(self.jid, cleanup_folder='partial')
        self.cloud.expire_login()
        self.cloud.share_size = AsyncMock(side_effect=CloudError('expired', login=True))
        await self.worker.process(self.job())
        self.cloud.save_token(self.token, new_session=True)
        self.assertEqual(self.job()['status'], 'failed')

    async def test_folder_preview_is_scoped_to_owner(self):
        self.cloud.pages = AsyncMock(side_effect=[['a'], ['b']])
        self.assertEqual(await self.cloud.history_files('root'), ['a'])
        self.cloud.save_token(self.token, new_session=True)
        self.assertEqual(await self.cloud.history_files('root'), ['a'])
        self.cloud.save_token(dict(self.token, sub='b'), new_session=True)
        self.assertEqual(await self.cloud.history_files('root'), ['b'])

    async def test_never_replay_uncertain_discarded_or_manual_failures(self):
        for status in ('uncertain','success','failed','discarded'):
            self.store.update_job(self.jid, status=status, error='not a login failure')
            self.cloud.save_token(self.token, new_session=True)
            self.assertEqual(self.job()['status'], status)

    async def test_simultaneous_unauthorized_rechecks_token_inside_lock(self):
        ready = asyncio.Event()
        count = 0

        async def raw(url, payload, token=''):
            nonlocal count
            if not token:
                count += 1
                await asyncio.sleep(0)
                return dict(self.token, access_token='fresh')
            if token == 'fixture':
                if ready.is_set():
                    raise CloudError('expired', login=True)
                ready.set()
                await asyncio.sleep(0)
                raise CloudError('expired', login=True)
            return {'data': 'ok'}

        self.cloud.raw = raw
        await asyncio.gather(*(self.cloud.call('/example', {}) for _ in range(2)))
        self.assertEqual(count, 1)

    async def test_refresh_explicit_invalid_subject_cannot_replace_login(self):
        for invalid in (None, ''):
            self.cloud.save_token(self.token, new_session=True)
            self.cloud.raw = AsyncMock(return_value=dict(self.token, sub=invalid))
            with self.assertRaises(CloudError):
                await self.cloud.token(force=True)
            self.assertTrue(self.cloud.login_expired)
            self.assertEqual(self.store.get('cloud_token')['sub'], 'account-a')
