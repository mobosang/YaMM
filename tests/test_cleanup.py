import json
import tempfile
import asyncio
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import httpx
from fastapi.testclient import TestClient
from app.cloud import Cloud, CloudError, TaskFailed, API, DOWNLOAD_API
from app.cleanup import history_preview, queue_history, transferred_targets, file_spec
from app.store import Store
from app.worker import Worker


class CleanupTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(self.tmp.name)
        self.cloud = Cloud(self.store)
        self.cloud.share_size = AsyncMock(return_value=1_000_000_000)
        self.worker = Worker(self.store, self.cloud)
        self.source = {'id': 1, 'target_id': 'parent', 'target_name': '/Media'}

    async def asyncTearDown(self):
        await self.cloud.http.aclose()
        self.store.db.close()
        self.tmp.cleanup()

    def enqueue(self, key='one'):
        self.store.enqueue({'share_id': key, 'url': 'https://www.guangyapan.com/s/'+key, 'code': ''}, self.source, 1, 'Example (2026)')

    def job(self):
        return self.store.rows('SELECT * FROM jobs WHERE id=1')[0]

    def due(self):
        self.store.set('auto_cleanup', True)
        self.enqueue()
        self.store.update_job(1, status='success', completed_at=time.time()-3601,
                              cleanup_folder='own-folder', cleanup_name='sbtg-test',
                              cleanup_manifest='[]', cleanup_state='pending')
        self.cloud.cleanup_manifest = AsyncMock(return_value='[]')
        self.cloud.delete_cleanup_folder = AsyncMock(return_value='delete-task')

    async def test_worker_alternates_due_retries_and_receipt_checks_without_starvation(self):
        self.store.set('cloud_token',{'access_token':'test-only'})
        self.worker.directory_clear.step=AsyncMock(return_value=False)
        self.worker.cleanup_due=AsyncMock()
        cases = [
            ([('submitted',10),('submitted',20),('queued',200),('queued',300),('queued',400),('queued',500),('queued',2000)],
             [2,0,3,1,4,5]),
            ([('submitted',10),('queued',2000),('submitted',20)],[0,2]),
        ]
        for jobs, expected in cases:
            with self.subTest(jobs=jobs):
                self.store.execute('DELETE FROM jobs')
                for i,(status,next_at) in enumerate(jobs):
                    self.enqueue(str(i))
                    jid=self.store.rows('SELECT id FROM jobs WHERE share_id=?',(str(i),))[0]['id']
                    self.store.update_job(jid,status=status,next_at=next_at)
                processed=[]
                async def process(job):
                    processed.append(int(job['share_id']))
                    self.store.update_job(job['id'],status='success')
                async def sleep(_):
                    if len(processed)>=len(expected):
                        raise asyncio.CancelledError()
                self.worker.process=AsyncMock(side_effect=process)
                with patch('app.worker.time.time',return_value=1000),patch('app.worker.asyncio.sleep',side_effect=sleep):
                    with self.assertRaises(asyncio.CancelledError):
                        await self.worker.run()
                self.assertEqual(processed,expected)
                self.assertEqual(len(self.store.rows("SELECT id FROM jobs WHERE status='queued'")),1)

    async def test_cleanup_interval_changes_apply_without_restart(self):
        self.store.set('cloud_token',{'access_token':'test-only'})
        self.worker.directory_clear.step=AsyncMock(return_value=False)
        clock=[0]
        checks=[]
        async def cleanup():
            checks.append(clock[0])
        async def sleep(_):
            clock[0]+=1
            if clock[0]==1:self.store.set('cleanup_interval_seconds',600)
            if clock[0]==6:self.store.set('cleanup_interval_seconds',5)
            if clock[0]==7:self.store.set('cleanup_interval_seconds',30)
            if clock[0]==12:raise asyncio.CancelledError()
        self.worker.cleanup_due=AsyncMock(side_effect=cleanup)
        with patch('app.worker.time.monotonic',side_effect=lambda:clock[0]),patch('app.worker.asyncio.sleep',side_effect=sleep):
            with self.assertRaises(asyncio.CancelledError):
                await self.worker.run()
        self.assertEqual(checks,[0,6])

    async def test_default_and_legacy_are_never_scheduled(self):
        self.enqueue()
        self.store.update_job(1, status='success')
        self.store.set('auto_cleanup', True)
        self.enqueue('two')
        self.assertEqual(self.job()['cleanup_enabled'], 0)
        self.assertIsNone(self.job()['completed_at'])
        self.cloud.delete_cleanup_folder = AsyncMock()
        await self.worker.cleanup_due()
        self.cloud.delete_cleanup_folder.assert_not_awaited()
        self.assertEqual(self.store.rows('SELECT cleanup_enabled FROM jobs WHERE id=2')[0]['cleanup_enabled'], 1)

    async def test_direct_destination_and_success_clock_not_submission_or_updated(self):
        self.store.set('auto_cleanup', True)
        self.enqueue()
        self.cloud.prepare = AsyncMock(return_value=('access', ['source-file'], 'Title', [{'fileId':'source-file','fileName':'movie','resType':1,'fileSize':10}]))
        self.cloud.create_cleanup_folder = AsyncMock(return_value='own-folder')
        self.cloud.pages = AsyncMock(side_effect=[[], [{'fileId':'owned','fileName':'movie','resType':1,'fileSize':10}], [{'fileId':'owned','fileName':'movie','resType':1,'fileSize':10}]])
        self.cloud.submit = AsyncMock(return_value='transfer-task')
        self.cloud.task = AsyncMock(return_value=True)
        await self.worker.process(self.job())
        self.cloud.submit.assert_awaited_once_with('access', ['source-file'], 'parent')
        self.assertIsNone(self.job()['completed_at'])
        with patch('app.worker.time.time', return_value=10000):
            await self.worker.process(self.job())
        self.assertEqual(self.job()['completed_at'], 10000)
        self.store.update_job(1, resource_name='New title')
        self.assertEqual(self.job()['completed_at'], 10000)
        self.assertEqual(self.job()['cleanup_state'], 'pending')
        self.assertEqual(self.job()['cleanup_folder'], '')
        self.cloud.create_cleanup_folder.assert_not_awaited()
        self.cloud.pages = AsyncMock(return_value=[{'fileId':'owned','fileName':'movie','resType':1,'fileSize':10}])
        self.cloud.delete_cleanup_targets = AsyncMock(return_value='delete-task')
        await self.worker.cleanup_due()
        self.cloud.delete_cleanup_targets.assert_awaited_once_with(['owned'])

    async def test_destination_transient_reads_retry_but_never_submit_on_failure(self):
        self.store.set('auto_cleanup',True)
        self.enqueue()
        self.cloud.prepare=AsyncMock(return_value=('access',['source'],'Title',[]))
        self.cloud.pages=AsyncMock(side_effect=httpx.ReadTimeout('secret-url'))
        self.cloud.submit=AsyncMock(return_value='task')
        for expected in ('queued','queued','failed'):
            await self.worker.process(self.job())
            self.assertEqual(self.job()['status'],expected)
            self.assertIn('核对保存目录失败',self.job()['error'])
            self.assertNotIn('secret',self.job()['error'])
        self.assertEqual(self.job()['attempts'],3)
        self.cloud.submit.assert_not_awaited()
        self.store.update_job(1,status='queued',attempts=0)
        self.cloud.pages.side_effect=CloudError('光鸭服务繁忙',retryable=True)
        await self.worker.process(self.job())
        self.assertEqual(self.job()['status'],'queued')
        self.cloud.pages.side_effect=None
        self.cloud.pages.return_value=[]
        await self.worker.process(self.job())
        self.cloud.submit.assert_awaited_once_with('access',['source'],'parent')

    async def test_destination_login_and_protocol_failures_keep_specific_reason(self):
        self.store.set('auto_cleanup',True)
        self.enqueue()
        self.cloud.prepare=AsyncMock(return_value=('access',['source'],'Title',[]))
        self.cloud.submit=AsyncMock()
        for error in (CloudError('光鸭登录失效，请重新扫码',login=True),CloudError('文件分页返回重复 ID')):
            self.store.update_job(1,status='queued',attempts=0)
            self.cloud.pages=AsyncMock(side_effect=error)
            await self.worker.process(self.job())
            self.assertEqual(self.job()['status'],'failed')
            self.assertIn(str(error),self.job()['error'])
        self.cloud.submit.assert_not_awaited()

    async def test_direct_mapping_excludes_existing_and_unrelated_resources(self):
        source={'fileId':'source','fileName':'movie','resType':1,'fileSize':10}
        new={**source,'fileId':'owned'}
        unrelated={**source,'fileId':'unrelated','fileName':'other'}
        plan={'source':[file_spec(source)],'before':[]}
        self.assertEqual([x['id'] for x in transferred_targets(plan,[new,unrelated])],['owned'])
        with self.assertRaises(ValueError):
            transferred_targets({**plan,'before':[file_spec(new)]},[new])
        with self.assertRaises(ValueError):
            transferred_targets(plan,[new,{**new,'fileId':'duplicate'}])

    async def test_age_boundary_and_restart_poll_never_resubmits(self):
        self.due()
        self.store.update_job(1, completed_at=10000)
        with patch('app.worker.time.time', return_value=13599):
            await self.worker.cleanup_due()
        self.cloud.delete_cleanup_folder.assert_not_awaited()
        with patch('app.worker.time.time', return_value=13600):
            await self.worker.cleanup_due()
        self.assertEqual(self.job()['cleanup_state'], 'submitted')
        self.store.db.close()
        self.store = Store(self.tmp.name)
        self.worker = Worker(self.store, self.cloud)
        self.cloud.task = AsyncMock(return_value=True)
        await self.worker.cleanup_due()
        self.assertEqual(self.job()['cleanup_state'], 'done')
        self.assertEqual(self.job()['status'], 'success')
        self.cloud.delete_cleanup_folder.assert_awaited_once_with('own-folder')

    async def test_cleanup_progress_tracks_preflight_submission_and_confirmed_completion(self):
        self.due()
        async def checking(*args):
            progress=self.store.cleanup_progress(self.worker.current_cleanup_id)
            self.assertEqual(progress['current']['phase'],'checking')
            self.assertIsNone(progress['last'])
            self.assertIsNone(progress['next'])
            return '[]'
        async def deleting(*args):
            self.assertEqual(self.store.cleanup_progress(self.worker.current_cleanup_id)['current']['phase'],'deleting')
            return 'receipt'
        self.cloud.cleanup_manifest.side_effect=checking
        self.cloud.delete_cleanup_folder.side_effect=deleting
        await self.worker.cleanup_due()
        self.assertIsNone(self.worker.current_cleanup_id)
        self.assertIsNone(self.job()['cleanup_completed_at'])
        self.assertEqual(self.store.cleanup_progress()['current']['phase'],'submitted')
        self.store.update_job(1,cleanup_next=0)
        async def polling(*args):
            self.assertEqual(self.store.cleanup_progress(self.worker.current_cleanup_id)['current']['phase'],'polling')
            return True
        self.cloud.task=AsyncMock(side_effect=polling)
        await self.worker.cleanup_due()
        self.assertIsNotNone(self.job()['cleanup_completed_at'])
        self.assertIsNone(self.worker.current_cleanup_id)
        self.assertEqual(self.store.cleanup_progress()['last']['id'],1)
        self.assertIsNone(self.store.cleanup_progress()['current'])

    async def test_cancelled_cleanup_does_not_leave_stale_current_resource(self):
        self.due()
        self.cloud.cleanup_manifest.side_effect=asyncio.CancelledError()
        with self.assertRaises(asyncio.CancelledError):
            await self.worker.cleanup_due()
        self.assertIsNone(self.worker.current_cleanup_id)
        self.assertEqual(self.job()['cleanup_state'],'pending')
        self.cloud.delete_cleanup_folder.assert_not_awaited()

    async def test_pause_blocks_due_delete_and_resume_uses_original_time(self):
        self.due()
        self.store.set('auto_cleanup', False)
        await self.worker.cleanup_due()
        self.cloud.delete_cleanup_folder.assert_not_awaited()
        self.store.set('auto_cleanup', True)
        await self.worker.cleanup_due()
        self.cloud.delete_cleanup_folder.assert_awaited_once()

    async def test_pause_during_preflight(self):
        self.due()
        async def checking(*args):
            self.store.set('auto_cleanup', False)
            return '[]'
        self.cloud.cleanup_manifest.side_effect = checking
        await self.worker.cleanup_due()
        self.cloud.delete_cleanup_folder.assert_not_awaited()

    async def test_increased_delay_during_preflight_stops_delete(self):
        self.due()
        async def checking(*args):
            self.store.set('cleanup_minutes',600)
            return '[]'
        self.cloud.cleanup_manifest.side_effect=checking
        await self.worker.cleanup_due()
        self.cloud.delete_cleanup_folder.assert_not_awaited()

    async def test_due_cleanup_accepts_reduced_snapshot_without_replacing_it(self):
        self.due()
        before = [['own-folder','one',1,'ep1',10,None,None,None],
                  ['own-folder','two',1,'ep2',20,None,None,None]]
        original = json.dumps([json.dumps(before)])
        self.store.update_job(1, cleanup_targets=json.dumps([{'id':'own-folder','name':'series'}]),
                              cleanup_manifest=original)
        self.cloud.pages = AsyncMock(return_value=[{'fileId':'own-folder','fileName':'series','resType':2}])
        self.cloud.cleanup_manifest = AsyncMock(return_value=json.dumps(before[1:]))
        self.cloud.delete_cleanup_targets = AsyncMock(return_value='delete-task')
        await self.worker.cleanup_due()
        self.assertEqual(self.job()['cleanup_state'], 'submitted')
        self.assertEqual(self.job()['cleanup_manifest'], original)
        self.cloud.delete_cleanup_targets.assert_awaited_once_with(['own-folder'])

    async def test_changed_or_unreadable_tree_blocks_delete(self):
        self.due()
        for result in ('new content', CloudError('missing')):
            self.store.update_job(1, cleanup_state='pending')
            self.cloud.cleanup_manifest = AsyncMock(return_value=result) if isinstance(result, str) else AsyncMock(side_effect=result)
            await self.worker.cleanup_due()
            self.assertEqual(self.job()['cleanup_state'], 'blocked')
        self.cloud.delete_cleanup_folder.assert_not_awaited()

    async def test_transient_read_failure_defers_without_deleting(self):
        self.due()
        for error in (httpx.ReadTimeout('secret-url'), CloudError('busy', retryable=True)):
            self.store.update_job(1, cleanup_state='pending', cleanup_next=0)
            self.cloud.cleanup_manifest.side_effect = error
            await self.worker.cleanup_due()
            self.assertEqual(self.job()['cleanup_state'], 'pending')
            self.assertGreater(self.job()['cleanup_next'], time.time() + 290)
            self.assertNotIn('secret', self.job()['cleanup_error'])
            self.cloud.cleanup_manifest.reset_mock()
            await self.worker.cleanup_due()
            self.cloud.cleanup_manifest.assert_not_awaited()
        self.cloud.cleanup_manifest.side_effect = None
        self.store.update_job(1, cleanup_next=0)
        await self.worker.cleanup_due()
        self.cloud.delete_cleanup_folder.assert_awaited_once()

    async def test_missing_target_and_changed_snapshot_are_distinct(self):
        self.due()
        self.cloud.cleanup_manifest.side_effect = ValueError('missing')
        await self.worker.cleanup_due()
        self.assertIn('不存在', self.job()['cleanup_error'])
        self.store.update_job(1, cleanup_state='pending')
        self.cloud.cleanup_manifest.side_effect = None
        self.cloud.cleanup_manifest.return_value = 'changed'
        await self.worker.cleanup_due()
        self.assertIn('快照不同', self.job()['cleanup_error'])
        self.cloud.delete_cleanup_folder.assert_not_awaited()

    async def test_timeout_never_retries_and_crash_recovers_uncertain(self):
        self.due()
        self.cloud.delete_cleanup_folder.side_effect = httpx.ReadTimeout('secret-url')
        await self.worker.cleanup_due()
        await self.worker.cleanup_due()
        self.assertEqual(self.job()['cleanup_state'], 'uncertain')
        self.assertNotIn('secret', self.job()['cleanup_error'])
        self.cloud.delete_cleanup_folder.assert_awaited_once()
        self.store.update_job(1, cleanup_state='deleting')
        self.store.db.close()
        self.store = Store(self.tmp.name)
        self.assertEqual(self.job()['cleanup_state'], 'uncertain')

    async def test_delete_progress_errors_keep_task_and_terminal_failure_stops(self):
        self.due()
        await self.worker.cleanup_due()
        self.cloud.task = AsyncMock(side_effect=httpx.ReadTimeout('timeout'))
        await self.worker.cleanup(self.job())
        self.assertEqual(self.job()['cleanup_state'], 'submitted')
        self.cloud.task = AsyncMock(side_effect=TaskFailed('failed'))
        await self.worker.cleanup(self.job())
        self.assertEqual(self.job()['cleanup_state'], 'blocked')
        self.cloud.delete_cleanup_folder.assert_awaited_once()

    async def test_manifest_recursive_and_moved_root_rejected(self):
        self.cloud.folders = AsyncMock(return_value=[{'id': 'owned', 'name': 'sbtg-test'}])
        self.cloud.pages = AsyncMock(side_effect=[
            [{'fileId': 'child', 'fileName': 'series', 'resType': 2}],
            [{'fileId': 'episode', 'fileName': 'e01.mkv', 'resType': 1, 'fileSize': 5}]])
        manifest = await self.cloud.cleanup_manifest('parent', 'owned', 'sbtg-test')
        self.assertIn('episode', manifest)
        self.cloud.folders.return_value = []
        with self.assertRaises(CloudError):
            await self.cloud.cleanup_manifest('parent', 'owned', 'sbtg-test')

    async def test_delete_request_no_401_retry_and_redacts_unknown_receipt(self):
        self.cloud.token = AsyncMock(return_value='token')
        self.cloud.raw = AsyncMock(side_effect=CloudError('expired', login=True))
        with self.assertRaises(CloudError):
            await self.cloud.delete_cleanup_folder('owned')
        self.cloud.raw.assert_awaited_once_with(API+'/file/delete_file', {'fileIds': ['owned']}, 'token')
        self.cloud.raw = AsyncMock(return_value={'data': {}})
        with self.assertRaises(CloudError):
            await self.cloud.delete_cleanup_folder('owned')

    async def test_native_delete_checks_owner_on_admission(self):
        self.store.set('cloud_cache_owner', 'old')
        self.cloud.token = AsyncMock(return_value='token')
        self.cloud._raw = AsyncMock()
        with patch('app.cloud._yield_to_playback', side_effect=lambda: self.store.set('cloud_cache_owner', 'new')):
            with self.assertRaisesRegex(CloudError, '账号已切换'):
                await self.cloud.delete_cleanup_targets(['16'], expected_owner='old')
        self.cloud._raw.assert_not_awaited()

    async def test_native_quotas_count_starts_per_endpoint_without_a_post_response_gap(self):
        clock = 100.75
        sent = []

        async def advance(seconds):
            nonlocal clock
            clock += seconds

        async def send(url, payload, token):
            sent.append(clock)

        self.cloud._raw = send
        limits = {API+'/file/get_file_list': 5, API+'/get_task_status': 5, DOWNLOAD_API: 2,
                  **{API+'/file/'+op: 2 for op in ('get_file_detail', 'create_dir', 'move_file', 'rename')}}
        with patch('app.cloud.time', SimpleNamespace(monotonic=lambda: clock)), \
                patch('app.cloud.asyncio.sleep', advance):
            for url, limit in limits.items():
                with self.subTest(url=url):
                    sent.clear()
                    start = clock
                    for i in range(limit+1):
                        await self.cloud.raw(url, {}, probe=i == 1)
                        clock += .0625
                    self.assertEqual(len(sent), limit+1)
                    for i, stamp in enumerate(sent):
                        self.assertAlmostEqual(stamp, start+i/(.9*limit))
                    rate = self.cloud.native_rates()[url.rsplit('/', 1)[1]]
                    self.assertEqual(rate['peak'], limit)
                    self.assertEqual(rate['target'], .9*limit)
                    self.assertEqual(rate['endpoint_ms'], round((1/.9 - limit*.0625)*1000))
            start = clock
            for _ in range(5):
                await self.cloud.raw(API+'/restore_share', {})
            self.assertEqual(clock, start)
            self.assertIsNone(self.cloud.native_rates()['restore_share']['limit'])
            self.assertEqual(self.cloud.native_rates()['restore_share']['calls'], 5)

    async def test_native_rate_display_uses_independent_rolling_limits_without_sending(self):
        from app.cloud import NATIVE_QPS
        self.cloud._raw = AsyncMock(return_value={})
        clock = 20.
        with patch('app.cloud.time', SimpleNamespace(monotonic=lambda: clock)):
            for url in NATIVE_QPS:
                await self.cloud.raw(url, {})
            rates = self.cloud.native_rates()
            self.assertEqual({k: v['limit'] for k, v in rates.items()}, dict(
                get_file_list=5, get_task_status=5, get_file_detail=2, create_dir=2,
                move_file=2, rename=2, get_res_download_url=2))
            self.assertTrue(all(v['qps'] == 1 for v in rates.values()))
            clock += .6
            await self.cloud.raw(DOWNLOAD_API, {})
            self.assertEqual(self.cloud.native_rates()['get_res_download_url']['qps'], 2)
            clock += .4
            current = self.cloud.native_rates()
            self.assertEqual(current['get_res_download_url']['qps'], 1)
            self.assertEqual(sum(v['qps'] for v in current.values()), 1)
            self.assertEqual(self.cloud._raw.await_count, 8)
            clock += 60
            self.assertFalse(any(v['calls'] or v['peak'] for v in self.cloud.native_rates().values()))
            rate = self.cloud.native_rates()['get_file_detail']
            self.assertEqual(rate['sources'], {})
            self.assertEqual(rate['source_totals'], {'other': 1})

    async def test_detail_sources_isolated_per_task_and_count_only_admitted_starts(self):
        from collections import Counter
        from app.organizer_metrics import detail_subject, detail_work, measuring
        url = API + '/file/get_file_detail'
        self.cloud._raw = AsyncMock(return_value={})
        metrics = Counter()

        async def call(name, directory, *, reject=False):
            async with detail_work(name):
                with detail_subject('strm', directory):
                    await asyncio.sleep(0)
                    veto = Mock(side_effect=ValueError('owner changed')) if reject else None
                    await self.cloud.raw(url, {'fileId': 'private-id'}, before_send=veto)

        with patch('app.cloud._NativeTurn.delay', return_value=0):
            with measuring(metrics):
                await asyncio.gather(call('probe', True), call('retained', False))
                with self.assertRaises(ValueError):
                    await call('recycle', False, reject=True)
            with detail_subject('strm', False):
                await self.cloud.raw(url, {'fileId': 'private-id'})
        self.assertEqual(metrics, {'detail_probe_dir': 1, 'detail_retained_file': 1})
        rate = self.cloud.native_rates()['get_file_detail']
        self.assertEqual(rate['sources'], {'probe_dir': 1, 'retained_file': 1, 'strm_file': 1})
        self.assertEqual(rate['calls'], sum(rate['sources'].values()))

    async def test_concurrent_native_starts_have_independent_budgets(self):
        from app.cd2 import wait_guangya_send
        from app.cloud import NATIVE_QPS
        from scripts.benchmark_organizer_local import rolling_peak
        starts = []

        async def send(url, payload, token):
            starts.append((url, time.monotonic()))

        async def other():
            await wait_guangya_send()
            starts.append(('other', time.monotonic()))

        self.cloud._raw = send
        await asyncio.gather(*(self.cloud.raw(url, {}, probe=i % 2 == 1)
                               for url, limit in NATIVE_QPS.items() for i in range(limit + 1)), other())
        for url, limit in NATIVE_QPS.items():
            times = [t for endpoint, t in starts if endpoint == url]
            self.assertEqual(len(times), limit + 1)
            self.assertLessEqual(rolling_peak(times), limit)
            self.assertTrue(all(b-a >= 1/(limit*.9)-.002 for a, b in zip(times, times[1:])))
        self.assertGreater(rolling_peak([t for _, t in starts]), 5)

    async def test_player_can_overtake_queued_page_despite_cd2_load(self):
        from app.cd2 import wait_guangya_send
        starts = []

        async def send(url, label, token):
            starts.append((label, sum(job.done() for job in others)))

        self.cloud._raw = send
        await wait_guangya_send()
        others = [asyncio.create_task(wait_guangya_send()) for _ in range(3)]
        page = asyncio.create_task(self.cloud.raw(API+'/file/get_file_list', 'page', probe=True))
        await asyncio.sleep(0)
        await self.cloud.raw(DOWNLOAD_API, 'play')
        await asyncio.gather(*others, page)
        self.assertEqual([label for label, _ in starts], ['play', 'page'])
        self.assertLess(starts[0][1], len(others))

    async def test_overtaken_probe_rechecks_signing_window_before_sending(self):
        sent = []

        async def send(url, label, token):
            sent.append((label, time.monotonic()))

        self.cloud._raw = send
        await self.cloud.raw(DOWNLOAD_API, 'first')
        probe = asyncio.create_task(self.cloud.raw(DOWNLOAD_API, 'probe', probe=True))
        await asyncio.sleep(0)
        await self.cloud.raw(DOWNLOAD_API, 'play')
        await probe
        self.assertEqual([label for label, _ in sent], ['first', 'play', 'probe'])
        self.assertGreaterEqual(sent[2][1] - sent[0][1], .999)

    async def test_quota_sleep_and_slow_http_do_not_block_other_urls(self):
        url = API + '/file/get_file_detail'
        release, started = asyncio.Event(), asyncio.Event()
        sent = []

        async def send(url, label, token):
            sent.append(label)
            if label == 'slow':
                started.set()
                await release.wait()

        self.cloud._raw = send
        with patch('app.cloud._yield_to_playback'):
            slow = asyncio.create_task(self.cloud.raw(url, 'slow'))
            await asyncio.wait_for(started.wait(), 1)
            self.assertTrue(self.cloud.busy())
            await asyncio.wait_for(self.cloud.raw(url, 'second'), 1)
            pending = asyncio.create_task(self.cloud.raw(url, 'third'))
            await asyncio.sleep(0)
            await asyncio.wait_for(self.cloud.raw(DOWNLOAD_API, 'play'), .5)
            await asyncio.wait_for(self.cloud.raw(API+'/file/get_file_list', 'page'), .5)
            self.assertEqual(sent, ['slow', 'second', 'play', 'page'])
            pending.cancel()
            release.set()
            await asyncio.gather(slow, pending, return_exceptions=True)
        self.assertFalse(self.cloud.busy())

    async def test_signing_window_shared_by_probe_player_and_prefetch(self):
        sent = []
        async def send(url, label, token):
            sent.append((label, time.monotonic()))
        self.cloud._raw = send
        with patch('app.cloud._yield_to_playback'):
            await self.cloud.raw(DOWNLOAD_API, 'pre', prefetch=True)
            async with self.cloud.request_lock:
                pending = [asyncio.create_task(self.cloud.raw(DOWNLOAD_API, i, probe=i == 0)) for i in range(4)]
                await asyncio.sleep(0)
            await asyncio.wait_for(asyncio.gather(*pending), 4)
        self.assertEqual([label for label, _ in sent], ['pre', 1, 2, 3, 0])
        for i in range(2, len(sent)):
            self.assertGreaterEqual(sent[i][1] - sent[i-2][1], .999)
        self.assertFalse(self.cloud.busy())

    async def test_reselect_at_send_time_and_bound_ordinary_wait(self):
        clock = 100.0
        sent = []

        async def send(url, label, token):
            nonlocal clock
            sent.append((label, clock))
            clock += .5

        self.cloud._raw = send
        with patch('app.cloud.time', SimpleNamespace(monotonic=lambda: clock)):
            await self.cloud.raw('background', 'first')
            async with self.cloud.request_lock:
                waiting = [asyncio.create_task(self.cloud.raw('background', 'b1'))]
                for url, label in [('background', 'b2'), (DOWNLOAD_API, 'p1'), (DOWNLOAD_API, 'p2'),
                                   (DOWNLOAD_API, 'p3'), (API+'/get_task_status', 'r1'), (API+'/get_task_status', 'r2')]:
                    waiting.append(asyncio.create_task(self.cloud.raw(url, label)))
                await asyncio.sleep(0)
            await asyncio.wait_for(asyncio.gather(*waiting), 2)
        self.assertEqual([k for k, _ in sent], ['first','r1','p1','b1','r2','p2','b2','p3'])
        self.assertEqual([at for _, at in sent], [100 + .5*i for i in range(8)])

    async def test_cancel_pacing_and_queued_playback_release_the_next_turn(self):
        timed = asyncio.Event()
        yield_loop = asyncio.sleep
        sleeps = []
        clock = 100

        async def delay(seconds):
            nonlocal clock
            sleeps.append(seconds)
            if len(sleeps) <= 2:
                timed.set()
                await asyncio.Event().wait()
            clock += seconds

        self.cloud.next_request_at = 160
        self.cloud._raw = AsyncMock(return_value='ok')
        with patch('app.cloud.time', SimpleNamespace(monotonic=lambda: clock)), patch('app.cloud.asyncio.sleep', delay):
            first = asyncio.create_task(self.cloud.raw('background', {}))
            await timed.wait()
            signing = asyncio.create_task(self.cloud.raw(DOWNLOAD_API, {}))
            last = asyncio.create_task(self.cloud.raw('next', {}))
            await yield_loop(0)
            signing.cancel()
            first.cancel()
            await asyncio.gather(first, signing, return_exceptions=True)
            self.assertEqual(await asyncio.wait_for(last, 2), 'ok')
            # Check the synthetic deadline against the same clock, even on a newly booted host.
            self.assertFalse(self.cloud.busy())
        self.cloud._raw.assert_awaited_once_with('next', {}, '')
        self.assertEqual(sleeps, [60, 60, 60])
        self.assertFalse(self.cloud.request_lock.locked())

    async def test_rate_limit_only_cools_the_affected_endpoint_without_retry(self):
        self.cloud.http.post = AsyncMock(return_value=httpx.Response(429, headers={'Retry-After': '120'}))
        with patch('app.cloud.time', SimpleNamespace(monotonic=lambda: 100)):
            with self.assertRaises(CloudError):
                await self.cloud.raw(API+'/file/get_file_list', {})
            self.assertEqual(self.cloud.native_rates()['get_file_list']['retry_in'], 120)
            self.assertEqual(self.cloud.signing_ready_at, 0)
            self.cloud._raw = AsyncMock(return_value={})
            await self.cloud.raw(DOWNLOAD_API, {})
            self.cloud._raw.assert_awaited_once()
        self.cloud.http.post.assert_awaited_once()

    async def test_history_preview_is_read_only_candidates_not_authority(self):
        self.enqueue()
        self.store.update_job(1, status='success')
        self.store.execute('UPDATE jobs SET created=? WHERE id=1', (time.time()-7201,))
        before = self.job()
        self.cloud.pages = AsyncMock(return_value=[{'fileId': 'candidate', 'fileName': 'Example (2026)', 'resType': 2},
                                                  {'fileId': 'unrelated', 'fileName': 'Other', 'resType': 2}])
        result = await history_preview(self.store, self.cloud)
        await history_preview(self.store, self.cloud)
        self.cloud.pages.assert_awaited_once()
        self.assertEqual([x['id'] for x in result['items'][0]['candidates']], ['candidate'])
        self.assertEqual(self.job(), before)

    async def test_legacy_age_gate_and_file_cleanup(self):
        self.enqueue()
        self.store.update_job(1, status='success')
        self.cloud.pages = AsyncMock(return_value=[{'fileId':'legacy-file','fileName':'Example (2026)','resType':1,'fileSize':10}])
        self.store.execute('UPDATE jobs SET created=10000 WHERE id=1')
        with patch('app.cleanup.time.time', return_value=13599):
            with self.assertRaises(ValueError):
                await queue_history(self.store,self.cloud,1,'legacy-file','Example (2026)')
        self.cloud.pages.assert_not_awaited()
        with patch('app.cleanup.time.time', return_value=13600):
            await queue_history(self.store,self.cloud,1,'legacy-file','Example (2026)')
        self.assertIsNone(self.job()['completed_at'])
        self.store.set('auto_cleanup',True)
        self.cloud.delete_cleanup_folder=AsyncMock(return_value='task')
        await self.worker.cleanup_due()
        self.cloud.delete_cleanup_folder.assert_awaited_once_with('legacy-file')

    async def test_legacy_duplicate_target_and_failed_job_rejected(self):
        self.enqueue()
        self.enqueue('two')
        self.store.execute("UPDATE jobs SET status='success',created=1")
        self.cloud.pages=AsyncMock(return_value=[{'fileId':'same','fileName':'Example (2026)','resType':1}])
        await queue_history(self.store,self.cloud,1,'same','Example (2026)')
        with self.assertRaises(ValueError):
            await queue_history(self.store,self.cloud,2,'same','Example (2026)')
        self.store.update_job(2,status='failed')
        with self.assertRaises(ValueError):
            await queue_history(self.store,self.cloud,2,'same','Example (2026)')

    async def test_young_history_preview_does_not_access_cloud(self):
        self.enqueue()
        self.store.update_job(1,status='success')
        self.cloud.history_files=AsyncMock()
        result=await history_preview(self.store,self.cloud)
        self.assertFalse(result['items'][0]['eligible'])
        self.cloud.history_files.assert_not_awaited()

    async def test_not_due_never_reads_cloud(self):
        self.due()
        self.store.update_job(1, completed_at=time.time())
        for _ in range(3):
            await self.worker.cleanup_due()
        self.cloud.cleanup_manifest.assert_not_awaited()
        self.cloud.delete_cleanup_folder.assert_not_awaited()

    async def test_directory_pagination_stops_at_total_including_full_final_page(self):
        for count in (100,200,201):
            with self.subTest(count=count):
                rows=[{'fileId':str(i),'fileName':str(i),'resType':1} for i in range(count)]
                pages=[{'total':count,'list':rows[i:i+100]} for i in range(0,count,100)]
                self.cloud.call=AsyncMock(side_effect=pages+[{'total':count}])
                self.assertEqual(await self.cloud.pages('/file/get_file_list',{'parentId':'parent'}),rows)
                self.assertEqual(self.cloud.call.await_count,len(pages))
                self.assertEqual([call.args[1]['page'] for call in self.cloud.call.call_args_list],list(range(len(pages))))

    async def test_full_destination_page_does_not_prevent_transfer(self):
        self.store.set('auto_cleanup',True)
        self.enqueue()
        self.cloud.prepare=AsyncMock(return_value=('access',['source'],'Title',
                                      [{'fileId':'source','fileName':'movie','resType':2}]))
        rows=[{'fileId':str(i),'fileName':str(i),'resType':2} for i in range(100)]
        self.cloud.call=AsyncMock(side_effect=[{'total':100,'list':rows},{'total':100}])
        self.cloud.submit=AsyncMock(return_value='task')
        await self.worker.process(self.job())
        self.assertEqual(self.job()['status'],'submitted')
        self.cloud.call.assert_awaited_once()
        self.cloud.submit.assert_awaited_once_with('access',['source'],'parent')

    async def test_empty_directory_protocol_and_unknown_schema(self):
        for body in ({}, {'total':0}, {'total':0,'list':None}, {'list':None}, {'files':None}, {'list':[]}):
            self.cloud.call=AsyncMock(return_value=body)
            self.assertEqual(await self.cloud.pages('/file/get_file_list',{}),[])
        for body in ({'unexpected':'schema'}, {'total':1}, {'total':1,'list':None}, {'total':0,'hasMore':True}):
            self.cloud.call=AsyncMock(return_value=body)
            with self.assertRaises(CloudError):
                await self.cloud.pages('/file/get_file_list',{})
        self.cloud.call=AsyncMock(return_value={})
        with self.assertRaises(CloudError):
            await self.cloud.pages('/get_share_page_files_list',{},cursor_mode=True)

    async def test_history_queue_handles_nested_empty_object_response(self):
        self.enqueue()
        self.store.execute("UPDATE jobs SET status='success',created=1")
        self.cloud.call=AsyncMock(side_effect=[
            {'total':1,'list':[{'fileId':'series','fileName':'Example (2026)','resType':2}]},
            {'total':1,'list':[{'fileId':'empty-child','fileName':'Extras','resType':2}]},
            {}])
        self.cloud.delete_cleanup_folder=AsyncMock()
        await queue_history(self.store,self.cloud,1,'series','Example (2026)')
        self.assertEqual(self.job()['cleanup_state'],'pending')
        self.assertIn('empty-child',self.job()['cleanup_manifest'])
        self.cloud.delete_cleanup_folder.assert_not_awaited()

    async def test_retry_old_empty_folder_saves_directly_to_selected_parent(self):
        self.store.set('auto_cleanup',True)
        self.enqueue()
        self.store.update_job(1,cleanup_folder='existing',cleanup_name='sbtg-existing')
        self.cloud.prepare=AsyncMock(return_value=('access',['source'],'Title',[]))
        self.cloud.call=AsyncMock(side_effect=[
            {'list':[{'fileId':'existing','fileName':'sbtg-existing','resType':2}]},
            {},
            {'list':[{'fileId':'existing','fileName':'sbtg-existing','resType':2}]}])
        self.cloud.create_cleanup_folder=AsyncMock()
        self.cloud.submit=AsyncMock(return_value='task')
        await self.worker.process(self.job())
        self.cloud.create_cleanup_folder.assert_not_awaited()
        self.cloud.submit.assert_awaited_once_with('access',['source'],'parent')

    async def test_retry_does_not_merge_with_partial_transfer(self):
        self.due()
        self.store.update_job(1, status='queued')
        self.cloud.prepare = AsyncMock(return_value=('access', ['source'], 'Title', []))
        self.cloud.submit = AsyncMock()
        await self.worker.process(self.job())
        self.cloud.submit.assert_not_awaited()
        self.assertEqual(self.job()['status'], 'failed')


class CleanupWebTests(unittest.TestCase):
    def test_settings_and_history_without_real_accounts(self):
        from app import main
        with tempfile.TemporaryDirectory() as tmp, patch.object(main, 'DATA', Path(tmp)):
            with TestClient(main.app) as client:
                headers = {'X-Sbtg-Client': 'web'}
                self.assertFalse(client.get('/api/state', headers=headers).json()['auto_cleanup'])
                self.assertEqual(client.post('/api/cleanup/settings', headers=headers, json={'enabled': True}).status_code, 200)
                self.assertTrue(client.get('/api/state', headers=headers).json()['auto_cleanup'])
                self.assertEqual(client.get('/api/cleanup/history', headers=headers).json()['items'], [])
                self.assertEqual(client.get('/api/cleanup/history?page=0', headers=headers).status_code, 422)
