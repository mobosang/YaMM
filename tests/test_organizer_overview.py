"""The local plan is a read-only projection, never a second execution queue."""
import asyncio
import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx

from app.main import app
from app.organizer import RETIRE_CONFLICT_ERROR
from app.organizer_local import overview
from tests.local_pack import Pack, SHOW, DEST


class LocalPlanTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.pack = Pack(Path(temp.name))
        self.addAsyncCleanup(self.pack.close)
        self.org, self.drive, self.store = self.pack.org, self.pack.drive, self.pack.store
        self.enterContext(patch.object(app.state, 'organizer', self.org, create=True))
        self.client = await self.enterAsyncContext(httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url='http://local', headers={'X-Sbtg-Client': 'web'}))

    async def view(self, **params):
        response = await self.client.get('/api/organizer/plan', params={'profile_id': 1, **params})
        self.assertEqual(response.status_code, 200, response.text)
        return response.json()

    async def run_scan(self):
        run_id = self.org.start(1)
        await self.org.execute_run(self.store.rows('SELECT * FROM organizer_runs WHERE id=?', (run_id,))[0])
        return run_id

    async def test_completed_plan_retains_counters_and_exact_destinations_without_drive_io(self):
        for ep in range(1, 4):
            self.drive.add(ep, 2160)
        run_id = await self.run_scan()
        counts = self.store.db.total_changes
        with patch.object(self.org, 'scan_drive', side_effect=AssertionError('plan must not access CD2')):
            result = await self.view()
            self.assertEqual(result['run']['id'], run_id)
            self.assertEqual(result['run']['state'], 'done')
            self.assertEqual(result['progress']['archived'], 3)
            self.assertEqual(result['progress']['throughput']['move_files'], 3)
            self.assertEqual(result['progress']['index']['indexed_entries'], 4)
            self.assertEqual(result['counts'], {'done': 3})
            self.assertEqual(len(result['items']), 1)
            item = result['items'][0]
            self.assertEqual((item['directory'], item['action'], item['count']), (SHOW, 'archive', 3))
            details = await self.view(view='files', directory=SHOW, action='archive', status='done')
            self.assertEqual(details['total'], 3)
            self.assertTrue(all(i['destination'].startswith(DEST + '/') for i in details['items']))
            self.assertNotIn('cd2_token', json.dumps(details))
            self.assertNotIn('optical_hash', json.dumps(details))
        self.assertEqual(self.store.db.total_changes, counts)

    async def test_snapshot_scope_search_filters_and_clamped_pagination(self):
        await self.run_scan()
        scope = self.store.rows('SELECT scope FROM organizer_trigger_state WHERE profile_id=1')[0]['scope']
        now = time.time()
        for i in range(65):
            self.store.execute("""INSERT INTO organizer_files
                (scope,source,file_id,size,modified,state,message,created,updated)
                VALUES (?,?,?,80,'','review','_Review%',?,?)""",
                (scope, f'{SHOW}/{i}/ep.mkv', str(i), now, now))
        self.store.execute("UPDATE organizer_files SET profile_id=2 WHERE file_id='1'")
        self.store.execute("UPDATE organizer_files SET scope='other' WHERE file_id='2'")
        self.store.execute("UPDATE organizer_files SET state='done',updated=1 WHERE file_id='3'")
        result = await self.view(q='_REVIEW%', status='attention', page=1000)
        self.assertEqual(result['total'], 62)
        self.assertEqual(result['page'], 3)
        self.assertEqual(len(result['items']), 12)
        self.assertEqual(result['counts'], {'review': 62})
        self.assertEqual((await self.view(q='NOT-FOUND'))['total'], 0)
        self.assertEqual((await self.view(view='files', directory=SHOW + '/6'))['total'], 1)
        self.assertEqual((await self.view(action='rename'))['total'], 0)
        self.assertEqual((await self.view(status='done'))['total'], 0)

    async def test_waiters_receipts_and_review_use_existing_action_boundary(self):
        for ep in range(1, 6):
            self.drive.add(ep, 2160)
        await self.run_scan()
        a, b, c, d, e = self.pack.rows().values()
        now = time.time()
        self.org.update(a['id'], state='review', plan='', message='未能识别')
        self.org.update(b['id'], state='review', cursor=0, message=RETIRE_CONFLICT_ERROR)
        self.org.update(c['id'], state='review', cursor=1, message=RETIRE_CONFLICT_ERROR)
        self.org.update(d['id'], state='uncertain', cursor=1)
        self.store.execute('UPDATE organizer_files SET retry_at=?,retry_count=3 WHERE id=?', (now+7200, d['id']))
        self.org.update(e['id'], state='waiting', plan='', depends_on_id=d['id'])
        profile = self.org.status(profile_id=1)['profile']
        self.assertEqual((profile['pending_count'], profile['receipt_count']), (2, 2))
        result = await self.view(view='files', status='attention')
        self.assertEqual(result['counts'], {'review': 2, 'receipts': 2, 'dependent': 1})
        items = {i['id']: i for i in result['items']}
        self.assertEqual(len(items), 4)
        self.assertEqual(items[d['id']]['action'], 'rename')
        self.assertEqual(items[d['id']]['retry_count'], 3)
        self.assertEqual(items[d['id']]['retry_at'], now+7200)
        waiters = await self.view(view='files', status='dependent')
        self.assertEqual(waiters['items'][0]['depends_on_id'], d['id'])
        for target, tab, count in [(a, 'pending', 1), (c, 'pending', 0), (d, 'receipts', 1)]:
            listing = await self.client.get('/api/organizer/review',
                params={'profile_id': 1, 'view': tab, 'job_id': target['id']})
            self.assertEqual(listing.json()['total'], count)
        self.assertEqual((await self.view(view='files', status='receipts'))['total'], 2)

    async def test_off_page_invalid_steps_count_once_without_parsing_waiters_or_history(self):
        first = self.drive.add(1, 2160)
        second = self.drive.add(2, 2160)
        await self.run_scan()
        row = self.pack.rows()[first.id]
        plan = json.loads(row['plan'])
        plan['steps'][-1]['retire'] = 'incorrect type'
        self.org.update(row['id'], state='moving', cursor=0, plan=json.dumps(plan))
        self.org.update(self.pack.rows()[second.id]['id'], state='uncertain', plan='{')
        with self.store.db as db:
            db.executemany("""INSERT INTO organizer_files
                (scope,source,file_id,size,modified,state,created,updated)
                VALUES (?,?,?,80,'','waiting',1,2)""",
                ((row['scope'], f'{SHOW}/extra/{i}.mkv', str(i)) for i in range(40)))
        with patch.object(overview, 'local_recovery_plan', wraps=overview.local_recovery_plan) as check:
            files = await self.view(view='files', page=1)
            self.assertEqual(check.call_count, 1)
        self.assertEqual(files['counts'], {'waiting': 40, 'invalid': 2})
        self.assertEqual(len(files['items']), 25)
        self.assertEqual({item['status'] for item in files['items']}, {'waiting'})
        groups = await self.view(directory=SHOW + '/extra', q='/13.mkv', status='waiting')
        self.assertEqual(groups['counts'], files['counts'])
        self.assertEqual(groups['items'][0]['count'], 1)
        bad = await self.view(status='attention', action='check')
        self.assertEqual(bad['items'][0]['count'], 2)

    async def test_no_validated_run_does_not_guess_previous_scope(self):
        self.assertEqual((await self.view())['total'], 0)
        self.drive.add(1, 2160)
        await self.run_scan()
        self.org.save({'source': '/光鸭云盘/other'})
        self.assertIsNone((await self.view())['run'])
        self.assertEqual((await self.view())['total'], 0)
        self.org.save({'organizer_strategy': 'pipeline'})
        self.assertEqual((await self.client.get('/api/organizer/plan?profile_id=1')).status_code, 400)

    async def test_route_is_read_only_and_validated(self):
        overflow = await self.client.get('/api/organizer/review', params={'profile_id': 2**63})
        self.assertEqual(overflow.status_code, 422)
        for params in ({'page': 0}, {'q': 'X'*201}, {'action': 'drop'}, {'status': 'allx'}, {'view': 'edit'}):
            response = await self.client.get('/api/organizer/plan', params={'profile_id': 1, **params})
            self.assertEqual(response.status_code, 422)
        self.assertEqual((await self.client.post('/api/organizer/plan?profile_id=1')).status_code, 405)
        self.assertEqual((await self.client.get('/api/organizer/plan?profile_id=99')).status_code, 400)

    async def test_invalid_saved_operation_does_not_replay_or_block_the_next_episode(self):
        first = self.drive.add(1, 2160)
        await self.run_scan()
        row = self.pack.rows()[first.id]
        self.org.update(row['id'], state='uncertain', cursor=1, plan='{"private":"raw-fragment"')
        second = self.drive.add(2, 2160)
        await self.run_scan()
        data = await self.view(view='files', status='attention')
        self.assertEqual(data['run']['state'], 'done')
        self.assertEqual(data['counts'], {'invalid': 1, 'done': 1})
        self.assertEqual(data['items'][0]['id'], row['id'])
        self.assertNotIn('raw-fragment', json.dumps(data))
        self.assertEqual(self.pack.rows()[first.id]['plan'], '{"private":"raw-fragment"')
        self.assertEqual(self.pack.rows()[second.id]['state'], 'done')
        self.assertEqual(len(self.drive.move_calls), 2)
        self.assertEqual(len(self.drive.rename_calls), 2)
        self.assertFalse(self.pack.deleted)
        self.assertFalse(next(r for r in self.org.recent_items(1) if r['id'] == row['id'])['retryable'])

    async def test_failure_before_validation_does_not_disguise_previous_results_as_live(self):
        self.drive.add(1, 2160)
        old = await self.run_scan()
        with patch.object(self.org, 'require_folder', side_effect=ValueError('源目录身份未核实')):
            failed = await self.run_scan()
        data = await self.view()
        self.assertEqual(data['run']['id'], old)
        self.assertEqual(data['attempt']['id'], failed)
        self.assertEqual(data['attempt']['state'], 'failed')
        self.assertEqual(data['attempt']['message'], '源目录身份未核实')
        self.assertEqual(data['counts'], {'done': 1})

    async def test_broken_counters_do_not_hide_queue_or_expose_saved_fields(self):
        self.drive.add(1, 2160)
        run_id = await self.run_scan()
        row = next(iter(self.pack.rows().values()))
        self.org.update(row['id'], state='review', plan='')
        for key in [run_id, {}, 2**80]:
            self.store.execute('UPDATE organizer_trigger_state SET local_progress=? WHERE profile_id=1',
                               (json.dumps({'run_id': key, 'index': 'private-fragment'}),))
            data = await self.view(view='files')
            self.assertIsNone(data['progress'])
            self.assertEqual(data['items'][0]['id'], row['id'])
            self.assertNotIn('private-fragment', json.dumps(data))

    async def test_empty_steps_cannot_trigger_successful_archive_handoff(self):
        self.drive.add(1, 2160)
        await self.run_scan()
        row = next(iter(self.pack.rows().values()))
        plan = {**json.loads(row['plan']), 'steps': [], 'quality': 'broken'}
        self.org.update(row['id'], state='planned', cursor=0, plan=json.dumps(plan))
        await self.run_scan()
        self.assertEqual((await self.view())['counts'], {'invalid': 1})
        self.assertEqual(self.org.recent_items(1)[0]['state'], 'planned')
        self.assertFalse(self.pack.deleted)

    async def test_paused_and_resumed_plan_keeps_the_same_run_and_totals(self):
        for ep in range(1, 6):
            self.drive.add(ep, 2160)
        self.drive.after = lambda: self.org.stop(1, pause=True)
        run_id = await self.run_scan()
        paused = await self.view()
        self.assertEqual(paused['run']['state'], 'paused')
        self.assertEqual(paused['counts'], {'planned': 5})
        self.assertEqual(paused['items'][0]['action'], 'rename')
        self.assertEqual(paused['progress']['throughput']['move_files'], 5)
        self.drive.after = None
        self.assertEqual(await self.run_scan(), run_id)
        completed = await self.view()
        self.assertEqual(completed['counts'], {'done': 5})
        self.assertEqual(completed['progress']['throughput']['move_files'], 5)
        self.assertEqual(completed['progress']['archived'], 5)
        self.assertEqual(len(self.drive.batches), 1)

    async def test_active_progress_is_read_during_write_without_waiting_for_gate(self):
        self.drive.add(1, 2160)
        entered, proceed = asyncio.Event(), asyncio.Event()
        move = self.org.move_candidate

        async def wait(ctx, member, queue):
            entered.set()
            await proceed.wait()
            return await move(ctx, member, queue)

        with patch.object(self.org, 'move_candidate', side_effect=wait):
            worker = asyncio.create_task(self.run_scan())
            try:
                await asyncio.wait_for(entered.wait(), 3)
                data = await asyncio.wait_for(self.view(), 3)
                self.assertEqual(data['run']['state'], 'running')
                self.assertEqual(data['progress']['scanned'], 1)
                self.assertEqual(data['counts'], {'waiting': 1})
                self.assertFalse(self.drive.move_calls)
            finally:
                proceed.set()
                await worker

    async def test_retry_deadline_hold_and_read_failure_never_mutate_queue(self):
        for ep in range(1, 3):
            self.drive.add(ep, 2160)
        await self.run_scan()
        a, b = self.pack.rows().values()
        self.org.update(a['id'], state='waiting', cursor=0, plan='')
        self.store.execute('UPDATE organizer_files SET retry_at=?,retry_count=2 WHERE id=?',
                           (time.time()+600, a['id']))
        held = {**json.loads(b['plan']), 'receipt_hold': True}
        self.org.update(b['id'], state='uncertain', cursor=1, plan=json.dumps(held))
        changes = self.store.db.total_changes
        with patch('app.main.plan_page', side_effect=sqlite3.OperationalError('private filename')):
            response = await self.client.get('/api/organizer/plan?profile_id=1')
            self.assertEqual(response.status_code, 503)
            self.assertNotIn('private filename', response.text)
        result = await self.view(status='attention', view='files')
        self.assertEqual(result['counts'], {'deferred': 1, 'receipts': 1})
        self.assertTrue(next(i for i in result['items'] if i['id'] == b['id'])['held'])
        self.assertEqual(changes, self.store.db.total_changes)

    async def test_next_run_keeps_unresolved_items_without_recounting_old_successes(self):
        for ep in range(1, 3):
            self.drive.add(ep, 2160)
        await self.run_scan()
        first, second = self.pack.rows().values()
        self.org.update(first['id'], state='review', plan='', message='请核对')
        await self.run_scan()
        data = await self.view(view='files')
        self.assertEqual(data['counts'], {'review': 1})
        self.assertEqual(data['progress']['archived'], 0)
        self.assertEqual(data['items'][0]['id'], first['id'])
        self.assertEqual(self.pack.rows()[second['file_id']]['state'], 'done')
