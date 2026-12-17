import asyncio
import json
import sqlite3
import time
import unittest
from dataclasses import replace
from unittest.mock import AsyncMock, patch

from app.cd2 import DriveError, Entry
from app.cd2_pb2 import FileSystemChange as Change
from app.organizer import ApplyResult, Organizer, organizer_scope
from tests import test_organizer as fixtures
from tests.test_organizer import SOURCE, ARCHIVE


MOVIE = '哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'


class OrganizerTriggersTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.OrganizerTests.asyncSetUp
    tmdb_route = fixtures.OrganizerTests.tmdb_route
    guangya_worker = fixtures.OrganizerTests.guangya_worker
    transfer_job = fixtures.OrganizerTests.transfer_job

    def events(self):
        return self.store.rows('SELECT * FROM organizer_changes ORDER BY path')

    def send(self, path, reason='push', when=None):
        with self.store.db:
            self.scan.triggers.enqueue(1, path, reason, time.time() if when is None else when)

    async def execute(self):
        self.assertTrue(self.scan.schedule_due(time.time()))
        queued = self.scan.ready_run()
        self.assertIsNotNone(queued)
        await self.scan.execute_run(queued)
        result = self.store.rows('SELECT * FROM organizer_runs WHERE id=?', (queued['id'],))[0]
        self.assertEqual(result['state'], 'done', result)
        return result

    def restart(self):
        self.scan = Organizer(self.store, asyncio.Lock(), drive=lambda *_: self.drive, http=self.tmdb)
        self.addAsyncCleanup(self.scan.close)

    async def test_folder_vanishing_between_parent_listing_and_descent_does_not_block_other_events(self):
        self.scan.save({'full_scan': False, 'merge_seconds': 0, 'stable_seconds': 0})
        folder = SOURCE + '/stale'
        self.drive.add_folder(folder)
        self.drive.add(SOURCE + '/' + MOVIE, 'movie')
        self.send(folder)
        self.send(SOURCE + '/' + MOVIE)
        children = self.drive.children

        async def vanished(path, refresh=False):
            if path == folder:
                raise DriveError('gone', operation='GetSubFiles', grpc_code='NOT_FOUND')
            return await children(path, refresh=refresh)

        with patch.object(self.drive, 'children', side_effect=vanished):
            await self.execute()
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files'), [{'state': 'done'}])
        self.assertFalse(self.store.rows('SELECT * FROM organizer_scan_checkpoints'))
        self.assertFalse(any(folder in write for write in self.drive.writes))

    async def test_push_wakes_scheduler_with_full_scan_off(self):
        self.scan.save({'full_scan': False, 'merge_seconds': 0, 'stable_seconds': 0})
        path = SOURCE + '/' + MOVIE
        self.drive.add(path, 'movie')
        subscribed = asyncio.Event()
        produce = asyncio.Event()

        async def events():
            subscribed.set()
            await produce.wait()
            yield Change(path=path)
            await asyncio.Event().wait()

        self.drive.changes = events
        await fixtures.OrganizerTests.start_scheduler(self)
        await asyncio.wait_for(subscribed.wait(), 2)
        self.assertFalse(self.store.rows('SELECT id FROM organizer_runs'))
        produce.set()

        async def finished():
            while not self.store.rows("SELECT id FROM organizer_runs WHERE state='done'"):
                await asyncio.sleep(.01)

        await asyncio.wait_for(finished(), 3)
        self.assertEqual(self.store.rows('SELECT trigger FROM organizer_runs'), [{'trigger': 'push'}])
        self.assertEqual(self.store.rows('SELECT file_id,state FROM organizer_files'), [{'file_id': 'movie', 'state': 'done'}])
        self.assertFalse(self.events())

    async def test_cancelled_queue_does_not_immediately_requeue_while_waiting_for_cloud(self):
        self.scan.save({'full_scan': False, 'merge_seconds': 0})
        self.send(SOURCE + '/x.mkv')
        self.assertTrue(self.scan.schedule_due(time.time()))
        self.scan.stop(1, queued_run_id=self.scan.ready_run()['id'])
        self.assertFalse(self.scan.schedule_due(time.time()))
        self.assertTrue(self.events())
        self.assertTrue(self.scan.schedule_due(time.time() + 61))

    async def test_interrupted_manual_scan_with_full_disabled_does_not_strand_new_arrivals(self):
        self.scan.save({'full_scan': False, 'merge_seconds': 0, 'stable_seconds': 0})
        rid = self.scan.start(1)
        with patch.object(self.scan, 'scan', side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.scan.execute_run(self.scan.ready_run())
        self.send(SOURCE + '/another.mkv')
        self.restart()
        self.assertTrue(self.scan.schedule_due(time.time() + 61))
        self.assertEqual(self.scan.ready_run()['id'], rid)

    async def test_push_before_transfer_receipt_does_not_trigger_second_root_reconciliation(self):
        worker = self.guangya_worker()
        self.scan.save({'full_scan': False, 'merge_seconds': 0, 'stable_seconds': 0})
        root = self.scan.config()['source']
        self.drive.add(root + '/' + MOVIE, 'confirmed')
        jid = self.transfer_job('push-first')
        self.store.update_job(jid, status='submitted', remote_task='remote')
        self.store.execute('INSERT INTO organizer_transfer_hints VALUES (?,?)', (jid, json.dumps([MOVIE])))
        self.send(root + '/' + MOVIE)
        self.assertTrue(self.scan.schedule_due(time.time()))
        self.assertIsNone(self.scan.ready_run())
        worker.cloud.task = AsyncMock(return_value=True)
        await worker.process(self.store.rows('SELECT * FROM jobs WHERE id=?', (jid,))[0])
        await self.scan.execute_run(self.scan.ready_run())
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files'), [{'state': 'done'}])
        self.assertFalse(self.events())
        self.assertFalse(self.scan.schedule_due(time.time() + 120))

    def test_incremental_and_polling_use_same_per_profile_cd2_limit(self):
        self.scan.save({'poll_trigger': True, 'cd2_request_qps': 4})
        rate = self.scan.request_rate(1, self.scan.config())
        rate.record(100)
        other = self.scan.request_rate(1, self.scan.config())
        self.assertIs(other, rate)
        self.assertEqual(other.available_at(100), 250_000_100)
        self.scan.save({'cd2_request_qps': 2})
        self.assertEqual(self.scan.request_rate(1, self.scan.config()).available_at(100), 500_000_100)

    def test_trigger_defaults_legacy_settings_and_range(self):
        config = self.scan.config()
        self.assertTrue(config['transfer_trigger'] and config['push_trigger'] and config['full_scan'])
        self.assertFalse(config['poll_trigger'])
        self.assertEqual([config[k] for k in ('poll_seconds', 'merge_seconds', 'merge_max_seconds', 'minutes')],
                         [30, 15, 60, 60])
        self.scan.save({'minutes': 5})
        self.store.execute("UPDATE organizer_profiles SET settings=json_remove(settings,'$.push_trigger','$.full_scan')")
        self.restart()
        self.assertEqual(self.scan.config()['minutes'], 5)
        self.assertTrue(self.scan.config()['push_trigger'])
        with self.assertRaisesRegex(ValueError, '最大合并'):
            self.scan.save({'merge_seconds': 30, 'merge_max_seconds': 20})
        with self.assertRaises(ValueError):
            self.scan.save({'poll_seconds': 0})

    def test_coalesce_quiet_time_and_cap_survive_restart(self):
        for n in range(0, 60, 10):
            self.send(SOURCE + '/a.mkv', 'transfer' if not n else 'push', 100 + n)
        self.send(SOURCE + '/b.mkv', 'poll', 152)
        self.restart()
        self.assertFalse(self.scan.schedule_due(159))
        self.assertTrue(self.scan.schedule_due(160))
        self.assertEqual(self.scan.ready_run()['trigger'], 'transfer')
        self.assertEqual(len(self.events()), 2)
        self.assertFalse(self.scan.schedule_due(161))

    async def test_confirmed_transfer_only_persists_all_names_and_uses_destination_ids(self):
        worker = self.guangya_worker()
        root = self.scan.config()['source']
        self.scan.save({'stable_seconds': 0, 'full_scan': False})
        jid = self.transfer_job('transfer')
        names = ['A', 'B', 'C', 'D']
        worker.cloud.share_size = AsyncMock(return_value=100)
        worker.cloud.prepare = AsyncMock(return_value=('access', ['shareID'], 'A、B、C 等 4 项',
                                                       [{'fileName': n, 'id': 'share-' + n} for n in names]))
        worker.cloud.submit = AsyncMock(return_value='remote')
        worker.cloud.task = AsyncMock(side_effect=[False, True])
        worker.cloud.pages = AsyncMock(side_effect=AssertionError('no extra native listing'))

        def job():
            return self.store.rows('SELECT * FROM jobs WHERE id=?', (jid,))[0]

        await worker.process(job())
        self.assertEqual(job()['status'], 'submitted')
        self.assertFalse(job()['cleanup_enabled'])
        self.restart()
        worker.organizer = self.scan
        await worker.process(job())
        self.assertFalse(self.events())
        await worker.process(job())
        self.assertEqual(job()['status'], 'success')
        self.assertEqual(self.store.transfer_title(1, root + '/A/1-6季/S01 4K/E01.mp4', root), job()['resource_name'])
        self.assertTrue(job()['resource_name'])
        self.assertFalse(self.store.transfer_title(1, root + '/A2/E01.mp4', root))
        self.assertFalse(self.store.transfer_title(2, root + '/A/E01.mp4', root))
        self.assertEqual([row['path'] for row in self.events()], [root + '/' + n for n in names])
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_transfer_hints'))
        for name in [*names, 'untouched']:
            self.drive.add_folder(root + '/' + name)
            self.drive.add(root + '/' + name + '/info.txt', 'sidecar-' + name)
        self.drive.add(root + '/D/' + MOVIE, 'new-ID')
        self.drive.children = AsyncMock(wraps=self.drive.children)
        now = max(row['updated'] for row in self.events())
        self.assertFalse(self.scan.schedule_due(now + 14))
        self.assertTrue(self.scan.schedule_due(now + 15))
        await self.scan.execute_run(self.scan.ready_run())
        self.assertEqual(self.store.rows('SELECT file_id,state FROM organizer_files'),
                         [{'file_id': 'new-ID', 'state': 'done'}])
        called = [c.args[0] for c in self.drive.children.await_args_list]
        self.assertNotIn(root + '/untouched', called)
        self.assertEqual(called.count(root), 1)
        self.assertFalse(self.events())
        self.assertIsNone(self.scan.profile(1)['next_scan'])

    async def test_transfer_outbox_commit_is_atomic_and_scoped(self):
        worker = self.guangya_worker()
        worker.cloud.task = AsyncMock(return_value=True)
        for folder in ('/待整理备份', '/待整理/系列'):
            jid = self.transfer_job('transfer-' + folder, folder=folder)
            self.store.update_job(jid, status='submitted', remote_task='remote')
            self.store.execute('INSERT INTO organizer_transfer_hints VALUES (?,?)', (jid, '["test.mkv"]'))
            job = self.store.rows('SELECT * FROM jobs WHERE id=?', (jid,))[0]
            if folder.endswith('系列'):
                self.store.execute("""CREATE TRIGGER fail_enqueue BEFORE INSERT ON organizer_changes
                    BEGIN SELECT RAISE(ABORT, 'injected'); END""")
                with self.assertRaises(sqlite3.IntegrityError):
                    await worker.process(job)
                self.assertEqual(self.store.rows('SELECT status FROM jobs WHERE id=?', (jid,))[0]['status'], 'submitted')
                self.assertFalse(self.events())
                self.store.execute('DROP TRIGGER fail_enqueue')
            await worker.process(job)
        self.assertEqual([row['path'] for row in self.events()], ['/光鸭云盘/待整理/系列/test.mkv'])

    async def test_push_inbound_only_targeted_dfs_handles_subtitles_and_preserves_full_deadline(self):
        self.scan.save({'stable_seconds': 0, 'merge_seconds': 0})
        deadline = self.scan.profile(1)['next_scan']
        folder = SOURCE + '/Incoming'
        self.drive.add_folder(folder)
        self.drive.add_folder(SOURCE + '/Other')
        self.drive.add(folder + '/' + MOVIE, 'new')
        self.drive.add(SOURCE + '/Other/' + MOVIE, 'untouched')
        self.drive.children = AsyncMock(wraps=self.drive.children)
        for change in (
            Change(path=SOURCE + '2/X.mkv'), Change(path=ARCHIVE + '/X.mkv'),
            Change(path=SOURCE + '/../outside.mkv'), Change(path=SOURCE + '/.hidden/a.mkv'),
            Change(path=SOURCE + '/poster.jpg'), Change(path=SOURCE + '/old.mkv', changeType=Change.DELETE),
            Change(path=SOURCE + '/old.mkv', newPath=ARCHIVE + '/X.mkv', changeType=Change.RENAME),
            Change(path=SOURCE, isDirectory=True), Change(path=folder, isDirectory=True, changeType=Change.MODIFY),
        ):
            self.scan.triggers.push(1, SOURCE, change)
        self.assertFalse(self.events())
        self.scan.triggers.push(1, SOURCE, Change(path='/old', newPath=folder, changeType=Change.RENAME, isDirectory=True))
        self.scan.triggers.push(1, SOURCE, Change(path=folder + '/字幕/movie.srt'))
        self.assertEqual(self.scan.profile_overview()['profiles'][0]['change_count'], 2)
        self.assertEqual((await self.execute())['trigger'], 'push')
        self.assertEqual(self.scan.profile(1)['next_scan'], deadline)
        self.assertIn(SOURCE + '/Other/' + MOVIE, self.drive.entries)
        self.assertNotIn(SOURCE + '/Other', [c.args[0] for c in self.drive.children.await_args_list])
        self.assertEqual(self.store.rows('SELECT file_id,state FROM organizer_files'), [{'file_id': 'new', 'state': 'done'}])
        self.assertFalse(self.events())

    async def test_poll_only_reads_root_persists_baseline_and_compares_identity(self):
        self.scan.save({'poll_trigger': True, 'full_scan': False, 'merge_seconds': 0})
        key = (1, SOURCE, self.scan.config()['cd2_url'], self.scan.config()['cd2_token'])
        folder = SOURCE + '/A'
        self.drive.add_folder(folder)
        self.drive.add(folder + '/old.mkv', 'old')
        self.drive.children = AsyncMock(wraps=self.drive.children)

        async def once():
            with patch('app.organizer_triggers.asyncio.sleep', side_effect=asyncio.CancelledError):
                with self.assertRaises(asyncio.CancelledError):
                    await self.scan.triggers.poll(key)

        await once()
        self.restart()
        await once()
        self.assertFalse(self.scan.schedule_due(time.time()))
        self.assertFalse(self.store.rows('SELECT * FROM organizer_runs'))
        self.drive.entries[folder] = replace(self.drive.entries[folder], modified='new')
        self.drive.add(SOURCE + '/file.mp4', 'id')
        self.drive.add(SOURCE + '/ignore.jpeg', 'img')
        await once()
        self.assertEqual([row['path'] for row in self.events()], [folder, SOURCE + '/file.mp4'])
        self.assertEqual([c.args for c in self.drive.children.await_args_list], [(SOURCE,)] * 3)
        self.assertTrue(all(c.kwargs['refresh'] for c in self.drive.children.await_args_list))
        self.assertTrue(self.scan.schedule_due(time.time()))
        self.assertEqual(self.scan.ready_run()['trigger'], 'poll')

    async def test_manual_pause_queues_incoming_and_resume_only_acknowledges_original_revision(self):
        self.scan.save({'full_scan': False, 'merge_seconds': 0, 'stable_seconds': 0})
        path = SOURCE + '/' + MOVIE
        self.drive.add(path, 'movie')
        self.send(path)
        self.assertTrue(self.scan.schedule_due(time.time()))
        queued = self.scan.ready_run()

        async def pause(*args, **kwargs):
            self.scan.stop(1, pause=True)
            self.scan.active_run.check()

        with patch.object(self.scan, 'scan', side_effect=pause):
            await self.scan.execute_run(queued)
        self.send(path)
        self.send(SOURCE + '/other.mkv')
        self.restart()
        self.assertFalse(self.scan.schedule_due(time.time() + 3600))
        self.assertEqual(self.scan.start(1), queued['id'])
        await self.scan.execute_run(self.scan.ready_run())
        self.assertEqual(len(self.events()), 2)
        self.assertTrue(self.scan.schedule_due(time.time()))
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files'), [{'state': 'done'}])

    async def test_failure_keeps_work_with_backoff_then_retries_after_restart(self):
        self.scan.save({'full_scan': False, 'merge_seconds': 0, 'stable_seconds': 0})
        path = SOURCE + '/' + MOVIE
        self.drive.add(path, 'movie')
        self.send(path)
        self.assertTrue(self.scan.schedule_due(time.time()))
        with patch.object(self.drive, 'children', side_effect=DriveError('transient')):
            await self.scan.execute_run(self.scan.ready_run())
        self.assertEqual(self.scan.profiles()[0]['run_state'], 'failed')
        self.assertFalse(self.scan.schedule_due(time.time()))
        self.restart()
        self.assertTrue(self.scan.schedule_due(time.time() + 61))
        await self.scan.execute_run(self.scan.ready_run())
        self.assertFalse(self.events())
        self.assertEqual(self.scan.profiles()[0]['run_state'], 'done')

    async def test_maintenance_respects_retry_without_walking_source_or_forcing_full(self):
        self.scan.save({'full_scan': False, 'stable_seconds': 0})
        path = SOURCE + '/due/' + MOVIE
        self.drive.add_folder(SOURCE + '/due')
        self.drive.add(path, 'due')
        self.drive.add_folder(SOURCE + '/unrelated')
        entry = self.drive.entries[path]
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        self.scan.discover(scope, entry)
        self.store.execute('UPDATE organizer_files SET retry_at=?, retry_count=1', (time.time() + 500,))
        self.assertFalse(self.scan.schedule_due(time.time()))
        self.store.execute('UPDATE organizer_files SET retry_at=?', (time.time() - 1,))
        self.drive.children = AsyncMock(wraps=self.drive.children)
        self.assertEqual((await self.execute())['trigger'], 'maintenance')
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files'), [{'state': 'done'}])
        self.assertNotIn(SOURCE + '/unrelated', [c.args[0] for c in self.drive.children.await_args_list])
        self.assertFalse(self.scan.schedule_due(time.time() + 3600))

    async def test_rebind_forgets_paths_and_poll_baseline_and_external_never_runs(self):
        self.send(SOURCE + '/x.mkv')
        self.scan.triggers.baseline(1, SOURCE, [Entry(SOURCE + '/x.mkv', 'x')])
        self.scan.save({'source': SOURCE + '-sibling'})
        self.assertFalse(self.events())
        self.assertFalse(self.store.rows('SELECT * FROM organizer_trigger_state'))
        self.scan.save({'mode': 'external'})
        self.assertFalse(self.scan.schedule_due(time.time() + 3600))
        self.assertEqual(self.scan.profiles()[0]['push_state'], 'off')

    async def test_one_stream_routes_multiple_profiles_and_releases_on_disable(self):
        other = self.scan.create('second', {'source': SOURCE + '2'}, copy_from=1)
        self.scan.save({'enabled': True}, other)
        opened, closed = asyncio.Event(), asyncio.Event()
        subscriptions = []

        async def events():
            subscriptions.append(1)
            try:
                yield None
                yield Change(path=SOURCE + '/A.mp4')
                yield Change(path=SOURCE + '2/B.mkv')
                opened.set()
                await asyncio.Event().wait()
            finally:
                closed.set()

        self.drive.changes = events
        task = asyncio.create_task(self.scan.triggers.supervise())
        try:
            await asyncio.wait_for(opened.wait(), 2)
            self.assertEqual(subscriptions, [1])
            self.assertEqual([(r['profile_id'], r['path']) for r in self.events()],
                             [(1, SOURCE + '/A.mp4'), (other, SOURCE + '2/B.mkv')])
            self.assertEqual(self.scan.profiles()[0]['push_state'], 'listening')
            self.scan.save({'push_trigger': False}, 1)
            self.scan.save({'push_trigger': False}, other)
            await asyncio.wait_for(closed.wait(), 2)
            self.assertEqual(self.scan.profiles()[0]['push_state'], 'off')
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_stream_disconnect_reconnects_and_rejects_old_binding(self):
        config = self.scan.config()
        key = (1, SOURCE, config['cd2_url'], config['cd2_token'])
        attempts = []

        async def events():
            attempts.append(1)
            if len(attempts) == 1:
                raise DriveError('connection lost')
            yield Change(path=SOURCE + '/new.mp4')
            self.scan.save({'source': SOURCE + '2'})
            yield Change(path=SOURCE + '/old.mp4')

        async def backoff(delay):
            self.assertGreater(delay, 0)
            if len(attempts) == 1:
                self.assertEqual(self.scan.profiles()[0]['push_state'], 'retrying')
            else:
                raise asyncio.CancelledError

        self.drive.changes = events
        with patch('app.organizer_triggers.asyncio.sleep', side_effect=backoff):
            with self.assertRaises(asyncio.CancelledError):
                await self.scan.triggers.listen([key])
        self.assertEqual(len(attempts), 2)
        self.assertFalse(self.events())

    async def test_transfer_missing_then_visible_does_not_fall_back_to_whole_source(self):
        self.scan.save({'merge_seconds': 0, 'stable_seconds': 0, 'full_scan': False})
        folder = SOURCE + '/new'
        self.drive.add_folder(folder)
        self.drive.add_folder(SOURCE + '/Other')
        path = folder + '/' + MOVIE
        self.send(path, 'transfer')
        self.drive.children = AsyncMock(wraps=self.drive.children)
        await self.execute()
        event = self.events()[0]
        self.assertEqual(event['attempts'], 1)
        self.assertGreater(event['retry_at'], time.time())
        self.assertFalse(self.scan.schedule_due(time.time()))
        self.drive.add(path, 'file')
        self.assertTrue(self.scan.schedule_due(event['retry_at']))
        await self.scan.execute_run(self.scan.ready_run())
        self.assertFalse(self.events())
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files'), [{'state': 'done'}])
        self.assertNotIn(SOURCE + '/Other', [c.args[0] for c in self.drive.children.await_args_list])

    async def test_renamed_transfer_reconciles_parent_but_stale_push_never_expands_scope(self):
        self.scan.save({'merge_seconds': 0, 'stable_seconds': 0, 'full_scan': False})
        folder = SOURCE + '/new'
        self.drive.add_folder(folder)
        self.drive.add_folder(SOURCE + '/Other')
        self.drive.add(folder + '/' + MOVIE, 'renamed')
        self.send(folder + '/old-name.mkv', 'transfer')
        self.send(SOURCE + '/removed.mkv', 'push')
        self.drive.children = AsyncMock(wraps=self.drive.children)
        await self.execute()
        self.assertTrue(self.scan.schedule_due(time.time() + 16))
        await self.scan.execute_run(self.scan.ready_run())
        self.assertEqual([r['reason'] for r in self.events()], ['compensate'])
        self.assertTrue(self.scan.schedule_due(time.time() + 61))
        await self.scan.execute_run(self.scan.ready_run())
        self.assertFalse(self.events())
        self.assertEqual(self.store.rows('SELECT file_id,state FROM organizer_files'),
                         [{'file_id': 'renamed', 'state': 'done'}])
        self.assertNotIn(SOURCE + '/Other', [c.args[0] for c in self.drive.children.await_args_list])

    async def test_resending_a_claimed_path_starts_its_own_window(self):
        self.send(SOURCE + '/x.mkv', 'transfer', 100)
        self.assertTrue(self.scan.schedule_due(115))
        queued = self.scan.ready_run()
        self.send(SOURCE + '/x.mkv', 'push', 200)
        with patch.object(self.scan, 'scan', new=AsyncMock()):
            await self.scan.execute_run(queued)
        self.assertFalse(self.scan.schedule_due(214))
        self.assertTrue(self.scan.schedule_due(215))
        self.assertEqual(self.scan.ready_run()['trigger'], 'push')

    async def test_manual_review_and_due_receipt_are_independent_of_periodic_scan(self):
        self.scan.save({'full_scan': False, 'stable_seconds': 0})
        self.drive.add(SOURCE + '/' + MOVIE, 'video')
        entry = self.drive.entries[SOURCE + '/' + MOVIE]
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        row = self.scan.discover(scope, entry)
        self.scan.update(row['id'], state='uncertain', plan=json.dumps({'receipt_hold': True}))
        self.store.execute('UPDATE organizer_files SET retry_at=1')
        self.assertFalse(self.scan.schedule_due(time.time()))
        self.store.execute("UPDATE organizer_files SET plan='{}'")
        with patch.object(self.scan, 'apply', new=AsyncMock(return_value=ApplyResult())) as apply:
            self.assertEqual((await self.execute())['trigger'], 'maintenance')
            apply.assert_awaited_once()
        self.scan.update(row['id'], state='review', plan='')
        item = self.store.rows('SELECT * FROM organizer_files')[0]
        receipt = await self.scan.queue_review_action(row['id'], 1, 'reprocess', item['updated'])
        self.assertNotIn('继续整理后执行', receipt['message'])
        self.assertEqual((await self.execute())['trigger'], 'maintenance')
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files'), [{'state': 'done'}])

    async def test_default_full_sweep_when_due_and_no_sweep_when_disabled(self):
        now = time.time()
        self.assertFalse(self.scan.schedule_due(now + 1800))
        self.assertTrue(self.scan.schedule_due(now + 3601))
        self.assertEqual(self.scan.ready_run()['trigger'], 'scheduled')
        await self.scan.execute_run(self.scan.ready_run())
        self.scan.save({'full_scan': False})
        self.assertFalse(self.scan.schedule_due(now + 86400))
        self.assertTrue(self.scan.start(1, fresh=True))

    async def test_incremental_restart_does_not_turn_into_full_scan(self):
        self.scan.save({'merge_seconds': 0, 'stable_seconds': 0})
        deadline = self.scan.profile(1)['next_scan']
        self.drive.add_folder(SOURCE + '/Other')
        self.drive.add(SOURCE + '/' + MOVIE, 'movie')
        self.send(SOURCE + '/' + MOVIE)
        self.assertTrue(self.scan.schedule_due(time.time()))
        queued = self.scan.ready_run()
        with patch.object(self.scan, 'scan', side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.scan.execute_run(queued)
        self.restart()
        self.assertTrue(self.scan.schedule_due(time.time()))
        self.assertEqual(self.scan.ready_run()['id'], queued['id'])
        self.drive.children = AsyncMock(wraps=self.drive.children)
        await self.scan.execute_run(self.scan.ready_run())
        self.assertFalse(self.events())
        self.assertEqual(self.scan.profile(1)['next_scan'], deadline)
        self.assertNotIn(SOURCE + '/Other', [c.args[0] for c in self.drive.children.await_args_list])
