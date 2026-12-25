"""A native page may restore visibility. It must never replace a CD2 write check."""
import asyncio
import json
import tempfile
import time
import unittest
from dataclasses import replace
from unittest.mock import AsyncMock, Mock, patch

from app.cd2 import CD2, DriveError, Entry, IncompleteDirectory
from app.cloud import Cloud
from app.guangya_directory import DirectoryGuard
from app.organizer import CachedDrive, IdentifiedCandidate, Organizer, ScanRun, organizer_scope
from app.organizer_directories import NativeOnlyDirectory, OrganizerDirectories, archive_planning
from app.organizer_local.overview import plan_page
from app.organizer_local.transfers import TRANSFER_LIMIT, TransferTurns
from app.organizer_lookup import TMDBUnavailable
from app.organizer_rules import Clues, Rules
from app.store import Store
from app.worker import Worker
from tests.organizer_fixtures import configure_pipeline

ROOT = Entry('/光鸭云盘/待刮削', '401', True, account='guangya')
ARCHIVE = Entry('/光鸭云盘/归档', '402', True, account='guangya')
DIGEST = 'a' * 40


def folder(i, parent=ROOT):
    return Entry(f'{parent.path}/标题{i}', str(i), True, account=parent.account)


def row(entry, parent):
    return {'parentId': parent.id, 'fileId': entry.id, 'resType': 2 if entry.directory else 1,
            'fileName': entry.name, 'ctime': 1704067200, 'utime': 1704067201,
            'fileSize': entry.size, 'gcid': '' if entry.directory else DIGEST.upper()}


class DirectoryFallbackTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = Store(tmp.name)
        self.addCleanup(self.store.db.close)
        self.store.set('cloud_cache_owner', 'owner')
        self.cloud = Cloud(self.store)
        self.addAsyncCleanup(self.cloud.http.aclose)
        self.guard = DirectoryGuard(self.store, self.cloud)
        self.drive = CD2('http://cd2', '', directory_guard=self.guard)
        self.addAsyncCleanup(self.drive.channel.close)
        self.drive.stat = AsyncMock(return_value=ROOT)
        self.entries = [folder(i) for i in range(1, 104)]
        self.cached = self.entries[:100]
        self.drive._list_children = AsyncMock(return_value=(self.cached, 100))
        self.pages = {ROOT.id: [row(e, ROOT) for e in self.entries]}
        self.cloud._call_url = AsyncMock(side_effect=self.call)
        self.run = ScanRun(1, 1)
        self.reader = OrganizerDirectories(self.drive, self.guard, ROOT, ARCHIVE, self.run)
        self.writer = CachedDrive(self.drive)
        self.writer.directories = self.reader

    async def call(self, method, payload, owner, **options):
        self.assertTrue(method.endswith('/file/get_file_list'))
        self.assertEqual(owner, 'owner')
        self.assertTrue(options['probe'])
        options['before_send']()
        self.assertEqual(payload['pageSize'], 100)
        start = payload['page'] * 100
        records = self.pages[payload['parentId']]
        return {'total': len(records), 'list': records[start:start+100]}

    async def test_ordinary_directories_do_not_need_extra_cloud_requests(self):
        self.drive._list_children.return_value = (self.cached[:50], 50)
        self.assertEqual(await self.reader.children(ROOT.path), self.cached[:50])
        self.cloud._call_url.assert_not_awaited()
        self.drive.stat.assert_not_awaited()

    async def test_paged_read_yields_to_playback_after_waiting_for_slot(self):
        cloud = Cloud(self.store)
        self.addAsyncCleanup(cloud.http.aclose)
        cloud.token = AsyncMock(return_value='fixture')
        cloud._priority_streak = 2
        sent = []
        waiting, release = asyncio.Event(), asyncio.Event()

        async def send(url, request, token):
            sent.append(request.get('page', 'play'))
            return {'msg': 'success', 'data': {'total': 0, 'list': []}}

        async def gate():
            waiting.set()
            await release.wait()

        cloud._raw = send
        from app.cloud import DOWNLOAD_API
        with patch('app.cloud._yield_to_playback', side_effect=gate):
            scan = asyncio.create_task(cloud.pages('/file/get_file_list', {'parentId': ROOT.id},
                                                    verify_parent=True, directory_owner='owner'))
            await asyncio.wait_for(waiting.wait(), 1)
            play = asyncio.create_task(cloud.raw(DOWNLOAD_API, {}))
            await asyncio.sleep(0)
            release.set()
            await asyncio.wait_for(asyncio.gather(scan, play), 3)
        self.assertEqual(sent, ['play', 0])

    async def test_before_send_rejects_account_switch_even_after_reservation_wait(self):
        reserve = Mock()
        async def move(source, dest, before_send):
            self.store.set('cloud_cache_owner', 'replaced')
            before_send()
        self.drive.move = move
        with self.assertRaises(IncompleteDirectory):
            await self.writer.move(ROOT.path+'/1', ARCHIVE.path, before_send=reserve)
        reserve.assert_not_called()

    async def test_parent_swapped_after_last_page_invalidates_writable_snapshot(self):
        self.drive.stat.side_effect = [ROOT, replace(ROOT, id='8888')]
        with self.assertRaises(IncompleteDirectory):
            await self.writer.children(ROOT.path, refresh=True)
        self.assertNotIn(ROOT.path, self.writer._children)

    async def test_strm_and_cleanup_do_not_inherit_organizer_evidence(self):
        await self.reader.children(ROOT.path)
        with self.assertRaisesRegex(IncompleteDirectory, '103'):
            await self.drive.children(ROOT.path, refresh=True)

    async def test_confirmed_folder_resolves_by_tmdb_without_creating_a_duplicate(self):
        old = replace(self.entries[-1], path=ROOT.path+'/旧版标题 (2020) [tmdbid-1234]')
        self.pages[ROOT.id][-1] = row(old, ROOT)
        self.drive.mkdir = AsyncMock()
        result = await self.writer.children(ROOT.path, refresh=True)
        self.assertEqual(result.by_tmdb['1234'][0].id, old.id)
        self.drive.stat.return_value = old
        self.assertEqual(await Organizer.folder(None, self.writer, ROOT.path, old.path, create=True), old)
        self.drive.mkdir.assert_not_called()

    async def test_only_original_cd2_objects_are_trusted_and_stats_are_not_poisoned(self):
        result = await self.writer.children(ROOT.path, refresh=True)
        self.assertEqual(len(result), 103)
        self.assertIs(result[0], self.cached[0])
        self.assertTrue(result[-1].read_only)
        self.assertEqual(self.cloud._call_url.await_count, 2)
        self.drive.stat.return_value = None
        self.assertIsNone(await self.writer.stat(result[-1].path))
        self.drive.mkdir = AsyncMock()
        with self.assertRaises(IncompleteDirectory):
            await Organizer.folder(None, self.writer, ROOT.path, result[-1].path, create=True)
        self.drive.mkdir.assert_not_called()
        self.drive.stat.return_value = self.entries[-1]
        self.assertEqual(await Organizer.folder(None, self.writer, ROOT.path, result[-1].path, create=True),
                         self.entries[-1])

    async def test_hidden_chain_requires_checkpoint_id_and_never_reaches_writer(self):
        await self.reader.children(ROOT.path)
        top = self.entries[-1]
        child = folder(213, top)
        video = Entry(child.path+'/视频.mkv', '999', size=42, account=ROOT.account)
        self.pages[top.id] = [row(child, top)]
        self.pages[child.id] = [row(video, child)]
        self.drive.stat.return_value = None
        self.reader.expected[child.path] = '888'
        with self.assertRaisesRegex(IncompleteDirectory, 'ID 已变化'):
            await self.reader.children(child.path)
        self.reader.expected[child.path] = child.id
        with self.assertRaises(NativeOnlyDirectory) as held:
            await self.reader.children(child.path)
        only = held.exception.entries[0]
        self.assertEqual((only.modified, only.size, only.optical_hash), ('2024-01-01T00:00:00Z', 42, (3, DIGEST)))
        self.assertTrue(only.read_only)
        with self.assertRaises(IncompleteDirectory):
            await self.writer.children(child.path, refresh=True)
        self.drive._list_children.assert_awaited_once()

    def local_scan(self):
        self.org = Organizer(self.store, asyncio.Lock())
        self.addAsyncCleanup(self.org.close)
        configure_pipeline(self.org, self.drive, ROOT.path, ARCHIVE.path, 0)
        self.org.save({'organizer_strategy': 'local_index', 'merge_seconds': 0})
        self.org.directory_guard = self.guard
        self.org.cleanup_residual_folders = AsyncMock()
        self.org.identify_candidate = AsyncMock(return_value=IdentifiedCandidate(
            Clues(), {}, 'movie', 'preview.mkv', '', {}))
        self.org.recover_archive_batch = AsyncMock(side_effect=AssertionError('no recovery writes'))
        self.hidden = self.entries[-1]
        self.child = folder(303, self.hidden)
        self.movie = Entry(self.hidden.path + '/movie.mkv', '701', size=42, account=ROOT.account,
                           modified='2024-01-01T00:00:00Z', optical_hash=(3, DIGEST))
        self.visible = [Entry(f'{ROOT.path}/{i}.txt', str(i), size=1, account=ROOT.account,
                              optical_hash=(3, DIGEST)) for i in range(1, 101)]
        self.pages[ROOT.id] = [row(e, ROOT) for e in self.visible + [self.hidden]]
        self.pages[self.hidden.id] = [row(e, self.hidden) for e in (self.child, self.movie)]
        self.pages[self.child.id] = [row(replace(self.movie, path=self.child.path + '/other.mkv',
                                                 id='702'), self.child)]
        self.cd2 = {ROOT.path: self.visible, ARCHIVE.path: []}
        self.folders = {ROOT.path: ROOT, ARCHIVE.path: ARCHIVE}

        async def stat(path):
            return self.folders.get(path) or next((e for items in self.cd2.values()
                                                    for e in items if e.path == path), None)

        async def listing(path, refresh):
            return list(self.cd2[path]), len(self.cd2[path])

        async def move(path, target, *, before_send):
            original = await stat(path)
            before_send()
            self.cd2[path.rpartition('/')[0]].remove(original)
            self.cd2[target].append(replace(original, path=target + '/' + original.name))
            for fid, items in self.pages.items():
                self.pages[fid] = [item for item in items if item['fileId'] != original.id]
            return True

        self.drive.move = AsyncMock(side_effect=move)
        self.drive._list_children = AsyncMock(side_effect=listing)
        self.drive.stat = AsyncMock(side_effect=stat)

    async def execute(self, trigger):
        if trigger == 'manual':
            self.org.start(1)
        else:
            self.assertTrue(self.org.schedule_due(time.time()))
        queued = self.org.ready_run()
        self.assertEqual(queued['trigger'], trigger)
        await asyncio.wait_for(self.org.execute_run(queued), 5)
        run = self.store.rows('SELECT * FROM organizer_runs WHERE id=?', (queued['id'],))[0]
        self.assertEqual(run['state'], 'done', run['message'])
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_scan_checkpoints'))
        return json.loads(self.store.rows('SELECT local_progress FROM organizer_trigger_state')[0]['local_progress'])

    async def test_hidden_branch_is_indexed_then_recursed_without_writes_or_checkpoint(self):
        self.local_scan()
        stats = await self.execute('manual')
        self.assertEqual((stats['scanned'], stats['index']['identity_pending']), (1, 1))
        self.assertEqual(stats['index']['queued_children'], 1)
        self.assertEqual(self.store.rows("SELECT file_id FROM organizer_index_ready WHERE read_only "
                                         "AND kind='video'"), [{'file_id': '701'}])
        await self.execute('directory')
        previews = self.store.rows("SELECT file_id,preview FROM organizer_index_ready WHERE kind='video'")
        self.assertEqual({p['file_id'] for p in previews}, {'701', '702'})
        self.assertTrue(all(json.loads(p['preview'])['name'] == 'preview.mkv' for p in previews))
        summary = plan_page(self.store.path, 1, None, view='groups', status='all', action='all',
                            directory='', q='', page=1)
        self.assertEqual(summary['directories']['identity_videos'], 2)
        self.assertEqual(summary['total'], 0)
        self.assertEqual(self.org.identify_candidate.await_count, 2)
        self.assertFalse(self.store.rows('SELECT * FROM organizer_files'))
        self.assertFalse(self.org.schedule_due(time.time()))
        self.drive.move.assert_not_awaited()
        self.org.cleanup_residual_folders.assert_not_awaited()

    async def test_normal_sibling_precedes_hidden_and_denied_folders(self):
        self.local_scan()
        self.org.save({'scan_concurrency': 1})
        normal, denied = folder(603), folder(604)
        self.visible[:2] = [denied, normal]
        self.pages[ROOT.id][:2] = [row(e, ROOT) for e in self.visible[:2]]
        ready = replace(self.movie, id='805', path=normal.path + '/ready.mkv')
        self.cd2[normal.path] = [ready]
        listed = []
        original = self.drive._list_children.side_effect

        async def partial(path, refresh):
            listed.append(path)
            if path == denied.path:
                raise DriveError('拒绝访问', operation='GetSubFiles', grpc_code='PERMISSION_DENIED')
            return await original(path, refresh)

        async def pages(method, payload, *args, **kwargs):
            if payload['parentId'] == self.hidden.id:
                listed.append(self.hidden.path)
            return await self.call(method, payload, *args, **kwargs)

        self.cloud._call_url.side_effect = pages
        self.drive._list_children.side_effect = partial
        stats = await self.execute('manual')
        self.assertLess(listed.index(normal.path), listed.index(self.hidden.path))
        self.assertEqual((stats['scanned'], stats['archived'], stats['index']['identity_pending']), (2, 1, 1))
        self.assertEqual(self.drive.move.await_args.args, (ready.path, ARCHIVE.path))
        self.assertEqual(self.store.rows("SELECT path FROM organizer_directory_rechecks WHERE reason='incomplete'"),
                         [{'path': denied.path}])

    async def test_pause_preserves_hidden_directory_and_preview_does_not_become_a_plan(self):
        self.local_scan()
        started = asyncio.Event()

        async def wait_for_pause(*args):
            started.set()
            await asyncio.Event().wait()

        self.org.identify_candidate.side_effect = wait_for_pause
        self.org.start(1)
        run = asyncio.create_task(self.org.execute_run(self.org.ready_run()))
        await asyncio.wait_for(started.wait(), 5)
        self.org.stop(1, pause=True)
        await asyncio.wait_for(run, 5)
        self.assertFalse(self.org.schedule_due(time.time()+3600))
        self.assertTrue(self.store.rows("SELECT 1 FROM organizer_scan_checkpoints WHERE paused=1"))
        self.org.identify_candidate.side_effect = None
        stats = await self.execute('manual')
        self.assertEqual((stats['index']['previewed'], stats['index']['identity_pending']), (1, 1))
        self.assertFalse(self.store.rows('SELECT * FROM organizer_files'))
        self.drive.move.assert_not_awaited()

    async def test_transfer_beats_directory_retry_and_uses_fresh_writer(self):
        self.local_scan()
        await self.execute('manual')
        self.store.execute('UPDATE organizer_profiles SET next_scan=1 WHERE id=1')
        new = replace(self.movie, path=ROOT.path + '/new.mkv', id='803')
        self.visible[0] = new
        self.pages[ROOT.id][0] = row(new, ROOT)
        with self.store.db:
            self.org.triggers.enqueue(1, new.path, 'transfer', time.time()-1)
        stats = await self.execute('transfer')
        self.assertEqual((stats['archived'], stats['index']['ready']), (1, 1))
        self.assertEqual(self.drive.move.await_args.args, (new.path, ARCHIVE.path))
        self.assertFalse(self.store.rows('SELECT * FROM organizer_changes'))
        self.assertEqual(len(self.store.rows('SELECT * FROM organizer_directory_rechecks')), 2)
        self.assertEqual(self.org.profile(1)['next_scan'], 1)

    def full_with_arrival(self):
        self.local_scan()
        self.visible[:] = [replace(self.movie, path=f'{ROOT.path}/{i}.mkv', id=str(800+i),
                                   size=100+i) for i in range(12)]
        return replace(self.movie, path=ROOT.path + '/new.mkv', id='900')

    def queue_transfer(self, name):
        return self.store.enqueue(dict(share_id=name, url='fixture', code=''),
                                  dict(id=None, target_id=ROOT.id, target_name='/待刮削'), None)

    async def test_broken_archive_branch_is_checked_once_and_siblings_still_move(self):
        self.full_with_arrival()
        original, listing = self.org.plan, self.drive._list_children.side_effect
        broken = ARCHIVE.path + '/待核对'
        probes = []

        async def plan(drive, lookup, rules, config, entry, *args, **kwargs):
            if int(entry.id) < 809:
                await drive.children(broken, refresh=True)
            return await original(drive, lookup, rules, config, entry, *args, **kwargs)

        async def conflict(path, refresh):
            if path == broken:
                probes.append(path)
                raise IncompleteDirectory('CD2 和光鸭目录成员冲突')
            return await listing(path, refresh)

        self.org.plan = plan
        self.drive._list_children.side_effect = conflict
        stats = await self.execute('manual')
        self.assertEqual(probes, [broken])
        self.assertEqual((stats['index']['archive_blocks'], stats['index']['archive_hits']), (1, 8))
        self.assertEqual(stats['archived'], 3)
        self.assertEqual(len(self.store.rows("""SELECT id FROM organizer_files WHERE state='waiting'
            AND message LIKE '归档目录待复核%' AND retry_at>0 AND plan=''""")), 9)

    async def test_archive_cooldown_never_proves_identity_or_blocks_live_receipts(self):
        holds = {}
        bad = ARCHIVE.path + '/电影'
        self.drive._list_children.side_effect = IncompleteDirectory('无独立证明')
        with archive_planning(holds):
            with self.assertRaisesRegex(IncompleteDirectory, '无独立证明'):
                await self.writer.children(bad, refresh=True)
            self.drive._list_children.side_effect = None
            self.drive._list_children.return_value = ([], 0)
            with self.assertRaisesRegex(IncompleteDirectory, '无独立证明'):
                await self.writer.children(bad + '/子目录', refresh=True)
            self.drive._list_children.assert_awaited_once()
            for path in (ROOT.path, ARCHIVE.path, bad + '合集'):
                await self.writer.children(path, refresh=True)
        await self.writer.children(bad, refresh=True)
        self.assertEqual(self.drive._list_children.await_count, 5)
        with archive_planning(holds):
            holds[bad] = (0, '旧故障')
            await self.writer.children(bad, refresh=True)
            self.assertNotIn(bad, holds)
            self.store.set('cloud_cache_owner', 'other')
            with self.assertRaisesRegex(IncompleteDirectory, '账号'):
                await self.writer.children(bad, refresh=True)

    async def test_new_arrival_drains_receipt_then_resumes_and_keeps_newer_revision(self):
        new = self.full_with_arrival()
        move = self.drive.move.side_effect
        order = []

        async def arrival(path, target, **options):
            order.append(path)
            if len(order) == 1:
                self.visible.append(new)
                with self.store.db:
                    self.org.triggers.enqueue(1, new.path, 'transfer', time.time())
                self.org.active_run.turns.next_poll = 0
                await asyncio.sleep(.02)
                self.assertFalse(self.store.rows('SELECT 1 FROM organizer_scan_checkpoints'))
            if path == new.path:
                saved = self.store.rows('SELECT payload FROM organizer_scan_checkpoints')[0]
                self.assertTrue(json.loads(saved['payload'])['pending_entries'])
                with self.store.db:
                    self.org.triggers.enqueue(1, new.path, 'transfer', time.time())
            return await move(path, target, **options)

        self.drive.move.side_effect = arrival
        stats = await self.execute('manual')
        self.assertEqual(order.index(new.path), 1)
        self.assertEqual((len(set(order)), len(order), stats['archived']), (13, 13, 13))
        self.assertEqual(stats['index']['transfer_turns'], 1)
        self.assertEqual(self.store.rows('SELECT path FROM organizer_changes'), [{'path': new.path}])

    async def test_priority_deadline_drains_one_move_and_leaves_unfinished_revisions(self):
        new = self.full_with_arrival()
        more = replace(new, id='901', path=ROOT.path+'/more.mkv')
        original = self.drive.move.side_effect
        order = []

        async def move(path, target, **options):
            order.append(path)
            if len(order) == 1:
                self.visible.extend([new, more])
                with self.store.db:
                    for item in (new, more):
                        self.org.triggers.enqueue(1, item.path, 'transfer', time.time())
                self.org.active_run.turns.next_poll = 0
            if path == new.path:
                # The already submitted move must finish even past the limit.
                result = await original(path, target, **options)
                await asyncio.sleep(.15)
                with self.store.db:
                    self.org.triggers.enqueue(1, more.path, 'transfer', time.time())
                return result
            return await original(path, target, **options)

        self.drive.move.side_effect = move
        with patch('app.organizer_local.transfers.TRANSFER_SLICE_SECONDS', .1):
            stats = await self.execute('manual')
        self.assertEqual(order[1], new.path)
        self.assertNotIn(more.path, order)
        self.assertEqual(len(set(order)), 13)
        self.assertEqual(stats['index']['transfer_yields'], 1)
        self.assertEqual(stats['archived'], 13)
        changes = {r['path']: r['retry_at'] for r in self.store.rows('SELECT path,retry_at FROM organizer_changes')}
        self.assertGreater(changes[new.path], time.time())
        self.assertEqual(changes[more.path], 0)
        self.assertFalse(self.store.rows("SELECT 1 FROM organizer_files WHERE state IN ('moving','uncertain')"))

    async def test_priority_deadline_interrupts_stalled_lookup_without_stopping_full_scan(self):
        new = self.full_with_arrival()
        move = self.drive.move.side_effect
        cancelled = asyncio.Event()

        async def arrival(path, target, **options):
            if self.drive.move.await_count == 1:
                self.visible.append(new)
                with self.store.db:
                    self.org.triggers.enqueue(1, new.path, 'transfer', time.time())
                self.org.active_run.turns.next_poll = 0
            return await move(path, target, **options)

        async def identify(lookup, rules, config, entry):
            if entry.path == new.path:
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()
            return self.org.identify_candidate.return_value

        self.org.identify_candidate.side_effect = identify
        self.drive.move.side_effect = arrival
        with patch('app.organizer_local.transfers.TRANSFER_SLICE_SECONDS', .15):
            stats = await self.execute('manual')
        self.assertTrue(cancelled.is_set())
        self.assertEqual(stats['archived'], 12)
        self.assertEqual(stats['index']['transfer_yields'], 1)
        self.assertEqual(self.store.rows('SELECT path FROM organizer_changes'), [{'path': new.path}])

    async def test_pause_in_priority_slice_keeps_full_cursor_and_transfer_event(self):
        new = self.full_with_arrival()
        move = self.drive.move.side_effect
        started = asyncio.Event()

        async def arrival(path, target, **options):
            if self.drive.move.await_count == 1:
                self.visible.append(new)
                with self.store.db:
                    self.org.triggers.enqueue(1, new.path, 'transfer', time.time())
                self.org.active_run.turns.next_poll = 0
            return await move(path, target, **options)

        async def identify(lookup, rules, config, entry):
            if entry.path == new.path:
                started.set()
                await asyncio.Event().wait()
            return self.org.identify_candidate.return_value

        self.org.identify_candidate.side_effect = identify
        self.drive.move.side_effect = arrival
        self.org.start(1)
        task = asyncio.create_task(self.org.execute_run(self.org.ready_run()))
        await asyncio.wait_for(started.wait(), 4)
        self.org.stop(1, pause=True)
        await asyncio.wait_for(task, 4)
        self.assertTrue(self.store.rows('SELECT 1 FROM organizer_scan_checkpoints WHERE paused=1'))
        self.assertEqual(self.store.rows('SELECT path FROM organizer_changes'), [{'path': new.path}])
        # An old global directory hold must not stall a new transfer after the
        # same checkpoint has successfully completed.
        self.store.execute('UPDATE organizer_trigger_state SET retry_at=?', (time.time() + 900,))
        self.org.identify_candidate.side_effect = None
        stats = await self.execute('manual')
        # The restored full run also revisits the waiting row left by the slice.
        self.assertEqual(len(self.cd2[ARCHIVE.path]), 13)
        self.assertEqual(stats['archived'], 13)
        await self.execute('transfer')
        self.assertEqual(self.drive.move.await_count, 13)

    async def test_disabled_trigger_never_permits_a_job_during_full_scan(self):
        self.full_with_arrival()
        self.org.save({'transfer_trigger': False})
        self.store.set('cloud_token', 'fixture')
        self.queue_transfer('closed')
        worker = Worker(self.store, self.cloud, organizer=self.org)
        move = self.drive.move.side_effect

        async def during_full(*args, **kwargs):
            self.assertFalse(worker.next_jobs('queued'))
            self.assertIsNone(self.org.active_run.turns)
            return await move(*args, **kwargs)

        self.drive.move.side_effect = during_full
        stats = await self.execute('manual')
        self.assertEqual(stats['archived'], 12)
        self.assertTrue(worker.next_jobs('queued'))

    async def test_worker_handoff_only_allows_one_job_and_waits_for_confirmed_transfer(self):
        new = self.full_with_arrival()
        self.store.set('cloud_token', 'fixture')
        self.org.operation_lock = self.cloud.operation_lock
        worker = Worker(self.store, self.cloud, organizer=self.org)
        self.cloud.share_size = AsyncMock(return_value=new.size)
        self.cloud.prepare = AsyncMock(return_value=('access', ['original'], '', [row(new, ROOT)]))
        self.cloud.submit = AsyncMock(return_value='task')
        self.cloud.task = AsyncMock(side_effect=[False, True])
        target = '/待刮削'
        first, second = self.queue_transfer('A'), self.queue_transfer('B')
        self.org.start(1)
        self.assertFalse(worker.next_jobs('queued'))
        task = asyncio.create_task(self.org.execute_run(self.org.ready_run()))
        async with asyncio.timeout(3):
            while self.org.permitted_transfer() is None and not task.done():
                await asyncio.sleep(.01)
        self.assertEqual(self.org.permitted_transfer(), first)
        self.assertTrue(self.org.holds_transfer(target, second, ROOT.id))
        self.assertTrue(self.org.holds_transfer(target + '/sub', first, ROOT.id))
        self.assertTrue(self.org.holds_transfer(target, first, 'wrong-folder'))
        self.assertFalse(self.org.holds_transfer(target, first, ROOT.id))
        self.assertTrue(self.store.rows('SELECT 1 FROM organizer_scan_checkpoints'))
        async with self.cloud.operation_lock:
            job = worker.next_jobs('queued')[0]
            self.assertEqual(job['id'], first)
            await worker.process(job)
            self.assertFalse(worker.next_jobs('queued'))
            submitted = self.store.rows('SELECT * FROM jobs WHERE id=?', (first,))[0]
            self.assertEqual(submitted['status'], 'submitted')
            await worker.process(submitted)
            self.assertFalse(self.store.rows('SELECT * FROM organizer_changes'))
            self.drive.move.assert_not_awaited()
            self.visible.append(new)
            await worker.process(submitted)
        await asyncio.wait_for(task, 5)
        self.assertEqual(self.drive.move.await_args_list[0].args[0], new.path)
        self.assertEqual(self.drive.move.await_count, 13)
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_changes'))
        self.cloud.submit.assert_awaited_once()
        self.assertEqual(worker.next_jobs('queued')[0]['id'], second)
        self.assertIsNone(self.org.permitted_transfer())

    async def test_transfer_timeout_keeps_checkpoint_without_resubmission_or_overlapping_writes(self):
        self.full_with_arrival()
        self.org.save({'full_scan': False})
        self.store.set('cloud_token', 'fixture')
        first = self.queue_transfer('A')
        rid = self.org.start(1)
        with patch('app.organizer_local.transfers.RECEIPT_TIMEOUT', 0):
            task = asyncio.create_task(self.org.execute_run(self.org.ready_run()))
            async with asyncio.timeout(3):
                while self.org.permitted_transfer() is None and not task.done():
                    await asyncio.sleep(.01)
            self.assertEqual(self.org.permitted_transfer(), first)
            self.store.update_job(first, status='submitted', remote_task='unconfirmed')
            await asyncio.wait_for(task, 3)
        self.drive.move.assert_not_awaited()
        self.assertTrue(self.store.rows('SELECT 1 FROM organizer_scan_checkpoints WHERE run_id=?', (rid,)))
        self.assertEqual(self.store.rows("SELECT id FROM organizer_runs WHERE state='queued'"), [{'id': rid}])
        self.assertIsNone(self.org.ready_run())
        self.store.update_job(first, status='success')
        queued = self.org.ready_run()
        self.assertEqual(queued['id'], rid)
        await asyncio.wait_for(self.org.execute_run(queued), 5)
        self.assertEqual(self.drive.move.await_count, 12)
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_scan_checkpoints'))

    async def test_transfer_merge_fairness_scope_and_account_checks(self):
        self.local_scan()
        self.org.save({'merge_seconds': 15, 'merge_max_seconds': 60})
        turns = TransferTurns(self.org, self.run, self.org.config())
        now = turns.started

        def enqueue(name, reason='transfer', when=now):
            self.org.triggers.enqueue(1, ROOT.path + '/' + name, reason, when)

        with self.store.db:
            for i in range(TRANSFER_LIMIT * 2):
                enqueue(f'old{i}', when=now-100)
            enqueue('arrived', when=now+1)
            enqueue('lagging')
            enqueue('push', 'push')
            enqueue('compensate', 'compensate')
            self.store.db.execute("UPDATE organizer_changes SET attempts=1 WHERE path LIKE '%lagging'")
        self.assertFalse(turns.batch(now + 14))
        self.assertEqual([r['path'] for r in turns.batch(now+16)], [ROOT.path + '/arrived'])
        with self.store.db:
            enqueue('arrived', when=now+59)
        self.assertEqual([r['path'] for r in turns.batch(now+61)], [ROOT.path + '/arrived'])
        self.store.execute("DELETE FROM organizer_changes WHERE path LIKE '%arrived'")
        self.assertEqual(len(turns.batch(now + 61)), TRANSFER_LIMIT)
        self.assertTrue(turns.enabled())
        self.org.save({'transfer_trigger': False})
        self.assertFalse(turns.enabled())
        self.org.save({'transfer_trigger': True})
        self.store.set('cloud_cache_owner', 'other')
        self.assertFalse(turns.enabled())

    async def test_only_missing_revision_loses_transfer_priority_after_deadline(self):
        self.local_scan()
        turns = TransferTurns(self.org, self.run, self.org.config())
        now = turns.started
        paths = [ROOT.path + '/' + s for s in ('missing', 'pending', 'changed')]
        with self.store.db:
            for path in paths:
                self.org.triggers.enqueue(1, path, 'transfer', now)
            self.run.batch = self.store.rows("SELECT path,revision FROM organizer_changes WHERE profile_id=1")
            self.run.missing_hints.update((paths[0], paths[2]))
            self.org.triggers.enqueue(1, paths[2], 'transfer', now+1)
            turns.defer(self.run, now+2)
        rows = {r['path']: r for r in self.store.rows("SELECT * FROM organizer_changes WHERE profile_id=1")}
        self.assertEqual([rows[p]['attempts'] for p in paths], [1, 0, 0])
        self.assertEqual(rows[paths[2]]['retry_at'], 0)
        self.assertEqual({r['path'] for r in turns.batch(now + 600)}, set(paths[1:]))

    async def test_new_transfer_defers_hidden_work_without_acking_the_event(self):
        self.local_scan()
        with self.store.db:
            for i in range(70):
                self.org.triggers.enqueue(1, ROOT.path + f'/{i}.mkv', 'transfer', time.time()-1)
        stats = await self.execute('manual')
        self.assertEqual(stats['scanned'], 0)
        self.assertFalse(any(c.args[1]['parentId'] == self.hidden.id for c in self.cloud._call_url.await_args_list))
        self.assertEqual(self.store.rows('SELECT path,directory_id FROM organizer_directory_rechecks'),
                         [dict(path=self.hidden.path, directory_id=self.hidden.id)])
        trigger, batch = self.org.triggers.due(1, self.org.config(), time.time())
        self.assertEqual((trigger, len(batch)), ('transfer', 64))
        self.assertEqual(len(self.store.rows('SELECT path FROM organizer_changes')), 70)

    async def test_directory_recovery_requires_live_recognition_and_keeps_child(self):
        self.local_scan()
        await self.execute('manual')
        self.folders[self.hidden.path] = self.hidden
        self.cd2[self.hidden.path] = [self.child, self.movie]
        self.store.execute('UPDATE organizer_directory_rechecks SET retry_at=CASE WHEN path=? THEN 1 ELSE ? END',
                           (self.hidden.path, time.time()+500))
        stats = await self.execute('directory')
        self.assertEqual((stats['archived'], stats['index']['ready']), (1, 1))
        self.assertEqual(self.org.identify_candidate.await_count, 2)
        self.assertTrue(self.org.identify_candidate.await_args_list[0].args[3].read_only)
        self.assertFalse(self.org.identify_candidate.await_args_list[1].args[3].read_only)
        self.assertEqual(self.drive.move.await_args.args, (self.movie.path, ARCHIVE.path))
        self.assertEqual(self.store.rows('SELECT path FROM organizer_directory_rechecks'), [{'path': self.child.path}])

    async def test_local_hints_need_no_network_and_never_authorize_duplicate_recycling(self):
        self.local_scan()
        del self.org.identify_candidate
        rules = Rules([], '', '')
        rules.naming = {'standard': {}}
        self.org.rules = lambda cfg: rules
        self.org.om_cache = Mock()
        self.org.om_cache.lookup_resource.return_value = None
        self.org.om_cache.resolve_for_archive = AsyncMock(side_effect=AssertionError('remote lookup'))
        self.org.http.get = AsyncMock(side_effect=AssertionError('TMDB'))
        self.org.http.post = AsyncMock(side_effect=AssertionError('AI'))
        self.org.duplicate_paths = lambda cfg, e: ('/archive/duplicate.mkv',) if e.id == '702' else ()
        await self.execute('manual')
        await self.execute('directory')
        plans = self.store.rows("SELECT file_id,preview FROM organizer_index_ready WHERE kind='video' ORDER BY file_id")
        self.assertEqual([json.loads(r['preview'])['action'] for r in plans], ['hint', 'duplicate'])
        self.assertFalse(self.store.rows('SELECT * FROM organizer_files'))
        self.assertFalse(self.store.rows('SELECT * FROM organizer_lookup_calls'))
        self.org.om_cache.resolve_for_archive.assert_not_awaited()
        self.drive.move.assert_not_awaited()

    async def test_root_hints_are_navigation_only_and_verified_once_per_visible_child(self):
        self.local_scan()
        known = folder(600)
        self.visible[0] = known
        self.pages[ROOT.id][0] = row(known, ROOT)
        self.cd2[known.path] = []
        await self.reader.children(ROOT.path, refresh=True)
        later = OrganizerDirectories(self.drive, self.guard, ROOT, ARCHIVE, self.run)
        self.assertTrue(later.restore_root(known.path))
        self.assertFalse(later.restore_root(ROOT.path+'/new'))
        self.drive.stat.reset_mock()
        self.cloud._call_url.reset_mock()
        for _ in range(3):
            self.assertEqual(await later.children(known.path, refresh=True, writing=True), [])
        self.drive.stat.assert_awaited_once_with(known.path)
        self.cloud._call_url.assert_not_awaited()
        changed = OrganizerDirectories(self.drive, self.guard, ROOT, ARCHIVE, self.run)
        self.assertTrue(changed.restore_root(known.path))
        self.visible[0] = replace(known, id='999')
        with self.assertRaises(IncompleteDirectory):
            await changed.children(known.path, refresh=True, writing=True)
        self.store.set('cloud_cache_owner', 'another')
        with self.assertRaises(IncompleteDirectory):
            changed.restore_root()

    async def test_unsent_hold_waits_for_ordinary_moves_then_backs_off(self):
        self.full_with_arrival()
        config = self.org.config()
        scope = organizer_scope(config, ROOT, 1)
        entry = replace(self.movie, path=ROOT.path+'/held/old.mkv', id='990')
        job = self.org.discover(scope, entry)
        plan = await self.org.plan(None, None, None, config, entry, scope)
        target = ARCHIVE.path+'/不可见'
        plan['steps'][0]['destination'] = plan['destination'] = target+'/old.mkv'
        payload = json.dumps(plan)
        self.org.update(job['id'], state='planned', plan=payload, destination=plan['destination'],
                        message='CD2 暂不能确认光鸭目录身份 · '+target)
        self.store.execute("UPDATE organizer_files SET retry_count=2,retry_at=1 WHERE id=?", (job['id'],))
        stat = self.drive.stat.side_effect
        order = []

        async def observe(path):
            if path == target:
                order.append(self.drive.move.await_count)
            return await stat(path)

        self.drive.stat.side_effect = observe
        await self.execute('manual')
        self.assertEqual(order, [12])
        result = self.store.rows('SELECT * FROM organizer_files WHERE id=?', (job['id'],))[0]
        self.assertEqual((result['state'], result['cursor'], result['retry_count'], result['plan']),
                         ('planned', 0, 3, payload))
        self.assertGreater(result['retry_at'], time.time())

    async def test_legacy_blocked_plans_are_cooled_once_without_losing_intent(self):
        self.local_scan()
        scope = organizer_scope(self.org.config(), ROOT, 1)
        for n in range(11):
            e = replace(self.movie, path=self.hidden.path + f'/{n}.mkv', id=str(800+n))
            job = self.org.discover(scope, e)
            self.org.update(job['id'], state='planned', plan='{"steps":[]}', message='CD2 暂不能确认光鸭目录身份 · 目录')
        await self.execute('manual')
        await self.execute('directory')
        rows = self.store.rows("SELECT cursor,retry_count,retry_at,plan FROM organizer_files WHERE state='planned'")
        self.assertEqual(len(rows), 11)
        self.assertTrue(all(r['cursor'] == 0 and r['retry_count'] == 1 and r['retry_at'] > time.time()
                            and r['plan'] == '{"steps":[]}' for r in rows))
        self.drive.move.assert_not_awaited()

    async def test_retry_cooldown_reuses_exact_preview_and_isolates_lookup_failure(self):
        self.local_scan()
        self.org.identify_candidate.side_effect = TMDBUnavailable('timeout')
        stats = await self.execute('manual')
        self.assertEqual(stats['index']['preview_failed'], 1)
        self.org.identify_candidate.side_effect = None
        self.cloud._call_url.reset_mock()
        second = await self.execute('manual')
        self.assertEqual(second['index']['cooling_directories'], 1)
        self.assertFalse(any(c.args[1]['parentId'] == self.hidden.id for c in self.cloud._call_url.await_args_list))
        await self.execute('directory')
        for attempt in (2, 3):
            self.store.execute('UPDATE organizer_directory_rechecks SET retry_at=1 WHERE path=?', (self.hidden.path,))
            stats = await self.execute('directory')
            saved = self.store.rows('SELECT * FROM organizer_directory_rechecks WHERE path=?', (self.hidden.path,))[0]
            self.assertEqual(saved['attempts'], attempt)
            self.assertAlmostEqual(saved['retry_at']-time.time(), 900 * 2 ** (attempt-1), delta=5)
        self.assertEqual(stats['index']['preview_reused'], 1)
        self.assertEqual(self.org.identify_candidate.await_count, 3)
        self.drive.move.assert_not_awaited()

    async def test_directory_rebind_rejects_new_id_and_mismatched_file_hash(self):
        self.local_scan()
        await self.execute('manual')
        self.pages[self.hidden.id][0]['fileId'] = '999'
        await self.execute('directory')
        self.assertEqual(self.store.rows('SELECT attempts FROM organizer_directory_rechecks WHERE path=?',
                                         (self.child.path,))[0]['attempts'], 1)
        self.folders[self.hidden.path] = self.hidden
        self.cd2[self.hidden.path] = [replace(self.movie, optical_hash=(3, 'b'*40))]
        self.store.execute('UPDATE organizer_directory_rechecks SET retry_at=1 WHERE path=?', (self.hidden.path,))
        await self.execute('directory')
        self.assertFalse(self.store.rows('SELECT * FROM organizer_files'))
        self.drive.move.assert_not_awaited()

    async def test_hidden_source_replay_defers_siblings_without_repeating_native_pages(self):
        await self.reader.children(ROOT.path)
        hidden = self.entries[-1]
        self.pages[hidden.id] = [row(folder(303, hidden), hidden)]
        self.drive.stat.return_value = None
        with self.assertRaises(NativeOnlyDirectory):
            await self.reader.children(hidden.path)
        self.cloud._call_url.reset_mock()
        for _ in range(16):
            with self.assertRaises(IncompleteDirectory):
                self.reader.check_source(hidden.path)
        self.cloud._call_url.assert_not_awaited()
        with self.assertRaises(IncompleteDirectory):
            await self.writer.children(hidden.path, refresh=True)
        self.reader.invalidate(hidden.path)
        self.reader.check_source(hidden.path)
        # A different scan always starts with a fresh CD2 check.
        other = OrganizerDirectories(self.drive, self.guard, ROOT, ARCHIVE, self.run)
        other.check_source(hidden.path)

    async def test_native_file_cannot_be_used_for_write_or_recycle(self):
        video = Entry(ROOT.path+'/视频.mkv', '999', size=42, account=ROOT.account)
        self.pages[ROOT.id].append(row(video, ROOT))
        self.assertTrue((await self.reader.children(ROOT.path))[-1].read_only)
        with self.assertRaises(IncompleteDirectory):
            await self.writer.children(ROOT.path, refresh=True)
        self.assertNotIn(ROOT.path, self.writer._children)

    async def test_native_same_size_wrong_hash_is_rejected(self):
        video = Entry(ROOT.path+'/视频.mkv', '999', size=42, account=ROOT.account, optical_hash=(3, 'b' * 40))
        self.cached[0] = video
        self.pages[ROOT.id][0] = row(video, ROOT)
        with self.assertRaises(IncompleteDirectory):
            await self.writer.children(ROOT.path, refresh=True)

    async def test_account_change_while_paging_cannot_publish_listing(self):
        async def switch(method, payload, *args, **kwargs):
            result = await self.call(method, payload, *args, **kwargs)
            if payload['page']:
                self.store.set('cloud_cache_owner', 'replacement')
            return result
        self.cloud._call_url.side_effect = switch
        with self.assertRaises(IncompleteDirectory):
            await self.reader.children(ROOT.path)
        self.assertFalse(self.reader.branches)

    async def test_stale_member_or_case_collision_or_partial_response_fails_closed(self):
        for field, value in [('fileName', '标题2'), ('fileId', '12'), ('parentId', '9'),
                             ('fileName', '不同名字'), ('fileName', '../escape')]:
            with self.subTest(field=field, value=value):
                self.reader.failed.clear()
                self.pages[ROOT.id][0] = dict(row(self.cached[0], ROOT), **{field: value})
                with self.assertRaises(IncompleteDirectory):
                    await self.reader.children(ROOT.path)
                self.assertFalse(self.reader.branches)

    async def test_parent_missing_without_evidence_or_rpc_failure_does_not_enable_fallback(self):
        for error in ['NOT_FOUND', 'UNAUTHENTICATED', 'UNAVAILABLE']:
            self.drive._list_children.side_effect = DriveError('failed', operation='GetSubFiles', grpc_code=error)
            with self.assertRaisesRegex(DriveError, 'failed'):
                await self.reader.children(folder(42).path)
        self.cloud._call_url.assert_not_awaited()

    async def test_read_ancestor_once_even_for_parallel_descendants(self):
        await self.reader.children(ROOT.path)
        top = self.entries[-1]
        children = [folder(i, top) for i in range(110, 114)]
        self.pages[top.id] = [row(e, top) for e in children]
        self.drive.stat.return_value = None
        for e in children:
            self.pages[e.id] = [row(folder(404, e), e)]
        results = await asyncio.gather(*(self.reader.children(e.path) for e in children), return_exceptions=True)
        self.assertTrue(all(isinstance(r, NativeOnlyDirectory) for r in results))
        self.assertEqual(sum(c.args[1]['parentId'] == top.id for c in self.cloud._call_url.await_args_list), 1)
