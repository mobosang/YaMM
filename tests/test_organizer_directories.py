"""A native page may restore visibility. It must never replace a CD2 write check."""
import asyncio
import tempfile
import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from app.cd2 import CD2, DriveError, Entry, IncompleteDirectory
from app.cloud import Cloud
from app.guangya_directory import DirectoryGuard
from app.organizer import CachedDrive, Organizer, ScanRun
from app.organizer_directories import NativeOnlyDirectory, OrganizerDirectories
from app.organizer_local.engine import IndexedDiscovery
from app.store import Store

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

        async def gate(lane):
            waiting.set()
            await release.wait()

        cloud._raw = send
        from app.cloud import DOWNLOAD_API
        with patch('app.cloud.wait_guangya_send', side_effect=gate), patch('app.cloud.NATIVE_INTERVAL_SECONDS', 0):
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

    async def test_hidden_branch_index_capture_is_read_only_and_does_not_consume_cursor(self):
        await self.reader.children(ROOT.path)
        hidden = self.entries[-1]
        self.pages[hidden.id] = [row(folder(303, hidden), hidden)]
        self.drive.stat.return_value = None
        discovery = SimpleNamespace(discovery=self.reader, index=SimpleNamespace(capture=AsyncMock()), run=self.run)
        with self.assertRaises(NativeOnlyDirectory):
            await IndexedDiscovery.children(discovery, hidden.path)
        path, fid, items, _ = discovery.index.capture.await_args.args
        self.assertEqual((path, fid), (hidden.path, hidden.id))
        self.assertTrue(items[0].read_only)
        self.assertEqual(items[0].id, '303')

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
