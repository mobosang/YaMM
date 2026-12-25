"""Replays for CD2 accepting a truncated first page as a complete directory."""
import json
import tempfile
import time
import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from app.cd2 import CD2, Entry, IncompleteDirectory
from app.cloud import Cloud, CloudError
from app.guangya_directory import DirectoryGuard, HOLD_SECONDS
from app.store import Store
from tests.test_strm import FILE, MOVIE, SOURCE, STREAM, StrmTestCase


def listing(parent, count, total=None):
    return {'total': count if total is None else total, 'list': [
        {'parentId': parent, 'fileId': str(i + 1), 'resType': 2, 'fileName': f'作品{i}'}
        for i in range(count)]}


class DirectoryChecks(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = Store(tmp.name)
        self.addCleanup(self.store.db.close)
        self.store.set('cloud_cache_owner', 'original')
        self.cloud = Cloud(self.store)
        self.addAsyncCleanup(self.cloud.http.aclose)
        self.guard = DirectoryGuard(self.store, self.cloud)
        self.drive = CD2('http://cd2', '', directory_guard=self.guard)
        self.addAsyncCleanup(self.drive.channel.close)
        self.drive.stat = AsyncMock(return_value=Entry(SOURCE, '456', True))
        self.entries = [Entry(f'{SOURCE}/作品{i}', str(i + 1), True) for i in range(100)]
        self.drive._list_children = AsyncMock(return_value=(self.entries, 100))
        self.read = self.cloud._call_url = AsyncMock(return_value=listing('456', 100, 3125))

    async def test_truncated_page_never_authorizes_an_archive_or_retry_storm(self):
        with self.assertRaisesRegex(IncompleteDirectory, '3125'):
            await self.drive.children(SOURCE, refresh=True)
        with self.assertRaisesRegex(IncompleteDirectory, '目录保护'):
            await self.drive.children(SOURCE)
        self.read.assert_awaited_once()
        self.assertTrue(self.read.await_args.kwargs['probe'])
        self.assertEqual(self.read.await_args.args[2], 'original')
        self.drive._list_children.assert_awaited_once()
        self.assertFalse(self.store.rows('SELECT * FROM guangya_directory_sizes'))

    async def test_exact_page_requires_identity_and_parent_and_works_in_any_order(self):
        self.read.return_value = listing('456', 100)
        self.read.return_value['list'].reverse()
        self.assertEqual(await self.drive.children(SOURCE), self.entries)
        self.read.return_value['list'][0]['fileId'] = '999'
        with self.assertRaisesRegex(IncompleteDirectory, '不一致'):
            await self.drive.children(SOURCE)

    async def test_partial_ancestor_only_defers_hidden_branches_and_expires(self):
        with self.assertRaises(IncompleteDirectory):
            await self.drive.children(SOURCE)
        self.drive._list_children.return_value = [], 0
        with self.assertRaises(IncompleteDirectory):
            await self.drive.children(SOURCE+'/未列出/2011/影片')
        self.assertEqual(self.drive._list_children.await_count, 1)
        self.assertEqual(await self.drive.children(SOURCE+'/作品0/Season 01'), [])
        with patch('app.guangya_directory.time.monotonic', return_value=10**12):
            self.assertEqual(await self.drive.children(SOURCE+'/未列出/2011/影片'), [])
        self.assertEqual(self.drive._list_children.await_count, 3)

    async def test_shrink_survives_restart_and_filtered_entries_do_not_mask_first_page(self):
        entries = self.entries * 2
        await self.guard.validate(self.drive, SOURCE, entries, 200)
        fresh = DirectoryGuard(self.store, self.cloud)
        self.read.return_value = listing('456', 30, 200)
        with self.assertRaisesRegex(IncompleteDirectory, '200'):
            await fresh.validate(self.drive, SOURCE, self.entries[:30], 30)
        self.assertEqual(self.store.rows('SELECT entries FROM guangya_directory_sizes')[0]['entries'], 200)
        self.drive._list_children.return_value = self.entries[:99], 100
        with self.assertRaises(IncompleteDirectory):
            await self.drive.children(SOURCE)

    async def test_non_guangya_does_not_pay_for_native_checks(self):
        await self.drive.children('/115/电影')
        self.read.assert_not_awaited()
        self.drive.stat.assert_not_awaited()

    async def test_wrong_parent_and_incomplete_native_pages_cannot_prove_missing(self):
        for data in ({}, {'total': 2, 'list': []}, listing('other', 1),
                     {**listing('456', 1), 'hasMore': True}):
            self.read.return_value = data
            with self.assertRaises(CloudError):
                await self.cloud.pages('/file/get_file_list', {'parentId': '456'}, verify_parent=True)

    async def test_omitted_parent_only_allowed_for_bound_root_without_ancestors(self):
        for parent, owner, extra in (
            ('456', 'original', {}), ('', None, {}), ('', 'original', {'parentId': None}),
            ('', 'original', {'parentId': '456'}), ('', 'original', {'fullParentIds': '456/'}),
        ):
            with self.subTest(parent=parent, owner=owner, extra=extra):
                data = {'total': 1, 'list': [{'fileId': '123', **extra}]}
                with patch.object(self.cloud, 'background_read', return_value=data), \
                        patch.object(self.cloud, 'call', return_value=data):
                    with self.assertRaisesRegex(CloudError, '归属异常'):
                        await self.cloud.pages('/file/get_file_list', {'parentId': parent},
                                               verify_parent=True, directory_owner=owner)

    async def test_total_without_has_more_keeps_reading_until_last_member(self):
        second = listing('456', 1, 101)
        second['list'][0].update(fileId='101', fileName='最后一项')
        self.read.side_effect = [listing('456', 100, 101), second]
        items = await self.cloud.pages('/file/get_file_list', {'parentId': '456'}, verify_parent=True)
        self.assertEqual(items[-1]['fileName'], '最后一项')
        self.assertEqual([c.args[1]['page'] for c in self.read.await_args_list], [0, 1])

    async def test_owner_changes_while_awaiting_native(self):
        async def swap(*_, **kwargs):
            self.store.set('cloud_cache_owner', 'other')
            return listing('456', 100)
        self.read.side_effect = swap
        with self.assertRaisesRegex(IncompleteDirectory, '账号'):
            await self.drive.children(SOURCE)


class GuardedPrune(StrmTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.store.set('cloud_cache_owner', 'original')
        self.path = SOURCE + '/' + FILE
        self.parent = SOURCE + '/' + MOVIE
        for i, path in enumerate(self.drive.records, 10):
            self.drive.records[path] = replace(self.drive.records[path], id=str(i))
        self.cloud = Cloud(self.store)
        self.addAsyncCleanup(self.cloud.http.aclose)
        self.guard = self.drive.directory_guard = DirectoryGuard(self.store, self.cloud)
        self.assertEqual((await self.scan())['generated'], 1)
        self.entry = self.drive.records.pop(self.path)
        self.folder = self.drive.records[self.parent]
        self.read = self.cloud._call_url = AsyncMock(return_value={'total': 0, 'list': []})

    async def test_independent_positive_or_ambiguous_answer_preserves_pointer_and_owned_sidecars(self):
        for result in ('name', 'id', 'unknown', 'timeout'):
            self.guard.holds.clear()
            self.read.side_effect = None
            if result == 'timeout':
                self.read.side_effect = CloudError('限流')
            elif result == 'unknown':
                self.read.return_value = {}
            else:
                self.read.return_value = {'total': 1, 'list': [{
                    'fileName': self.entry.name if result == 'name' else '新名字.mkv',
                    'fileId': self.entry.id if result == 'id' else '888',
                    'resType': 1, 'parentId': self.folder.id}]}
            run = await self.scan(paths=(self.path,))
            self.assertEqual((run['removed'], run['issues']), (0, 1))
            self.assertTrue((self.out / STREAM).exists())
            self.assertTrue((self.out / STREAM).with_suffix('.nfo').exists())
            current = self.store.rows('SELECT state,notice_type,artifacts FROM strm_items')[0]
            self.assertEqual(current['state'], 'done')
            self.assertNotEqual(current['notice_type'], 'Deleted')
            self.assertIn(STREAM, json.loads(current['artifacts']))

    async def test_missing_folder_is_checked_from_the_nearest_live_ancestor(self):
        self.drive.records.pop(self.parent)
        category = self.drive.records[SOURCE + '/电影']
        self.read.return_value = {'total': 1, 'list': [
            {'fileName': self.folder.name, 'fileId': self.folder.id, 'resType': 2, 'parentId': category.id}]}
        self.assertEqual((await self.scan(paths=(self.path,)))['removed'], 0)
        self.assertEqual((await self.scan(paths=(self.path,)))['removed'], 0)
        self.read.assert_awaited_once()
        self.assertTrue((self.out / STREAM).exists())

    async def test_missing_file_found_on_second_native_page_is_preserved(self):
        old = self.entry.id
        first = listing(self.folder.id, 100, 101)
        for n,item in enumerate(first['list'], 10000):
            item['fileId'] = str(n)
        self.read.side_effect = [first, {'total': 101, 'list': [
            {'parentId': self.folder.id, 'fileId': old, 'fileName': self.entry.name, 'resType': 1}]}]
        run = await self.scan(paths=(self.path,))
        self.assertEqual((run['removed'], run['issues'], self.read.await_count), (0, 1, 2))
        self.assertTrue(all(call.kwargs['probe'] and call.args[2] == 'original'
                            for call in self.read.await_args_list))
        self.assertTrue((self.out / STREAM).exists())

    async def test_account_switch_before_second_missing_page_blocks_send(self):
        first = listing(self.folder.id, 100, 101)

        async def page(url, args, owner, *, probe, before_send):
            if args['page']:
                self.store.set('cloud_cache_owner', 'other')
            before_send()
            self.assertEqual(args['page'], 0)
            return first

        self.read.side_effect = page
        run = await self.scan(paths=(self.path,))
        self.assertEqual((run['issues'], run['removed'], self.read.await_count), (1, 0, 2))
        self.assertTrue((self.out / STREAM).exists())

    async def test_double_negative_allows_owned_cleanup_but_not_a_concurrent_replacement(self):
        async def replace_file(*_, **kwargs):
            self.drive.records[self.path] = replace(self.entry, id='321')
            return {'total': 0, 'list': []}
        self.read.side_effect = replace_file
        self.assertEqual((await self.scan(paths=(self.path,)))['removed'], 0)
        self.drive.records.pop(self.path)
        self.read.side_effect = None
        self.assertEqual((await self.scan(paths=(self.path,)))['removed'], 1)
        self.assertFalse((self.out / STREAM).exists())

    async def test_partial_tree_is_not_pruned(self):
        with patch.object(self.drive, 'children', side_effect=IncompleteDirectory('100 / 594')):
            run = await self.scan()
        self.assertEqual((run['issues'], run['removed']), (1, 0))
        self.assertTrue((self.out / STREAM).exists())
        self.read.assert_not_awaited()

    async def test_ownership_change_while_checking_never_consumes_new_revision(self):
        async def change(*_, **kwargs):
            self.store.execute("UPDATE strm_items SET updated=updated+10 WHERE source=?", (self.path,))
            return {'total': 0, 'list': []}
        self.read.side_effect = change
        self.assertEqual((await self.scan(paths=(self.path,)))['removed'], 0)
        self.assertTrue((self.out / STREAM).exists())
        self.assertEqual(self.store.rows('SELECT state FROM strm_items')[0]['state'], 'done')

    async def test_protected_prune_cannot_delay_a_newer_push(self):
        self.strm.defer_path(self.plan, self.path, delay=0)

        async def push_while_waiting(*_, **kwargs):
            self.strm.defer_path(self.plan, self.path, delay=0)
            raise CloudError('清单尚未完整')

        self.read.side_effect = push_while_waiting
        run = await self.scan(paths=(self.path,))
        self.assertEqual((run['removed'], run['issues']), (0, 1))
        self.assertLessEqual(self.strm.pending[self.plan][self.path], time.time())
        self.assertTrue((self.out / STREAM).exists())

    async def test_bulk_gap_keeps_entire_scope_without_a_native_request_per_file(self):
        with self.store.db as db:
            for i in range(16):
                db.execute("""INSERT INTO strm_items(plan_id,source,artifacts,state,fingerprint,updated)
                    SELECT plan_id,source||?,artifacts,state,fingerprint,updated FROM strm_items WHERE source=?""",
                    (str(i), self.path))
        self.strm.defer_path(self.plan, self.parent, delay=0)
        start = time.time()
        run = await self.scan()
        self.assertEqual((run['removed'], run['issues']), (0, 1))
        pending, = self.store.rows('SELECT path,due FROM strm_push_pending')
        self.assertEqual(pending['path'], self.parent)
        self.assertGreaterEqual(pending['due'], start + HOLD_SECONDS)
        self.read.assert_not_awaited()
        self.assertTrue((self.out / STREAM).exists())
