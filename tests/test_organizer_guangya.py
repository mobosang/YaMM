"""Local Guangya protocol replay. No CD2 endpoint, provider token or network required."""
import asyncio
import json
import os
import unittest
from dataclasses import replace
from posixpath import basename, dirname
from unittest.mock import AsyncMock, Mock, patch

from app.cd2 import DriveError, IncompleteDirectory
from app.strm import Strm, StrmSettings
from app.strm_metadata import ProbeLinkFailure
from app.directory_clear import DirectoryClear
from app.organizer import IdentifiedCandidate
from app.organizer_guangya import NativeDrive
from app.organizer_recovery import handoff_entry
from app.organizer_rules import Clues, filename_quality
from tests.test_organizer_recovery import NativeCloudFixture
from tests.test_organizer import RULES


class NativeArchiveTests(NativeCloudFixture, unittest.IsolatedAsyncioTestCase):
    meta_key = 'native_archive'

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.store.execute('DELETE FROM organizer_files')
        with_env = patch.dict(os.environ, YAMM_RECOVERY_SHA256='')
        with_env.start()
        self.addCleanup(with_env.stop)
        del self.org.config, self.org.plan
        self.store.set('organizer_remote_rules', {'texts': [RULES], 'at': 1})
        self.org.drive = Mock(side_effect=AssertionError('ordinary archive opened CD2'))
        self.org.save_recognition({'tmdb_token': 'test'})
        self.org.save(dict(source=self.source.path, archive=self.archive.path, stable_seconds=0,
                           enabled=True, guangya_native=True, organizer_strategy='local_index'))
        self.org.identify_candidate = AsyncMock(return_value=IdentifiedCandidate(
            Clues('目标剧', 2023, 'tv', 1, 1, (1,)), {'title': '目标剧'},
            '目标剧/Season 01', basename(self.dest), '剧集', {}))
        self.cloud.raw = AsyncMock(side_effect=self.response)

    async def scan(self):
        self.org.start(1)
        queued = self.org.ready_run()
        await asyncio.wait_for(self.org.execute_run(queued), 5)
        run = self.store.rows('SELECT state,message FROM organizer_runs WHERE id=?', (queued['id'],))[0]
        self.assertEqual(run['state'], 'done', run['message'])
        rows = self.store.rows("SELECT * FROM organizer_files WHERE file_id='16'")
        self.assertEqual(len(rows), 1)
        return rows[0]

    async def test_no_cd2_scan_late_page_and_confirm_ordinary_archive(self):
        video = self.entries.pop('16')
        for i in range(413):
            self.entries[str(1000+i)] = replace(video, id=str(1000+i), path=f'{self.parent.path}/{i}.txt')
        self.entries['16'] = video
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor'], row['destination']), ('done', 2, self.dest), row['message'])
        self.assertEqual(self.sent, ['create_dir', 'move_file', 'rename'])
        self.assertEqual(self.polls, ['1'])
        self.assertEqual(self.entries['16'].path, self.dest)
        self.assertNotIn('pending', json.loads(row['plan'])['native_archive'])
        self.assertFalse(self.org.config()['push_trigger'])
        self.org.drive.assert_not_called()

    async def test_owner_bound_root_rows_and_details_omit_parent(self):
        original = self.info

        def native_info(entry):
            info = original(entry)
            if not info['parentId']:
                del info['parentId'], info['fullParentIds']
            return info

        with patch.object(self, 'info', native_info):
            row = await self.scan()
        self.assertEqual(row['state'], 'done')
        self.assertEqual(self.entries['16'].path, self.dest)
        self.org.drive.assert_not_called()

    async def test_pipeline_source_root_move_without_rename(self):
        self.org.save({'organizer_strategy': 'pipeline'})
        self.parent = self.source
        self.entries['16'] = replace(self.original, path=self.source.path+'/01.mkv')
        self.org.identify_candidate.return_value = replace(
            self.org.identify_candidate.return_value, final_name='01.mkv')
        row = await self.scan()
        self.assertEqual(row['state'], 'done', row['message'])
        self.assertEqual(self.sent, ['create_dir', 'move_file'])

    async def test_lost_move_receipt_reconciles_after_restart_without_resend(self):
        self.inject = 'move_file'
        row = await self.scan()
        self.assertEqual(row['state'], 'uncertain', row['message'])
        self.assertGreater(row['retry_at'], 0)
        with self.assertRaises(ValueError):
            self.org.save({'guangya_native': False, 'enabled': False})
        self.store.execute('UPDATE organizer_files SET retry_at=0')
        row = await self.scan()
        self.assertEqual(row['state'], 'done', row['message'])
        self.assertEqual(self.sent, ['create_dir', 'move_file', 'rename'])

    async def test_bad_gcid_never_creates_directory(self):
        self.inject = 'detail'
        row = await self.scan()
        self.assertIn('指纹', row['message'])
        self.assertFalse(self.sent)

    async def test_account_switch_fails_closed(self):
        self.inject = 'account'
        row = await self.scan()
        self.assertNotEqual(row['state'], 'done')
        self.assertFalse(self.sent)
        with self.assertRaisesRegex(IncompleteDirectory, '账号'):
            await NativeDrive.open(self.org.directory_guard, self.org.config())

    async def test_native_rename_never_overwrites(self):
        self.entries['15'] = self.season
        self.entries['17'] = replace(self.original, id='17', path=self.season.path+'/'+basename(self.dest).upper(),
                                     optical_hash=(3, 'c'*40))
        row = await self.scan()
        self.assertNotEqual(row['state'], 'done')
        self.assertFalse(self.sent)

    async def test_no_recycle_service_preserves_duplicate(self):
        self.org.directory_clear = None
        self.org.save({'wash': True})
        self.entries['15'] = self.season
        self.entries['17'] = replace(self.original, id='17', path=self.dest)
        row = await self.scan()
        self.assertIn('保留', row['message'])
        self.assertEqual(row['state'], 'planned')
        self.assertFalse(self.sent)
        self.assertEqual(self.entries['16'], self.original)

    async def test_native_requires_guangya_builtin_and_bound_owner(self):
        self.assertFalse(self.org.profile_config({'settings': '{}'})['guangya_native'])
        for values in ({'source': '/115/other'}, {'mode': 'mp_wash'}, {'mode': 'external'}):
            with self.assertRaises(ValueError):
                self.org.save(values)
        self.assertNotIn('native_account', self.org.status()['settings'])
        self.store.set('cloud_cache_owner', 'other')
        with self.assertRaisesRegex(ValueError, '账号'):
            self.org.save({'native_account': 'changed'})

    async def test_strm_positive_receipt_requires_live_provider_and_unchanged_root(self):
        self.assertEqual((await self.scan())['state'], 'done')
        entry = await handoff_entry(self.store, self.drive, 1, self.dest, self.archive.path, root_id='12')
        self.assertEqual((entry.id, entry.account, entry.optical_hash), ('16', 'g', self.original.optical_hash))
        with self.assertRaises(IncompleteDirectory):
            await handoff_entry(self.store, self.drive, 1, self.dest, self.archive.path, root_id='99')
        self.inject = 'detail'
        with self.assertRaises(IncompleteDirectory):
            await handoff_entry(self.store, self.drive, 1, self.dest, self.archive.path)

    async def test_lost_rename_receipt_only_verifies_final_path(self):
        self.inject = 'rename'
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('uncertain', 1))
        self.store.execute('UPDATE organizer_files SET retry_at=1')
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('done', 2))
        self.assertEqual(self.renamed, ['16'])

    def export_plan(self):
        root = self.store.path.parent
        service = Strm(self.store, self.org, root / 'strm', (), root / 'om-cache')
        self.addCleanup(service.om.close)
        self.addAsyncCleanup(service.http.aclose)
        pid = service.save(StrmSettings(name='光鸭', source=self.archive.path, mount='/media',
                                        output='export', mode='push'))
        return service, pid

    async def test_native_push_handoff_and_probe_without_any_cd2_login(self):
        service, pid = self.export_plan()
        config = service.plan(pid)
        self.assertFalse(service._build_go_watcher_specs({pid: config}))
        self.assertEqual((await self.scan())['state'], 'done')
        self.assertTrue(self.store.rows('SELECT 1 FROM strm_push_pending WHERE plan_id=? AND path=?',
                                         (pid, self.dest)))
        async with service.drive(config) as reader:
            root = await reader.stat(self.archive.path)
            await service._bind_root(pid, config, reader, root)
            self.assertEqual((await reader.children(self.season.path))[0].path, self.dest)
            with self.assertRaises(IncompleteDirectory):
                await reader.stat(self.original.path)
            entry = await reader.stat(self.dest)
            self.cloud.download_link = AsyncMock(return_value={'signedURL': 'https://edge.guangyacdn.com/test'})
            service.probe.native_link = AsyncMock(side_effect=AssertionError('legacy link used'))
            payload = await service.probe.resolve_link(reader, entry, 1024)
            self.assertEqual(payload['Url'], 'https://edge.guangyacdn.com/test')
            self.assertTrue(self.cloud.download_link.await_args.kwargs['probe'])
            self.cloud.download_link.return_value = {'signedURL': 'https://invalid.example/test'}
            with self.assertRaises(ProbeLinkFailure):
                await service.probe.resolve_link(reader, entry, 1024)
            self.entries['16'] = replace(self.entries['16'], optical_hash=(3, 'd'*40))
            with self.assertRaises(ProbeLinkFailure):
                await service.probe.resolve_link(reader, entry, 1024)
            self.assertEqual(self.cloud.download_link.await_count, 2)
        self.org.drive.assert_not_called()

    async def test_strm_migration_requires_both_live_root_bindings(self):
        service, pid = self.export_plan()
        config = service.plan(pid)
        bound = json.dumps([self.archive.id, self.archive.account])
        self.store.execute('UPDATE strm_plans SET source_identity=? WHERE id=?', (bound, pid))
        async with service.drive(config) as reader:
            root = await reader.stat(config['source'])
            with self.assertRaises(DriveError):
                await service._bind_root(pid, config, reader, root)
            self.org.save(dict(cd2_url='http://cd2:19798', cd2_token='test'))
            legacy = AsyncMock()
            legacy.__aenter__.return_value = legacy
            service._cd2_drive = Mock(return_value=legacy)
            legacy.stat.return_value = replace(self.archive, id='199')
            with self.assertRaises(DriveError):
                await service._bind_root(pid, config, reader, root)
            legacy.stat.return_value = self.archive
            await service._bind_root(pid, config, reader, root)
            await service._bind_root(pid, config, reader, root)
            self.assertEqual(legacy.stat.await_count, 2)

    async def test_native_export_survives_a_missing_listing_and_source_removal(self):
        service, pid = self.export_plan()
        self.assertEqual((await self.scan())['state'], 'done')
        # A completed archive is independent of the inbox hierarchy.
        del self.entries['13'], self.entries['11']
        with patch('app.strm.StrmMetadata.describe', return_value=(b'<episodedetails/>', b'<tvshow/>', {})):
            run = service.start(pid, 'push', [self.dest])
            await service.running
        result = self.store.rows('SELECT * FROM strm_runs WHERE id=?', (run,))[0]
        self.assertEqual(result['generated'], 1, result)
        pointer, = (self.store.path.parent/'strm'/'export').rglob('*.strm')
        original = pointer.read_bytes()
        self.entries.pop('16')
        service.start(pid)
        await service.running
        self.assertEqual(pointer.read_bytes(), original)
        self.assertTrue(self.store.rows("SELECT 1 FROM strm_items WHERE plan_id=? AND state='done'", (pid,)))
        self.org.drive.assert_not_called()

    def duplicate(self):
        self.org.save(dict(wash=True))
        self.entries['15'] = self.season
        self.entries['17'] = replace(self.original, id='17', path=self.dest)
        self.cloud.operation_lock = self.org.operation_lock
        self.org.directory_clear = DirectoryClear(self.store, self.cloud)
        self.cloud.delete_cleanup_targets = AsyncMock(return_value='receipt')
        self.cloud.task = AsyncMock(return_value=True)

    async def test_native_duplicate_rechecks_candidate_and_preserved_copy(self):
        self.duplicate()
        row = await self.scan()
        self.assertEqual(row['state'], 'retired', row['message'])
        self.cloud.delete_cleanup_targets.assert_awaited_once_with(['16'], expected_owner='owner')
        self.cloud.task.assert_awaited_once_with('receipt', owner='owner')
        details = [c.args[1]['fileId'] for c in self.cloud.raw.await_args_list
                   if c.args[0].endswith('get_file_detail')]
        self.assertIn('17', details)
        self.assertIn('16', details)
        self.org.drive.assert_not_called()

    async def test_conflicting_resident_detail_preserves_both_versions(self):
        self.duplicate()
        self.inject = 'changed'
        row = await self.scan()
        self.assertIn('指纹', row['message'])
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_native_nested_inbox_recycle_uses_owner_bound_wire_calls(self):
        self.duplicate()
        self.org.save(dict(source=self.parent.path))
        del self.cloud.delete_cleanup_targets, self.cloud.task
        calls = []

        async def respond(url, data, token, **opts):
            if url.endswith(('/delete_file', '/get_task_status')):
                self.assertTrue(opts['probe'])
                opts['before_send']()
                calls.append((url.split('/')[-1], data))
                if url.endswith('/delete_file'):
                    self.assertEqual(data, {'fileIds': ['16']})
                    self.assertTrue(self.store.rows("SELECT 1 FROM directory_clear_claims WHERE file_id='16'"))
                    self.entries.pop('16')
                    return {'data': {'taskId': 'receipt'}}
                return {'data': {'status': 2}}
            return await self.response(url, data, token, **opts)

        self.cloud.raw.side_effect = respond
        row = await self.scan()
        self.assertEqual(row['state'], 'retired', row['message'])
        self.assertEqual(calls, [('delete_file', {'fileIds': ['16']}), ('get_task_status', {'taskId': 'receipt'})])
        self.assertIn('17', self.entries)
        self.org.drive.assert_not_called()

    async def test_conflicting_source_hash_vetoes_recycle(self):
        self.duplicate()
        self.inject = 'detail'
        row = await self.scan()
        self.assertNotEqual(row['state'], 'retired')
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_final_resident_list_has_different_gcid_after_valid_detail(self):
        self.duplicate()
        verified = False

        async def respond(url, data, *args, **opts):
            nonlocal verified
            result = await self.response(url, data, *args, **opts)
            if url.endswith('get_file_detail') and data.get('fileId') == '17':
                verified = True
                self.entries['17'] = replace(self.entries['17'], optical_hash=(3, 'f'*40))
            return result

        self.cloud.raw.side_effect = respond
        row = await self.scan()
        self.assertTrue(verified)
        self.assertNotEqual(row['state'], 'retired')
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_lost_recycle_response_stays_claimed_and_is_not_replayed(self):
        self.duplicate()
        self.cloud.delete_cleanup_targets.side_effect = TimeoutError()
        row = await self.scan()
        self.assertEqual(row['state'], 'uncertain', row['message'])
        self.assertTrue(json.loads(row['plan'])['receipt_hold'])
        self.assertTrue(self.store.rows("SELECT 1 FROM directory_clear_claims WHERE file_id='16'"))
        await self.scan()
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertIn('17', self.entries)

    async def test_manual_removal_uses_native_fingerprint_and_requires_live_detail(self):
        self.duplicate()
        async with self.org.scan_drive(self.org.config(), None) as drive:
            entry = await drive.stat(self.original.path)
            from app.organizer import organizer_scope
            scope = organizer_scope(self.org.config(), drive.source, 1)
        row = self.org.discover(scope, entry)
        self.org.update(row['id'], state='review', message='待核对')
        stamp = self.store.rows('SELECT updated FROM organizer_files WHERE id=?', (row['id'],))[0]['updated']
        await self.org.queue_review_action(row['id'], 1, 'remove', stamp)
        self.inject = 'detail'
        await self.scan()
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        self.org.drive.assert_not_called()

    def upgrade(self):
        self.duplicate()
        self.entries['17'] = replace(self.entries['17'], optical_hash=(3, 'e'*40))
        rules = self.org.rules(self.org.config())
        self.org.recorded_quality = lambda *args: filename_quality('old.1080p.mkv', rules)
        self.org.identify_candidate.return_value = replace(
            self.org.identify_candidate.return_value, facts=filename_quality('new.2160p.mkv', rules))

        async def recycle(ids, **options):
            self.assertEqual(ids, ['17'])
            self.assertEqual(self.entries['16'].path, self.season.path+'/01.mkv')
            self.entries.pop('17')
            return 'receipt'
        self.cloud.delete_cleanup_targets.side_effect = recycle

    async def test_native_upgrade_lands_before_recycling_and_renaming(self):
        self.upgrade()
        self.entries['18'] = replace(self.original, id='18', path=self.dest[:-4]+'.zh.srt',
                                     optical_hash=(3, 'b'*40))
        row = await self.scan()
        self.assertEqual(row['state'], 'done', row['message'])
        self.assertEqual(self.entries['16'].path, self.dest)
        self.assertIn('18', self.entries)
        self.assertEqual(self.sent, ['move_file', 'rename'])
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        self.org.drive.assert_not_called()

    async def test_upgrade_unknown_task_cannot_release_old_version(self):
        self.upgrade()
        self.inject = 'task'
        row = await self.scan()
        self.assertEqual(row['state'], 'uncertain', row['message'])
        self.store.execute('UPDATE organizer_files SET retry_at=1')
        await self.scan()
        self.assertEqual(self.sent, ['move_file'])
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertIn('17', self.entries)
