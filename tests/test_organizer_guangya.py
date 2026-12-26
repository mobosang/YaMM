"""Local Guangya protocol replay. No CD2 endpoint, provider token or network required."""
import asyncio
import json
import os
import time
import unittest
from dataclasses import replace
from posixpath import basename, dirname
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import httpx

from app.cd2 import DriveError, IncompleteDirectory
from app.cloud import Cloud, TaskFailed
from app.strm import Strm, StrmSettings
from app.strm_metadata import ProbeLinkFailure
from app.directory_clear import DirectoryClear
from app.organizer import IdentifiedCandidate, ScanRun, checkpoint_settings
from app.organizer_guangya import NativeDrive, NativePlanReads, SourceReceipt, revision_issue
from app.organizer_lookup import FinalTitleMiss, NoTitleMatch, UnconfirmedTitle
from app.organizer_recovery import handoff_entry
from app.organizer_rules import Clues, filename_quality
from app.organizer_schedule import DirectoryPrefix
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

    async def test_legacy_progress_recovers_task_ids_without_counting_frozen_receipts(self):
        self.org.start(1)
        record = self.org.ready_run()
        run = ScanRun(record['id'], 1, scanned=21723, resume_config=checkpoint_settings(self.org.config()))
        for i, status in enumerate(('done', 'uncertain', 'uncertain'), 1):
            item = self.org.discover('legacy', replace(self.original, id=str(i), path=f'/source/{i}.mkv'))
            self.org.update(item['id'], state=status, plan=json.dumps(dict(receipt_hold=i == 2)))
            run.results[item['id']] = status
        run.pending_entries[self.original.path] = self.original
        payload = json.loads(run.checkpoint())
        del payload['files'], payload['transfer_resume']
        with self.store.db:
            self.org.save_checkpoint(run, False, time.time())
            self.store.db.execute('UPDATE organizer_scan_checkpoints SET payload=? WHERE run_id=?',
                                  (json.dumps(payload), run.id))
        with patch.object(self.org, 'scan', new_callable=AsyncMock) as scan:
            await self.org.execute_run(record)
        status = scan.await_args.kwargs['run'].status({})
        self.assertEqual(status['file_progress'], dict(total=3, done=1, pending=1, skipped=0, retired=0,
                                                        review=1, receipts=1, frozen=1, partial=True))
        self.assertEqual(status['counts']['review'], 1)
        message = self.store.rows('SELECT message FROM organizer_runs WHERE id=?', (run.id,))[0]['message']
        self.assertIn('待处理 2 个', message)
        self.assertIn('历史冻结回执 1 条', message)

    async def test_first_root_page_descends_and_starts_recognition_before_page_two(self):
        for i in range(105):
            self.entries[str(1000+i)] = replace(self.original, id=str(1000+i), path=f'{self.source.path}/{i}.txt')
        self.entries['2000'] = replace(self.parent, id='2000', path=self.source.path + '/尾页')
        identified = asyncio.Event()
        seen = []
        async def identify(*args, **kwargs):
            identified.set()
            return self.org.identify_candidate.return_value
        async def respond(url, data, *args, **opts):
            if url.endswith('/get_file_list'):
                seen.append((data['parentId'], data['page']))
                if data['parentId'] == self.source.id and data['page'] == 1:
                    await asyncio.wait_for(identified.wait(), 2)
            return await self.response(url, data, *args, **opts)
        self.org.identify_candidate.side_effect = identify
        self.cloud.raw.side_effect = respond
        row = await self.scan()
        self.assertEqual(row['state'], 'done', row['message'])
        self.assertEqual(seen.count((self.source.id, 0)), 1)
        self.assertIn(('2000', 0), seen)
        self.org.identify_candidate.assert_awaited_once()

    def cleanup_worker(self):
        clear = self.org.directory_clear = DirectoryClear(self.store, self.cloud)
        self.cloud.operation_lock = self.org.operation_lock
        self.cloud.task = AsyncMock(return_value=True)
        async def recycle(ids, *, expected_owner, before_send):
            self.assertEqual(expected_owner, 'owner')
            before_send()
            fid, = ids
            self.assertNotIn(fid, (self.source.id, self.archive.id))
            self.assertTrue(self.entries.pop(fid).directory)
            return 'task-' + fid
        self.cloud.delete_cleanup_targets = AsyncMock(side_effect=recycle)
        async def step():
            self.store.execute('UPDATE directory_clear_parts SET next_at=0')
            await clear.step_organizer_empty(self.org)
        return step

    async def test_native_empty_walk_climbs_only_after_receipts_and_excludes_source(self):
        step = self.cleanup_worker()
        season = replace(self.parent, id='42', path=self.parent.path+'/Season 01')
        self.entries['42'] = self.parent = season
        self.entries['16'] = replace(self.original, path=season.path+'/01.mkv')
        self.assertEqual((await self.scan())['state'], 'done')
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        await step()
        self.assertNotIn('42', self.entries)
        self.assertIn('13', self.entries)
        self.cloud.task.return_value = False
        await step()
        self.assertEqual(self.cloud.delete_cleanup_targets.await_count, 1)
        self.cloud.task.return_value = True
        for _ in range(4):
            await step()
        self.assertNotIn('13', self.entries)
        self.assertIn('11', self.entries)
        self.assertEqual(self.cloud.delete_cleanup_targets.await_count, 2)
        self.assertEqual(self.entries['16'].path, self.dest)
        self.org.drive.assert_not_called()

    async def test_stale_empty_queue_does_not_block_current_scan(self):
        step = self.cleanup_worker()
        await self.scan()
        with self.store.db as db:
            db.execute("INSERT INTO organizer_runs(id,profile_id,trigger,state,created) VALUES (0,1,'manual','done',0)")
            for i in range(132):
                fid = str(i + 2000)
                token = f'legacy-{i}'
                db.execute("""INSERT INTO directory_clears(id,parent_id,parent_name,items,state,created,organizer_run_id)
                              VALUES (?,'11','inbox',?,'organizer_empty',0,0)""",
                           (token, json.dumps([dict(id=fid, scope='old', owner='owner')])))
                db.execute("""INSERT INTO directory_clear_parts(clear_id,part,ids,state,task)
                              VALUES (?,0,?,'queued',?)""", (token, json.dumps([fid]), 'task' if i == 0 else ''))
            db.execute("INSERT INTO directory_clear_claims VALUES ('2001','legacy-1')")
        await step()
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertNotIn('13', self.entries)
        self.assertEqual(len(self.store.rows("SELECT id FROM directory_clears WHERE state='blocked'")), 128)
        self.assertEqual(len(self.store.rows("""SELECT id FROM directory_clears
            WHERE state='organizer_empty' AND id IN ('legacy-0','legacy-1')""")), 2)

    def unidentified(self, error, *, enabled=True):
        self.duplicate()
        self.entries.pop('17')
        self.org.save(dict(recycle_unidentified=enabled))
        self.org.identify_candidate.side_effect = error

    async def test_only_final_title_miss_recycles_verified_source(self):
        sent = self.delayed_auto_recycle(lambda _: None)
        row = await self.scan()
        self.assertEqual(row['state'], 'retired', row['message'])
        self.assertTrue(json.loads(row['plan'])['auto_unidentified'])
        self.assertEqual(sent, [['16']])
        self.assertIn('16', [c.args[1]['fileId'] for c in self.cloud.raw.await_args_list
                             if c.args[0].endswith('get_file_detail')])

    async def test_unidentified_is_opt_in(self):
        self.unidentified(FinalTitleMiss('没有片名'), enabled=False)
        self.assertEqual((await self.scan())['state'], 'review')
        self.cloud.delete_cleanup_targets.assert_not_called()

    async def test_unidentified_authority_does_not_follow_copy_or_changed_source(self):
        self.org.save(dict(recycle_unidentified=True))
        copy = self.org.create('其他方案', {}, copy_from=1)
        self.assertFalse(self.org.config(copy)['recycle_unidentified'])
        self.org.save(dict(source=self.source.path + '2'))
        self.assertFalse(self.org.config(1)['recycle_unidentified'])

    async def test_unidentified_does_not_override_archive_or_receipt(self):
        self.unidentified(FinalTitleMiss('没有片名'))
        self.store.execute("""INSERT INTO organizer_files(profile_id,scope,file_id,source,size,modified,state,created,updated)
                           VALUES(1,'older','16','/another',200,'older','uncertain',0,0)""")
        self.org.start(1)
        await self.org.execute_run(self.org.ready_run())
        self.assertEqual([r['state'] for r in self.store.rows("SELECT state FROM organizer_files ORDER BY id")],
                         ['uncertain', 'review'])
        self.cloud.delete_cleanup_targets.assert_not_called()

    async def test_ambiguous_match_cannot_authorize_recycle(self):
        self.unidentified(UnconfirmedTitle('没有片名'))
        self.assertEqual((await self.scan())['state'], 'review')
        self.cloud.delete_cleanup_targets.assert_not_called()

    async def test_initial_miss_cannot_authorize_recycle(self):
        self.unidentified(NoTitleMatch('没有片名'))
        self.assertEqual((await self.scan())['state'], 'review')
        self.cloud.delete_cleanup_targets.assert_not_called()

    async def test_invalid_ai_replies_never_queue_native_deletions(self):
        self.duplicate()
        self.entries.pop('17')
        del self.org.identify_candidate  # Exercise recognition through the real organizer.
        self.org.save(dict(recycle_unidentified=True))
        self.org.save_recognition({'tmdb_token': 'test', 'ai_providers': [
            {'url': 'https://ai.invalid/v1/chat/completions', 'model': 'mock'}]})
        def answer(*, choice=None, message=None, fields=None, **envelope):
            content = json.dumps({'title': '', 'media_type': 'movie', **(fields or {})})
            msg = {'role': 'assistant', 'content': content, **(message or {})}
            return {'choices': [{'finish_reason': 'stop', 'message': msg, **(choice or {})}], **envelope}

        error = {'error': {'message': 'provider failed'}}
        samples = {
            'ChoiceError': answer(choice=error),
            'MessageError': answer(message=error),
            'UserRole': answer(message={'role': 'user'}),
            'NullConfidence': answer(fields={'confidence': None}),
            'NullFinish': answer(choice={'finish_reason': None}),
            'Failed': answer(status='failed'),
            'Truncated': answer(status='incomplete', incomplete_details={'reason': 'max_output_tokens'}),
        }
        replies = {}
        for index, (name, response) in enumerate(samples.items()):
            fid = str(16 + index)
            filename = name + '.2024.1080p.mkv'
            self.entries[fid] = replace(self.original, id=fid, path=self.parent.path + '/' + filename,
                                        optical_hash=(3, f'{index+1:040x}'))
            replies[filename] = response

        def respond(request):
            if request.method != 'POST':
                return httpx.Response(200, json={'results': []})
            payload = json.loads(json.loads(request.content)['messages'][-1]['content'])
            return httpx.Response(200, json=replies.pop(payload['filename']))

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            self.org.http = client
            await self.scan()
        self.assertFalse(replies)
        rows = self.store.rows('SELECT file_id,state,plan FROM organizer_files')
        self.assertEqual(len(rows), len(samples))
        for row in rows:
            self.assertEqual((row['state'], row['plan']), ('review', ''))
            self.assertIn(row['file_id'], self.entries)
        self.assertFalse(self.store.rows('SELECT * FROM directory_clear_claims'))
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_no_title_detail_mismatch_preserves_source(self):
        self.unidentified(FinalTitleMiss('没有片名'))
        self.inject = 'detail'
        self.assertNotEqual((await self.scan())['state'], 'retired')
        self.cloud.delete_cleanup_targets.assert_not_called()

    async def test_auto_recycle_rechecks_switch_before_submission(self):
        self.unidentified(FinalTitleMiss('没有片名'))
        async def disable(url, data, *args, **opts):
            result = await self.response(url, data, *args, **opts)
            if url.endswith('get_file_detail') and data.get('fileId') == '16':
                self.store.execute("""UPDATE organizer_profiles SET settings=json_remove(settings,'$.recycle_unidentified')
                                   WHERE id=1""")
            return result
        self.cloud.raw.side_effect = disable
        self.assertEqual((await self.scan())['state'], 'review')
        self.cloud.delete_cleanup_targets.assert_not_called()
        self.assertIn('16', self.entries)

    async def assert_legacy_recycle_blocked(self, **evidence):
        self.unidentified(FinalTitleMiss('没有片名'))
        make_plan = self.org.unidentified_plan

        def legacy(*args):
            plan = make_plan(*args)
            plan.pop('strict_title_reply', None)
            plan.pop('title_reply_version', None)
            plan.update(evidence)
            return plan

        self.org.unidentified_plan = legacy
        row = await self.scan()
        self.assertEqual((row['state'], row['plan']), ('review', ''))
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertIn('16', self.entries)

    async def test_legacy_unsubmitted_auto_recycle_needs_new_title_evidence(self):
        await self.assert_legacy_recycle_blocked()

    async def test_unsubmitted_plan_with_old_json_only_proof_keeps_source(self):
        await self.assert_legacy_recycle_blocked(strict_title_reply=True)

    async def test_unsubmitted_plan_without_completion_check_keeps_source(self):
        await self.assert_legacy_recycle_blocked(title_reply_version=2)

    def delayed_auto_recycle(self, change, *, lost=False):
        self.unidentified(FinalTitleMiss('没有片名'))
        # Exercise the real token check and final raw() callback separately.
        del self.cloud.delete_cleanup_targets
        sent = []

        async def delayed(url, data, *args, **opts):
            if not url.endswith('/delete_file'):
                return await self.response(url, data, *args, **opts)
            self.assertFalse(self.store.rows('SELECT * FROM directory_clear_claims'))
            self.assertEqual(self.store.rows('SELECT state FROM organizer_files'), [dict(state='planned')])
            with patch('app.organizer.time', wraps=time) as clock:
                change(clock)
                opts['before_send']()
            sent.append(data['fileIds'])
            row, = self.store.rows('SELECT state,plan FROM organizer_files')
            self.assertEqual(row['state'], 'moving')
            token = json.loads(row['plan'])['steps'][0]['clear_id']
            self.assertEqual(self.store.rows('SELECT clear_id FROM directory_clear_claims WHERE file_id=?',
                                             ('16',)), [dict(clear_id=token)])
            if lost:
                raise TimeoutError('lost after submission')
            return {'data': {'taskId': 'receipt'}}

        self.cloud.raw.side_effect = delayed
        return sent

    async def rejected_auto_recycle(self, change):
        sent = self.delayed_auto_recycle(change)
        row = await self.scan()
        self.assertTrue(any(c.args[0].endswith('/delete_file') for c in self.cloud.raw.await_args_list))
        self.assertFalse(sent)
        self.assertEqual((row['state'], row['plan']), ('review', ''), row['message'])
        for table in ('directory_clears', 'directory_clear_parts', 'directory_clear_claims', 'cleanup_claims'):
            self.assertFalse(self.store.rows(f'SELECT * FROM {table}'), table)
        self.cloud.task.assert_not_awaited()

    async def test_auto_recycle_disabled_while_waiting_to_send(self):
        await self.rejected_auto_recycle(lambda _: self.store.execute(
            """UPDATE organizer_profiles SET settings=json_remove(settings,'$.recycle_unidentified') WHERE id=1"""))

    async def test_auto_recycle_rejects_changed_scope_while_waiting_to_send(self):
        await self.rejected_auto_recycle(lambda _: self.store.execute(
            """UPDATE organizer_profiles SET settings=json_set(settings,'$.archive','/光鸭云盘/其他') WHERE id=1"""))

    async def test_auto_recycle_rejects_expired_proof_while_waiting_to_send(self):
        def expire(clock):
            clock.monotonic.return_value = time.monotonic() + 11
        await self.rejected_auto_recycle(expire)

    async def test_auto_recycle_rejects_account_change_during_wait(self):
        await self.rejected_auto_recycle(lambda _: self.store.set('cloud_cache_owner', 'other'))

    async def test_auto_recycle_cannot_replace_newer_task_during_wait(self):
        sent = self.delayed_auto_recycle(lambda _: self.store.execute(
            """UPDATE organizer_files SET state='review', message='新任务', plan='', updated=updated+1"""))
        row = await self.scan()
        self.assertFalse(sent)
        self.assertEqual((row['state'], row['message']), ('review', '新任务'))
        self.assertFalse(self.store.rows('SELECT * FROM directory_clear_claims'))

    async def test_auto_recycle_lost_response_stays_claimed_and_is_not_resent(self):
        sent = self.delayed_auto_recycle(lambda _: None, lost=True)
        first = await self.scan()
        self.assertEqual(first['state'], 'uncertain')
        self.assertEqual((await self.scan())['state'], 'uncertain')
        self.assertEqual(sent, [['16']])
        self.assertTrue(self.store.rows('SELECT 1 FROM directory_clear_claims'))

    async def test_conflicting_middle_ancestor_blocks_native_write(self):
        season = replace(self.parent, id='30', path=self.parent.path+'/Season 01')
        self.entries['30'] = season
        self.entries['16'] = replace(self.original, path=season.path+'/01.mkv')
        self.parent = season
        self.entries['15'] = self.season

        def info(entry):
            data = NativeCloudFixture.info(self, entry)
            if entry.id == '16' and dirname(entry.path) == season.path:
                data['fullParentIds'] = '11/999/30/'
            return data
        self.info = info
        row = await self.scan()
        self.assertNotEqual(row['state'], 'done')
        self.assertFalse(self.sent)
        self.assertEqual(dirname(self.entries['16'].path), season.path)

    async def test_checkpoint_ancestor_conflict_is_not_hidden_by_matching_listing(self):
        view = await NativeDrive.open(self.org.directory_guard, self.org.config())
        await view.children(self.source.path)
        view.expected[self.parent.path] = '999'
        with self.assertRaises(IncompleteDirectory):
            await view.file_detail(self.original, self.parent, view.source)

    def same_season(self):
        self.entries['15'] = self.season
        for i in range(1, 6):
            self.entries[str(i+15)] = replace(self.original, id=str(i+15), path=f'{self.parent.path}/{i:02}.mkv',
                                               optical_hash=(3, f'{i:040x}'))
        base = self.org.identify_candidate.return_value
        async def identify(lookup, rules, config, entry, **kwargs):
            number = int(entry.id) - 15
            return replace(base, clues=replace(base.clues, episodes=(number,)),
                           final_name=f'目标剧 - S01E{number:02}.mkv')
        self.org.identify_candidate.side_effect = identify

    async def test_native_season_batches_only_fresh_members_and_polls_once(self):
        self.same_season()
        await self.scan()
        self.assertEqual(self.moves, [['16', '17', '18', '19'], ['20']])
        self.assertEqual(self.polls, ['1', '2'])
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='done'")), 5)
        # Per batch: one target listing before send, one after the move and one
        # after all renames. Each source keeps its own pre-send detail.
        reads = [(c.args[0].split('/')[-1], c.args[1]) for c in self.cloud.raw.await_args_list]
        self.assertEqual(sum(op == 'get_file_list' and data['parentId'] == '15' for op, data in reads), 6)
        self.assertEqual(self.video_details(), ['16', '17', '18', '19', '20'])

    async def test_admission_reuses_interleaved_positive_siblings_only(self):
        view = await NativeDrive.open(self.org.directory_guard, self.org.config())
        other = self.entries['30'] = replace(self.parent, id='30', path=self.source.path+'/另一部')
        self.entries['31'] = replace(self.original, id='31', path=other.path+'/01.mkv')
        await view.children(self.source.path)
        a, = await view.children(self.parent.path, discovery=True)
        b, = await view.children(other.path, discovery=True)
        self.cloud.raw.reset_mock()
        for item in (a, b, a):
            self.assertEqual(await view.admit(item, 0), item)
        self.cloud.raw.assert_not_awaited()
        self.assertEqual(view.index_counts['verify_parent_reuse'], 3)
        # An observation before stabilization cannot prove that a member is still present.
        self.entries['16'] = replace(self.original, size=300)
        self.assertEqual((await view.admit(a, time.time()+1)).size, 300)
        new = replace(b, path=other.path+'/02.mkv', id='32')
        self.entries['32'] = new
        self.assertEqual(await view.admit(new, 0), new)
        view.invalidate(other.path)
        del self.entries['31']
        self.assertIsNone(await view.admit(b, 0))
        self.store.set('cloud_cache_owner', 'another')
        with self.assertRaises(IncompleteDirectory):
            await view.admit(new, 0)

    async def test_admission_rejects_expired_snapshot_and_late_refresh_after_write(self):
        view = await NativeDrive.open(self.org.directory_guard, self.org.config())
        await view.children(self.source.path)
        a, = await view.children(self.parent.path, discovery=True)
        path = self.parent.path
        view.admissions[path] = replace(view.admissions[path], completed=time.monotonic()-11)
        self.entries['16'] = replace(self.original, size=300)
        self.assertEqual((await view.admit(a, 0)).size, 300)

        async def concurrent(url, data, *args, **kwargs):
            result = await self.response(url, data, *args, **kwargs)
            if url.endswith('/get_file_list') and data['parentId'] == '13':
                view.invalidate(path)
            return result
        self.cloud.raw.side_effect = concurrent
        await view.children(path, discovery=True)
        self.assertNotIn(path, view.admissions)

    async def test_one_parent_read_survives_cancelled_caller_and_unrelated_write(self):
        self.same_season()
        view = await NativeDrive.open(self.org.directory_guard, self.org.config())
        await view.children(self.source.path)
        files = [replace(self.entries[str(i)], account=view.account) for i in range(16, 21)]
        started, proceed = asyncio.Event(), asyncio.Event()
        listing = view.listing

        async def delayed(*args, **kwargs):
            started.set()
            await proceed.wait()
            return await listing(*args, **kwargs)

        self.cloud.raw.reset_mock()
        with patch.object(view, 'listing', side_effect=delayed):
            first = asyncio.create_task(view.admit(files[0], 0))
            await started.wait()
            followers = [asyncio.create_task(view.admit(e, 0)) for e in files[1:]]
            await asyncio.sleep(0)
            view.invalidate(self.season.path)
            first.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await first
            proceed.set()
            self.assertEqual(await asyncio.gather(*followers), files[1:])
        self.assertEqual(self.cloud.raw.await_count, 2)
        self.assertEqual(view.index_counts['verify_parent_joined'], 4)
        self.assertFalse(view.admission_reads.pending)
        self.assertFalse(view.observations)

    async def test_discovery_can_supply_positive_only_after_stability(self):
        view = await NativeDrive.open(self.org.directory_guard, self.org.config())
        await view.children(self.source.path)
        entry = replace(self.original, account=view.account)
        path = self.parent.path
        self.cloud.raw.reset_mock()
        _, positive, later = await asyncio.gather(view.children(path, discovery=True),
            view.admit(entry, 0), view.admit(entry, time.time() + 1))
        self.assertEqual((positive, later), (entry, entry))
        self.assertEqual(self.cloud.raw.await_count, 4)
        self.assertEqual(view.index_counts['verify_parent_joined'], 1)
        self.assertEqual(view.index_counts['verify_parent_stability'], 1)

    async def test_inflight_invalidated_parent_cannot_repopulate_or_hide_new_entry(self):
        view = await NativeDrive.open(self.org.directory_guard, self.org.config())
        await view.children(self.source.path)
        old = replace(self.original, account=view.account)
        started, release = asyncio.Event(), asyncio.Event()
        listing = view.listing

        async def delayed(*args, **kwargs):
            result = await listing(*args, **kwargs)
            if not started.is_set():
                started.set()
                await release.wait()
            return result

        with patch.object(view, 'listing', side_effect=delayed):
            early = asyncio.create_task(view.admit(old, 0))
            await started.wait()
            view.invalidate(self.parent.path)
            current = self.entries['16'] = replace(old, size=300)
            self.assertEqual(await view.admit(current, 0), current)
            release.set()
            with self.assertRaises(IncompleteDirectory):
                await early
        self.assertEqual(view.admissions[self.parent.path].members[old.path], current)
        self.assertEqual(view.index_counts['verify_parent_invalidated'], 1)
        self.assertFalse(view.admission_reads.pending)

    async def test_departure_inventory_only_supplies_surviving_positives(self):
        view = await NativeDrive.open(self.org.directory_guard, self.org.config())
        await view.children(self.source.path)
        parent = await view.source_folder(self.parent.path)
        old = replace(self.original, account=view.account)
        journal = replace(parent, modified='')
        view.confirmed_departure(SourceReceipt(journal, (old,), time.monotonic(), time.time()))
        self.cloud.raw.reset_mock()
        self.assertEqual(await view.admit(old, 0), old)
        self.cloud.raw.assert_not_awaited()
        # The parent ctime is identical even after a new arrival or a rename.
        new = self.entries['17'] = replace(old, id='17', path=parent.path+'/02.mkv')
        self.assertEqual(await view.admit(new, 0), new)
        self.assertEqual(self.cloud.raw.await_count, 2)
        self.entries['16'] = replace(old, path=parent.path+'/moved.mkv')
        view.invalidate(parent.path)
        self.assertIsNone(await view.admit(old, 0))
        self.assertEqual(self.cloud.raw.await_count, 4)
        self.entries['17'] = replace(new, size=301)
        # Even a cached positive cannot authorize a write.
        with self.assertRaises(IncompleteDirectory):
            await view.source_inventory(new, parent)

    async def test_concurrent_failure_does_not_cache_a_partial_directory(self):
        view = await NativeDrive.open(self.org.directory_guard, self.org.config())
        await view.children(self.source.path)
        entry = replace(self.original, account=view.account)
        with patch.object(view, 'listing', side_effect=IncompleteDirectory('分页不完整')) as listing:
            failed = await asyncio.gather(*(view.admit(entry, 0) for _ in range(3)), return_exceptions=True)
            self.assertTrue(all(isinstance(exc, IncompleteDirectory) for exc in failed))
            listing.assert_awaited_once()
        self.assertFalse(view.admission_reads.pending)
        self.assertNotIn(self.parent.path, view.admissions)
        self.assertEqual(await view.admit(entry, 0), entry)

    async def test_two_resolution_slots_batch_by_edition_without_overwriting(self):
        self.entries['15'] = self.season
        self.org.save(dict(wash=True))
        self.org.import_rules("""
quality:
  - id: balanced
    version: {enabled: true, dimensions: [resolution], max_versions: 2}
""")
        for index in range(8):
            fid = str(16 + index)
            resolution = ('1080p', '2160p')[index % 2]
            name = f'S01E{index//2+1:02} - {resolution}.mkv'
            self.entries[fid] = replace(self.original, id=fid, path=f'{self.parent.path}/{name}',
                                        optical_hash=(3, f'{index+1:040x}'))
        base = self.org.identify_candidate.return_value

        async def identify(lookup, rules, config, entry, **kwargs):
            episode = (int(entry.id)-16)//2+1
            return replace(base, clues=replace(base.clues, episodes=(episode,)),
                           facts=filename_quality(entry.name, rules), final_name='目标剧 - '+entry.name)

        self.org.identify_candidate.side_effect = identify
        await self.scan()
        self.assertEqual(self.moves, [['16', '18', '20', '22'], ['17', '19', '21', '23']])
        self.assertEqual(len(set(e.path for e in self.entries.values() if dirname(e.path) == self.season.path)), 8)
        self.assertEqual(self.sent.count('rename'), 8)
        self.assertFalse(self.store.rows("SELECT id FROM organizer_files WHERE state<>'done'"))

    def video_details(self):
        return [c.args[1]['fileId'] for c in self.cloud.raw.await_args_list
                if c.args[0].endswith('/get_file_detail') and c.args[1]['fileId'] in ('16', '17', '18', '19', '20')]

    async def test_live_detail_counts_only_completed_episode_request_starts(self):
        self.same_season()
        counts = None
        run = None
        damaged = False

        async def send(url, data, token):
            nonlocal counts, damaged, run
            run = self.org.active_run
            counts = run.index_counts
            result = await self.response(url, data, token, probe=True, before_send=lambda: None)
            if not damaged and data.get('parentId') == '15' and len(self.renamed) == 4:
                next(e for e in result['data']['list'] if e['fileId'] == '17').pop('gcid')
                damaged = True
            return result

        self.cloud.raw = Cloud.raw.__get__(self.cloud)
        self.cloud._raw = send
        with patch('app.cloud._NativeTurn.delay', return_value=0):
            await self.scan()
        self.assertTrue(damaged)
        self.assertEqual(counts['ordinary_tv_once'], 4)
        self.assertEqual(counts['ordinary_tv_twice'], 1)
        self.assertEqual(counts['ordinary_tv_details'], 6)
        self.assertEqual(counts['ordinary_tv_unobserved'], 0)
        rate = self.cloud.native_rates()['get_file_detail']
        self.assertGreater(rate['calls'], 6)
        self.assertEqual(rate['calls'], sum(rate['sources'].values()))
        self.assertEqual(rate['sources'], rate['source_totals'])
        self.assertEqual(rate['sources']['source_file'], 5)
        self.assertEqual(rate['sources']['fallback_file'], 1)
        self.assertEqual(rate['sources']['landing_dir'], 6)
        self.assertEqual(counts['landing_fallback_identity'], 1)
        self.assertNotIn('detail_sources', run.progress.throughput())
        totals = {key.removeprefix('detail_'): value for key, value in run.progress.metrics.items()
                  if key.startswith('detail_')}
        self.assertEqual(totals, rate['sources'])
        restored = ScanRun(run.id, run.profile_id)
        restored.restore(run.checkpoint())
        self.assertEqual(restored.progress.metrics['detail_source_file'], 5)

    async def test_created_season_replans_all_four_after_new_folder_is_confirmed(self):
        self.same_season()
        del self.entries['15'], self.entries['20']
        await self.scan()
        self.assertEqual(self.moves, [['16', '17', '18', '19']])
        self.assertEqual(self.sent, ['create_dir', 'move_file'] + ['rename'] * 4)
        self.assertEqual(self.polls, ['1'])
        self.assertEqual(self.video_details(), ['16', '16', '17', '18', '19'])
        self.assertFalse(self.store.rows("SELECT id FROM organizer_files WHERE state<>'done'"))

    async def test_newly_ready_siblings_join_before_target_proof_without_rechecking_earlier_files(self):
        self.same_season()
        upcoming = DirectoryPrefix.upcoming

        def staggered(prefix, *, recycle=False):
            queued = upcoming(prefix, recycle=recycle)
            return queued if '17' in self.video_details() else queued[:1]

        with patch.object(DirectoryPrefix, 'upcoming', staggered):
            await self.scan()
        self.assertEqual(self.moves, [['16', '17', '18', '19'], ['20']])
        self.assertEqual(self.video_details(), ['16', '17', '18', '19', '20'])
        self.assertEqual(self.polls, ['1', '2'])

    async def test_created_season_occupied_before_first_move_is_not_overwritten(self):
        self.same_season()
        del self.entries['15']
        self.cloud.delete_cleanup_targets = AsyncMock(side_effect=AssertionError('cannot delete an occupied slot'))

        async def occupied(url, data, *args, **kwargs):
            result = await self.response(url, data, *args, **kwargs)
            if url.endswith('/create_dir'):
                self.entries['31'] = replace(self.original, id='31', path=self.dest, optical_hash=(3, 'c'*40))
            return result

        self.cloud.raw.side_effect = occupied
        row = await self.scan()
        self.assertNotEqual(row['state'], 'done')
        self.assertEqual(self.entries['31'].path, self.dest)
        self.assertEqual(dirname(self.entries['16'].path), self.parent.path)
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_single_move_without_rename_uses_one_file_detail_and_one_landing(self):
        self.entries['15'] = self.season
        self.org.identify_candidate.return_value = replace(
            self.org.identify_candidate.return_value, final_name='01.mkv')
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('done', 1))
        self.assertEqual(self.sent, ['move_file'])
        self.assertEqual(self.video_details(), ['16'])
        self.assertEqual(sum(c.args[0].endswith('get_file_list') and c.args[1]['parentId'] == '15'
                             for c in self.cloud.raw.await_args_list), 2)

    async def test_only_ambiguous_final_name_falls_back_to_detail(self):
        self.same_season()
        damaged = False

        async def hide_hash(url, data, *args, **opts):
            nonlocal damaged
            result = await self.response(url, data, *args, **opts)
            if not damaged and data.get('parentId') == '15' and len(self.renamed) == 4:
                next(e for e in result['data']['list'] if e['fileId'] == '17').pop('gcid')
                damaged = True
            return result

        self.cloud.raw.side_effect = hide_hash
        await self.scan()
        self.assertTrue(damaged)
        self.assertCountEqual(self.video_details(), ['16', '17', '17', '18', '19', '20'])
        self.assertEqual(self.renamed, ['16', '17', '18', '19', '20'])
        self.assertFalse(self.store.rows("SELECT id FROM organizer_files WHERE state<>'done'"))

    async def test_changed_move_member_keeps_intent_and_cannot_rename_or_handoff(self):
        self.same_season()

        async def substitute(url, data, *args, **opts):
            result = await self.response(url, data, *args, **opts)
            if url.endswith('/move_file') and '17' in data['fileIds']:
                self.entries['17'] = replace(self.entries['17'], optical_hash=(3, 'e'*40))
            return result

        self.cloud.raw.side_effect = substitute
        with patch('app.strm_queue.handoff') as handoff:
            await self.scan()
        self.assertEqual(self.renamed, ['16', '18', '19', '20'])
        self.assertEqual(self.video_details().count('17'), 2)
        self.assertEqual(handoff.call_count, 4)
        self.assertFalse(any('S01E02' in c.args[2] for c in handoff.call_args_list))
        row, = self.store.rows("SELECT * FROM organizer_files WHERE state<>'done'")
        self.assertEqual((row['file_id'], row['state'], row['cursor']), ('17', 'uncertain', 0))
        self.assertEqual(json.loads(row['plan'])['native_archive']['pending']['task'], '1')

    async def test_truncated_final_listing_requires_new_detail_for_each_rename(self):
        self.same_season()
        truncated = False

        async def truncate(url, data, *args, **opts):
            nonlocal truncated
            result = await self.response(url, data, *args, **opts)
            if not truncated and data.get('parentId') == '15' and len(self.renamed) == 4:
                # All our files are present, but the directory is incomplete.
                result['data']['total'] += 1
                truncated = True
            return result

        self.cloud.raw.side_effect = truncate
        await self.scan()
        self.assertTrue(truncated)
        self.assertCountEqual(self.video_details(), ['16', '17', '18', '19'] * 2 + ['20'])
        self.assertEqual(self.renamed, ['16', '17', '18', '19', '20'])
        self.assertEqual(self.polls, ['1', '2'])

    async def test_lost_rename_only_holds_that_member_across_restart(self):
        self.same_season()

        async def lose_one(url, data, *args, **opts):
            self.inject = 'rename' if data.get('fileId') == '17' else None
            return await self.response(url, data, *args, **opts)

        self.cloud.raw.side_effect = lose_one
        await self.scan()
        row, = self.store.rows("SELECT * FROM organizer_files WHERE state<>'done'")
        self.assertEqual((row['file_id'], row['state'], row['cursor']), ('17', 'uncertain', 1))
        self.assertEqual(json.loads(row['plan'])['native_archive']['pending']['op'], 'rename')
        self.store.execute('UPDATE organizer_files SET retry_at=0')
        await self.scan()
        self.assertFalse(self.store.rows("SELECT id FROM organizer_files WHERE state<>'done'"))
        self.assertEqual(self.video_details().count('17'), 2)
        self.assertEqual(self.renamed, ['16', '17', '18', '19', '20'])
        self.assertEqual(self.polls, ['1', '2'])

    async def test_rename_wait_expiry_revalidates_before_first_send(self):
        self.entries['15'] = self.season
        expired = False

        async def delay(url, data, *args, **opts):
            nonlocal expired
            if not expired and url.endswith('/rename'):
                expired = True
                with patch('app.organizer_guangya.time') as clock:
                    clock.monotonic.return_value = time.monotonic() + 12
                    return await self.response(url, data, *args, **opts)
            return await self.response(url, data, *args, **opts)

        self.cloud.raw.side_effect = delay
        row = await self.scan()
        self.assertTrue(expired)
        self.assertEqual(self.video_details(), ['16', '16', '16'])
        self.assertEqual((row['state'], row['cursor']), ('done', 2))
        self.assertEqual(self.sent, ['move_file', 'rename'])

    def restamp_moves(self):
        changed = {}

        def info(entry):
            data = NativeCloudFixture.info(self, entry)
            if entry.id in changed:
                data['ctime'] = changed[entry.id]
            return data

        async def send(url, data, *args, **opts):
            result = await self.response(url, data, *args, **opts)
            if url.endswith('/move_file'):
                changed.update(dict.fromkeys(data['fileIds'], int(time.time())))
            return result

        self.info = info
        self.cloud.raw.side_effect = send
        return changed

    async def test_completed_move_restamp_uses_one_detail_and_preserves_original_for_each_member(self):
        self.same_season()
        self.restamp_moves()
        await self.scan()
        self.assertEqual(self.video_details(), ['16', '17', '18', '19', '20'])
        self.assertEqual(self.renamed, self.video_details())
        for row in self.store.rows('SELECT state,plan FROM organizer_files'):
            self.assertEqual(row['state'], 'done')
            self.assertEqual(json.loads(row['plan'])['incoming']['modified'], self.original.modified)

    def delay_first_move(self, *, conflict=False, always=False, delay_seconds=11):
        self.same_season()
        del self.entries['20']
        blocked = []

        async def delay(url, data, *args, **opts):
            if url.endswith('/move_file') and (always or not blocked):
                blocked.append(list(data['fileIds']))
                if conflict:
                    self.entries['31'] = replace(self.original, id='31', path=self.dest, optical_hash=(3, 'c'*40))
                with patch('app.organizer_recovery.time', wraps=time) as clock:
                    clock.monotonic.return_value = time.monotonic() + delay_seconds
                    return await self.response(url, data, *args, **opts)
            return await self.response(url, data, *args, **opts)

        self.cloud.raw.side_effect = delay
        return blocked

    async def test_batch_wait_expiry_renews_both_sides_before_first_send(self):
        blocked = self.delay_first_move()
        row = await self.scan()
        self.assertEqual(blocked, [['16', '17', '18', '19']])
        self.assertEqual(self.moves, blocked)
        self.assertEqual(self.video_details(), blocked[0]*2)
        calls = self.cloud.raw.await_args_list
        attempts = [i for i, c in enumerate(calls) if c.args[0].endswith('/move_file')]
        self.assertEqual(len(attempts), 2)
        between = calls[attempts[0]+1:attempts[1]]
        self.assertEqual([c.args[1]['parentId'] for c in between if c.args[0].endswith('/get_file_list')],
                         ['13', '15'])
        self.assertEqual(row['state'], 'done')

    async def test_batch_wait_expiry_detects_new_conflict_before_move(self):
        self.delay_first_move(conflict=True)
        row = await self.scan()
        self.assertNotEqual(row['state'], 'done')
        self.assertEqual(self.entries['31'].path, self.dest)
        self.assertNotIn('16', [fid for group in self.moves for fid in group])

    async def test_batch_wait_counts_age_before_claiming_send_slot(self):
        self.delay_first_move(delay_seconds=3)
        take = NativePlanReads.take

        def near_expiry(reads, *args):
            proof = take(reads, *args)
            return replace(proof, deadline=time.monotonic()+2)

        with patch.object(NativePlanReads, 'take', near_expiry):
            await self.scan()
        self.assertEqual(self.moves, [['16', '17', '18', '19']])
        self.assertEqual(self.video_details(), self.moves[0]*2)

    async def test_repeated_move_expiry_does_not_commit_an_intent_or_spin(self):
        blocked = self.delay_first_move(always=True)
        await self.scan()
        self.assertFalse(self.sent)
        self.assertLessEqual(len(blocked), 8)
        self.assertFalse(self.store.rows("SELECT 1 FROM organizer_files WHERE state IN ('moving','uncertain')"))

    async def test_expired_plan_rechecks_both_sides_then_uses_current_source_revision(self):
        self.entries['15'] = self.season
        self.restamp_moves()
        with patch('app.organizer_guangya.NativePlanReads.take', return_value=None):
            self.assertEqual((await self.scan())['state'], 'done')
        self.assertEqual(self.video_details(), ['16', '16'])
        reads = [c.args[1]['parentId'] for c in self.cloud.raw.await_args_list
                 if c.args[0].endswith('/get_file_list')]
        self.assertGreaterEqual(reads.count('15'), 4)
        self.assertGreaterEqual(reads.count('13'), 3)
        self.assertFalse(any('时间戳回退' in call.args[1] for call in self.org.note.call_args_list))

    async def test_expired_batch_rechecks_each_member_once_without_splitting(self):
        self.same_season()
        del self.entries['20']
        self.restamp_moves()
        take = NativePlanReads.take

        def expire_once(reads, *args):
            if len(self.video_details()) == 4:
                reads.proof = replace(reads.proof, finished=time.monotonic()-2)
            return take(reads, *args)

        with patch.object(NativePlanReads, 'take', expire_once):
            await self.scan()
        self.assertEqual(self.moves, [['16', '17', '18', '19']])
        self.assertEqual(self.video_details(), self.moves[0]*2)
        self.assertEqual(self.renamed, self.moves[0])
        self.assertFalse(self.store.rows("SELECT id FROM organizer_files WHERE state<>'done'"))

    async def test_expired_batch_must_recheck_new_target_conflict(self):
        self.same_season()
        self.cloud.delete_cleanup_targets = AsyncMock()
        take = NativePlanReads.take

        def occupy_target(reads, *args):
            if '31' not in self.entries:
                self.entries['31'] = replace(self.original, id='31', path=self.dest, optical_hash=(3, 'c'*40))
                reads.proof = replace(reads.proof, finished=time.monotonic()-2)
            return take(reads, *args)

        with patch.object(NativePlanReads, 'take', occupy_target):
            self.assertNotEqual((await self.scan())['state'], 'done')
        self.assertEqual(self.entries['31'].path, self.dest)
        self.assertEqual(dirname(self.entries['16'].path), self.parent.path)
        self.assertNotIn('16', [fid for batch in self.moves for fid in batch])
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_changed_source_time_during_repeat_check_cannot_move(self):
        self.entries['15'] = self.season
        async def changed(url, data, *args, **kwargs):
            result = await self.response(url, data, *args, **kwargs)
            if url.endswith('/get_file_detail') and data['fileId'] == '16' and len(self.video_details()) > 1:
                result['data']['fileInfo']['ctime'] += 1
            return result
        self.cloud.raw.side_effect = changed
        with patch('app.organizer_guangya.NativePlanReads.take', return_value=None):
            self.assertNotEqual((await self.scan())['state'], 'done')
        self.assertEqual(self.video_details(), ['16', '16'])
        self.assertEqual(self.sent, [])

    def test_restamp_reason_does_not_relax_clock_or_task_boundaries(self):
        attempt = SimpleNamespace(entry=self.original, cursor=0, plan={'steps': [{'mode': 'move'}]},
                                  source_verified=True, move_window=(1704067203.8, 1704067205.2))
        for sec, reason in [(0, 'backwards'), (2, 'early'), (3, None), (5, None), (6, 'late')]:
            self.assertEqual(revision_issue(attempt, f'2024-01-01T00:00:{sec:02}Z'), reason)
        self.assertEqual(revision_issue(attempt, 'bad'), 'invalid')
        attempt.move_window = (1704067202, 1704067217)
        self.assertEqual(revision_issue(attempt, '2024-01-01T00:00:03Z'), 'window')
        attempt.move_window = None
        self.assertEqual(revision_issue(attempt, '2024-01-01T00:00:03Z'), 'unconfirmed')

    async def test_failed_task_cannot_confirm_a_recent_restamp(self):
        self.same_season()
        self.restamp_moves()
        self.inject = 'task'
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('uncertain', 0))
        self.assertFalse(self.renamed)

    async def test_recent_stamp_without_original_detail_revision_requires_individual_landing(self):
        self.same_season()
        self.restamp_moves()
        send = self.cloud.raw.side_effect

        async def no_time(url, data, *args, **opts):
            result = await send(url, data, *args, **opts)
            if not self.moves and url.endswith('/get_file_detail') and data['fileId'] == '16':
                result['data']['fileInfo'].pop('ctime')
            return result

        self.cloud.raw.side_effect = no_time
        await self.scan()
        self.assertCountEqual(self.video_details(), ['16', '16', '17', '18', '19', '20'])
        self.assertTrue(any('时间戳回退 · source' in call.args[1] for call in self.org.note.call_args_list))
        self.assertEqual(self.renamed, ['16', '17', '18', '19', '20'])

    async def test_restamped_member_with_changed_hash_cannot_bypass_landing_checks(self):
        self.same_season()
        self.restamp_moves()
        send = self.cloud.raw.side_effect

        async def change_hash(url, data, *args, **opts):
            result = await send(url, data, *args, **opts)
            if url.endswith('/move_file') and '17' in data['fileIds']:
                self.entries['17'] = replace(self.entries['17'], optical_hash=(3, 'b'*40))
            return result

        self.cloud.raw.side_effect = change_hash
        await self.scan()
        self.assertEqual(self.renamed, ['16', '18', '19', '20'])
        row, = self.store.rows("SELECT state,cursor FROM organizer_files WHERE file_id='17'")
        self.assertEqual((row['state'], row['cursor']), ('uncertain', 0))

    async def test_out_of_window_move_ctime_requires_one_detail_and_rejoins_rename_group(self):
        self.same_season()

        def info(entry):
            data = NativeCloudFixture.info(self, entry)
            if entry.id == '17' and dirname(entry.path) == self.season.path:
                data['ctime'] += 20
            return data

        self.info = info
        await self.scan()
        self.assertFalse(self.store.rows("SELECT id FROM organizer_files WHERE state<>'done'"))
        self.assertCountEqual(self.video_details(), ['16', '17', '17', '18', '19', '20'])
        self.assertTrue(any('时间戳回退 · early' in call.args[1] for call in self.org.note.call_args_list))
        row, = self.store.rows("SELECT plan FROM organizer_files WHERE file_id='17'")
        self.assertEqual(json.loads(row['plan'])['incoming']['modified'], self.original.modified)
        self.assertEqual(self.renamed, ['16', '17', '18', '19', '20'])

    async def test_unconfirmed_revision_on_final_listing_is_not_published(self):
        self.same_season()

        async def change(url, data, *args, **opts):
            result = await self.response(url, data, *args, **opts)
            if url.endswith('get_file_list') and data['parentId'] == '15' and '16' in self.renamed:
                next(e for e in result['data']['list'] if e['fileId'] == '16')['ctime'] += 10
            return result

        self.cloud.raw.side_effect = change
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('uncertain', 1))
        self.assertIn('时间', row['message'])
        self.assertEqual(self.video_details().count('16'), 2)
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='done'")), 4)

    async def test_moved_directory_outside_archive_prevents_all_renames(self):
        self.same_season()
        self.entries.pop('20')

        async def detach(url, data, *args, **opts):
            result = await self.response(url, data, *args, **opts)
            if url.endswith('get_file_detail') and self.moves and data['fileId'] not in ('11', '13'):
                result['data']['fileInfo']['fullParentIds'] = '98/99/15/'
            return result

        self.cloud.raw.side_effect = detach
        await self.scan()
        self.assertFalse(self.renamed)
        self.assertEqual(self.moves, [['16', '17', '18', '19']])
        self.assertCountEqual(self.video_details(), ['16', '17', '18', '19'] * 2)
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='uncertain'")), 4)

    async def test_failed_batch_task_cannot_be_proved_by_visible_files(self):
        self.same_season()
        self.inject = 'task'
        await self.scan()
        self.assertEqual(self.polls, ['1', '2'])
        self.assertFalse(self.renamed)
        rows = self.store.rows("SELECT * FROM organizer_files WHERE state='uncertain'")
        self.assertEqual(len(rows), 5)
        self.assertTrue(all(row['retry_at'] > 0 and row['cursor'] == 0 for row in rows))
        self.assertTrue(all(json.loads(row['plan'])['native_archive']['pending']['task'] for row in rows))

    async def test_transfer_into_active_season_only_identifies_new_revisions(self):
        self.same_season()
        self.org.save(dict(transfer_trigger=True, merge_seconds=0))
        for i in range(6, 13):
            self.entries[str(i + 15)] = replace(self.original, id=str(i + 15), path=f'{self.parent.path}/{i:02}.mkv',
                                                 optical_hash=(3, f'{i:040x}'))
        arrival = self.entries.pop('27')
        active = None

        async def respond(url, *args, **kwargs):
            nonlocal active
            result = await self.response(url, *args, **kwargs)
            if url.endswith('/rename') and active is None:
                active = self.org.active_run
                self.entries[arrival.id] = arrival
                with self.store.db:
                    self.org.triggers.enqueue(1, self.parent.path, 'transfer', time.time())
                active.turns.next_poll = 0
            return result

        self.cloud.raw.side_effect = respond
        await self.scan()
        ids = [str(i) for i in range(16, 28)]
        self.assertCountEqual([call.args[3].id for call in self.org.identify_candidate.await_args_list], ids)
        self.assertCountEqual([fid for batch in self.moves for fid in batch], ids)
        self.assertEqual(self.moves[1], [arrival.id])
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_changes'))
        self.assertEqual(active.index_counts['transfer_turns'], 1)
        self.assertEqual(active.index_counts['transfer_shared'], 7)
        self.assertGreater(active.index_counts['transfer_recognition_reuse'], 0)
        stats = active.status({})['file_progress']
        self.assertEqual((active.scanned, stats['total'], stats['done'], stats['pending']), (19, 12, 12, 0))
        # Joining queues still gives each new revision exactly one source detail.
        self.assertCountEqual([c.args[1]['fileId'] for c in self.cloud.raw.await_args_list
                               if c.args[0].endswith('/get_file_detail') and c.args[1]['fileId'] in ids], ids)
        for fid in ids:
            self.assertEqual(self.entries[fid].path, f'{self.season.path}/目标剧 - S01E{int(fid)-15:02}.mkv')

    async def test_open_root_attestation_only_reused_once_and_never_by_writer(self):
        view = await NativeDrive.open(self.org.directory_guard, self.org.config())
        with patch.object(view, 'attest', wraps=view.attest) as attest:
            await view.children(self.source.path, refresh=True, discovery=True)
            self.assertEqual(attest.await_count, 0)
            await view.children(self.source.path, refresh=True, discovery=True)
            self.assertEqual(attest.await_count, 1)
        for mode in ('write', 'expired', 'invalidated'):
            view = await NativeDrive.open(self.org.directory_guard, self.org.config())
            if mode == 'invalidated':
                view.invalidate(self.source.path)
            if mode == 'expired':
                view.opened_source -= 11
            with patch.object(view, 'attest', wraps=view.attest) as attest:
                await view.children(self.source.path, refresh=True, discovery=True, writing=mode == 'write')
                attest.assert_awaited_once_with(view.source, view.source)

    async def test_timed_out_transfer_continues_its_own_queue_without_rewalking(self):
        self.same_season()
        self.org.save(dict(transfer_trigger=True, merge_seconds=0))
        arrivals = {}
        for i in range(6, 25):
            items = self.entries if i <= 14 else arrivals
            items[str(i + 15)] = replace(self.original, id=str(i + 15), path=f'{self.parent.path}/{i:02}.mkv',
                                        optical_hash=(3, f'{i:040x}'))
        active = None

        async def respond(url, *args, **kwargs):
            nonlocal active
            result = await self.response(url, *args, **kwargs)
            if url.endswith('/rename'):
                active = self.org.active_run
                if arrivals:
                    self.entries.update(arrivals)
                    arrivals.clear()
                    with self.store.db:
                        self.org.triggers.enqueue(1, self.parent.path, 'transfer', time.time())
                active.turns.next_poll = 0
            return result

        self.cloud.raw.side_effect = respond
        # Expire just after the first priority move. Make the next slice due
        # once a full-scan batch has made progress, without sleeping 60s.
        with patch('app.organizer_local.transfers.SCAN_SLICE_SECONDS', 0), patch(
                'app.organizer_local.transfers.TransferSlice.remaining',
                side_effect=lambda: 0 if len(self.moves) == 2 else 30):
            await self.scan()
        self.assertEqual(active.index_counts['transfer_yields'], 1)
        self.assertEqual(active.index_counts['transfer_resumed'], 1)
        self.assertEqual(active.index_counts['transfer_acknowledged'], 1)
        self.assertEqual(active.scanned, 14 + 20)
        self.assertIsNone(active.transfer_resume)
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_changes'))
        ids = [str(i) for i in range(16, 40)]
        self.assertCountEqual([fid for batch in self.moves for fid in batch], ids)
        self.assertCountEqual([call.args[3].id for call in self.org.identify_candidate.await_args_list], ids)
        self.assertEqual(active.status({})['file_progress']['done'], len(ids))

    async def test_native_partial_batch_does_not_rename_missing_member(self):
        self.same_season()
        self.inject = 'partial'
        await self.scan()
        self.assertEqual(self.moves, [['16', '17', '18', '19'], ['20']])
        self.assertNotIn('17', self.renamed)
        self.assertEqual(self.entries['17'].path, self.parent.path+'/02.mkv')
        self.assertEqual(self.store.rows("SELECT file_id FROM organizer_files WHERE state='uncertain'"),
                         [{'file_id': '17'}])
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='done'")), 4)

    async def test_lost_native_batch_response_retains_all_intents_without_resending(self):
        self.same_season()
        self.inject = 'move_file'
        await self.scan()
        self.assertFalse(self.renamed)
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='uncertain'")), 5)
        self.inject = None
        self.store.execute('UPDATE organizer_files SET retry_at=0')
        await self.scan()
        self.assertEqual(self.moves, [['16', '17', '18', '19'], ['20']])
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='done'")), 5)

    async def test_changed_sibling_revision_rolls_back_native_batch_before_send(self):
        self.same_season()
        async def change(url, data, *args, **opts):
            if url.endswith('move_file') and '19' in data['fileIds']:
                self.store.execute("UPDATE organizer_files SET updated=updated+1 WHERE file_id='19'")
            return await self.response(url, data, *args, **opts)
        self.cloud.raw.side_effect = change
        await self.scan()
        self.assertFalse(any('16' in ids or '19' in ids for ids in self.moves))
        self.assertNotIn('16', self.renamed)
        self.assertNotIn('19', self.renamed)

    async def test_late_subtitle_or_changed_parent_blocks_empty_cleanup(self):
        step = self.cleanup_worker()
        self.assertEqual((await self.scan())['state'], 'done')
        reads = 0
        async def respond(url, data, *args, **opts):
            nonlocal reads
            if url.endswith('/get_file_list') and data['parentId'] == self.parent.id:
                reads += 1
                if reads == 2:
                    self.entries['31'] = replace(self.original, id='31', path=self.parent.path+'/01.srt')
            return await self.response(url, data, *args, **opts)
        self.cloud.raw.side_effect = respond
        await step()
        self.assertEqual(reads, 2)
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertIn('13', self.entries)

    async def test_empty_cleanup_never_follows_recreated_path(self):
        step = self.cleanup_worker()
        await self.scan()
        self.entries['13'] = replace(self.parent, path=self.parent.path+'-old')
        self.entries['44'] = replace(self.parent, id='44')
        await step()
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertEqual(self.store.rows("SELECT state FROM directory_clears")[-1]['state'], 'blocked')

    async def test_scan_empty_folder_uses_move_queue_and_keeps_nonempty_sibling(self):
        from app.organizer import EmptyFolderMove, MoveQueue
        step = self.cleanup_worker()
        empty = replace(self.parent, path=self.source.path+'/空目录', id='43')
        self.entries['43'] = empty
        self.entries['44'] = replace(self.original, path=self.parent.path+'/readme.txt', id='44')
        moves = []
        take = MoveQueue.take
        def capture(queue, move):
            if isinstance(move, EmptyFolderMove):
                moves.append((queue.maxsize, move))
            return take(queue, move)
        with patch.object(MoveQueue, 'take', capture):
            self.assertEqual((await self.scan())['state'], 'done')
        self.assertEqual(moves, [(128, EmptyFolderMove(empty.path, empty.id))])
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        for _ in range(3):
            await step()
        self.assertNotIn('43', self.entries)
        self.assertIn('13', self.entries)
        self.assertIn('44', self.entries)
        self.assertIn(self.source.id, self.entries)

    async def test_failed_scan_with_only_empty_move_retains_checkpoint_and_replays_once(self):
        step = self.cleanup_worker()
        self.entries.pop('16')

        async def fail_after_walk(*, run, **_):
            run.cursor = None
            run.pending_empty_folders[self.parent.path] = self.parent.id
            raise DriveError('收尾失败')

        with patch.object(self.org, 'scan', side_effect=fail_after_walk):
            run_id = self.org.start(1)
            await self.org.execute_run(self.org.ready_run())
        saved, = self.store.rows('SELECT payload FROM organizer_scan_checkpoints WHERE run_id=?', (run_id,))
        self.assertEqual(json.loads(saved['payload'])['pending_empty_folders'], {self.parent.path: self.parent.id})
        self.assertEqual(self.org.start(1), run_id)
        await self.org.execute_run(self.org.ready_run())
        self.assertEqual(len(self.store.rows('SELECT id FROM directory_clears')), 1)
        for _ in range(3):
            await step()
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertNotIn(self.parent.id, self.entries)
        self.assertIn(self.source.id, self.entries)

    async def test_empty_proof_rejects_inconsistent_or_unknown_lists(self):
        view = Mock()
        for data in ({'total': 0, 'entries': [{}]}, {'total': 0, 'list': [], 'files': [{}]},
                     {'total': 0, 'hasMore': True}, {'total': False}, {'total': 0, 'cursor': 'next'}):
            with self.subTest(data=data):
                view.read = AsyncMock(return_value=data)
                self.assertFalse(await DirectoryClear._native_empty_page(view, self.parent))
        for data in ({}, {'total': 0, 'files': []}, {'total': '0', 'list': [], 'hasMore': False}):
            view.read = AsyncMock(return_value=data)
            self.assertTrue(await DirectoryClear._native_empty_page(view, self.parent))

    async def test_empty_directory_proof_expires_while_waiting_to_send(self):
        step = self.cleanup_worker()
        await self.scan()
        async def delayed(ids, *, expected_owner, before_send):
            with patch('app.directory_clear.time') as clock:
                clock.monotonic.return_value = float('inf')
                before_send()
            self.entries.pop(ids[0])
            return 'receipt'
        self.cloud.delete_cleanup_targets.side_effect = delayed
        await step()
        await step()
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertIn(self.parent.id, self.entries)

    async def test_empty_scan_receipt_lost_never_reissues_or_climbs(self):
        step = self.cleanup_worker()
        await self.scan()
        self.cloud.delete_cleanup_targets.side_effect = TimeoutError
        await step()
        await step()
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertEqual(self.store.rows("SELECT state FROM directory_clears")[-1]['state'], 'uncertain')

    async def test_child_move_begins_while_next_sibling_is_being_listed(self):
        self.entries['15'] = self.season
        sibling = replace(self.parent, path=self.source.path+'/sibling', id='55')
        self.entries = {'55': sibling, **self.entries}
        pending = asyncio.Event()
        moved = asyncio.Event()
        async def respond(url, data, *args, **opts):
            if url.endswith('/get_file_list') and data['parentId'] == '55':
                pending.set()
                await asyncio.wait_for(moved.wait(), 2)
            if url.endswith('/move_file'):
                self.assertTrue(pending.is_set())
                moved.set()
            return await self.response(url, data, *args, **opts)
        self.cloud.raw.side_effect = respond
        self.assertEqual((await self.scan())['state'], 'done')
        self.assertTrue(moved.is_set())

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

    async def test_handoff_uses_leaf_and_parent_without_skipping_either_live_proof(self):
        service, pid = self.export_plan()
        self.entries['15'] = self.season
        self.restamp_moves()
        self.assertEqual((await self.scan())['state'], 'done')
        async with service.drive(service.plan(pid)) as reader:
            root = reader.root
            hints = self.org.directory_guard.archive_hints
            self.assertIsNone(hints.lookup(replace(root, id='other'), self.dest))
            self.assertIsNone(hints.lookup(replace(root, account='other'), self.dest))
            self.cloud.raw.reset_mock()
            entry = await reader.stat(self.dest)
            self.assertEqual(entry.id, '16')
            self.assertEqual(hints.totals['handoff'], 1)
            self.assertEqual(hints.totals['strm_file_hit'], 1)
            self.assertNotEqual(entry.modified, self.original.modified)
            self.assertEqual([(call.args[0].rsplit('/', 1)[-1], call.args[1].get('fileId') or
                               call.args[1].get('parentId')) for call in self.cloud.raw.await_args_list],
                             [('get_file_detail', '16'), ('get_file_list', '15')])
            self.inject = 'lineage'
            with self.assertRaises(IncompleteDirectory):
                await reader.stat(self.dest)
            self.assertIsNone(hints.lookup(root, self.dest))
            self.inject = None
            self.assertEqual(await reader.stat(self.dest), entry)
            with patch('app.guangya_directory.time.monotonic', return_value=time.monotonic()+301):
                self.assertIsNone(hints.lookup(root, self.dest))
            self.assertEqual(hints.totals['strm_invalid'], 1)
            self.assertEqual(hints.totals['strm_expired'], 1)
            self.assertEqual(hints.totals['strm_fallback'], 1)

    async def test_handoff_never_issues_link_if_fresh_parent_disagrees(self):
        service, pid = self.export_plan()
        await self.scan()
        async with service.drive(service.plan(pid)) as reader:
            entry = await reader.stat(self.dest)
            self.cloud.download_link = AsyncMock()
            async def swapped(url, data, *args, **kwargs):
                result = await self.response(url, data, *args, **kwargs)
                if url.endswith('get_file_list') and data['parentId'] == '15':
                    result['data']['list'][0]['fileId'] = '999'
                return result
            self.cloud.raw.side_effect = swapped
            with self.assertRaises(IncompleteDirectory):
                await reader.download_entry(entry)
            self.cloud.download_link.assert_not_awaited()

    async def test_handoff_missing_detail_time_uses_full_parent_proof(self):
        service, pid = self.export_plan()
        await self.scan()
        async with service.drive(service.plan(pid)) as reader:
            async def missing_time(url, data, *args, **kwargs):
                result = await self.response(url, data, *args, **kwargs)
                if url.endswith('get_file_detail') and data['fileId'] == '16':
                    result['data']['fileInfo'].pop('ctime')
                return result
            self.cloud.raw.side_effect = missing_time
            self.cloud.raw.reset_mock()
            self.assertEqual((await reader.stat(self.dest)).id, '16')
            self.assertIn('15', [call.args[1].get('fileId') for call in self.cloud.raw.await_args_list])
            self.assertEqual(reader.guard.archive_hints.totals['strm_missing_time'], 1)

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

    async def test_delayed_recycle_receipt_does_not_reopen_native_roots(self):
        self.duplicate()
        self.cloud.task.return_value = False
        row = await self.scan()
        self.assertEqual(row['state'], 'uncertain')
        self.cloud.raw.reset_mock()
        self.store.execute("UPDATE directory_clear_parts SET next_at=0")
        self.cloud.task.return_value = True
        self.assertTrue(await self.org.receipts.step())
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files'), [dict(state='retired')])
        self.cloud.raw.assert_not_awaited()
        self.cloud.delete_cleanup_targets.assert_awaited_once()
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
        view = await NativeDrive.open(self.org.directory_guard, self.org.config(), archive_only=True)
        hints = self.org.directory_guard.archive_hints
        self.assertIsNone(hints.lookup(view.archive, self.season.path+'/01.mkv'))
        folder, landed = hints.lookup(view.archive, self.dest)
        self.assertEqual((folder.id, landed.id), ('15', '16'))
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        self.org.drive.assert_not_called()

    async def test_expired_upgrade_never_moves_or_recycles_its_resident(self):
        self.upgrade()

        async def delay(url, data, *args, **opts):
            if url.endswith('/move_file'):
                with patch('app.organizer_guangya.time', wraps=time) as clock:
                    clock.monotonic.return_value = time.monotonic() + 11
                    return await self.response(url, data, *args, **opts)
            return await self.response(url, data, *args, **opts)

        self.cloud.raw.side_effect = delay
        row = await self.scan()
        self.assertTrue(any(c.args[0].endswith('/move_file') for c in self.cloud.raw.await_args_list))
        self.assertNotIn(row['state'], ('done', 'uncertain', 'moving'))
        self.assertEqual(self.entries['17'].path, self.dest)
        self.assertFalse(self.sent)
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_native_index_batches_new_episodes_across_a_resident(self):
        self.upgrade()
        self.same_season()
        self.entries['30'] = replace(self.original, id='30', path=self.dest.replace('E01', 'E02'),
                                     optical_hash=(3, 'e'*40))

        async def recycle(ids, **options):
            self.assertEqual(ids, ['30'])
            self.assertEqual(self.entries['17'].path, self.season.path+'/02.mkv')
            self.entries.pop('30')
            return 'receipt'
        self.cloud.delete_cleanup_targets.side_effect = recycle
        await self.scan()
        self.assertEqual(self.moves, [['16', '18', '19', '20'], ['17']])
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='done'")), 5)
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        details = [c.args[1]['fileId'] for c in self.cloud.raw.await_args_list
                   if c.args[0].endswith('get_file_detail')]
        # Pre-move, landing, retained copy at recycle, pre-rename and final receipt.
        self.assertEqual(details.count('17'), 5)
        self.assertEqual(details.count('30'), 1)

    async def test_season_delta_with_unchanged_directory_time_and_several_versions(self):
        view = await NativeDrive.open(self.org.directory_guard, self.org.config())
        folder = replace(self.season, account=view.account)
        first = replace(self.original, account=view.account, path=self.dest)
        other = replace(first, id='88', path=self.dest.replace('.mkv', ' - 4K.mkv'))
        second = replace(first, id='89', path=self.dest.replace('E01', 'E02'))
        with patch('app.organizer.resident_episodes', return_value=(1,)) as parse:
            self.assertEqual(view.remember_season(folder, [first, other]), {1: 2})
            self.assertEqual(view.remember_season(folder, [other], compare=True), {1: 1})
            self.assertEqual(parse.call_count, 2)
        renamed = replace(other, path=other.path.replace('E01', 'E03'))
        self.assertEqual(view.remember_season(folder, [renamed, second], compare=True), {2: 1, 3: 1})
        self.assertEqual(view.remember_season(folder, [replace(second, size=301)], compare=True), {2: 1})
        self.assertEqual(view.index_counts['inventory_season_drift'], 3)
        new_folder = replace(folder, id='102')
        self.assertFalse(view.remember_season(new_folder, [], compare=True))
        self.assertEqual(view.seasons[folder.path].folder_id, '102')

    async def test_late_resident_overrules_the_cached_season_hint(self):
        self.upgrade()
        self.same_season()
        inserted = False

        async def late(url, data, token, **kwargs):
            nonlocal inserted
            result = await self.response(url, data, token, **kwargs)
            if not inserted and url.endswith('/get_file_detail') and data['fileId'] == '17':
                inserted = True
                self.entries['60'] = replace(self.original, id='60', path=self.dest.replace('E01', 'E02'),
                                             optical_hash=(3, 'e'*40))
            return result

        async def recycle(ids, **options):
            self.assertEqual(ids, ['60'])
            self.assertEqual(self.entries['17'].path, self.season.path+'/02.mkv')
            self.entries.pop('60')
            return 'receipt'
        self.cloud.raw.side_effect = late
        self.cloud.delete_cleanup_targets.side_effect = recycle
        await self.scan()
        self.assertEqual(self.moves, [['16'], ['17'], ['18', '19', '20']])
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='done'")), 5)
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_many_pending_upgrades_poll_old_ids_and_do_not_replay_writes(self):
        self.upgrade()
        self.same_season()
        for i in range(1, 14):
            fid, old = str(i+15), str(i+100)
            self.entries[fid] = replace(self.original, id=fid, path=f'{self.parent.path}/{i:02}.mkv',
                                        optical_hash=(3, f'{i:040x}'))
            self.entries[old] = replace(self.original, id=old, path=self.dest.replace('E01', f'E{i:02}'),
                                        optical_hash=(3, f'{i+100:040x}'))

        async def recycle(ids, **options):
            old, = ids
            self.assertTrue(101 <= int(old) <= 113)
            self.entries.pop(old)
            return 'receipt-' + old
        self.cloud.delete_cleanup_targets.side_effect = recycle
        self.cloud.task.return_value = False
        await self.scan()
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='uncertain' AND cursor=1")), 13)
        self.assertEqual(self.cloud.task.await_count, 13)
        self.assertFalse(await self.org.receipts.step())
        self.store.execute("UPDATE directory_clear_parts SET next_at=0")
        self.cloud.task.return_value = True
        for _ in range(13):
            self.assertTrue(await self.org.receipts.step())
        self.assertFalse(await self.org.receipts.step())
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='planned' AND cursor=2")), 13)
        self.assertFalse(self.renamed)
        await self.scan()
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='done'")), 13)
        self.assertEqual((len(self.moves), self.cloud.delete_cleanup_targets.await_count, len(self.renamed)), (13, 13, 13))
        self.assertEqual(self.cloud.task.await_count, 26)

    async def pending_upgrade(self, *, last=False):
        self.upgrade()
        if last:
            self.entries['17'] = replace(self.entries['17'], path=self.season.path + '/旧版 - S01E01.mkv')
            async def recycle(ids, **kwargs):
                self.assertEqual(ids, ['17'])
                self.assertEqual(self.entries['16'].path, self.dest)
                self.entries.pop('17')
                return 'receipt'
            self.cloud.delete_cleanup_targets.side_effect = recycle

        async def busy(task, *, owner):
            self.assertFalse(self.org.operation_lock.locked())
            self.assertEqual((task, owner), ('receipt', 'owner'))
            return False
        self.cloud.task.side_effect = busy
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('uncertain', 2 if last else 1), row['message'])
        self.assertEqual(row['retry_count'], 1)
        self.assertFalse(await self.org.receipts.step())
        self.store.execute("UPDATE directory_clear_parts SET next_at=0")
        self.cloud.task.side_effect = None
        return row

    async def test_upgrade_receipt_resumes_only_in_writer_after_restart(self):
        row = await self.pending_upgrade()
        self.assertEqual(json.loads(row['plan'])['native_empty_parent'], self.parent.id)
        self.assertTrue(await self.org.receipts.step())
        self.assertFalse(await self.org.receipts.step())
        confirmed = self.store.rows("SELECT * FROM organizer_files WHERE id=?", (row['id'],))[0]
        self.assertEqual((confirmed['state'], confirmed['cursor'], confirmed['retry_at']), ('planned', 2, 0))
        self.assertEqual(confirmed['plan'], row['plan'])
        self.assertEqual(self.sent, ['move_file'])
        self.assertEqual((await self.scan())['state'], 'done')
        self.assertEqual(self.sent, ['move_file', 'rename'])
        self.cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertEqual(self.cloud.task.await_count, 2)
        self.assertTrue(self.store.rows("""SELECT id FROM directory_clears WHERE state='organizer_empty'
                                      AND json_extract(items,'$[0].id')=?""", (self.parent.id,)))

    async def test_upgrade_delayed_receipt_with_changed_task_id_stays_unresolved(self):
        await self.pending_upgrade()
        async def change(task, *, owner):
            self.store.execute("UPDATE directory_clear_parts SET task='another'")
            return True
        self.cloud.task.side_effect = change
        self.assertFalse(await self.org.receipts.step())
        self.assertEqual(self.store.rows('SELECT state,cursor FROM organizer_files'),
                         [dict(state='uncertain', cursor=1)])
        self.assertFalse(self.renamed)
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_changed_wash_plan_while_polling_cannot_advance_the_cursor(self):
        await self.pending_upgrade()
        async def change(task, *, owner):
            self.store.execute("UPDATE organizer_files SET updated=updated+1")
            return True
        self.cloud.task.side_effect = change
        self.assertFalse(await self.org.receipts.step())
        self.assertEqual(self.store.rows('SELECT state,cursor FROM organizer_files'),
                         [dict(state='uncertain', cursor=1)])
        self.assertFalse(self.renamed)
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_upgrade_crash_after_task_saved_before_uncertain(self):
        await self.pending_upgrade()
        self.store.execute("""UPDATE organizer_files SET state='moving',retry_count=0,retry_at=0""")
        self.assertTrue(await self.org.receipts.step())
        self.assertEqual(self.store.rows('SELECT state,cursor FROM organizer_files'),
                         [dict(state='planned', cursor=2)])
        self.assertEqual(self.sent, ['move_file'])
        self.assertEqual((await self.scan())['state'], 'done')
        self.assertEqual(self.sent, ['move_file', 'rename'])
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_upgrade_recovery_polls_outside_lock_and_resumes_same_run(self):
        await self.pending_upgrade()
        self.store.execute("UPDATE organizer_files SET retry_at=0")
        async def confirmed(task, *, owner):
            self.assertFalse(self.org.operation_lock.locked())
            self.assertEqual((task, owner), ('receipt', 'owner'))
            return True
        self.cloud.task.side_effect = confirmed
        self.assertEqual((await self.scan())['state'], 'done')
        self.assertEqual(self.cloud.task.await_count, 2)
        self.assertEqual(self.sent, ['move_file', 'rename'])
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_two_old_versions_each_require_a_fresh_winner_before_recycle(self):
        self.upgrade()
        self.entries['32'] = replace(self.original, id='32', path=self.season.path+'/旧版本 - S01E01.mkv',
                                     optical_hash=(3, 'c'*40))

        async def recycle(ids, **options):
            old, = ids
            self.assertIn(old, ('17', '32'))
            self.entries.pop(old)
            return 'receipt-' + old

        async def changed(task, *, owner):
            self.assertFalse(self.org.operation_lock.locked())
            self.entries['16'] = replace(self.entries['16'], optical_hash=(3, 'f'*40))
            return True
        self.cloud.delete_cleanup_targets.side_effect = recycle
        self.cloud.task.side_effect = changed
        row = await self.scan()
        self.assertEqual([s['mode'] for s in json.loads(row['plan'])['steps']],
                         ['move', 'recycle', 'recycle', 'rename'])
        self.assertEqual((row['state'], row['cursor']), ('review', 2))
        self.assertEqual(len({'17', '32'}.intersection(self.entries)), 1)
        self.assertFalse(self.renamed)
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_upgrade_detached_profile_never_releases_followup_write(self):
        await self.pending_upgrade()
        self.store.execute("""UPDATE organizer_profiles SET settings=json_set(settings,'$.enabled',0) WHERE id=1""")
        self.assertTrue(await self.org.receipts.step())
        self.assertEqual(self.store.rows('SELECT state,cursor FROM organizer_files'),
                         [dict(state='review', cursor=2)])
        self.assertEqual(self.sent, ['move_file'])
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_upgrade_claim_including_winner_is_not_accepted(self):
        await self.pending_upgrade()
        self.store.execute("""UPDATE directory_clear_parts SET ids='["17","16"]'""")
        self.assertFalse(await self.org.receipts.step())
        self.assertEqual(self.cloud.task.await_count, 1)
        self.assertEqual(self.store.rows('SELECT state,cursor FROM organizer_files'),
                         [dict(state='uncertain', cursor=1)])
        self.assertFalse(self.renamed)

    async def test_upgrade_detail_revision_changed_after_receipt_prevents_rename(self):
        await self.pending_upgrade()
        self.assertTrue(await self.org.receipts.step())
        async def stale(url, data, token, **kwargs):
            result = await self.response(url, data, token, **kwargs)
            if url.endswith('get_file_detail') and data['fileId'] == '16':
                result['data']['fileInfo']['ctime'] += 5
            return result
        self.cloud.raw.side_effect = stale
        self.assertNotEqual((await self.scan())['state'], 'done')
        self.assertFalse(self.renamed)
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_upgrade_delayed_final_recycle_cannot_publish_changed_winner(self):
        await self.pending_upgrade(last=True)
        self.assertTrue(await self.org.receipts.step())
        self.entries['16'] = replace(self.entries['16'], optical_hash=(3, 'd'*40))
        with patch('app.organizer.strm_queue.handoff') as handoff:
            row = await self.scan()
            self.assertEqual(row['state'], 'review')
            handoff.assert_not_called()
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_upgrade_recycle_failure_never_releases_rename(self):
        await self.pending_upgrade()
        self.cloud.task.side_effect = TaskFailed('rejected')
        self.assertTrue(await self.org.receipts.step())
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('review', 1))
        self.assertEqual(self.sent, ['move_file'])
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_upgrade_poll_requires_old_file_claim_owner_and_unchanged_plan(self):
        row = await self.pending_upgrade()
        self.store.set('cloud_cache_owner', 'other')
        self.assertFalse(await self.org.receipts.step())
        self.store.set('cloud_cache_owner', 'owner')
        self.store.execute("UPDATE directory_clear_claims SET file_id='16'")
        self.assertFalse(await self.org.receipts.step())
        self.store.execute("UPDATE directory_clear_claims SET file_id='17'")
        async def change(task, *, owner):
            self.store.execute("UPDATE organizer_files SET plan=json_set(plan,'$.receipt_hold',1) WHERE id=?",
                               (row['id'],))
            return True
        self.cloud.task.side_effect = change
        self.assertFalse(await self.org.receipts.step())
        self.assertFalse(await self.org.receipts.step())
        self.assertEqual(self.store.rows('SELECT state,cursor FROM organizer_files'),
                         [dict(state='uncertain', cursor=1)])
        self.assertEqual(self.cloud.task.await_count, 2)
        self.assertFalse(self.renamed)

    async def test_upgrade_late_name_conflict_prevents_rename(self):
        await self.pending_upgrade()
        self.assertTrue(await self.org.receipts.step())
        self.entries['18'] = replace(self.original, id='18', path=self.dest, optical_hash=(3, 'e'*40))
        row = await self.scan()
        self.assertNotEqual(row['state'], 'done')
        self.assertEqual(self.entries['18'].path, self.dest)
        self.assertFalse(self.renamed)
        self.cloud.delete_cleanup_targets.assert_awaited_once()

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

    def forensic_upgrade(self, episode):
        """Replay the two real file-size pairs with synthetic IDs, hashes and landing times."""
        new_size, old_size = {15: (508478027, 499507515), 16: (521593101, 512469958)}[episode]
        name = f'法.医.罪.影.2026.S01E{episode}.第{episode}集.2160p.WEB-DL.H.265.AAC {{tmdb-345798}}.mkv'
        self.original = self.entries['16'] = replace(self.original, size=new_size, path=self.parent.path+'/'+name)
        self.dest = self.season.path+f'/法医罪影 - S01E{episode} - 2160p H.265 AAC WEB-DL .mkv'
        self.upgrade()
        self.entries['17'] = replace(self.entries['17'], size=old_size)
        candidate = self.org.identify_candidate.return_value
        self.org.identify_candidate.return_value = replace(
            candidate, clues=Clues('法医罪影', 2026, 'tv', 345798, 1, (episode,)), final_name=basename(self.dest))

        def info(entry):
            data = NativeCloudFixture.info(self, entry)
            if entry.id == '16' and dirname(entry.path) == self.season.path:
                data['ctime'] += 120 if entry.path == self.dest else 60
            return data

        async def recycle(ids, **options):
            self.assertEqual(ids, ['17'])
            self.assertEqual(self.entries['16'].path, self.season.path+'/'+name)
            self.entries.pop('17')
            return 'receipt'
        self.info = info
        self.cloud.delete_cleanup_targets.side_effect = recycle

    async def test_forensic_episode_15_move_ctime_changes_before_recycle_and_rename(self):
        self.forensic_upgrade(15)
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('done', 3), row['message'])
        plan = json.loads(row['plan'])
        self.assertEqual(plan['incoming']['modified'], row['modified'])
        self.assertEqual(plan['native_landing'], dict(path=self.dest, modified='2024-01-01T00:02:00Z'))
        self.assertEqual(self.sent, ['move_file', 'rename'])
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_forensic_episode_16_uncertain_move_rechecks_task_without_resending(self):
        self.forensic_upgrade(16)
        self.inject = 'task'
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('uncertain', 0))
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertTrue(json.loads(row['plan'])['steps'][0]['native_task'])
        self.store.execute('UPDATE organizer_files SET retry_at=1')
        self.inject = None
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('done', 3), row['message'])
        self.assertEqual(self.polls, ['1', '1'])
        self.assertEqual(self.sent, ['move_file', 'rename'])
        self.cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_replacement_changed_gcid_on_landing_keeps_old_copy(self):
        self.forensic_upgrade(15)
        info = self.info

        def changed(entry):
            data = info(entry)
            if entry.id == '16' and dirname(entry.path) == self.season.path:
                data['gcid'] = 'd' * 40
            return data
        self.info = changed
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('uncertain', 0))
        self.assertEqual(self.sent, ['move_file'])
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertIn('17', self.entries)

    async def test_replacement_mismatched_detail_time_never_recycles(self):
        self.forensic_upgrade(16)

        async def stale(url, data, token, **kwargs):
            response = await self.response(url, data, token, **kwargs)
            if url.endswith('get_file_detail') and data['fileId'] == '16' and self.moves:
                response['data']['fileInfo']['ctime'] -= 60
            return response
        self.cloud.raw.side_effect = stale
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('uncertain', 0))
        self.assertIn('时间', row['message'])
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_changed_landing_time_requires_positive_confirmation_from_detail(self):
        self.forensic_upgrade(15)
        async def missing_time(url, data, token, **kwargs):
            response = await self.response(url, data, token, **kwargs)
            if url.endswith('get_file_detail') and data['fileId'] == '16' and self.moves:
                response['data']['fileInfo'].pop('ctime')
            return response
        self.cloud.raw.side_effect = missing_time
        row = await self.scan()
        self.assertEqual((row['state'], row['cursor']), ('uncertain', 0))
        self.assertIn('时间', row['message'])
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_source_receipt_is_single_use_bound_to_parent_revision_and_account(self):
        run = ScanRun(1, 1)
        view = await NativeDrive.open(self.org.directory_guard, self.org.config(), run)
        parent = await view.source_folder(self.parent.path)
        entries = await view.listing(parent)
        entry = entries[0]
        with patch('app.organizer_guangya.time') as clock:
            clock.monotonic.return_value = 20
            for stored, at, reuse in [(parent, 19, True), (parent, 10, False),
                                      (replace(parent, id='555'), 20, False),
                                      (replace(parent, account='other'), 20, False)]:
                view.source_receipt = SourceReceipt(stored, tuple(entries), at)
                self.cloud.raw.reset_mock()
                inventory, modified = await view.source_inventory(entry, parent)
                self.assertEqual(list(inventory), entries)
                self.assertEqual(modified, entry.modified)
                self.assertIsNone(view.source_receipt)
                self.assertEqual(self.cloud.raw.await_count, 1 if reuse else 2)
            self.assertEqual(run.index_counts['source_reuse'], 1)
            view.source_receipt = SourceReceipt(parent, tuple(entries), 20)
            self.inject = 'detail'
            with self.assertRaises(IncompleteDirectory):
                await view.source_inventory(entry, parent)
            self.assertIsNone(view.source_receipt)
            view.source_receipt = SourceReceipt(parent, tuple(entries), 20)
            view.invalidate(parent.path)
            self.assertIsNone(view.source_receipt)

    async def test_resume_reuses_root_for_navigation_only_and_still_checks_detail(self):
        run = ScanRun(1, 1)
        view = await NativeDrive.open(self.org.directory_guard, self.org.config(), run)
        await view.children(self.source.path, refresh=True)
        run.continuing = True
        view = await NativeDrive.open(self.org.directory_guard, self.org.config(), run)
        self.cloud.raw.reset_mock()
        self.inject = 'lineage'
        with self.assertRaises(IncompleteDirectory):
            await view.children(self.parent.path)
        self.cloud.raw.assert_awaited_once()
        self.assertTrue(self.cloud.raw.await_args.args[0].endswith('get_file_detail'))
        self.assertFalse(self.sent)
