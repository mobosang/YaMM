"""No network: recover only pinned files through an incomplete CD2 view."""
import asyncio
import copy
import hashlib
import json
import os
import tempfile
import unittest
from dataclasses import asdict, replace
from posixpath import basename, dirname
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from app.cd2 import CD2, Entry, IncompleteDirectory
from app.cloud import API, DOWNLOAD_API, Cloud, CloudError
from app.organizer import Organizer, ScanRun, archive_video_key, organizer_scope
from app.organizer_recovery import grant, handoff_entry, recover_granted
from app.store import Store


class NativeCloudFixture:
    meta_key = 'native_recovery'
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.store = Store(temp.name)
        self.addCleanup(self.store.db.close)
        self.store.set('cloud_cache_owner', 'owner')
        self.cloud = Cloud(self.store)
        self.addAsyncCleanup(self.cloud.http.aclose)
        self.org = Organizer(self.store, asyncio.Lock(), directory_clear=SimpleNamespace(cloud=self.cloud))
        self.addAsyncCleanup(self.org.http.aclose)
        self.org.note = Mock()
        self.drive = CD2('http://cd2', '', directory_guard=self.org.directory_guard)
        self.addAsyncCleanup(self.drive.channel.close)
        s = self.source = Entry('/光鸭云盘/源', '11', True, account='g')
        d = self.archive = Entry('/光鸭云盘/目标', '12', True, account='g')
        self.parent = replace(s, path=s.path+'/源剧', id='13')
        self.folder = replace(d, path=d.path+'/目标剧', id='14')
        self.season = replace(d, path=self.folder.path+'/Season 01', id='15')
        self.original = Entry(self.parent.path+'/01.mkv', '16', size=200, account='g',
                              modified='2024-01-01T00:00:00Z', optical_hash=(3, 'a'*40))
        self.dest = self.season.path+'/目标剧 - S01E01.mkv'
        self.entries = {e.id: e for e in (s, d, self.parent, self.folder, self.original)}
        self.visible = {s.path: s, d.path: d}
        self.drive.stat = AsyncMock(side_effect=self.visible.get)
        self.config = dict(enabled=True, mode='builtin', cd2_url='http://cd2', source=s.path, archive=d.path)
        self.org.config = Mock(return_value=self.config)
        scope = organizer_scope(self.config, s, 1)
        self.row = self.org.discover(scope, self.original)
        self.run = ScanRun(99, 1, resumed=True, scan_identity=[scope, d.id, 'g'])
        self.run.pending_entries[self.original.path] = self.original
        self.context = SimpleNamespace(scope=scope, source=s, run=self.run, config=self.config,
                                       lookup=None, rules=None, read_drive=self.drive,
                                       write_drive=SimpleNamespace(directories=True))
        self.policy = dict(run=99, profile=1, identity=self.run.scan_identity, owner='owner', root_id=s.id,
                           source=s.path, archive=d.path, members=[dict(jid=self.row['id'], parent_id='13',
                           entry=asdict(self.original), prior='waiting')])
        self.file = self.store.path.parent/'grant.json'
        self.file.write_text(json.dumps(self.policy))
        env = patch.dict(os.environ, YAMM_RECOVERY_FILE=self.file.name,
                         YAMM_RECOVERY_SHA256=hashlib.sha256(self.file.read_bytes()).hexdigest())
        env.start()
        self.addCleanup(env.stop)
        incoming = asdict(self.original)
        middle = self.season.path+'/01.mkv'
        self.plan = dict(destination=self.dest, incoming=incoming, tmdb=1, message='ok', settings=self.config,
                         retired=[], wash_basis={'videos': archive_video_key([])},
                         steps=[dict(mode='move', source=self.original.path, destination=middle, entry=incoming, retire=False),
                                dict(mode='rename', source=middle, destination=self.dest, entry=incoming, retire=False)])
        self.org.plan = AsyncMock(return_value=self.plan)
        self.sent = []
        self.moves = []
        self.polls = []
        self.renamed = []
        self.cloud.token = AsyncMock(return_value='t')
        self.cloud.raw = self.response
        self.inject = None

    def current(self):
        return self.store.rows('SELECT * FROM organizer_files WHERE id=?', (self.row['id'],))[0]

    def info(self, e):
        ids = []
        path = dirname(e.path)
        while path != '/光鸭云盘':
            ids.insert(0, next(item.id for item in self.entries.values() if item.path == path))
            path = dirname(path)
        return dict(fileId=e.id, fileName=e.name, parentId=ids[-1] if ids else '', fullParentIds='/'.join(ids)+'/',
                    resType=2 if e.directory else 1, fileSize=e.size, ctime=1704067200,
                    gcid=e.optical_hash[1] if e.optical_hash else '')

    async def response(self, url, data, token, *, probe, before_send):
        self.assertTrue(probe)
        self.assertEqual(token, 't')
        op = url.removeprefix(API+'/').split('/')[-1]
        write = op in ('move_file', 'rename', 'create_dir')
        if write and self.inject == 'account':
            self.store.set('cloud_cache_owner', 'other')
        if write and self.inject == 'stale':
            self.org.update(self.row['id'], message='changed')
        if op == 'move_file' and self.inject == 'stale_last':
            self.org.update(self.policy['members'][-1]['jid'], message='changed')
        before_send()
        if write:
            self.sent.append(op)
            if op == 'create_dir':
                intent, = self.store.rows("""SELECT file_id FROM organizer_files WHERE state='uncertain'
                    AND json_valid(plan) AND json_extract(plan,?)='create_dir'""", ('$.' + self.meta_key + '.pending.op',))
                members = [intent['file_id']]
            else:
                members = data['fileIds'] if op == 'move_file' else [data['fileId']]
            for fid in members:
                item = self.store.rows('SELECT state,plan FROM organizer_files WHERE file_id=?', (fid,))[0]
                if json.loads(item['plan']).get('native_retirement'):
                    self.assertEqual(item['state'], 'moving')
                    continue
                self.assertEqual(item['state'], 'uncertain')
                self.assertEqual(json.loads(item['plan'])[self.meta_key]['pending']['op'], op)
        if op == 'get_file_list':
            parent = self.entries[data['parentId']] if data['parentId'] else Entry('/光鸭云盘', '', True)
            items = [self.info(e) for e in self.entries.values() if dirname(e.path)==parent.path]
            start = data['page'] * data['pageSize']
            result = {'total': len(items), 'list': items[start:start+data['pageSize']]} if items else {}
        elif op == 'get_file_detail':
            e = self.entries[data['fileId']]
            result = dict(location=e.path.split('/', 2)[2], fileInfo=self.info(e))
            if self.inject == 'detail' and not e.directory:
                result['fileInfo']['gcid'] = 'b'*40
            if self.inject == 'changed' and e.id == '17' and dirname(e.path) == self.season.path:
                result['fileInfo']['gcid'] = 'f'*40
            if self.inject == 'lineage':
                result['fileInfo']['fullParentIds'] = '98/99/'
        elif op == 'create_dir':
            self.assertEqual(data, dict(parentId='14', dirName='Season 01', failIfNameExist=True))
            self.entries['15'] = self.season
            result = self.info(self.season)
        elif op == 'move_file':
            self.assertEqual(data['parentId'], '15')
            self.moves.append(data['fileIds'])
            for fid in data['fileIds']:
                e = self.entries[fid]
                self.assertEqual(dirname(e.path), self.parent.path)
                if self.inject != 'partial' or fid != '17':
                    self.entries[fid] = replace(e, path=self.season.path + '/' + e.name)
            result = {'taskId': str(len(self.moves))}
        elif op == 'get_task_status':
            self.polls.append(data['taskId'])
            result = {'status': 3 if self.inject == 'task' else 2}
        elif op == 'rename':
            fid = data['fileId']
            self.renamed.append(fid)
            dest = self.season.path + '/' + data['newName']
            self.assertFalse(any(e.path == dest for e in self.entries.values()))
            self.entries[fid] = replace(self.entries[fid], path=dest)
            result = None
        else:
            raise AssertionError(op)
        if write and op == self.inject:
            raise CloudError('lost', login=True)
        return {'data':result}


class NativeRecoveryTests(NativeCloudFixture, unittest.IsolatedAsyncioTestCase):
    async def run_once(self):
        return await recover_granted(self.org, self.context)

    def siblings(self, count=3):
        self.entries['15'] = self.season
        for n in range(2, count + 1):
            entry = replace(self.original, path=f'{self.parent.path}/{n:02}.mkv', id=str(n+15),
                            optical_hash=(3, f'{n:040x}'))
            self.entries[entry.id] = entry
            row = self.org.discover(self.context.scope, entry)
            self.policy['members'].append(dict(jid=row['id'], parent_id='13', entry=asdict(entry), prior='waiting'))
            self.run.pending_entries[entry.path] = entry
        self.file.write_text(json.dumps(self.policy))
        os.environ['YAMM_RECOVERY_SHA256'] = hashlib.sha256(self.file.read_bytes()).hexdigest()

        async def plan(view, lookup, rules, config, e, scope, *, fresh_dirs):
            p = copy.deepcopy(self.plan)
            dest = self.dest.replace('E01', 'E'+e.name[:2])
            middle = self.season.path + '/' + e.name
            children = await self.org.fresh_children(view, self.season.path, fresh_dirs)
            p.update(kind='tv', incoming=asdict(e), destination=dest, wash_basis={'videos':archive_video_key(children)})
            p['steps'][0].update(entry=asdict(e), source=e.path, destination=middle)
            p['steps'][1].update(entry=asdict(e), source=middle, destination=dest)
            return p
        self.org.plan.side_effect = plan

    def states(self):
        return [r['state'] for r in self.store.rows('SELECT state FROM organizer_files ORDER BY id')]

    async def test_sealed_batch_shares_task_but_confirms_every_landing(self):
        self.siblings(5)
        await self.run_once()
        self.assertEqual(self.moves, [['16', '17', '18', '19'], ['20']])
        self.assertEqual(self.polls, ['1', '2'])
        self.assertEqual(self.renamed, ['16', '17', '18', '19', '20'])
        self.assertEqual(self.states(), ['done']*5)
        await self.run_once()
        self.assertEqual(len(self.moves), 2)

    async def test_partial_batch_never_replays_or_renames_unmoved_file(self):
        self.siblings()
        self.inject = 'partial'
        await self.run_once()
        await self.run_once()
        self.assertEqual(self.moves, [['16', '17', '18']])
        self.assertEqual(self.renamed, ['16', '18'])
        self.assertEqual(self.states(), ['done', 'uncertain', 'done'])

    async def test_shared_task_failure_polls_once_per_pass_and_never_resends(self):
        self.siblings()
        self.inject = 'task'
        await self.run_once()
        self.assertEqual(self.polls, ['1'])
        self.assertEqual(self.states(), ['uncertain']*3)
        self.assertFalse(self.renamed)
        self.inject = None
        await self.run_once()
        self.assertEqual(self.polls, ['1', '1'])
        self.assertEqual(self.moves, [['16', '17', '18']])
        self.assertEqual(self.states(), ['done']*3)

    async def test_crash_after_batch_before_response_reconciles_each_member_without_resend(self):
        self.siblings()
        async def interrupted(url, *args, **kwargs):
            result = await self.response(url, *args, **kwargs)
            if self.moves:
                raise asyncio.CancelledError
            return result
        self.cloud.raw = interrupted
        with self.assertRaises(asyncio.CancelledError):
            await self.run_once()
        self.assertEqual(self.states(), ['uncertain']*3)
        self.assertFalse(self.renamed)
        self.cloud.raw = self.response
        self.inject = 'changed'
        await self.run_once()
        self.assertFalse(self.polls)
        self.assertEqual(self.moves, [['16', '17', '18']])
        self.assertEqual(self.renamed, ['16', '18'])
        self.assertEqual(self.states(), ['done', 'uncertain', 'done'])

    async def test_visible_cd2_contradiction_excludes_sibling_and_preserves_following_files(self):
        self.siblings()
        entry = self.entries['17']
        self.visible[entry.path] = replace(entry, id='2000')
        await self.run_once()
        self.assertEqual(self.moves, [['16'], ['18']])
        self.assertEqual(self.states(), ['done', 'waiting', 'done'])
        self.assertEqual(self.entries['17'], entry)

    async def test_resumed_rename_rechecks_landing_and_stops_on_conflict(self):
        self.entries['15'] = self.season
        async def stop_before_rename(url, *args, **kwargs):
            if url.endswith('/rename'):
                raise asyncio.CancelledError
            return await self.response(url, *args, **kwargs)
        self.cloud.raw = stop_before_rename
        with self.assertRaises(asyncio.CancelledError):
            await self.run_once()
        self.assertEqual(self.current()['cursor'], 1)
        self.entries['30'] = replace(self.original, id='30', path=self.dest)
        self.cloud.raw = self.response
        await self.run_once()
        self.assertEqual(self.sent, ['move_file'])
        self.assertEqual(self.current()['state'], 'planned')
        self.assertEqual(self.entries['30'].path, self.dest)

    async def test_successful_task_never_overrules_changed_fingerprint(self):
        self.siblings()
        self.inject = 'changed'
        await self.run_once()
        self.assertEqual(self.renamed, ['16', '18'])
        self.assertEqual(self.states(), ['done', 'uncertain', 'done'])

    async def test_no_partial_intent_if_last_row_changes(self):
        self.siblings()
        self.inject = 'stale_last'
        await self.run_once()
        self.assertFalse(self.sent)
        self.assertEqual(self.states(), ['waiting']*3)
        self.assertFalse(any(r['plan'] for r in self.store.rows('SELECT plan FROM organizer_files')))

    async def test_collision_truncates_before_the_occupied_name(self):
        self.siblings()
        self.entries['30'] = replace(self.original, id='30', path=self.dest.replace('E01','E02'))
        await self.run_once()
        self.assertEqual(self.moves, [['16'], ['18']])
        self.assertEqual(self.states(), ['done', 'waiting', 'done'])

    async def test_background_receipt_waiting_for_admission_yields_to_player(self):
        cloud = Cloud(self.store)
        self.addAsyncCleanup(cloud.http.aclose)
        sent, waiting, release = [], asyncio.Event(), asyncio.Event()
        async def gate():
            waiting.set()
            await release.wait()
        async def send(url, payload, token):
            sent.append(url)
        cloud._raw = send
        status = API + '/get_task_status'
        with patch('app.cloud._yield_to_playback', side_effect=gate):
            pending = asyncio.create_task(cloud.raw(status, {}, probe=True))
            await asyncio.wait_for(waiting.wait(), 1)
            play = asyncio.create_task(cloud.raw(DOWNLOAD_API, {}))
            await asyncio.sleep(0)
            release.set()
            await asyncio.wait_for(asyncio.gather(pending, play), 2)
        self.assertEqual(sent, [DOWNLOAD_API, status])
        self.assertFalse(cloud.busy())

    async def test_exact_move_rename_handoff_and_idempotent_resume(self):
        with patch('app.strm_queue.handoff') as export:
            self.assertEqual(await self.run_once(), {self.row['id']})
            self.assertEqual(self.current()['state'], 'done', self.current()['message'])
            self.assertEqual(self.current()['cursor'], 2)
            await self.run_once()
            export.assert_called_once_with(self.store.db, 1, self.dest)
        self.assertEqual(self.sent, ['create_dir','move_file','rename'])
        self.assertIsNone(await handoff_entry(self.store, self.drive, 1, self.dest+'2', self.archive.path))
        found = await handoff_entry(self.store, self.drive, 1, self.dest, self.archive.path)
        self.assertEqual(found, replace(self.original, path=self.dest))
        self.inject = 'detail'
        with self.assertRaises(IncompleteDirectory):
            await handoff_entry(self.store, self.drive, 1, self.dest, self.archive.path)

    async def test_missing_manifest_setting_or_file_blocks_recovery_before_any_request(self):
        del os.environ['YAMM_RECOVERY_FILE']
        with self.assertRaisesRegex(IncompleteDirectory, '未配置授权文件'):
            await self.run_once()
        os.environ['YAMM_RECOVERY_FILE'] = 'missing.json'
        with self.assertRaisesRegex(IncompleteDirectory, '授权文件路径异常'):
            await self.run_once()
        self.assertFalse(self.sent)

    async def test_sealed_but_malformed_manifest_is_not_a_grant(self):
        for data in (b'{', b'{}', json.dumps({**self.policy, 'members': [{}]}).encode()):
            self.file.write_bytes(data)
            os.environ['YAMM_RECOVERY_SHA256'] = hashlib.sha256(data).hexdigest()
            with self.assertRaisesRegex(IncompleteDirectory, '格式异常'):
                await self.run_once()
        self.assertFalse(self.sent)

    async def test_seal_run_and_jid_isolation(self):
        self.run.id += 1
        self.assertFalse(await self.run_once())
        self.file.write_text('{}')
        with self.assertRaises(IncompleteDirectory):
            grant(self.store)
        self.assertFalse(self.sent)

    async def test_enrichment_rechecks_both_sides_and_rejects_conflicts(self):
        from app.strm_enrichment import verified_entry
        await self.run_once()
        e = replace(self.original, path=self.dest)
        item = dict(source=e.path, source_identity=json.dumps([self.archive.id, e.account]),
                    fingerprint=json.dumps(e.fingerprint), om_hash=json.dumps(e.optical_hash),
                    settings=dict(profile_id=1, source=self.archive.path))
        self.assertEqual(await verified_entry(self.org, self.drive, item, None), e)
        self.assertIsNone(await verified_entry(self.org, self.drive, item, {e.path:None}))
        self.assertIsNone(await verified_entry(self.org, self.drive, item, {e.path:replace(e, id='71')}))
        with self.assertRaises(IncompleteDirectory):
            await verified_entry(self.org, self.drive, dict(item, source_identity='["71","g"]'), {})
        self.inject = 'detail'
        with self.assertRaises(IncompleteDirectory):
            await verified_entry(self.org, self.drive, item, None)
        self.assertEqual(self.sent, ['create_dir', 'move_file', 'rename'])

    async def test_halt_if_cd2_visible_ancestor_disagrees(self):
        self.visible[self.parent.path] = replace(self.parent, id='100')
        await self.run_once()
        self.assertFalse(self.sent)
        self.assertIn('祖先', self.current()['message'])

    async def test_bad_detail_or_lineage_never_authorizes_write(self):
        for self.inject in ('detail', 'lineage', 'account'):
            await self.run_once()
            self.assertFalse(self.sent)
            self.assertEqual(self.current()['state'], 'waiting')

    async def test_cas_conflict_during_wait_prevents_send(self):
        self.inject='stale'
        await self.run_once()
        self.assertFalse(self.sent)
        self.assertEqual(self.current()['message'], 'changed')

    async def test_never_overwrite_even_if_plan_missed_collision(self):
        self.entries['15'] = self.season
        self.entries['19'] = replace(self.original, path=self.dest.upper().replace('SEASON','Season'), id='19')
        self.plan.pop('wash_basis')
        await self.run_once()
        self.assertFalse(self.sent)

    async def test_wash_recycle_forbidden(self):
        self.plan['retired'] = [{'source':self.dest}]
        await self.run_once()
        self.assertFalse(self.sent)
        self.assertEqual(self.current()['state'], 'review')

    async def test_failed_move_task_does_not_rename(self):
        self.inject = 'task'
        await self.run_once()
        await self.run_once()
        self.assertEqual(self.sent, ['create_dir','move_file'])
        self.assertEqual(self.current()['state'], 'uncertain')

    async def test_lost_move_and_rename_responses_only_reconcile(self):
        for self.inject in ('move_file', 'rename', None):
            await self.run_once()
            self.assertEqual(self.current()['state'], 'uncertain' if self.inject else 'done', self.current()['message'])
        self.assertEqual(self.sent, ['create_dir','move_file','rename'])

    async def test_unconfirmed_mkdir_never_repeated(self):
        self.inject = 'create_dir'
        await self.run_once()
        await self.run_once()
        self.assertEqual(self.sent, ['create_dir'])
        self.assertEqual(self.current()['state'], 'uncertain')
