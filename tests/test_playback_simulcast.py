"""Offline tests. No cloud, CDN or player is required, including for the Go bridge."""
import asyncio
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from app.cd2 import Entry
from app.cloud import API, COPY_API, DOWNLOAD_API, Cloud
from app.dataplane_client import GoDataplaneClient, _pick_loopback_port, find_dataplane_binary
from app.nova_play_router import NovaPlayRouterService, NovaPlayRouterSettings
from app.playback import PlaybackLinks
from app.playback_ranges import PlaybackRanges, ProbeSource
from app.playback_simulcast import Simulcast
from app.store import Store

ROOT = '/光鸭云盘/Media'
SRC = ROOT + '/episode.mkv'
SIZE = 3273483729
HASH = (3, 'a'*40)
ORIGINAL = 'https://test.guangyacdn.com/video?sig=original'
COPY = 'https://test.guangyacdn.com/video?sig=copy'
SIG = hashlib.sha256(ORIGINAL.encode()).hexdigest()


class SimulcastTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name)
        self.store = Store(self.path)
        self.addCleanup(self.store.db.close)
        self.store.set('cloud_cache_owner', 'owner')
        self.store.set('cloud_token', {'access_token': 'local', 'expires_at': time.time()+3600})
        self.store.set('nova_play_router', {'enabled': True, 'guangya_simulcast': True})
        self.store.execute('INSERT INTO strm_plans(id,settings) VALUES(1,?)',
                           (json.dumps({'source': ROOT, 'output': temp.name}),))
        self.store.execute("""INSERT INTO strm_items(plan_id,source,state,fingerprint,updated,om_hash)
                           VALUES(1,?,'done',?,0,?)""", (SRC, json.dumps(['100', SIZE, 'v1']), json.dumps(HASH)))
        svc = SimpleNamespace(store=self.store, link_cache=None, _config_ver=1,
            dataplane=SimpleNamespace(configured=True),
            organizer=SimpleNamespace(config=lambda _: {'cd2_url': 'http://local', 'cd2_token': 'local'}),
            effective_source_roots=lambda: (ROOT+'/',),
            config=lambda: {'enabled': True, 'link_provider': 'native', '_native_owner': 'owner'})
        self.cloud = Cloud(self.store)
        await self.cloud.http.aclose()
        self.cloud.http = httpx.AsyncClient(transport=httpx.MockTransport(self.respond))
        self.addAsyncCleanup(self.cloud.http.aclose)
        self.play = PlaybackLinks(svc, self.cloud)
        self.play.probe_busy = lambda quiet: False
        self.addAsyncCleanup(self.play.close)
        self.manager = self.play.simulcast
        self.play.ranges = PlaybackRanges(self.path/'ranges.sqlite3')
        self.source = ProbeSource.from_item(self.play.indexed(SRC))
        self.play.ranges.bind(ORIGINAL, HASH, SIZE, native=True, source=self.source)
        self.source_row = dict(fileId='100', parentId='101', resType=1, fileName='episode.mkv',
                               fileSize=SIZE, gcid='b'*40)
        self.files = {'101': [self.source_row], '': []}
        self.ops = []
        self.copy_status = []
        self.hidden_pages = 0
        self.deleted = []
        self.corrupt = {}
        self.lost = ''
        self.drive = AsyncMock()
        self.drive.stat.side_effect = lambda p: (Entry(SRC, '100', False, SIZE, 'v1', optical_hash=HASH)
                                                  if p == SRC else Entry(ROOT, '101', True))
        cd = patch('app.playback_simulcast.CD2')
        cd.start().return_value.__aenter__.return_value = self.drive
        self.addCleanup(cd.stop)
        self.cloud._starts_by_url.clear()  # This fixture exercises copy safety, not wall-clock pacing.
        gate = patch('app.cloud.wait_guangya_send', AsyncMock())
        gate.start()
        self.addCleanup(gate.stop)

    async def respond(self, req):
        url, args = str(req.url), json.loads(req.content)
        self.ops.append(url)
        if url == API+'/file/get_file_list':
            rows = self.files[args['parentId']]
            if args['parentId'] == '200' and self.hidden_pages:
                self.hidden_pages -= 1
                rows = []
            data = {'files': rows, 'total': len(rows)}
        elif url == API+'/file/create_dir':
            self.assertEqual(args['parentId'], '')
            self.assertTrue(args['failIfNameExist'])
            self.files[''].append(dict(resType=2, fileId='200', fileName=args['dirName'], parentId=''))
            self.files['200'] = []
            data = {'fileId': '200'}
        elif url == COPY_API:
            self.assertEqual(args, {'parentId': '200', 'fileIds': ['100']})
            self.files['200'].append({**self.source_row, 'fileId': '201', 'parentId': '200', **self.corrupt})
            data = {'taskId': 'copy'}
        elif url == DOWNLOAD_API:
            self.assertEqual(args['fileId'], '201')
            data = {'signedURL': COPY, 'urlDuration': 300}
        elif url == API+'/file/delete_file':
            fid, = args['fileIds']
            self.deleted.append(fid)
            self.assertIn(fid, ('200', '201'))
            parent = '' if fid == '200' else '200'
            if fid == '200':
                self.assertEqual(self.files['200'], [])
            self.files[parent] = [f for f in self.files[parent] if f['fileId'] != fid]
            data = {'taskId': 'recycled'}
        elif url == API+'/get_task_status':
            self.assertIn(args['taskId'], ('copy', 'recycled'))
            data = {'status': self.copy_status.pop(0) if args['taskId'] == 'copy' and self.copy_status else 2}
        else:
            self.fail('unknown provider route')
        if self.lost == url:
            raise httpx.ReadTimeout('lost')
        return httpx.Response(200, json={'data': data})

    async def stream(self, client, session='one', variant='v'):
        return await self.manager.request('stream', client, '42', variant, session, SIG)

    async def test_two_viewers_seek_share_only_within_viewer_and_keep_source_proof(self):
        self.assertIsNone(await self.stream('a'))
        self.assertIsNone(await self.stream('a', 'two'))
        self.assertFalse(self.ops)
        self.assertEqual(await asyncio.gather(*(self.stream('b') for _ in range(6))), [COPY]*6)
        self.assertIsNone(await self.stream('a'))
        self.assertEqual(await self.stream('b', 'other'), COPY)
        self.assertEqual(self.ops.count(COPY_API), 1)
        self.assertEqual(self.ops.count(DOWNLOAD_API), 1)
        self.assertEqual(self.play.ranges.probe_binding(SIG).source, self.source)
        copy_sig = hashlib.sha256(COPY.encode()).hexdigest()
        self.assertIsNone(self.play.ranges.probe_binding(copy_sig))
        self.assertEqual(self.play.ranges._native_binding(copy_sig).key, self.play.ranges.probe_binding(SIG).key)
        self.manager.leases['owner', '100', 'b'].expires = 0
        self.assertEqual(await self.stream('b'), COPY)
        self.assertEqual(self.ops.count(COPY_API), 1)
        self.assertEqual(self.ops.count(DOWNLOAD_API), 2)
        self.assertNotIn('sig=', str(self.store.rows('SELECT * FROM simulcast_copies')))

    async def test_pending_copy_is_polled_before_listing_and_signing(self):
        self.copy_status = [1, 2]
        await self.stream('a')
        with patch.object(self.cloud, 'raw', wraps=self.cloud.raw) as raw:
            self.assertEqual(await self.stream('b'), COPY)
        self.assertEqual(self.ops[self.ops.index(COPY_API):], [
            COPY_API, API+'/get_task_status', API+'/get_task_status', API+'/file/get_file_list', DOWNLOAD_API])
        for call in raw.await_args_list:
            if call.args[0] != DOWNLOAD_API:
                self.assertTrue(call.kwargs['probe'])
                self.assertTrue(call.kwargs['before_send'])
        row, = self.store.rows('SELECT state,copy_task,replica FROM simulcast_copies')
        self.assertEqual(row, {'state': 'ready', 'copy_task': '', 'replica': '201'})

    async def test_copy_visible_after_task_success_does_not_duplicate(self):
        self.hidden_pages = 1
        await self.stream('a')
        self.assertEqual(await self.stream('b'), COPY)
        self.assertEqual(self.ops.count(COPY_API), 1)
        self.assertEqual(self.ops.count(DOWNLOAD_API), 1)

    async def test_pending_receipt_survives_fallback_and_idle_restart_without_replay(self):
        self.copy_status = [1, 1]
        await self.stream('a')
        self.assertIsNone(await self.stream('b'))
        self.assertNotIn(DOWNLOAD_API, self.ops)
        row, = self.store.rows('SELECT * FROM simulcast_copies')
        self.assertEqual((row['state'], row['copy_task']), ('copying', 'copy'))
        manager = Simulcast(self.play)
        worker = asyncio.create_task(manager.maintenance())
        await asyncio.sleep(0)
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        before = list(self.ops)
        self.play.probe_busy = lambda quiet: True
        await manager.sweep()
        self.play.probe_busy = lambda quiet: False
        self.store.set('cloud_cache_owner', 'another')
        await manager.sweep()
        self.assertEqual(self.ops, before)
        self.store.set('cloud_cache_owner', 'owner')
        await manager.sweep()
        self.assertEqual(self.ops[len(before):], [API+'/get_task_status', API+'/file/get_file_list'])
        self.assertEqual(manager._record(row['name'])['state'], 'ready')
        self.assertEqual(await self.stream('b'), COPY)
        self.assertEqual(self.ops.count(COPY_API), 1)
        self.assertFalse(self.deleted)

    async def test_failed_task_cannot_sign_even_if_file_is_present(self):
        self.copy_status = [3]
        await self.stream('a')
        self.assertIsNone(await self.stream('b'))
        self.assertIsNone(await self.stream('b'))
        self.assertEqual(self.manager.status()['review'], 1)
        self.assertNotIn(DOWNLOAD_API, self.ops)
        self.assertEqual(self.ops.count(COPY_API), 1)
        self.assertFalse(self.deleted)

    async def test_stale_unconfirmed_copy_is_quarantined_without_reissuing_writes(self):
        self.lost = API+'/get_task_status'
        await self.stream('a')
        self.assertIsNone(await self.stream('b'))
        self.store.execute('UPDATE simulcast_copies SET cleanup_at=0')
        before = list(self.ops)
        manager = Simulcast(self.play)
        await manager.sweep()
        self.assertEqual(manager.status()['review'], 1)
        self.assertEqual(self.ops, before)
        self.assertFalse(self.deleted)

    async def test_old_journal_migrates_without_granting_unconfirmed_files(self):
        with TemporaryDirectory() as directory:
            old = Store(directory)
            try:
                old.execute('ALTER TABLE simulcast_copies DROP COLUMN copy_task')
                old.execute("""INSERT INTO simulcast_copies
                    (name,owner,original,source,fingerprint,om_hash,gcid,state,cleanup_at)
                    VALUES ('legacy','owner','100','path','[]','[]','gcid','copying',0)""")
            finally:
                old.db.close()
            migrated = Store(directory)
            try:
                manager = Simulcast(SimpleNamespace(store=migrated, cloud=self.cloud, closed=True))
                await manager.maintenance()
                record = manager._record('legacy')
                self.assertEqual((record['state'], record['copy_task']), ('review', ''))
            finally:
                migrated.db.close()
        self.assertFalse(self.ops)

    async def test_interrupted_task_query_only_retries_reads(self):
        self.lost = API+'/get_task_status'
        await self.stream('a')
        self.assertIsNone(await self.stream('b'))
        self.assertNotIn(DOWNLOAD_API, self.ops)
        self.assertEqual(self.manager.status()['review'], 0)
        self.lost = ''
        self.assertEqual(await self.stream('b'), COPY)
        self.assertEqual(self.ops.count(COPY_API), 1)
        self.assertFalse(self.deleted)

    async def test_account_switch_inside_copy_poll_prevents_listing_and_signing(self):
        original = self.cloud.raw

        async def switch(url, *args, **kwargs):
            if url == API+'/get_task_status':
                self.store.set('cloud_cache_owner', 'another')
            return await original(url, *args, **kwargs)

        await self.stream('a')
        with patch.object(self.cloud, 'raw', side_effect=switch):
            self.assertIsNone(await self.stream('b'))
        self.assertEqual(self.ops[-1], COPY_API)
        self.assertNotIn(DOWNLOAD_API, self.ops)
        self.assertFalse(self.deleted)

    async def test_stop_and_seek_never_release_another_session(self):
        await self.stream('a')
        for client, variant, session in [('b','v','one'), ('a','wrong','one'), ('a','v','other')]:
            await self.manager.request('stopped', client, '42', variant, session, '')
        self.assertEqual(await self.stream('b'), COPY)
        await self.manager.request('stopped', 'a', '42', 'v', 'one', '')
        self.assertIsNone(await self.stream('c'))
        self.assertEqual(await self.stream('b'), COPY)
        self.assertEqual(self.ops.count(COPY_API), 1)

    async def test_reopen_reuses_recent_copy_and_timeout_releases_original(self):
        await self.stream('a')
        self.assertEqual(await self.stream('b'), COPY)
        await self.manager.request('stopped', 'b', '42', 'v', 'one', '')
        self.assertEqual(await self.stream('b', 'new'), COPY)
        self.assertEqual(self.ops.count(COPY_API), 1)
        self.manager.leases['owner', '100', 'a'].sessions['42','v','one'] = 0
        self.assertIsNone(await self.stream('c'))
        self.assertEqual(self.ops.count(COPY_API), 1)

    async def test_changed_file_or_owner_before_create_prevents_cloud_write(self):
        await self.stream('a')
        self.drive.stat.side_effect = lambda path: Entry(path, '999')
        self.assertIsNone(await self.stream('b'))
        self.assertEqual(self.ops, [])

        def change_owner(lease):
            self.store.set('cloud_cache_owner', 'new')
            return 'b'*40

        self.manager._native_source = AsyncMock(side_effect=change_owner)
        self.assertIsNone(await self.stream('c'))
        self.assertFalse(self.ops)
        self.assertEqual(self.manager.status()['copies'], 0)

    async def test_replica_replaced_by_original_never_removes_original(self):
        manager = await self.expired()
        self.files['200'][0]['fileId'] = '100'
        await manager.sweep()
        self.assertFalse(self.deleted)
        self.assertEqual(manager.status()['review'], 1)

    async def test_disabled_anonymous_external_cd2_stale_and_changed_owner(self):
        self.store.set('nova_play_router', {'enabled': True})
        await self.stream('a')
        await self.stream('b')
        self.assertFalse(self.manager.leases)
        self.store.set('nova_play_router', {'enabled': True, 'guangya_simulcast': True})
        await self.stream('')
        for native, source in [(False, self.source), (True, None)]:
            self.play.ranges.bind(ORIGINAL, HASH, SIZE, native=native, source=source)
            await self.stream('a')
            await self.stream('b')
        self.assertFalse(self.manager.leases)
        self.play.ranges.bind(ORIGINAL, HASH, SIZE, native=True, source=self.source)
        await self.stream('a')
        self.store.set('cloud_cache_owner', 'other')
        self.assertIsNone(await self.stream('b'))
        self.store.set('cloud_cache_owner', 'owner')
        self.store.execute("UPDATE strm_items SET state='stale'")
        self.assertIsNone(await self.stream('b'))
        self.assertFalse(self.ops)

    async def test_native_identity_changes_do_not_issue_signed_url(self):
        self.corrupt = {'gcid': 'c'*40}
        await self.stream('a')
        self.assertIsNone(await self.stream('b'))
        self.assertIsNone(await self.stream('b'))
        self.assertEqual(self.ops.count(COPY_API), 1)
        self.assertNotIn(DOWNLOAD_API, self.ops)
        self.assertEqual(self.manager.status()['review'], 1)

    async def test_lost_copy_receipt_does_not_replay_or_delete(self):
        self.lost = COPY_API
        await self.stream('a')
        self.assertIsNone(await self.stream('b'))
        self.assertIsNone(await self.stream('b'))
        self.store.execute('UPDATE simulcast_copies SET cleanup_at=0')
        await self.manager.sweep()
        self.assertEqual(self.ops.count(COPY_API), 1)
        self.assertEqual(self.manager.status()['review'], 1)
        self.assertFalse(self.deleted)

    async def expired(self):
        await self.stream('a')
        self.assertEqual(await self.stream('b'), COPY)
        self.store.execute('UPDATE simulcast_copies SET cleanup_at=0')
        await self.manager.sweep()
        self.assertFalse(self.deleted)  # still active
        self.store.set('nova_play_router', {'enabled': False})
        return Simulcast(self.play)  # restart, no volatile session information

    async def test_restart_cleanup_rechecks_owner_then_recycles_only_our_file_and_empty_folder(self):
        manager = await self.expired()
        self.play.probe_busy = lambda quiet: True
        await manager.sweep()
        self.assertFalse(self.deleted)
        self.play.probe_busy = lambda quiet: False
        self.store.set('cloud_cache_owner', 'other')
        await manager.sweep()
        self.assertFalse(self.deleted)
        self.store.set('cloud_cache_owner', 'owner')
        await manager.sweep()
        self.assertEqual(self.deleted, ['201','200'])
        self.assertEqual(self.files['101'], [self.source_row])
        self.assertEqual(manager.status()['copies'], 0)

    async def test_extra_file_stops_cleanup(self):
        manager = await self.expired()
        self.files['200'].append(dict(self.source_row, fileId='202'))
        await manager.sweep()
        self.assertFalse(self.deleted)
        self.assertEqual(manager.status()['review'], 1)

    async def test_ambiguous_recycle_receipt_never_deletes_twice(self):
        manager = await self.expired()
        self.lost = API+'/file/delete_file'
        with self.assertRaises(httpx.ReadTimeout):
            await manager.sweep()
        await Simulcast(self.play).sweep()
        self.assertEqual(self.deleted, ['201'])
        self.assertEqual(manager.status()['review'], 1)

    async def test_tampered_root_name_prevents_cleanup(self):
        manager = await self.expired()
        self.files[''][0]['fileName'] = 'Media'
        await manager.sweep()
        self.assertFalse(self.deleted)
        self.assertEqual(manager.status()['review'], 1)

    async def test_gate_rejects_forged_proof_and_request_body(self):
        base = f'http://127.0.0.1:{self.play.port}/internal/startup/simulcast'
        headers = {'X-YaMM-'+k:v for k,v in dict(Probe=self.play.probe_token, Event='stream',
            Client='a'*16, Item='42', Variant='b'*16, Session='c'*16, Signature=SIG).items()}
        async with httpx.AsyncClient(trust_env=False) as http:
            for k,v in [('Probe','invalid'), ('Item','/path'), ('Client',''), ('Signature',ORIGINAL)]:
                self.assertEqual((await http.post(base,headers={**headers,'X-YaMM-'+k:v})).status_code,400)
            self.assertEqual((await http.post(base,headers=headers,content=b'raw')).status_code,400)
            self.assertEqual((await http.post(base,headers=headers)).status_code,204)
        self.assertFalse(self.ops)

    async def test_default_off_and_go_configuration(self):
        self.store.set('nova_play_router', {'enabled': True})
        service = NovaPlayRouterService(self.store, SimpleNamespace(plans=dict), playback=self.play)
        self.assertFalse(service.config()['guangya_simulcast'])
        cfg = NovaPlayRouterSettings(enabled=True, guangya_simulcast=True, default_upstream='http://rt',
                                    direct_upstream='http://nova')
        self.assertTrue(service._build_dataplane_payload(service.validate(cfg))['guangya_simulcast'])
        cfg.startup_acceleration = False
        with self.assertRaises(ValueError):
            service.validate(cfg)

    @unittest.skipUnless(find_dataplane_binary(), 'packaged Go router required')
    async def test_real_go_bridge_two_accounts_original_then_replica(self):
        class Nova(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path.startswith('/emby/Items?'):
                    self.send_response(200)
                    self.end_headers()
                    item = {'Id':'42', 'Path':'/gy/ok', 'MediaSources':[{'Id':'v','Size':SIZE}]}
                    self.wfile.write(json.dumps({'Items':[item]}).encode())
                    return
                self.send_response(403 if self.headers.get('X-Emby-Token') == 'denied' else 302)
                self.send_header('Location', ORIGINAL)
                self.end_headers()

            do_HEAD = do_GET

        nova = ThreadingHTTPServer(('127.0.0.1', 0), Nova)
        threading.Thread(target=nova.serve_forever, daemon=True).start()
        self.addCleanup(nova.server_close)
        self.addAsyncCleanup(asyncio.to_thread, nova.shutdown)
        dp = GoDataplaneClient(self.path/'links.sqlite3')
        self.addCleanup(dp.stop)
        self.assertTrue(await asyncio.to_thread(dp.start))
        port = _pick_loopback_port()
        base = f'http://127.0.0.1:{nova.server_port}'
        dp.post('/control/play-router', {'enabled':True, 'listen_host':'127.0.0.1','listen_port':port,
                'startup_port':self.play.port, 'probe_token':self.play.probe_token, 'guangya_simulcast':True,
                'direct_upstream':base,'default_upstream':base, 'direct_prefixes':['/gy'],'config_version':1})
        url = f'http://127.0.0.1:{port}/emby/Videos/42/original?MediaSourceId=v'
        async with httpx.AsyncClient(trust_env=False, follow_redirects=False) as http:
            for method, user, expected in [('GET','a',ORIGINAL), ('GET','denied',ORIGINAL), ('HEAD','b',ORIGINAL),
                                           ('GET','b',COPY), ('GET','b',COPY), ('GET','a',ORIGINAL)]:
                r = await http.request(method, url, headers={'X-Emby-Token':user,'Range':'bytes=1000000-'})
                self.assertEqual(r.status_code, 403 if user=='denied' else 302)
                self.assertEqual(r.headers.get('Location'), expected)
        self.assertEqual(self.ops.count(COPY_API), 1)
        self.assertEqual(self.ops.count(DOWNLOAD_API), 1)
