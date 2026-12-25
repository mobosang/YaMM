import asyncio
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from app import cd2_pb2 as wire
from app.cd2 import CD2, Entry, CD2RequestRate, DriveError, GuangyaRequestQueue, _GuangyaSendClock, cd2_request_rate, _read_context
from app.cd2_link_cache import CD2LinkCache
from app.cloud import API, Cloud, DOWNLOAD_API
from app.dataplane_client import GoDataplaneClient, _pick_loopback_port, find_dataplane_binary
from app.playback_ranges import PlaybackRanges
from app.nova_cd2_service import FRAME, NovaCD2CompatService, NovaCD2CompatSettings, RPC
from app.playback import direct_url, duration_seconds, framed, link_ttl, next_episode
from app.store import Store
from app.strm_metadata import Probe

ROOT = '/光鸭云盘/已整理'
EP1 = ROOT + '/剧名/Season 01/剧名 - S01E01 - 1080p.mkv'
EP2 = EP1.replace('E01', 'E02')
EP3 = EP1.replace('E01', 'E03')
EXTRA = '/光鸭云盘/Media/'
EXTERNAL_VIDEO = EXTRA + '电影/示例 (2026)/示例.mkv'
URL = 'https://edge.guangyacdn.com/movie?signature=private'
HEADERS = {'Authorization': 'Bearer client-one', 'Content-Type': 'application/grpc-web+proto'}


def request(path=EP1):
    return framed(wire.GetDownloadUrlPathRequest(path=path, get_direct_url=True, lazy_read=True))


def external_file(**changes):
    values = dict(id='9988', size=12345, name='示例.mkv', fullPathName=EXTERNAL_VIDEO,
                  fileType=wire.CloudDriveFile.File, CloudAPI=wire.CloudAPI(name='光鸭云盘'))
    return wire.CloudDriveFile(**{**values, **changes})


class PlaybackTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = Store(self.tmp.name)
        self.addCleanup(self.store.db.close)
        self.store.set('cloud_cache_owner', 'owner')
        self.store.set('cloud_token', {'access_token': 'cloud-token', 'expires_at': time.time() + 2000})
        plan = {'source': ROOT, 'output': self.tmp.name, 'profile_id': 1}
        self.store.execute("INSERT INTO strm_plans(id,settings) VALUES(1,?)", (json.dumps(plan),))
        for i, src in enumerate([EP1, EP2, EP3]):
            self.store.execute("""INSERT INTO strm_items(plan_id,source,state,fingerprint,updated,probe_result)
                VALUES(1,?,'done',?,0,?)""", (src, json.dumps([str(100+i), 1234, 'mod']), '{"ticks":12000000000}'))
        self.org = SimpleNamespace(config=lambda _: {'cd2_url': 'http://cd2', 'cd2_token': 'client-one'},
                                   profiles=lambda: [{'id': 1, 'archive': ROOT}])
        self.cache = CD2LinkCache(Path(self.tmp.name) / 'links.sqlite3')
        self.cloud = Cloud(self.store)
        await self.cloud.http.aclose()
        self.cloud.http = httpx.AsyncClient(transport=httpx.MockTransport(self.cloud_request))
        self.addAsyncCleanup(self.cloud.http.aclose)
        self.cloud.next_request_at = 0
        self.cloud.proxy_error = ''
        self.calls = []
        self.service = NovaCD2CompatService(self.store, self.org, self.cache, cloud=self.cloud,
                                            dataplane=SimpleNamespace(configured=True, active=False))
        self.links = self.service.playback
        self.addAsyncCleanup(self.links.close)
        await self.links.http.aclose()
        self.links.http = httpx.AsyncClient(transport=httpx.MockTransport(self.cd2_request))
        self.configure()

    def configure(self, mode='native', **extra):
        cfg = self.service.validate(NovaCD2CompatSettings(enabled=True, link_provider=mode, **extra))
        self.store.set('nova_cd2_compat', cfg)
        self.service._config_ver += 1

    def cloud_request(self, req):
        self.assertEqual(str(req.url), DOWNLOAD_API)
        self.assertEqual(req.headers['authorization'], 'Bearer cloud-token')
        fid = json.loads(req.content)['fileId']
        self.calls.append(('native', fid))
        return httpx.Response(200, json={'data': {'signedURL': URL + '&id=' + fid, 'urlDuration': 21600}})

    def cd2_request(self, req):
        self.assertEqual(req.url.host, 'cd2')
        self.assertEqual(req.url.path, RPC + 'GetDownloadUrlPath')
        self.calls.append(('cd2', req.content))
        return httpx.Response(200, headers={'Content-Type': HEADERS['Content-Type']},
                              content=framed(wire.DownloadUrlPathInfo(directUrl=URL, userAgent='agent')))

    async def test_loopback_reuses_connection_but_rechecks_token_and_cache_generation(self):
        self.cloud.download_link = AsyncMock(side_effect=[{'signedURL': URL}, {'signedURL': URL + '&new=1'}])
        url = f'http://127.0.0.1:{self.links.port}{RPC}GetDownloadUrlPath'
        async with httpx.AsyncClient(trust_env=False) as http:
            first = await http.post(url, headers=HEADERS, content=request())
            self.assertEqual(direct_url(first.content), URL)
            self.assertEqual(self.cache.clear(), 1)
            second = await http.post(url, headers=HEADERS, content=request())
            self.assertIs(second.extensions['network_stream'], first.extensions['network_stream'])
            self.assertEqual(direct_url(second.content), URL + '&new=1')
            denied = await http.post(url, headers={**HEADERS, 'Authorization': 'Bearer other'}, content=request())
            self.assertIs(denied.extensions['network_stream'], first.extensions['network_stream'])
            self.assertEqual(denied.status_code, 403)
            self.assertEqual(denied.content, b'')
            self.assertEqual(denied.headers['connection'], 'close')
        self.assertEqual(self.cloud.download_link.await_count, 2)
        self.assertEqual(self.cache.page(1)['items'][0]['hits'], 0)

    @unittest.skipUnless(find_dataplane_binary(), 'packaged Go router required')
    async def test_authorized_go_range_reuses_local_probe_and_counts_transmitted_bytes(self):
        await self.run_go_range(layout=False)

    @unittest.skipUnless(find_dataplane_binary(), 'packaged Go router required')
    async def test_authorized_go_redirect_recovers_layout_without_media_bytes(self):
        await self.run_go_range(layout=True)

    @unittest.skipUnless(find_dataplane_binary(), 'packaged Go router required')
    async def test_authorized_go_p2_uses_verified_font_subset_only_for_exact_link(self):
        from tests.test_p2 import movie
        await self.run_go_range(layout=False, original=movie())

    async def run_go_range(self, *, layout, original=None):
        cache = self.links.ranges = PlaybackRanges(Path(self.tmp.name)/'ranges.sqlite3')
        offered = []
        self.links.probes = SimpleNamespace(offer=lambda *args: offered.append(args), cancel_next=lambda: None)
        digest = (3,'1'*40)
        data = b'abcd' * 65536
        size = 1 << 24
        if original:
            from app.mkv_p2 import verify
            size = len(original)
            digest = (2, hashlib.sha1(original).hexdigest())
            proof = verify(original)
            self.assertIsNotNone(proof.prefix)
            data = proof.prefix
            cache.record_analysis(digest, size, proof)
        elif not layout:
            cache.put(digest, size, [(0, data, '"v1"')])
        self.store.execute("UPDATE strm_items SET fingerprint=?,om_hash=? WHERE source=?",
                           (json.dumps(['100',size,'mod']), json.dumps(digest),EP1))
        response = await self.links.resolve(request(), HEADERS)
        authorized = direct_url(response[2])

        class Nova(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                self.rfile.read(int(self.headers['Content-Length']))
                self.send_response(204)
                self.end_headers()

            def do_GET(self):
                if self.path.startswith('/emby/Items?'):
                    self.send_response(200)
                    self.end_headers()
                    item = {'Id':'42', 'Path':'/gy/ok', 'MediaSources':[{'Id':'version1','Size':size}]}
                    self.wfile.write(json.dumps({'Items':[item]}).encode())
                    return
                token = self.headers.get('X-Emby-Token')
                self.send_response(403 if token=='denied' else 302)
                self.send_header('Location', authorized if token=='ok' else authorized+'&new=1')
                self.end_headers()

            do_HEAD = do_GET

        nova = ThreadingHTTPServer(('127.0.0.1',0),Nova)
        threading.Thread(target=nova.serve_forever,daemon=True).start()
        self.addCleanup(nova.server_close)
        self.addAsyncCleanup(asyncio.to_thread,nova.shutdown)
        dp = GoDataplaneClient(self.cache.path)
        self.addCleanup(dp.stop)
        self.assertTrue(await asyncio.to_thread(dp.start))
        port = _pick_loopback_port()
        base = f'http://127.0.0.1:{nova.server_port}'
        dp.post('/control/play-router', {'enabled':True, 'listen_host':'127.0.0.1','listen_port':port,
                'startup_port':self.links.port,'probe_token':self.links.probe_token,
                'direct_upstream':base,'default_upstream':base,
                'direct_prefixes':['/gy'],'config_version':1})
        url = f'http://127.0.0.1:{port}/emby/Videos/42/original?MediaSourceId=version1'
        async with httpx.AsyncClient(trust_env=False,follow_redirects=False) as http:
            if layout:
                gate = f'http://127.0.0.1:{self.links.port}/internal/startup/layout'
                headers = {'X-YaMM-Signature':hashlib.sha256(authorized.encode()).hexdigest(),
                           'X-YaMM-Layout':f'{size}:9500712:9500000:{size-6000}', 'ETag':'"v1"'}
                self.assertEqual((await http.post(gate,headers={**headers,'X-YaMM-Signature':'c'*64})).status_code,400)
                self.assertEqual((await http.post(gate,headers=headers,content=b'x')).status_code,400)
                self.assertEqual((await http.post(gate,headers=headers)).status_code,204)
                self.assertEqual(cache.catalog(), {})
            for token,expected in [('denied',403), ('ok',302 if layout else 206), ('new',302)]:
                interval = 'bytes=0-' if layout else 'bytes=13-32800'
                if original:
                    interval = f'bytes=0-{len(data)-1}'
                result = await http.get(url,headers={'X-Emby-Token':token,'Range':interval})
                self.assertEqual(result.status_code,expected)
                if original and expected == 206:
                    self.assertEqual(result.content, data)
                    self.assertIn(b'Used.ttf', data)
                    self.assertNotIn(b'Free.ttf', data)
                    self.assertEqual(result.headers['content-range'], f'bytes 0-{len(data)-1}/{size}')
                elif expected==206:
                    self.assertEqual(result.content,data[13:32801])
                elif expected==302 and token=='ok':
                    self.assertEqual(result.headers['location'], authorized)
            if not layout:
                # SenPlayer can ask for headers again after an authorized GET.
                head = await http.head(url, headers={'X-Emby-Token':'ok'})
                self.assertEqual(head.status_code, 302)
                gate = f'http://127.0.0.1:{self.links.port}/internal/startup/probe'
                self.assertEqual((await http.post(gate)).status_code, 400)
                session = f'http://127.0.0.1:{port}/emby/Sessions/Playing'
                report = {'ItemId':'42', 'MediaSourceId':'version1', 'PositionTicks':10000000}
                for suffix in ('', '/Progress', '/Progress'):
                    ack = await http.post(session + suffix, headers={'X-Emby-Token':'ok'}, json=report)
                    self.assertEqual(ack.status_code, 204)
                for _ in range(100):
                    if offered:
                        break
                    await asyncio.sleep(.01)
                (event, source, spans, signature), = offered
                self.assertEqual((event, source.path, signature), ('progress',EP1,hashlib.sha256(authorized.encode()).hexdigest()))
                self.assertEqual(spans, [] if original else [(0, data, '"v1"')])
        events = dp.get('/control/play-router/trace')['events']
        self.assertNotIn(self.links.probe_token, json.dumps(events))
        if layout:
            hit, = [e for e in events if e.get('layout')=='saved']
            self.assertEqual((hit['status'],hit['result'],hit['attachment_bytes']), (302,'attachment_direct',9500000))
        else:
            hit, = [e for e in events if e['status']==206]
            if original:
                self.assertEqual((hit['bytes'], hit['result']), (len(data), 'p2_hit'))
            else:
                self.assertEqual(hit['bytes'],32801-13)
            self.assertEqual(hit['om_bytes'],hit['bytes'])
        self.assertFalse(any(e['route']=='cdn' for e in events))

    async def test_startup_probe_rejects_missing_or_ambiguous_content_length(self):
        self.links.probes = SimpleNamespace(offer=self.fail, cancel_next=lambda: None)
        # Use raw HTTP so a client library cannot add Content-Length: 0.
        for length in ('', 'Content-Length: 0\r\nContent-Length: 0\r\n',
                       'Content-Length: bad\r\n', 'Content-Length: 2359297\r\n'):
            with self.subTest(length=length):
                reader, writer = await asyncio.open_connection('127.0.0.1', self.links.port)
                try:
                    writer.write(('POST /internal/startup/probe HTTP/1.1\r\nHost: localhost\r\n'
                                  f'X-YaMM-Probe: {self.links.probe_token}\r\nX-YaMM-Event: progress\r\n'
                                  f'X-YaMM-Signature: {"a"*64}\r\n{length}Connection: close\r\n\r\n').encode())
                    await writer.drain()
                    response = await asyncio.wait_for(reader.read(), 2)
                    self.assertIn(b' 400 ', response.split(b'\r\n')[0])
                finally:
                    writer.close()
                    await writer.wait_closed()

    async def test_rejected_startup_probe_closes_keepalive_with_unread_body(self):
        self.links.probes = SimpleNamespace(offer=self.fail, cancel_next=lambda: None)
        self.links.ranges = PlaybackRanges(Path(self.tmp.name) / 'ranges.sqlite3')
        for token, event, status in (('invalid', 'progress', 400), (self.links.probe_token, 'next', 400),
                                     (self.links.probe_token, 'progress', 404)):
            with self.subTest(event=event, status=status):
                reader, writer = await asyncio.open_connection('127.0.0.1', self.links.port)
                try:
                    body = b'cached bytes\r\n' * 32
                    writer.write((f'POST /internal/startup/probe HTTP/1.1\r\nHost: localhost\r\n'
                                  f'X-YaMM-Probe: {token}\r\nX-YaMM-Event: {event}\r\n'
                                  f'X-YaMM-Signature: {"a"*64}\r\nContent-Length: {len(body)}\r\n'
                                  'Connection: keep-alive\r\n\r\n').encode() + body)
                    await writer.drain()
                    response = await asyncio.wait_for(reader.read(), 2)
                    self.assertTrue(response.startswith(f'HTTP/1.1 {status} '.encode()))
                    self.assertIn(b'\r\nconnection: close\r\n', response.lower())
                    self.assertEqual(response.count(b'HTTP/1.1 '), 1)
                    self.assertTrue(reader.at_eof())
                finally:
                    writer.close()
                    await writer.wait_closed()

    async def test_loopback_admission_covers_go_forwarding_without_signing(self):
        url = f'http://127.0.0.1:{self.links.port}/internal/cd2-slot/'
        requests = [
            ('FindFileByPath', framed(wire.FindFileByPathRequest(path=EP1))),
            ('GetSubFiles', framed(wire.ListSubFileRequest(path=ROOT))),
            ('GetDownloadUrlPath', request(EXTERNAL_VIDEO)),
            ('GetSubFiles', framed(wire.ListSubFileRequest(path='//光鸭云盘/a'))),
            ('FindFileByPath', b'unknown framing'),
        ]
        async with httpx.AsyncClient(trust_env=False) as http:
            with patch('app.playback.wait_guangya_send', new_callable=AsyncMock) as gate:
                for method, body in requests:
                    self.assertEqual((await http.post(url + method, content=body)).status_code, 204)
                self.assertEqual((await http.post(url + 'GetDownloadUrlPath', content=request('/115/a'))).status_code, 204)
                self.assertEqual((await http.post(url + 'MoveFile', content=request())).status_code, 400)
                self.assertEqual(gate.await_count, len(requests))
                gate.side_effect = DriveError('admission timed out')
                self.assertEqual((await http.post(url + 'GetDownloadUrlPath', content=request())).status_code, 503)
        self.assertEqual(self.calls, [])

    async def test_detail_admission_during_scan_still_yields_to_foreground(self):
        queue = GuangyaRequestQueue()
        queue.pending['directory'].append(object())
        # Detail requests don't consume or block the signing budget.
        self.cloud._starts_by_url[API + '/file/get_file_detail'].extend([time.monotonic()] * 2)
        with patch('app.playback.guangya_request_queue', return_value=queue), \
                patch('app.playback.wait_guangya_send', new_callable=AsyncMock) as gate:
            self.assertTrue(await self.links.startup_slot('idle'))
            for lane in ('receipt', 'playback'):
                queue.pending[lane].append(object())
                self.assertFalse(await self.links.startup_slot('idle'))
                queue.pending[lane].clear()
                queue.active[lane] = 1
                self.assertFalse(await self.links.startup_slot('idle'))
                queue.active[lane] = 0
            async with self.cloud.lock:
                self.assertFalse(await self.links.startup_slot('idle'))
            self.cloud._receipts.append(object())
            self.assertFalse(await self.links.startup_slot('idle'))
            self.cloud._receipts.clear()
            async with self.links.locks[0]:
                self.cloud._playback.append(object())
                with self.assertLogs('app.playback', level='INFO') as logs:
                    self.assertFalse(await self.links.startup_slot('idle'))
                    self.cloud._playback.clear()
                    self.assertFalse(await self.links.startup_slot('idle'))
                    self.cloud.next_request_at = time.monotonic() + 60
                    self.assertFalse(await self.links.startup_slot('idle'))
                self.assertEqual([record.getMessage().split()[-1] for record in logs.records],
                                 ['native_playback', 'link_inflight', 'native_backoff'])
            gate.assert_not_awaited()

    async def test_startup_gate_requires_enabled_compat_and_uses_shared_queue(self):
        url = f'http://127.0.0.1:{self.links.port}/internal/startup/'
        async with httpx.AsyncClient(trust_env=False) as http:
            with patch('app.playback.wait_guangya_send', new_callable=AsyncMock) as gate:
                self.assertEqual((await http.post(url+'idle')).status_code, 204)
                self.cloud.next_request_at = time.monotonic() + 5
                self.assertEqual((await http.post(url+'idle')).status_code, 503)
                gate.assert_not_awaited()
                self.assertEqual((await http.post(url+'warm')).status_code, 204)
                gate.assert_awaited_once_with('prefetch')
                self.assertEqual((await http.post(url+'stream')).status_code, 204)
                gate.assert_awaited_with('playback')
                self.assertEqual((await http.post(url+'unknown')).status_code, 400)
                self.assertEqual((await http.post(url+'stream', content=b'x')).status_code, 400)
                gate.side_effect = DriveError('timeout')
                self.assertEqual((await http.post(url+'stream')).status_code, 503)
                self.store.set('nova_cd2_compat', {'enabled': False})
                self.assertEqual((await http.post(url+'idle')).status_code, 503)
                self.assertEqual((await http.post(url+'stream')).status_code, 503)
                self.assertEqual(gate.await_count, 3)
        self.assertEqual(self.calls, [])

    async def test_loopback_closes_ambiguous_request_framing_before_signing(self):
        for extra in (b'Transfer-Encoding: chunked', b'Content-Length: 1'):
            reader, writer = await asyncio.open_connection('127.0.0.1', self.links.port)
            try:
                body = request()
                writer.write((f'POST {RPC}GetDownloadUrlPath HTTP/1.1\r\nHost: localhost\r\n'
                              f'Authorization: Bearer client-one\r\nContent-Type: application/grpc-web+proto\r\n'
                              f'Content-Length: {len(body)}\r\n').encode() + extra + b'\r\n\r\n' + body)
                await writer.drain()
                reply = await asyncio.wait_for(reader.readuntil(b'\r\n\r\n'), 2)
                self.assertIn(b' 400 ', reply)
                self.assertIn(b'Connection: close', reply)
            finally:
                writer.close()
                await writer.wait_closed()
        self.assertFalse(self.calls)

    async def test_cache_handle_reused_exclusively_and_released_after_shutdown(self):
        def borrow():
            with self.cache.connection() as db:
                db.execute('SELECT 1')
                return db

        first = await asyncio.to_thread(borrow)
        with self.cache.connection() as db:
            self.assertIs(db, first)
            other = await asyncio.to_thread(borrow)
            self.assertIsNot(other, first)
            self.cache.close()
            db.execute('SELECT 1')
        for handle in (first, other, await asyncio.to_thread(borrow)):
            with self.assertRaises(sqlite3.ProgrammingError):
                handle.execute('SELECT 1')

    async def test_cache_failed_transaction_is_rolled_back_and_not_reused(self):
        with self.assertRaises(sqlite3.IntegrityError):
            with self.cache.connection() as db:
                db.execute('UPDATE cache_generation SET value=7')
                db.execute('INSERT INTO cache_generation VALUES(1,1)')
        with self.cache.connection() as clean:
            self.assertIsNot(db, clean)
            self.assertEqual(clean.execute('SELECT value FROM cache_generation').fetchone()[0], 0)

    async def test_loopback_native_same_request_coalesced_and_no_credentials_exposed(self):
        async with httpx.AsyncClient(trust_env=False) as http:
            url = 'http://127.0.0.1:%s%sGetDownloadUrlPath' % (self.links.port, RPC)
            replies = await asyncio.gather(*(http.post(url, headers=HEADERS, content=request()) for _ in range(4)))
            for reply in replies:
                self.assertEqual(reply.status_code, 200)
                self.assertEqual(direct_url(reply.content), URL + '&id=100')
            other = await http.post(url, headers={**HEADERS, 'Authorization': 'Bearer other'}, content=request())
            self.assertEqual(other.status_code, 403)
        self.assertEqual(self.calls, [('native', '100')])
        page = self.cache.page(1)
        self.assertEqual(page['items'][0]['hits'], 3)
        self.assertAlmostEqual(page['items'][0]['expires_at'] - page['items'][0]['created'], 21540, delta=1)
        self.assertEqual(len(page['attempts']), 5)
        self.assertNotIn('private', str(page))
        self.assertNotIn('client-one', str(page))

    async def test_separate_caller_token_hash_and_native_account_switch(self):
        self.configure(native_client_token='separate')
        cfg = self.service.config()
        self.assertNotIn('separate', str(cfg))
        status = self.service.status()
        self.assertTrue(status['native_token_saved'])
        self.assertNotIn(cfg['_native_digest'], str(status))
        self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 403)
        heads = {**HEADERS, 'Authorization': 'Bearer separate'}
        self.assertEqual((await self.links.resolve(request(), heads))[0], 200)
        self.store.set('cloud_cache_owner', 'other')
        self.assertEqual((await self.links.resolve(request(), heads))[0], 403)
        self.assertEqual(len(self.calls), 1)

    async def test_native_only_signing_without_cd2_upstream(self):
        self.org.config = lambda _: {}
        with self.assertRaises(ValueError):
            self.configure('cd2')
        self.configure(native_client_token='client-one')
        self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 200)
        self.assertEqual(self.calls, [('native', '100')])

    async def test_account_or_generation_change_during_fetch_prevents_cache_fill(self):
        async def change_owner(*_):
            self.store.set('cloud_cache_owner', 'new-owner')
            return {'signedURL': URL}

        self.cloud.download_link = AsyncMock(side_effect=change_owner)
        self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 403)
        self.assertEqual(self.cache.page(1)['total'], 0)
        self.configure()

        async def clear(*_):
            self.cache.clear()
            return {'signedURL': URL}

        self.cloud.download_link = AsyncMock(side_effect=clear)
        self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 200)
        self.assertEqual(self.cache.page(1)['total'], 0)

    async def test_queued_sign_rechecks_account_file_and_config_before_sending(self):
        for change in ('config', 'file', 'owner'):
            with self.subTest(change=change):
                async with self.cloud.request_lock:
                    signing = asyncio.create_task(self.links.resolve(request(), HEADERS))
                    async with asyncio.timeout(2):
                        while not self.cloud._playback:
                            await asyncio.sleep(0)
                    if change == 'config':
                        self.configure()
                    elif change == 'file':
                        self.store.execute('UPDATE strm_items SET fingerprint=? WHERE source=?',
                                           (json.dumps(['9876', 123, 'other']), EP1))
                    else:
                        self.store.set('cloud_cache_owner', 'switched')
                self.assertEqual((await signing)[0], 403 if change == 'owner' else 409)
                self.assertEqual(self.cloud.next_request_at, 0)
                self.assertFalse(self.calls)
        self.assertEqual(self.cache.page(1)['total'], 0)

    async def test_native_prefetch_waits_for_short_idle_window_and_reuses_link(self):
        self.configure(prefetch_next=True)
        self.cloud.download_link = AsyncMock(return_value={'signedURL': URL, 'urlDuration': 21600})
        waits = []

        async def idle_after_one_second(delay):
            waits.append(delay)
            if delay == 3:
                await self.cloud.request_lock.acquire()
            if delay == 1:
                self.cloud.request_lock.release()

        with patch('app.playback.asyncio.sleep', idle_after_one_second):
            self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 200)
            await asyncio.gather(*list(self.links.pending.values()))
        self.assertEqual(waits, [3, 1])
        self.configure()
        self.assertEqual((await self.links.resolve(request(EP2), HEADERS))[0], 200)
        self.assertEqual(self.cache.page(1)['attempts'][0]['result'], 'hit')
        self.assertEqual([c.args[0] for c in self.cloud.download_link.await_args_list], ['100', '101'])

    async def test_native_prefetch_skips_long_cooldown_or_expiring_login(self):
        self.configure(prefetch_next=True)
        self.cloud.next_request_at = time.monotonic() + 60
        with patch('app.playback.asyncio.sleep', new_callable=AsyncMock) as sleep:
            await self.links.prefetch(EP1, request(), HEADERS, True, self.service._config_ver, 0)
            sleep.assert_awaited_once_with(3)
            self.cloud.next_request_at = 0
            self.store.set('cloud_token', {'access_token': 'token', 'expires_at': time.time() + 5})
            with patch.object(self.cloud, 'download_link', new_callable=AsyncMock) as sign:
                await self.links.prefetch(EP1, request(), HEADERS, True, self.service._config_ver, 0)
                sign.assert_not_awaited()
        self.assertFalse(self.calls)

    async def test_rate_limited_native_does_not_retry_or_switch_to_cd2(self):
        await self.cloud.http.aclose()
        self.cloud.http = httpx.AsyncClient(transport=httpx.MockTransport(
            lambda req: httpx.Response(429, headers={'Retry-After': '120'})))
        self.addAsyncCleanup(self.cloud.http.aclose)
        self.configure(prefetch_next=True)
        res = await self.links.resolve(request(), HEADERS)
        self.assertEqual(res[0], 503)
        self.assertGreater(self.cloud.next_request_at, time.monotonic()+110)
        with patch.object(self.cloud, 'download_link', new_callable=AsyncMock) as sign:
            self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 503)
            sign.assert_not_awaited()
        self.assertFalse(self.links.pending)
        self.assertFalse(self.calls)
        self.assertEqual(self.cache.page(1)['attempts'][0]['result'], 'error')

    async def test_cd2_rejects_expired_link_and_handles_cache_write_failure(self):
        self.configure('cd2')
        expired = framed(wire.DownloadUrlPathInfo(directUrl=URL + '&exp=1500000000'))
        await self.links.http.aclose()
        self.links.http = httpx.AsyncClient(transport=httpx.MockTransport(
            lambda req: httpx.Response(200, headers=HEADERS, content=expired)))
        self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 502)
        self.assertEqual(self.cache.page(1)['total'], 0)
        self.configure()
        self.cloud.download_link = AsyncMock(return_value={'signedURL': URL})
        await self.links.resolve(request(), HEADERS)
        with patch.object(self.cache, 'attempt', side_effect=sqlite3.OperationalError('busy')):
            res = await self.links.resolve(request(), HEADERS)
            self.assertEqual(direct_url(res[2]), URL)

    async def test_identical_protobuf_fields_in_different_wire_order_share_prefetch(self):
        msg = request()[FRAME.size:]
        self.assertEqual(msg[-4:], b'\x18\x01\x20\x01')
        reordered = request()[:FRAME.size] + msg[-4:] + msg[:-4]
        await self.links.resolve(request(), HEADERS)
        self.assertEqual((await self.links.resolve(reordered, HEADERS))[0], 200)
        self.assertEqual(self.calls, [('native', '100')])
        self.assertEqual(self.cache.events_for_paths([EP1])[EP1]['cached'], 1)

    async def test_unindexed_ambiguous_and_removed_paths_are_never_signed(self):
        for path in (ROOT + '/missing.mkv', ROOT + '/../test.mkv', '/other/a.mkv'):
            self.assertGreaterEqual((await self.links.resolve(request(path), HEADERS))[0], 400)
        self.store.execute('INSERT INTO strm_plans(id,settings) SELECT 2,settings FROM strm_plans')
        self.store.execute("""INSERT INTO strm_items(plan_id,source,state,fingerprint,updated)
                              VALUES(2,?,'done','["900",5,"x"]',0)""", (EP1,))
        self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 404)
        self.store.execute("UPDATE strm_items SET state='removed'")
        self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 404)
        self.assertEqual(self.calls, [])

    async def test_native_external_root_resolves_exact_cd2_id_once_and_signs_with_cloud(self):
        self.configure(source_roots=[EXTRA], native_client_token='nova', prefetch_next=True)
        headers = {**HEADERS, 'Authorization': 'Bearer nova'}
        with patch.object(CD2, 'unary', autospec=True, return_value=external_file()) as find:
            replies = await asyncio.gather(*(self.links.resolve(request(EXTERNAL_VIDEO), headers) for _ in range(4)))
            self.assertEqual([r[0] for r in replies], [200]*4)
            self.assertTrue(all(direct_url(r[2]) == URL + '&id=9988' for r in replies))
            find.assert_awaited_once()
            drive, method, req, _ = find.await_args.args
            self.assertEqual((drive.metadata[0][1], method, req.path),
                             ('Bearer nova', 'FindFileByPath', EXTERNAL_VIDEO))
            self.assertEqual(find.await_args.kwargs['paths'], (EXTERNAL_VIDEO,))
        self.assertEqual(self.calls, [('native', '9988')])
        self.assertEqual(self.cache.page(1)['items'][0]['hits'], 3)
        self.assertFalse(self.links.pending)
        self.assertFalse(self.store.rows("SELECT 1 FROM strm_items WHERE source=?", (EXTERNAL_VIDEO,)))

    async def test_external_next_episode_one_idle_listing_and_cached_link(self):
        self.configure(source_roots=[EXTRA], native_client_token='nova', prefetch_next=True)
        headers = {**HEADERS, 'Authorization': 'Bearer nova'}
        one, two, three = [p.replace(ROOT + '/', EXTRA) for p in (EP1, EP2, EP3)]
        lanes = []
        async def find(method, req, *args, **kwargs):
            lanes.append(_read_context.get()[0])
            return external_file(id='81' if req.path==one else '82', name=Path(req.path).name, fullPathName=req.path)
        async def listing(parent, **kwargs):
            self.assertEqual(_read_context.get()[0], 'prefetch')
            self.assertEqual(parent, one.rsplit('/',1)[0])
            self.assertFalse(kwargs.get('refresh'))
            return [Entry(src, str(i), size=12345) for i,src in enumerate((one,two,three),81)]
        self.cloud.download_link = AsyncMock(side_effect=lambda fid,*_: {'signedURL': URL+'&id='+fid, 'urlDuration':21600})
        with (patch.object(CD2, 'unary', side_effect=find), patch.object(CD2,'children',side_effect=listing) as ls,
              patch('app.playback.asyncio.sleep',new_callable=AsyncMock)):
            self.assertEqual((await self.links.resolve(request(one), headers))[0],200)
            await asyncio.gather(*list(self.links.pending.values()))
            await self.links.resolve(request(one), headers)
            await asyncio.gather(*list(self.links.pending.values()))
            ls.assert_awaited_once()
            self.assertEqual(lanes, ['playback','prefetch'])
            self.assertNotIn(two, self.cache.events_for_paths([two]))
            self.configure(source_roots=[EXTRA], native_client_token='nova')
            res=await self.links.resolve(request(two), headers)
            self.assertEqual(direct_url(res[2]), URL+'&id=82')
            self.assertEqual(self.cache.page(1)['attempts'][0]['result'], 'hit')
        self.assertEqual([call.args[0] for call in self.cloud.download_link.await_args_list],['81','82'])
        self.assertFalse(self.store.rows("SELECT 1 FROM strm_items WHERE source=?", (two,)))

    async def test_external_next_episode_rejects_stale_ambiguous_or_cleared(self):
        self.configure(source_roots=[EXTRA], native_client_token='nova', prefetch_next=True)
        headers = {**HEADERS, 'Authorization': 'Bearer nova'}
        one, two = [p.replace(ROOT + '/', EXTRA) for p in (EP1, EP2)]
        current = Entry(one,'81',size=12345)
        other = Entry(two,'82',size=12345)
        self.cloud.download_link = AsyncMock(return_value={'signedURL':URL})
        for rows in ([current,Entry(two.replace('1080p','4K'),'4'),Entry(two.replace('1080p','720p'),'7')],
                     [Entry(one,'wrong',size=12345),other], [current,other]):
            row = external_file(id='81',name=Path(one).name,fullPathName=one)
            async def during_delay(seconds):
                if rows == [current,other] and seconds == 3:
                    self.cache.clear()
            with (patch.object(CD2,'unary',return_value=row), patch.object(CD2,'children',return_value=rows) as ls,
                  patch('app.playback.asyncio.sleep', during_delay)):
                self.cache.clear()
                await self.links.resolve(request(one), headers)
                await asyncio.gather(*list(self.links.pending.values()))
                self.assertEqual(ls.await_count,int(rows!=[current,other]))
        self.assertTrue(all(call.args[0]=='81' and not call.args[-1] for call in self.cloud.download_link.await_args_list))

    async def test_external_cd2_only_prefetch_uses_sibling_and_ignores_non_video(self):
        self.configure('cd2', source_roots=[EXTRA], prefetch_next=True)
        one, two = [p.replace(ROOT + '/', EXTRA) for p in (EP1, EP2)]
        rows = [Entry(one, '1', size=100), Entry(two, '2', size=200),
                Entry(two+'.srt', '3', size=30), Entry(two+' copy.mkv', '4', directory=True)]
        with (patch.object(CD2, 'children', return_value=rows),
              patch('app.playback.asyncio.sleep', new_callable=AsyncMock)):
            await self.links.resolve(request(one), HEADERS)
            await asyncio.gather(*list(self.links.pending.values()))
        self.assertEqual(self.calls, [('cd2', request(one)), ('cd2', request(two))])

    async def test_external_lookup_distinguishes_managed_paths_and_checks_token_before_cd2(self):
        self.configure(source_roots=[EXTRA, ROOT], native_client_token='client-one')
        with patch.object(CD2, 'unary', autospec=True) as find:
            bad = {**HEADERS, 'Authorization': 'Bearer rejected'}
            self.assertEqual((await self.links.resolve(request(EXTERNAL_VIDEO), bad))[0], 403)
            for path in (ROOT + '/pending.mkv', EXTRA+'../a.mkv', EXTRA+'x.txt', EXTRA.rstrip('/')+'2/movie.mkv'):
                self.assertGreaterEqual((await self.links.resolve(request(path), HEADERS))[0], 400)
            self.store.execute("UPDATE strm_items SET state='removed' WHERE source=?", (EP1,))
            self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 404)
            self.store.execute('INSERT INTO strm_plans(id,settings) VALUES(2,?)', (json.dumps({'source': EXTRA[:-1]}),))
            self.assertEqual((await self.links.resolve(request(EXTERNAL_VIDEO), HEADERS))[0], 404)
            find.assert_not_awaited()
        self.assertFalse(self.calls)

    async def test_external_lookup_rejects_wrong_or_untrusted_cd2_metadata(self):
        self.configure(source_roots=[EXTRA], native_client_token='client-one')
        for row in (None, external_file(fullPathName=EP1), external_file(name='other.mkv'),
                    external_file(isForbidden=True), external_file(isDirectory=True), external_file(size=0),
                    external_file(fileType=wire.CloudDriveFile.Directory), external_file(id='wrong'),
                    external_file(CloudAPI=wire.CloudAPI(name='other'))):
            with self.subTest(row=row), patch.object(CD2, 'unary', autospec=True, return_value=row) as find:
                self.assertGreaterEqual((await self.links.resolve(request(EXTERNAL_VIDEO), HEADERS))[0], 400)
                find.assert_awaited_once()
        with patch.object(CD2, 'unary', side_effect=DriveError('sensitive', grpc_code='PERMISSION_DENIED')):
            self.assertEqual((await self.links.resolve(request(EXTERNAL_VIDEO), HEADERS))[0], 403)
        self.assertNotIn('sensitive', str(self.cache.page(1)))
        self.assertFalse(self.calls)

    async def test_external_lookup_cannot_sign_across_account_change(self):
        self.configure(source_roots=[EXTRA], native_client_token='client-one')
        async def switch(*args, **kwargs):
            self.store.set('cloud_cache_owner', 'another')
            return external_file()
        with patch.object(CD2, 'unary', side_effect=switch):
            self.assertEqual((await self.links.resolve(request(EXTERNAL_VIDEO), HEADERS))[0], 403)
        self.assertFalse(self.calls)

    async def test_external_rechecks_identity_after_burst_and_never_reuses_replaced_file(self):
        self.configure(source_roots=[EXTRA], native_client_token='client-one')
        with (patch('app.playback.EXTERNAL_ID_SECONDS', 0),
              patch.object(CD2, 'unary', side_effect=[external_file(), external_file(id='9999')])):
            self.assertEqual((await self.links.resolve(request(EXTERNAL_VIDEO), HEADERS))[0], 200)
            self.cloud.next_request_at = 0
            self.assertEqual(direct_url((await self.links.resolve(request(EXTERNAL_VIDEO), HEADERS))[2]), URL+'&id=9999')
        self.assertEqual(self.calls, [('native', '9988'), ('native', '9999')])

    async def test_mixed_native_cd2_and_compat_share_five_starts_per_second(self):
        self.configure('cd2')
        clock = 0
        starts = []
        queue = GuangyaRequestQueue()

        async def advance(delay):
            nonlocal clock
            clock += round(delay * 1_000_000_000)
            await asyncio.sleep(0)

        def sign(req):
            starts.append(('playback', clock))
            return self.cd2_request(req)

        async def cloud(*args):
            starts.append(('native', clock))
            return {}

        async def direct():
            with cd2_request_rate(CD2RequestRate(30)):
                async with queue.slot('status'):
                    starts.append(('cd2', clock))

        async def proxy():
            await self.links.pace_proxy('FindFileByPath', framed(wire.FindFileByPathRequest(path=EP1)))
            starts.append(('compat', clock))

        async def media(action):
            self.assertTrue(await self.links.startup_slot(action))
            starts.append((action, clock))

        async def supplement():
            packets = asyncio.StreamReader()
            packets.feed_data(b'{"packet":"slot"}\n' * 3 + b'{"state":"ok","bytes":1}\n')
            stdin = SimpleNamespace(write=lambda _: starts.append(('probe', clock)), drain=AsyncMock())
            await Probe._receive(SimpleNamespace(stdout=packets, stdin=stdin), {'Pace':True,'Budget':1},
                                 background=True)

        await self.links.http.aclose()
        self.links.http = httpx.AsyncClient(transport=httpx.MockTransport(sign))
        with (patch('app.cd2.monotonic_ns', lambda: clock),
              patch('app.cd2._guangya_send_clock', new_callable=_GuangyaSendClock),
              patch('app.cd2.guangya_request_queue', return_value=queue),
              patch.object(queue, 'wait_for_turn', new=advance), patch.object(self.cloud, '_raw', cloud)):
            await asyncio.gather(media('warm'), *(direct() for _ in range(8)), proxy(),
                                 self.cloud.raw(DOWNLOAD_API, {}), self.links.resolve(request(), HEADERS),
                                 media('stream'), media('stream'), supplement())
            self.assertEqual(len(starts), 17)
            self.assertEqual({kind for kind, _ in starts}, {'playback','native','cd2','compat','stream','warm','probe'})
            # The CD2 signer can still be in SQLite while these wait at the gate.
            self.assertEqual([kind for kind, _ in starts[:2]], ['native', 'stream'])
            self.assertIn(starts[2][0], ('compat', 'cd2'))
            self.assertEqual(starts[3][0], 'stream')
            order = [kind for kind, _ in starts]
            self.assertNotIn('cd2', order[order.index('warm'):])
            self.assertNotIn('stream', order[order.index('probe'):])
            self.assertEqual(max(sum(t - 10**9 < s <= t for _, s in starts) for _, t in starts), 5)
            self.assertTrue(all(b-a >= 200_000_000 for (_,a),(_,b) in zip(starts, starts[1:])))
            with patch.object(queue, 'slot', side_effect=AssertionError('unnecessary quota')):
                await self.links.pace_proxy('GetSubFiles', framed(wire.ListSubFileRequest(path='/115/a')))
                self.assertEqual((await self.links.resolve(request(), HEADERS))[0], 200)
            self.assertEqual([kind for kind, _ in starts], order)

    async def test_cd2_and_native_do_not_share_cache_or_fail_over(self):
        self.configure('cd2')
        res = await self.links.resolve(request(), HEADERS)
        self.assertEqual(direct_url(res[2]), URL)
        self.assertNotIn(b'agent', res[2])
        self.configure()
        self.assertEqual(direct_url((await self.links.resolve(request(), HEADERS))[2]), URL+'&id=100')
        self.assertEqual(self.cache.page(1)['total'], 2)
        self.cloud.download_link = AsyncMock(return_value={'signedURL':'https://other.example/video'})
        self.assertEqual((await self.links.resolve(request(EP2), HEADERS))[0], 502)
        self.assertEqual([r[0] for r in self.calls], ['cd2','native'])

    async def test_expired_cdn_replaced_once_then_reused(self):
        self.cloud.download_link = AsyncMock(side_effect=[{'signedURL': URL}, {'signedURL': URL + '&new=1'}])
        await self.links.resolve(request(), HEADERS)
        with self.cache.connection() as db:
            db.execute('UPDATE links SET last_used=last_used-100')
        def probe(req):
            self.assertEqual(req.headers['range'], 'bytes=0-0')
            return httpx.Response(403)
        await self.links.http.aclose()
        self.links.http = httpx.AsyncClient(transport=httpx.MockTransport(probe))
        for _ in range(2):
            res = await self.links.resolve(request(), HEADERS)
            self.assertEqual(direct_url(res[2]), URL + '&new=1')
        self.assertEqual(self.cloud.download_link.await_count, 2)
        self.assertEqual(self.cache.page(1)['attempts'][1]['result'], 'refresh')

    async def test_prefetch_deduplicated_no_recursive_chain_or_play_counts(self):
        self.configure(prefetch_next=True)
        self.cloud.download_link = AsyncMock(return_value={'signedURL': URL, 'urlDuration': 21600})
        with patch('app.playback.asyncio.sleep', new_callable=AsyncMock) as wait:
            res = await self.links.resolve(request(), HEADERS)
            self.assertEqual(res[0], 200)
            await asyncio.gather(*list(self.links.pending.values()))
            wait.assert_any_await(3)
        self.assertEqual([c.args[0] for c in self.cloud.download_link.await_args_list], ['100','101'])
        self.assertNotIn(EP2, self.cache.events_for_paths([EP2]))
        self.assertNotIn(EP3, str(self.cache.page(1)))
        self.configure()
        await self.links.resolve(request(EP2), HEADERS)
        self.assertEqual(self.cloud.download_link.await_count, 2)
        self.assertEqual(self.cache.page(1)['attempts'][0]['result'], 'hit')

    async def test_next_probe_requires_a_verified_link_or_cache_hit(self):
        self.configure('cd2', prefetch_next=True)
        offers = []
        self.links.probes = SimpleNamespace(offer=lambda *args: offers.append(args), cancel_next=lambda: None)
        generation = self.cache.generation()

        async def prefetch():
            await self.links.prefetch_target(EP2, request(), HEADERS, generation)

        # A failed gRPC call can have HTTP status 200 and even a protobuf frame.
        ok = framed(wire.DownloadUrlPathInfo(directUrl=URL))
        trailer = b'grpc-status: 7\r\n'
        for headers, body in (({'Grpc-Status': '7'}, b''), ({}, ok + FRAME.pack(0x80, len(trailer)) + trailer)):
            response = httpx.Response(200, headers={'Content-Type': HEADERS['Content-Type'], **headers},
                                      content=body)
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda _: response)) as client:
                with patch.object(self.links, 'http', client):
                    await prefetch()
            self.assertEqual(offers, [])
        await prefetch()
        await prefetch()
        self.assertEqual([(kind, source.path) for kind, source in offers], [('next', EP2)] * 2)
        self.assertEqual(self.calls, [('cd2', request(EP2))])

    async def test_cd2_prefetch_near_end_and_clear_during_delay(self):
        self.configure('cd2', prefetch_next=True)
        async def enrich_while_playing(delay):
            if delay == 1020:
                self.store.execute('UPDATE strm_items SET probe_result=? WHERE source=?',
                                   (json.dumps({'ticks': 12000000000, 'tracks': []}), EP1))
        with patch('app.playback.asyncio.sleep', side_effect=enrich_while_playing) as wait:
            await self.links.resolve(request(), HEADERS)
            await asyncio.gather(*list(self.links.pending.values()))
            wait.assert_any_await(1020)
        self.assertEqual(self.calls, [('cd2',request()), ('cd2',request(EP2))])
        self.cache.clear()
        with patch('app.playback.asyncio.sleep', new_callable=AsyncMock):
            await self.links.prefetch(EP1, request(), HEADERS, False, self.service._config_ver, 0)
        self.assertEqual(len(self.calls), 2)

    async def test_prefetch_skips_when_occupied_and_stops_after_settings_change(self):
        self.configure(prefetch_next=True)
        self.cloud.download_link = AsyncMock(return_value={'signedURL': URL, 'urlDuration': 21600})
        async with self.cloud.request_lock:
            with patch('app.playback.asyncio.sleep', new_callable=AsyncMock):
                await self.links.resolve(request(), HEADERS)
                await asyncio.gather(*list(self.links.pending.values()))
        self.assertEqual(self.cloud.download_link.await_count, 1)
        await self.links.resolve(request(), HEADERS)
        await self.links.resolve(request(), HEADERS)
        pending = list(self.links.pending.values())
        self.assertEqual(len(pending), 1)
        await self.service.asave(NovaCD2CompatSettings(enabled=False))
        await asyncio.gather(*pending, return_exceptions=True)
        self.assertTrue(pending[0].cancelled())
        self.assertFalse(self.links.pending)
        self.assertEqual(self.cloud.download_link.await_count, 1)

    async def test_cd2_prefetch_uses_local_sidecar_or_skips_without_duration(self):
        self.configure('cd2', prefetch_next=True)
        self.store.execute("UPDATE strm_items SET probe_result=''")
        await self.links.resolve(request(), HEADERS)
        await asyncio.gather(*list(self.links.pending.values()))
        self.assertEqual(len(self.calls), 1)
        item = self.links.indexed(EP1)
        file = Path(self.tmp.name, EP1.removeprefix(ROOT + '/')).with_suffix('')
        file.parent.mkdir(parents=True)
        file.with_name(file.name + '-mediainfo.json').write_text(
            '[{"MediaSourceInfo":{"RunTimeTicks":6000000000}}]', encoding='utf8')
        self.assertEqual(duration_seconds(item), 600)

    def test_next_episode_avoids_ambiguous_versions_other_seasons_and_gaps(self):
        other = EP2.replace('1080p','2160p')
        self.assertEqual(next_episode(EP1, [EP3, EP2, other]), EP2)
        self.assertIsNone(next_episode(EP1, [EP3, other, EP2.replace('1080p','720p')]))
        self.assertIsNone(next_episode(EP1, [EP3, EP2.replace('S01', 'S02'), EP2.replace('剧名/', 'other/')]))
        self.assertIsNone(next_episode('/movie.mkv', [EP2]))

    def test_signature_expiry_and_unknown_ttl(self):
        now = 1797000000
        self.assertEqual(link_ttl(URL, now), 300)
        self.assertEqual(link_ttl(URL + '&ts=1796999900', now, '21600'), 21440)
        self.assertEqual(link_ttl(URL + '&Expires=1797001200', now, 21600), 1140)
        self.assertEqual(link_ttl(URL + '&exp=1796999999', now), 0)
