import asyncio
import os
import socket
import subprocess
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

import httpx
from fastapi.testclient import TestClient

from app import main
from app.om_cache import OMCache
from app.om_remote import OMRemote
from app.playback_ranges import PlaybackRanges
from app.store import Store
from test_om_remote import ASSETS, BIN, DETAIL, KEY, READ, confirmed


HEADERS = {'X-Sbtg-Client': 'web'}
ADMIN = 'x' * 32
OLD_WRITE = 'w' * 32
BASE = '/api/om-cache/'


def key(number):
    return (3, f'{number:040x}', KEY[2], KEY[3])


class CenterQueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cache = OMCache(self.root)
        self.addCleanup(self.cache.close)

    def connect(self, handler, cache=None):
        peer = OMRemote(cache or self.cache, 'http://example.invalid', READ, transport=httpx.MockTransport(handler))
        self.addAsyncCleanup(peer.close)
        return peer

    async def test_no_sync_no_old_outbox_or_standalone_strm_uploads(self):
        calls = []
        self.cache.record_archive(key(1), 'private.strm', DETAIL)
        self.cache.db.execute('CREATE TABLE om_publish_queue(peer,sha1,version,due,attempts,history)')
        peer = self.connect(lambda req: calls.append(req))
        with self.cache.db as db:
            for i in (0, 1):
                db.execute('INSERT INTO om_publish_queue VALUES(?,?,1,0,0,?)', (peer.peer, key(1)[1], i))
        self.cache.put(key(1), 'private.strm', ASSETS)
        self.cache.put(key(2), 'new.strm', ASSETS)
        self.cache.record_archive(key(3), 'new.strm', DETAIL)
        self.assertFalse(await peer.publish_next())
        self.assertFalse(hasattr(peer, 'start_history'))
        self.assertEqual(peer.progress(), {'pending': 0, 'retrying': 0})
        self.assertEqual(calls, [])
        self.assertEqual(self.cache.page(1)['total'], 3)

    async def test_retry_is_bound_to_account_and_restored_on_restart(self):
        peer = self.connect(lambda req: httpx.Response(200, json={'resource': None})
                            if req.method == 'GET' else httpx.Response(503))
        await confirmed(self.cache)
        with self.assertLogs('app.om_remote', level='WARNING'):
            self.assertFalse(await peer.publish_next())
        self.assertEqual(peer.progress()['retrying'], 1)
        await peer.close()
        self.cache.close()
        cache = OMCache(self.root)
        self.addCleanup(cache.close)
        other = OMRemote(cache, 'http://example.invalid', 'z' * 32)
        self.addAsyncCleanup(other.close)
        with cache.db:
            cache.db.execute('UPDATE om_contributions SET due=0')
        self.assertFalse(await other.publish_next())
        second = self.connect(lambda request: httpx.Response(204), cache)
        self.assertTrue(await second.publish_next())
        self.assertEqual(second.progress(), {'pending': 0, 'retrying': 0})

    async def test_unconfirmed_misses_and_account_changes_cannot_publish(self):
        peer = self.connect(lambda req: httpx.Response(200, json={'resource': None}))
        await self.cache.resolve(*KEY[:3], track=False)
        self.cache.put(KEY, 'manual.strm', ASSETS)
        _, miss = await self.cache.resolve_for_archive(*key(1)[:3])
        self.assertTrue(miss)
        self.assertFalse(await peer.publish_next())
        self.cache.record_archive(key(2), 'wrong.strm', DETAIL, miss=miss)
        self.assertFalse(await peer.publish_next())
        other = OMRemote(self.cache, peer.url, 'z' * 32)
        self.addAsyncCleanup(other.close)
        self.cache.record_archive(key(1), 'different.strm', DETAIL, miss=miss)
        self.assertFalse(await other.publish_next())
        self.assertEqual(peer.progress()['pending'], 0)

    async def test_unavailable_is_not_a_remote_miss(self):
        for code, payload in [(200, {}), (200, {'resource': None, 'error': 'oops'}),
                              (401, {}), (403, {}), (429, {}), (502, {}), (204, {})]:
            with self.subTest(status=code):
                peer = self.connect(lambda req: httpx.Response(code, json=payload, headers={'Retry-After':'10'}))
                self.assertEqual(await self.cache.resolve_for_archive(*KEY[:3]), (None, None))
                self.assertEqual(peer.progress()['pending'], 0)
                await peer.close()

    async def test_hit_statistics_count_each_lookup_but_exclude_manual_queries(self):
        self.cache.record_archive(KEY, 'a.strm', DETAIL)
        resource = self.cache.lookup_resource(*KEY[:3])
        resource['fingerprint']['sha1'] = key(1)[1]
        self.connect(lambda req: httpx.Response(200, json={'resource': resource if
                     req.url.params['sha1'] == key(1)[1] else None}))
        await self.cache.resolve(*KEY[:3])
        await self.cache.resolve(*key(1)[:3])
        await self.cache.resolve(*key(2)[:3])
        await self.cache.resolve(*key(3)[:3], track=False)
        self.assertEqual(self.cache.lookups, dict(local=1, remote=1, miss=1))

    async def test_switch_during_lookup_ignores_late_result(self):
        other = OMCache(self.root / 'other')
        self.addCleanup(other.close)
        other.record_archive(KEY, 'a.strm', DETAIL)

        async def late(request):
            self.cache.remote = None
            return httpx.Response(200, json={'resource': other.lookup_resource(*KEY[:3])})

        self.connect(late)
        self.assertIsNone(await self.cache.resolve(*KEY[:3]))


class CenterAPITests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.enterContext(patch.object(main, 'DATA', self.root))
        self.enterContext(patch.dict(os.environ, {'YAMM_OM_URL': '', 'YAMM_OM_TOKEN': ''}))

    def test_entries_api_is_paginated_and_preserves_old_route(self):
        with closing(OMCache(self.root / 'om-cache')) as cache:
            for n in range(1, 29):
                cache.record_archive(key(n), f'名称{n}.strm', DETAIL)
        with TestClient(main.app, headers=HEADERS) as web:
            status = web.get(BASE + 'status').json()
            self.assertEqual((status['mode'], status['total']), ('local', 28))
            query = dict(page=2, tmdb_id=18289, name='名称')
            page = web.get(BASE + 'entries', params=query).json()
            self.assertEqual(page, web.get('/api/strm/om-cache', params=query).json())
            self.assertEqual((page['pages'], len(page['items'])), (2, 3))
            web.get(BASE + 'lookup', params=dict(hash_type=3, sha1=key(1)[1], size=9000))
            self.assertFalse(sum(web.get(BASE + 'status').json()['lookups'].values()))
            self.assertEqual(web.post(BASE+'sync', json={'url': ''}).status_code, 404)

    def test_local_startup_fields_exact_file_only_no_raw_export(self):
        size = 64 << 20
        with closing(OMCache(self.root / 'om-cache')) as cache:
            for n in range(1, 29):
                cache.record_archive((*key(n)[:2], size, KEY[3]), f'本地{n}.strm', DETAIL)
        with TestClient(main.app, headers=HEADERS) as web:
            ranges = PlaybackRanges(self.root / 'startup.sqlite3')
            main.app.state.strm.playback_ranges = ranges
            for n in range(1,27):
                ranges.put(key(n)[:2], size, [(0,b'private-data','"private-tag"'), (size-4,b'tail','"private-tag"')])
            ranges.put(key(27)[:2],size+1,[(0,b'wrong-size','')])
            ranges.put((2,key(28)[1]),size,[(0,b'wrong-hash-type','')])
            params = dict(startup_only=True, name='本地', tmdb_id=18289, page=2)
            response = web.get(BASE+'entries',params=params)
            page = response.json()
            self.assertEqual((page['total'],page['pages'],len(page['items'])), (26,2,1))
            self.assertEqual(page['local_startup']['capacity'], 2048 * 1024 * 1024)
            part = page['items'][0]['startup']
            self.assertEqual((part['head_bytes'],part['tail_bytes'],part['stored_bytes'],part['segments']), (12,4,16,2))
            self.assertIsNone(part['expires_at'])
            self.assertNotIn('private',response.text)
            self.assertNotIn('startup',web.get(BASE+'lookup', params=dict(hash_type=3,sha1=key(1)[1],size=size)).text)
            self.assertIsNone(web.get(BASE+'entries',params={'sha1': key(27)[1]}).json()['items'][0]['startup'])
            ranges.clear()
            empty = web.get(BASE+'entries',params=params).json()
            self.assertEqual((empty['total'],empty['local_startup']['bytes']), (0,0))
            self.assertEqual(web.get(BASE+'entries').json()['total'],28)

    def test_startup_capacity_and_clear_are_separate_from_signed_links(self):
        with TestClient(main.app, headers=HEADERS) as web:
            c = PlaybackRanges(self.root / 'standalone.sqlite3')
            main.app.state.strm.playback_ranges = c
            main.app.state.nova_cd2.playback.ranges = c
            c.put(KEY[:2],64<<20,[(0,b'data','')])
            url = BASE + 'startup/settings'
            for v in (-1, True, 1.5, '0'):
                self.assertEqual(web.post(url,json={'capacity_mib':v}).status_code,422)
            self.assertEqual(web.post(url,json={'capacity_mib':0}).json()['capacity'],0)
            self.assertEqual(web.get(BASE+'entries').json()['local_startup']['capacity'],0)
            self.assertEqual(web.post('/api/media/cache/clear').status_code,200)
            self.assertEqual(c.summary()['bytes'],4)
            clear = BASE + 'startup/clear'
            self.assertEqual(web.post(clear,json={'target':'other'}).status_code,422)
            self.assertEqual(web.post(clear,json={'target':'layouts'}).json()['bytes'],4)
            self.assertEqual(web.post(clear,json={'target':'spans'}).json()['files'],0)
            self.assertEqual(c.summary()['capacity'],0)

    def test_local_backfill_requires_explicit_start_and_saves_pause(self):
        with TestClient(main.app, headers=HEADERS) as web:
            url = BASE + 'startup'
            if web.get(url).json()['state'] == 'unavailable':
                self.skipTest('Go data plane not installed')
            self.assertEqual(web.get(url).json()['state'],'idle')
            self.assertEqual(web.post(url+'?action=resume').status_code,400)
            t = web.post(url+'?action=start').json()
            self.assertEqual(t['state'],'running')
            self.assertEqual(t['until']-t['since'],48*3600)
            self.assertEqual(web.post(url+'?action=start').status_code,400)
            self.assertEqual(web.post(url+'?action=pause').json()['state'],'paused')
        with TestClient(main.app, headers=HEADERS) as web:
            self.assertEqual(web.get(url).json()['state'],'paused')
            self.assertEqual(web.post(url+'?action=resume').json()['until'],t['until'])
            self.assertEqual(web.post(url+'?action=stop').json()['state'],'stopped')

    def test_backfill_range_is_validated_and_survives_restart(self):
        url = BASE + 'startup'
        with TestClient(main.app, headers=HEADERS) as web:
            if web.get(url).json()['state'] == 'unavailable':
                self.skipTest('Go data plane not installed')
            self.assertEqual(web.post(url+'?action=start&scope=any').status_code, 422)
            self.assertEqual(web.post(url+'?action=start&scope=48h').status_code, 422)
            self.assertEqual(web.get(url).json()['state'], 'idle')
            initial = web.post(url+'?action=start&scope=7d').json()
            self.assertEqual(initial['until']-initial['since'], 7*86400)
            self.assertEqual(web.post(url+'?action=pause').json()['scope'], '7d')
        with TestClient(main.app, headers=HEADERS) as web:
            self.assertEqual(web.post(url+'?action=resume&scope=all').status_code, 400)
            resumed = web.post(url+'?action=resume').json()
            for key in ('scope', 'since', 'until'):
                self.assertEqual(resumed[key], initial[key])
            self.assertEqual(web.post(url+'?action=stop').json()['state'], 'stopped')

    def test_legacy_connection_keeps_one_key_and_preserves_permissions(self):
        url = 'http://source.invalid'
        for old_write, mode in [(OLD_WRITE, 'write'), ('', 'read')]:
            store = Store(self.root)
            store.set('om_connection', dict(url=url, token=READ, write_token=old_write))
            store.db.close()
            with TestClient(main.app, headers=HEADERS) as web:
                state = web.get(BASE + 'status')
                self.assertEqual(state.json()['mode'], mode)
                self.assertNotIn(READ, state.text)
                self.assertNotIn(OLD_WRITE, state.text)
            reopened = Store(self.root)
            with closing(reopened.db):
                self.assertEqual(reopened.get('om_connection'), dict(url=url, token=READ, writable=bool(old_write)))

    def test_configuration_redaction_origin_binding_and_environment_fallback(self):
        url = 'http://source.invalid'
        os.environ.update(YAMM_OM_URL=url, YAMM_OM_TOKEN=READ)
        with TestClient(main.app, headers=HEADERS) as web:
            self.assertTrue(web.get(BASE + 'status').json()['from_env'])
            for action in ('settings', 'test'):
                res = web.post(BASE + action, json={'url': 'http://changed.invalid', 'mode': 'read'})
                self.assertEqual(res.status_code, 400)
                self.assertNotIn(READ, res.text)
            res = web.post(BASE + 'settings', json={'url': url, 'mode': 'write'})
            self.assertEqual(res.json()['mode'], 'write')
            self.assertNotIn('write_token', res.text)
            self.assertNotIn(READ, res.text)
            res = web.post(BASE + 'settings', json={'url': url, 'token': READ, 'mode': 'invalid'})
            self.assertEqual(res.status_code, 422)
            self.assertNotIn(READ, res.text)
            self.assertNotIn(READ, web.get('/api/state').text)
            self.assertEqual(web.post(BASE + 'sync', json={'url': 'http://changed.invalid'}).status_code, 404)
            self.assertEqual(web.post(BASE + 'settings', json={'mode':'local'}).json()['mode'], 'local')
        with TestClient(main.app, headers=HEADERS) as web:
            self.assertEqual(web.get(BASE + 'status').json()['mode'], 'local')
            result = web.post(BASE + 'settings', json={'mode':'environment'}).json()
            self.assertTrue(result['from_env'])
            self.assertEqual(result['mode'], 'write')

    @unittest.skipUnless(BIN, 'build yamm-om and set YAMM_OM_BIN')
    def test_live_single_key_and_client_lifecycle_without_history_sync(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            addr = '127.0.0.1:' + str(sock.getsockname()[1])
        proc = subprocess.Popen([BIN, '-dir', str(self.root / 'remote'), '-addr', addr], env={
            **os.environ, 'YAMM_OM_TOKEN': READ, 'YAMM_OM_WRITE_TOKEN': OLD_WRITE, 'YAMM_OM_ADMIN_TOKEN': ADMIN})
        self.addCleanup(proc.wait, 5)
        self.addCleanup(proc.terminate)
        url = 'http://' + addr
        with closing(OMCache(self.root / 'om-cache')) as cache:
            cache.record_archive(KEY, 'a.strm', DETAIL)
            cache.put(KEY, 'a.strm', ASSETS)
        with TestClient(main.app, headers=HEADERS) as web, httpx.Client(base_url=url, trust_env=False) as upstream:
            for _ in range(80):
                try:
                    if upstream.get('/healthz').status_code == 200:
                        break
                except httpx.ConnectError:
                    time.sleep(.025)
            form = dict(url=url, token=READ)
            check = web.post(BASE+'test', json=form).json()
            self.assertTrue(check['writable'] and check['clients'])
            self.assertEqual(web.get(BASE+'status').json()['mode'], 'local')
            self.assertEqual(web.post(BASE+'settings', json=form).json()['progress']['pending'], 0)
            self.assertEqual(web.post(BASE+'sync', json={'url':url}).status_code, 404)
            self.assertEqual(upstream.get(BASE+'access', headers={'Authorization':'Bearer '+OLD_WRITE}).status_code, 401)
            admin = dict(url=url, admin_token=ADMIN)
            res = web.post(BASE+'clients',json=dict(admin,action='list',admin_token=OLD_WRITE))
            self.assertEqual(res.status_code,400)
            self.assertNotIn(OLD_WRITE,res.text)
            client = web.post(BASE+'clients',json=dict(admin,action='create',name='授权客户端')).json()
            token = client['token']
            self.assertNotIn('write_token', client)
            self.assertTrue(client['client']['writable'])
            listing = web.post(BASE+'clients',json=dict(admin,action='list'))
            self.assertNotIn(token, listing.text)
            self.assertEqual(listing.json()['clients'],[client['client']])
            headers = {'Authorization':'Bearer '+token}
            resource = upstream.get(BASE+'lookup',headers=headers,params={'hash_type':3,'sha1':KEY[1],'size':9000})
            self.assertIsNone(resource.json()['resource'])
            self.assertEqual(upstream.put(BASE+'resources/'+KEY[1],headers=headers,json={}).status_code,400)
            self.assertEqual(web.post(BASE+'clients',json=dict(admin,action='revoke',client_id=client['client']['id'])).status_code,200)
            self.assertEqual(upstream.get(BASE+'access',headers=headers).status_code,401)
            self.assertNotIn(ADMIN, web.get(BASE+'status').text)
