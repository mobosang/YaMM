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
from test_om_remote import ASSETS, BIN, DETAIL, KEY, READ, WRITE


HEADERS = {'X-Sbtg-Client': 'web'}
ADMIN = 'x' * 32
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
        peer = OMRemote(cache or self.cache, 'http://example.invalid', READ, WRITE, transport=httpx.MockTransport(handler))
        self.addAsyncCleanup(peer.close)
        return peer

    async def test_history_priority_conflicts_and_late_ack(self):
        items = []
        for i in (1, 2, 3):
            self.cache.record_archive(key(i), 'private.strm', DETAIL)

        def answer(req):
            number = int(req.url.path.split('/')[-1], 16)
            items.append(number)
            if number == 1:
                return httpx.Response(409)
            if number == 2 and items.count(2) == 1:
                self.cache.put(key(2), 'new.strm', ASSETS)
            return httpx.Response(204)

        peer = self.connect(answer)
        self.assertEqual(peer.start_history(), 3)
        with self.assertRaises(ValueError):
            peer.start_history()
        self.cache.record_archive(key(4), 'new.strm', DETAIL)
        self.cache.db.execute('DELETE FROM om_entries WHERE sha1=?', (key(3)[1],))
        self.cache.db.commit()
        with self.assertLogs('app.om_remote', level='WARNING'):
            while await peer.publish_next():
                self.assertLess(len(items), 6)
        self.assertEqual(items, [4, 1, 2, 2])
        report = peer.progress()
        self.assertEqual(report['pending'], 0)
        run = report['history']
        self.assertEqual((run['sent'], run['conflicts'], run['skipped'], run['total']), (1, 1, 1, 3))

    async def test_retry_state_and_historical_progress_survive_restart(self):
        self.cache.record_archive(KEY, 'a.strm', DETAIL)
        peer = self.connect(lambda request: httpx.Response(503))
        peer.start_history()
        with self.assertLogs('app.om_remote', level='WARNING'):
            self.assertFalse(await peer.publish_next())
        self.assertEqual(peer.progress()['retrying'], 1)
        await peer.close()
        self.cache.close()
        cache = OMCache(self.root)
        self.addCleanup(cache.close)
        second = self.connect(lambda request: httpx.Response(204), cache)
        self.assertEqual(second.progress()['history']['sent'], 0)
        with cache.db:
            cache.db.execute('UPDATE om_publish_queue SET due=0')
        self.assertTrue(await second.publish_next())
        self.assertEqual(second.progress()['history']['sent'], 1)
        self.assertEqual(second.progress()['retrying'], 0)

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
        self.enterContext(patch.dict(os.environ, {'YAMM_OM_URL': '', 'YAMM_OM_TOKEN': '', 'YAMM_OM_WRITE_TOKEN': ''}))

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
            self.assertEqual(web.post(BASE+'sync', json={'url': ''}).status_code, 400)

    def test_configuration_redaction_origin_binding_and_environment_fallback(self):
        url = 'http://source.invalid'
        os.environ.update(YAMM_OM_URL=url, YAMM_OM_TOKEN=READ)
        with TestClient(main.app, headers=HEADERS) as web:
            self.assertTrue(web.get(BASE + 'status').json()['from_env'])
            for action in ('settings', 'test'):
                res = web.post(BASE + action, json={'url': 'http://changed.invalid', 'mode': 'read'})
                self.assertEqual(res.status_code, 400)
                self.assertNotIn(READ, res.text)
            res = web.post(BASE + 'settings', json={'url': url, 'mode': 'write', 'write_token': WRITE})
            self.assertEqual(res.json()['mode'], 'write')
            self.assertNotIn(WRITE, res.text)
            self.assertNotIn(READ, res.text)
            res = web.post(BASE + 'settings', json={'url': url, 'token': READ, 'mode': 'invalid'})
            self.assertEqual(res.status_code, 422)
            self.assertNotIn(READ, res.text)
            self.assertNotIn(READ, web.get('/api/state').text)
            self.assertEqual(web.post(BASE + 'sync', json={'url': 'http://changed.invalid'}).status_code, 400)
            self.assertEqual(web.post(BASE + 'settings', json={'mode':'local'}).json()['mode'], 'local')
        with TestClient(main.app, headers=HEADERS) as web:
            self.assertEqual(web.get(BASE + 'status').json()['mode'], 'local')
            result = web.post(BASE + 'settings', json={'mode':'environment'}).json()
            self.assertTrue(result['from_env'])
            self.assertEqual(result['mode'], 'read')

    @unittest.skipUnless(BIN, 'build yamm-om and set YAMM_OM_BIN')
    def test_live_auth_and_client_lifecycle_and_historical_sync(self):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            addr = '127.0.0.1:' + str(sock.getsockname()[1])
        proc = subprocess.Popen([BIN, '-dir', str(self.root / 'remote'), '-addr', addr], env={
            **os.environ, 'YAMM_OM_TOKEN': READ, 'YAMM_OM_WRITE_TOKEN': WRITE, 'YAMM_OM_ADMIN_TOKEN': ADMIN})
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
            form = dict(mode='write', url=url, token=READ, write_token=WRITE)
            check = web.post(BASE+'test', json=form).json()
            self.assertTrue(check['writable'] and check['clients'])
            self.assertEqual(web.get(BASE+'status').json()['mode'], 'local')
            self.assertEqual(web.post(BASE+'settings', json=form).json()['progress']['pending'], 0)
            self.assertEqual(web.post(BASE+'sync', json={'url':url}).json()['queued'], 1)
            for _ in range(80):
                report = web.get(BASE+'status').json()['progress']
                if not report['pending']:
                    break
                time.sleep(.025)
            self.assertEqual(report['history']['sent'], 1)
            admin = dict(url=url, admin_token=ADMIN)
            res = web.post(BASE+'clients',json=dict(admin,action='list',admin_token=WRITE))
            self.assertEqual(res.status_code,400)
            self.assertNotIn(WRITE,res.text)
            client = web.post(BASE+'clients',json=dict(admin,action='create',name='授权客户端',writable=False)).json()
            token = client['token']
            self.assertFalse(client['write_token'])
            listing = web.post(BASE+'clients',json=dict(admin,action='list'))
            self.assertNotIn(token, listing.text)
            self.assertEqual(listing.json()['clients'],[client['client']])
            headers = {'Authorization':'Bearer '+token}
            resource = upstream.get(BASE+'lookup',headers=headers,params={'hash_type':3,'sha1':KEY[1],'size':9000})
            self.assertEqual(set(resource.json()['resource']['assets']),set(ASSETS))
            self.assertEqual(upstream.put(BASE+'resources/'+KEY[1],headers=headers,json={}).status_code,403)
            self.assertEqual(web.post(BASE+'clients',json=dict(admin,action='revoke',client_id=client['client']['id'])).status_code,200)
            self.assertEqual(upstream.get(BASE+'access',headers=headers).status_code,401)
            self.assertNotIn(ADMIN, web.get(BASE+'status').text)
