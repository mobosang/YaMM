import asyncio
from dataclasses import replace
import hashlib
import io

from PIL import Image
import json
import os
from pathlib import Path
import shutil
import socket
import tempfile
import time
from email.utils import formatdate
import unittest
from unittest.mock import AsyncMock
from contextlib import closing

import httpx

from app.om_cache import OMCache
from app.om_remote import OMRemote, retry_seconds
from app.organizer import Organizer
from app.organizer_lookup import ARCHIVE_DETAIL_FIELDS, ARCHIVE_DETAIL_PARTS
from app.store import Store
from app.strm import Strm, StrmSettings
from app.strm_metadata import ProbeResult, mediainfo, nfo
from test_organizer import ARCHIVE, FakeDrive, RETIRED, RULES, SOURCE


READ = 'r' * 32
KEY = (3, 'a' * 40, 9000, '["movie",18289,null,[]]')
DETAIL = dict.fromkeys((*ARCHIVE_DETAIL_FIELDS, *ARCHIVE_DETAIL_PARTS))
DETAIL.update(id=18289, title='哥斯拉对碧奥兰蒂', release_date='1989-01-01')
poster = io.BytesIO()
Image.new('RGB', (8, 8)).save(poster, format='JPEG')
ASSETS = {'nfo': nfo('movie', {'id': 18289, 'title': 'Godzilla'}),
          'mediainfo': mediainfo({'container': 'mkv', 'ticks': 123000,
                                  'tracks': [{'type': 'Video', 'codec': 'hevc', 'width': 1920, 'height': 1080}]}, 9000),
          'poster': poster.getvalue()}
BIN = os.getenv('YAMM_OM_BIN') or shutil.which('yamm-om')


async def confirmed(cache, key=KEY, details=DETAIL):
    resource, miss = await cache.resolve_for_archive(*key[:3])
    if resource is not None or not miss:
        raise AssertionError('expected explicit authorized miss')
    cache.record_archive(key, 'private-title.strm', details, miss=miss)


class OMRemoteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.cache = OMCache(self.root / 'client')
        self.addCleanup(self.cache.close)

    def connect(self, handler=None, *, cache=None, writer=False, url='http://om.local'):
        peer = OMRemote(cache or self.cache, url, READ, writable=writer,
                        transport=httpx.MockTransport(handler) if handler else None)
        self.addAsyncCleanup(peer.close)
        return peer

    async def test_permanent_link_rejection_does_not_requeue_published_assets(self):
        def handle(request):
            if request.method == 'GET':
                return httpx.Response(200, json={'resource': None})
            return httpx.Response(204 if request.method == 'PUT' else 400)

        peer = self.connect(handle, writer=True)
        await confirmed(self.cache)
        self.cache.put(KEY, 'film.strm', ASSETS, head_tail_hash='b' * 64)
        self.assertTrue(await peer.publish_next())
        self.assertEqual(peer.progress()['pending'], 0)

    async def test_pending_link_ignores_reassigned_identity(self):
        calls = []

        def handle(request):
            calls.append(request.method)
            if request.method == 'GET':
                return httpx.Response(200, json={'resource': None})
            return httpx.Response(204 if request.method == 'PUT' else 503)

        peer = self.connect(handle, writer=True)
        await confirmed(self.cache)
        self.cache.put(KEY, 'film.strm', ASSETS, head_tail_hash='b' * 64)
        self.assertFalse(await peer.publish_next())
        self.cache.record_archive((*KEY[:3], '["movie",123,null,[]]'), 'other.strm', {'id': 123})
        with self.cache.db as db:
            db.execute('UPDATE om_contributions SET due=0')
        await peer.publish_next()
        self.assertEqual(calls, ['GET', 'PUT', 'POST'])
        self.assertEqual(peer.progress()['pending'], 0)

    async def test_version_one_link_retry_allows_later_sidecars(self):
        calls = []

        def handle(request):
            calls.append(request.method)
            if request.method == 'GET':
                return httpx.Response(200, json={'resource': None})
            if request.method == 'PUT':
                return httpx.Response(204)
            return httpx.Response(503 if calls.count('POST') == 1 else 200)

        peer = self.connect(handle, writer=True)
        await confirmed(self.cache)
        self.cache.put(KEY, 'film.strm', ASSETS, incomplete=True, head_tail_hash='b' * 64)
        self.assertFalse(await peer.publish_next())
        with self.cache.db as db:
            db.execute('UPDATE om_contributions SET due=0')
        self.assertTrue(await peer.publish_next())
        self.assertEqual(calls, ['GET', 'PUT', 'POST', 'POST'])
        self.assertFalse(await peer.publish_next())
        digest = self.cache.lookup(KEY)['mediainfo']
        self.assertTrue(self.cache.complete_media(KEY, ASSETS['mediainfo'], digest))
        self.assertTrue(await peer.publish_next())
        self.assertEqual(calls.count('PUT'), 2)

    async def test_link_retry_survives_restart_without_republishing(self):
        calls = []

        def handle(request):
            calls.append(request.method)
            if request.method == 'GET':
                return httpx.Response(200, json={'resource': None})
            if request.method == 'PUT':
                return httpx.Response(204)
            self.assertEqual(request.url.path, '/api/om-cache/fingerprints/link')
            self.assertEqual(json.loads(request.content)['head_tail_hash'], 'b' * 64)
            return httpx.Response(503 if calls.count('POST') == 1 else 200)

        peer = self.connect(handle, writer=True)
        await confirmed(self.cache)
        self.cache.put(KEY, 'film.strm', ASSETS, head_tail_hash='b' * 64)
        self.assertFalse(await peer.publish_next())
        self.assertEqual(peer.progress()['retrying'], 1)
        await peer.close()
        peer = self.connect(handle, writer=True)
        with self.cache.db as db:
            db.execute('UPDATE om_contributions SET due=0')
        self.assertTrue(await peer.publish_next())
        self.assertEqual(calls, ['GET', 'PUT', 'POST', 'POST'])
        self.assertEqual(peer.progress()['pending'], 0)

    async def test_local_first_outage_cooldown_and_read_only(self):
        requests = []

        def unreachable(request):
            requests.append(request)
            raise httpx.ConnectError('offline')

        self.connect(unreachable)
        self.cache.record_archive(KEY, 'x.strm', DETAIL)
        self.assertEqual((await self.cache.resolve(*KEY[:3]))['archive_metadata'], DETAIL)
        self.assertFalse(requests)
        with self.assertLogs('app.om_remote', level='WARNING'):
            self.assertIsNone(await self.cache.resolve(3, 'b' * 40, 9000))
        self.assertIsNone(await self.cache.resolve(3, 'c' * 40, 9000))
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0].headers['Authorization'], 'Bearer ' + READ)
        self.assertNotIn(READ, str(requests[0].url))
        self.assertFalse(self.cache.db.execute("SELECT 1 FROM sqlite_master WHERE name='om_publish_queue'").fetchone())

    async def test_remote_wrong_fingerprint_and_asset_corruption_are_not_cached(self):
        source = OMCache(self.root / 'other')
        self.addCleanup(source.close)
        source.put(KEY, 'asset.strm', ASSETS)
        record = source.lookup_resource(*KEY[:3])

        def invalid(request):
            if request.url.path.endswith('/lookup'):
                return httpx.Response(200, json={'resource': record})
            return httpx.Response(200, content=b'untrusted')

        peer = self.connect(invalid)
        with self.assertLogs('app.om_remote', level='WARNING'):
            self.assertFalse(await peer.fill(KEY, 'new.strm'))
            self.assertIsNone(await self.cache.resolve(3, 'b' * 40, KEY[2]))
        self.assertIsNone(self.cache.lookup_resource(*KEY[:3]))

    async def test_invalid_peer_classification_does_not_override_partial_local_record(self):
        self.cache.record_archive(KEY, 'x.strm', {'id': 18289})
        local = self.cache.lookup_resource(*KEY[:3])
        bad = {**local, 'archive_metadata': {**DETAIL, 'genres': [{}]}}
        peer = self.connect(lambda r: httpx.Response(200, json={'resource': bad}))
        with self.assertLogs('app.om_remote', level='WARNING'):
            self.assertEqual(await self.cache.resolve(*KEY[:3]), local)
        peer.retry_at = 0
        bad['archive_metadata'] = {**DETAIL, 'id': 18289.0}
        with self.assertLogs('app.om_remote', level='WARNING'):
            self.assertEqual(await self.cache.resolve(*KEY[:3]), local)

    async def test_local_identity_and_fingerprint_conflicts_take_precedence(self):
        self.cache.record_archive(KEY, 'local.strm', {'id': 18289})
        local = self.cache.lookup_resource(*KEY[:3])
        wrong_id = {**local, 'identity': {**local['identity'], 'tmdb_id': 112}, 'archive_metadata': {'id': 112}}
        wrong_size = {**local, 'fingerprint': {**local['fingerprint'], 'size': 9999}}

        def lookup(request):
            resource = wrong_id if request.url.params['size'] == '9000' else wrong_size
            return httpx.Response(200, json={'resource': resource})

        self.connect(lookup)
        self.assertEqual(await self.cache.resolve(*KEY[:3]), local)
        self.assertIsNone(await self.cache.resolve(*KEY[:2], 9999))

    async def test_only_fetch_missing_or_corrupt_roles_and_keep_local_nfo(self):
        source = OMCache(self.root / 'other')
        self.addCleanup(source.close)
        source.put(KEY, 'remote.strm', ASSETS)
        local_nfo = nfo('movie', {'id': 18289, 'title': '本地片名'})
        self.cache.put(KEY, 'local.strm', {'nfo': local_nfo, 'poster': b'old poster'})
        bad = self.cache.lookup_resource(*KEY[:3])['assets']['poster']
        (self.cache.blobs / bad[:2] / bad).write_bytes(b'broken')
        downloads = []

        def respond(req):
            if req.url.path.endswith('/lookup'):
                return httpx.Response(200, json={'resource': source.lookup_resource(*KEY[:3])})
            digest = req.url.path.split('/')[-1]
            downloads.append(digest)
            return httpx.Response(200, content=source.read_blob(digest))

        peer = self.connect(respond, writer=True)
        self.assertTrue(await peer.fill(KEY, 'local.strm', need_media=True))
        self.assertEqual(self.cache.read(self.cache.lookup(KEY)), {**ASSETS, 'nfo': local_nfo})
        self.assertCountEqual(downloads, [hashlib.sha256(ASSETS[role]).hexdigest() for role in ('mediainfo', 'poster')])
        self.assertFalse(await peer.publish_next())

    async def test_parallel_episodes_share_verified_images_and_keep_local_metadata(self):
        source = OMCache(self.root / 'other')
        self.addCleanup(source.close)
        keys = [(3, f'{ep:040x}', 9000, f'["tv",241,1,[{ep}]]') for ep in range(1, 9)]
        self.cache.record_archive(keys[0], 'first.strm', {'id': 241, 'name': '本地名称'})
        for i, key in enumerate(keys):
            source.record_archive(key, 'episode.strm', {'id': 241, 'name': '其他名称', 'status': 'Ended'})
            source.put(key, 'episode.strm', {**ASSETS, 'nfo': f'<title>Episode {i}</title>'.encode()})
        downloads = []

        async def handler(request):
            await asyncio.sleep(0)
            if request.url.path.endswith('/lookup'):
                return httpx.Response(200, json={'resource': source.lookup_resource(3, request.url.params['sha1'], 9000)})
            digest = request.url.path.split('/')[-1]
            downloads.append(digest)
            return httpx.Response(200, content=source.read_blob(digest))

        peer = self.connect(handler)
        self.assertTrue(all(await asyncio.gather(*(peer.fill(key, 'show.strm') for key in keys))))
        self.assertEqual(downloads.count(hashlib.sha256(ASSETS['poster']).hexdigest()), 1)
        self.assertEqual(len(downloads), len(keys) + 2)
        for i, key in enumerate(keys):
            record = self.cache.lookup_resource(*key[:3])
            self.assertEqual(record['archive_metadata'], {'id': 241, 'name': '本地名称', 'status': 'Ended'})
            self.assertEqual(self.cache.read_blob(record['assets']['nfo']), f'<title>Episode {i}</title>'.encode())

    async def test_concurrent_lookups_coalesce_and_series_identity_must_match(self):
        calls = []
        remote = OMCache(self.root / 'other')
        self.addCleanup(remote.close)
        remote.put((*KEY[:3], '["tv",241,1,[1]]'), 'file.strm', ASSETS)

        async def handler(request):
            calls.append(request)
            await asyncio.sleep(0)
            return httpx.Response(200, json={'resource': remote.lookup_resource(*KEY[:3])})

        peer = self.connect(handler)
        results = await asyncio.gather(*(self.cache.resolve(*KEY[:3]) for _ in range(8)))
        self.assertTrue(all(item['identity']['episodes'] == [1] for item in results))
        self.assertFalse(await peer.fill((*KEY[:3], '["tv",241,1,[2]]'), 'file.strm'))
        self.assertEqual(len(calls), 1)
        self.assertIsNone(self.cache.lookup_resource(*KEY[:3]))

    async def test_outbox_late_ack_cannot_drop_new_assets_or_cross_servers(self):
        calls = []

        def publish(request):
            if request.method == 'GET':
                return httpx.Response(200, json={'resource': None})
            calls.append(json.loads(request.content))
            self.assertEqual(request.headers['Authorization'], 'Bearer ' + READ)
            if len(calls) == 1:
                self.cache.put(KEY, 'private-title.strm', ASSETS)
            return httpx.Response(204)

        peer = self.connect(publish, writer=True)
        await confirmed(self.cache, details={**DETAIL, 'token': 'private-token'})
        self.assertTrue(await peer.publish_next())
        with closing(OMCache(self.root / 'client')) as reopened:
            other = OMRemote(reopened, 'http://elsewhere.local', READ, transport=httpx.MockTransport(publish))
            try:
                self.assertFalse(await other.publish_next())
            finally:
                await other.close()
        self.assertTrue(await peer.publish_next())
        self.assertFalse(await peer.publish_next())
        self.assertEqual(calls[0]['assets'], {})
        self.assertEqual(set(calls[1]['assets']), set(ASSETS))
        self.assertNotIn('private-', json.dumps(calls))

    async def test_artwork_repair_cannot_complete_or_drop_partial_media(self):
        self.cache.put(KEY, 'local.strm', ASSETS, incomplete=True)
        record = self.cache.lookup_resource(*KEY[:3], for_upload=True)
        poster = record['assets']['poster']
        (self.cache.blobs / poster[:2] / poster).unlink()
        paths = []

        def respond(request):
            paths.append(request.url.path)
            if request.url.path.endswith('/lookup'):
                return httpx.Response(200, json={'resource': record})
            return httpx.Response(200, content=ASSETS['poster'])

        peer = self.connect(respond)
        self.assertFalse(await peer.fill(KEY, 'local.strm', need_media=True))
        self.assertTrue(await peer.fill(KEY, 'local.strm'))
        self.assertEqual(paths, ['/api/om-cache/lookup', '/api/om-cache/assets/' + poster])
        self.assertEqual(self.cache.media_with_state(*KEY[:3]), (ASSETS['mediainfo'], True))
        self.assertEqual(self.cache.read(self.cache.lookup(KEY)), ASSETS)

    async def test_local_completion_during_remote_fill_wins_even_if_digest_unchanged(self):
        self.cache.put(KEY, 'local.strm', ASSETS, incomplete=True)
        record = self.cache.lookup_resource(*KEY[:3])
        original = record['assets']['mediainfo']
        data = b'[{"MediaSourceInfo":{},"Chapters":[]}]'
        record['assets']['mediainfo'] = hashlib.sha256(data).hexdigest()

        def respond(request):
            if request.url.path.endswith('/lookup'):
                return httpx.Response(200, json={'resource': record})
            self.assertTrue(self.cache.complete_media(KEY, ASSETS['mediainfo'], original))
            return httpx.Response(200, content=data)

        peer = self.connect(respond)
        self.assertTrue(await peer.fill(KEY, 'local.strm', need_media=True))
        self.assertEqual(self.cache.media_with_state(*KEY[:3]), (ASSETS['mediainfo'], False))
        self.assertFalse(await peer.fill(KEY, 'local.strm', need_media=True))

    async def test_partial_probe_stays_local_until_completion_even_with_identical_bytes(self):
        calls = []

        def publish(request):
            if request.method == 'GET':
                return httpx.Response(200, json={'resource': None})
            calls.append(json.loads(request.content))
            return httpx.Response(204)

        peer = self.connect(publish, writer=True)
        await confirmed(self.cache)
        self.cache.put(KEY, 'file.strm', ASSETS, incomplete=True)
        self.assertTrue(await peer.publish_next())
        self.assertEqual(set(calls[0]['assets']), {'nfo', 'poster'})
        self.assertNotIn('partial_mediainfo', calls[0])
        self.assertEqual(self.cache.lookup_mediainfo(*KEY[:3]), ASSETS['mediainfo'])
        self.assertFalse(await peer.publish_next())
        digest = self.cache.lookup(KEY)['mediainfo']
        self.assertTrue(self.cache.complete_media(KEY, ASSETS['mediainfo'], digest))
        self.assertTrue(await peer.publish_next())
        self.assertEqual(calls[1]['assets']['mediainfo'], digest)
        self.assertFalse(await peer.publish_next())

    async def test_confirmed_remote_hit_never_echoes_even_later_assets(self):
        remote = OMCache(self.root / 'peer')
        self.addCleanup(remote.close)
        remote.record_archive(KEY, 'source.strm', DETAIL)
        calls = []

        def handler(request):
            calls.append(request.method)
            if request.method == 'GET':
                return httpx.Response(200, json={'resource': remote.lookup_resource(*KEY[:3])})
            return httpx.Response(204)

        peer = self.connect(handler, writer=True)
        self.assertIsNotNone(await self.cache.resolve(*KEY[:3]))
        self.cache.record_archive(KEY, 'archived.strm', DETAIL)
        self.assertFalse(await peer.publish_next())
        self.assertFalse(await peer.fill(KEY, 'archived.strm'))
        self.assertEqual(calls, ['GET'])
        self.cache.put(KEY, 'archived.strm', ASSETS)
        self.assertFalse(await peer.publish_next())
        self.assertEqual(calls, ['GET'])

    async def test_outage_retries_after_reopen_and_never_uploads_unknown_digest(self):
        def malicious(request):
            if request.method == 'GET':
                return httpx.Response(200, json={'resource': None})
            return httpx.Response(428, json={'missing': ['1' * 64]})

        peer = self.connect(malicious, writer=True)
        await confirmed(self.cache)
        self.cache.put(KEY, 'x.strm', ASSETS)
        with self.assertLogs('app.om_remote', level='WARNING'):
            self.assertFalse(await peer.publish_next())
        await peer.close()
        self.cache.close()
        restored = OMCache(self.root / 'client')
        self.addCleanup(restored.close)
        retry = self.connect(lambda r: httpx.Response(204), writer=True, cache=restored)
        self.assertFalse(await retry.publish_next())
        with restored.db:
            restored.db.execute('UPDATE om_contributions SET due=0')
        self.assertTrue(await retry.publish_next())

    def test_parse_om_retry_after_seconds_http_date_and_bad_values(self):
        self.assertEqual(retry_seconds(' 30 '), 30)
        self.assertIn(retry_seconds(formatdate(time.time() + 66, usegmt=True)), (65, 66))
        for value in (None, '', '0', '-5', 'invalid', '1e30', formatdate(300, usegmt=True)):
            self.assertEqual(retry_seconds(value), 1)

    async def test_429_short_wait_retries_same_lookup_without_outage(self):
        timeline = []
        remote = OMCache(self.root / 'source')
        self.addCleanup(remote.close)
        remote.record_archive(KEY, 'test.strm', DETAIL)

        def handler(req):
            timeline.append((time.monotonic(), req.url))
            if len(timeline) == 1:
                return httpx.Response(429, headers={'Retry-After': '1'})
            return httpx.Response(200, json={'resource': remote.lookup_resource(*KEY[:3])})

        peer = self.connect(handler)
        result = await self.cache.resolve(*KEY[:3])
        self.assertEqual(result['archive_metadata'], DETAIL)
        self.assertEqual(len(timeline), 2)
        self.assertEqual(timeline[0][1], timeline[1][1])
        self.assertGreaterEqual(timeline[1][0] - timeline[0][0], .99)
        self.assertEqual(peer.retry_at, 0)

    async def test_429_daily_limited_lookups_survive_restart_but_do_not_block_writes(self):
        calls = []

        def handler(req):
            if req.method == 'GET' and req.url.params['sha1'] == 'd' * 40:
                return httpx.Response(200, json={'resource': None})
            calls.append(req.method)
            if req.method == 'GET':
                return httpx.Response(429, headers={'Retry-After': '7200', 'X-OM-Limit-Scope': 'lookup'})
            return httpx.Response(204)

        peer = self.connect(handler, writer=True)
        await confirmed(self.cache, (3, 'd' * 40, 9000, KEY[3]))
        self.assertIsNone(await asyncio.wait_for(self.cache.resolve(*KEY[:3]), 1))
        self.assertEqual(peer.retry_at, 0)
        self.assertGreater(peer.limited_for('lookup'), 7198)
        await peer.close()
        self.cache.close()
        cache = OMCache(self.root / 'client')
        self.addCleanup(cache.close)
        peer = self.connect(handler, cache=cache, writer=True)
        self.assertIsNone(await cache.resolve(3, 'b' * 40, 9000))
        cache.record_archive(KEY, 'new.strm', DETAIL)
        self.assertEqual(peer.progress()['pending'], 1)
        self.assertTrue(await peer.publish_next())
        self.assertFalse(await peer.publish_next())
        self.assertEqual(calls, ['GET', 'PUT'])
        self.assertGreater(peer.limited_for('lookup'), 7198)

    async def test_429_global_stops_all_requests_and_does_not_drop_queue(self):
        calls = []

        def handler(req):
            if req.method == 'GET':
                return httpx.Response(200, json={'resource': None})
            calls.append(req.method)
            return httpx.Response(429, headers={'Retry-After': '90', 'X-OM-Limit-Scope': 'global'})

        peer = self.connect(handler, writer=True)
        await confirmed(self.cache)
        self.assertFalse(await peer.publish_next())
        self.assertGreater(peer.limited_for('lookup'), 89)
        self.cache.record_archive((3, 'd' * 40, 9000, KEY[3]), 'd.strm', DETAIL)
        self.assertFalse(await peer.publish_next())
        self.assertIsNone(await self.cache.resolve(3, 'c' * 40, 9000))
        self.assertEqual(calls, ['PUT'])
        due = self.cache.db.execute('SELECT due FROM om_contributions WHERE sha1=?', (KEY[1],)).fetchone()[0]
        self.assertAlmostEqual(due - time.time(), 90, delta=1)
        self.assertEqual(peer.progress()['pending'], 1)

    async def test_429_during_asset_download_keeps_identity_and_other_lanes(self):
        source = OMCache(self.root / 'source')
        self.addCleanup(source.close)
        source.put(KEY, 'test.strm', ASSETS)
        calls = []

        def handler(req):
            calls.append(req.url.path)
            if req.url.path.endswith('lookup'):
                return httpx.Response(200, json={'resource': source.lookup_resource(*KEY[:3])})
            return httpx.Response(429, headers={'Retry-After': '8'})

        peer = self.connect(handler)
        self.assertFalse(await peer.fill(KEY, 'test.strm'))
        self.assertFalse(await peer.fill(KEY, 'test.strm'))
        self.assertGreater(peer.limited_for('download'), 7)
        self.assertEqual(peer.limited_for('publish', 'lookup'), 0)
        self.assertEqual(len(calls), 2)
        self.assertIsNone(self.cache.lookup_resource(*KEY[:3]))

    @unittest.skipUnless(BIN, 'build yamm-om and set YAMM_OM_BIN')
    async def test_live_go_one_qps_manifest_retry_and_daily_quota(self):
        admin = 'a' * 32
        url = await self.start_service(self.root / 'service', admin=admin)
        async with httpx.AsyncClient(base_url=url + '/api/om-cache/', trust_env=False,
                                    headers={'Authorization': 'Bearer ' + admin}) as api:
            res = await api.post('clients', json=dict(name='test', writable=True, write_qps=1, daily_quota=2))
            self.assertEqual(res.status_code, 201)
            keys = res.json()
            peer = OMRemote(self.cache, url, keys['token'])
            self.addAsyncCleanup(peer.close)
            await confirmed(self.cache)
            self.cache.put(KEY, 'original.strm', ASSETS)
            self.assertTrue(await asyncio.wait_for(peer.publish_next(), 6))
            self.assertEqual(peer.progress()['pending'], 0)
            self.assertEqual(set((await peer._lookup(*KEY[:3]))['assets']), set(ASSETS))
            self.assertIsNone(await peer._lookup(3, 'b' * 40, 9000))
            records = (await api.get('admin/logs')).json()['logs']
            self.assertEqual([row['status'] for row in reversed(records) if row['operation'] == 'publish'],
                             [428, 429, 204])
            self.assertEqual(records[0]['outcome'], 'daily_quota')
            self.assertEqual((await api.get('clients')).json()['clients'][0]['used'], 2)

    @unittest.skipUnless(BIN, 'build yamm-om and set YAMM_OM_BIN')
    async def test_standalone_media_roundtrip_without_catalog(self):
        from test_om_media import sample, encoded, FP, KEY as media_key
        from app.om_media import convert_shenyi

        url = await self.start_service(self.root / 'server', admin='x' * 32)
        sender = self.connect(url=url, writer=True)
        reader = OMCache(self.root / 'receiver')
        self.addCleanup(reader.close)
        receiver = self.connect(url=url, cache=reader)
        raw = encoded(sample())
        self.assertTrue(await sender.contribute_shenyi(*FP, raw))
        self.assertFalse(await sender.contribute_shenyi(*FP, raw))
        self.assertTrue(await receiver.fill(media_key, 'x.strm', need_media=True))
        self.assertEqual(reader.lookup_mediainfo(*FP), convert_shenyi(raw, FP[2]))
        self.assertIsNone(reader.lookup_resource(*FP))
        self.assertIsNone(reader.lookup_mediainfo(*KEY[:3]))
        self.assertFalse(await receiver.contribute_shenyi(*KEY[:3], raw))

    async def start_service(self, directory, *, writable=True, admin=''):
        with socket.socket() as sock:
            sock.bind(('127.0.0.1', 0))
            addr = f'127.0.0.1:{sock.getsockname()[1]}'
        url = 'http://' + addr
        proc = await asyncio.create_subprocess_exec(
            BIN, '-dir', str(directory), '-addr', addr, *([] if writable else ['-read-only']),
            env={**os.environ, 'YAMM_OM_TOKEN': READ,
                 'YAMM_OM_ADMIN_TOKEN': admin})

        async def stop():
            if proc.returncode is None:
                proc.terminate()
                await asyncio.wait_for(proc.wait(), 5)

        self.addAsyncCleanup(stop)
        async with httpx.AsyncClient(trust_env=False) as client:
            for _ in range(100):
                self.assertIsNone(proc.returncode)
                try:
                    if (await client.get(url + '/healthz')).status_code == 200:
                        return url
                except httpx.ConnectError:
                    await asyncio.sleep(.02)
        self.fail('OM service did not start')

    @unittest.skipUnless(BIN, 'build yamm-om and set YAMM_OM_BIN')
    async def test_go_reads_existing_python_wal_without_writing(self):
        self.cache.record_archive(KEY, 'private.strm', DETAIL)
        url = await self.start_service(self.root / 'client', writable=False)
        default_writer = self.connect(url=url, writer=True)
        for _ in range(2):
            self.assertEqual(await self.cache.resolve_for_archive(3, 'b' * 40, 9000), (None, None))
        self.assertEqual(default_writer.retry_at, 0)
        self.cache.put(KEY, 'private.strm', ASSETS, incomplete=True)
        async with httpx.AsyncClient(base_url=url, trust_env=False) as client:
            client.headers['Authorization'] = 'Bearer ' + READ
            params = dict(hash_type=KEY[0], sha1=KEY[1], size=KEY[2])
            reply = await client.get('/api/om-cache/lookup', params=params)
            self.assertEqual(set(reply.json()['resource']['assets']), {'nfo', 'poster'})
            self.assertEqual(reply.json(), {'resource': self.cache.lookup_resource(*KEY[:3], for_upload=True)})
            self.assertTrue(self.cache.complete_media(KEY, ASSETS['mediainfo'], self.cache.lookup(KEY)['mediainfo']))
            reply = await client.get('/api/om-cache/lookup', params=params)
            self.assertEqual(reply.json(), {'resource': self.cache.lookup_resource(*KEY[:3])})
            self.assertNotIn('private.strm', reply.text)
            self.assertEqual((await client.put('/api/om-cache/resources/' + KEY[1], json={})).status_code, 403)
            digest = hashlib.sha256(ASSETS['nfo']).hexdigest()
            self.assertEqual((await client.get('/api/om-cache/assets/' + digest)).content, ASSETS['nfo'])

    @unittest.skipUnless(BIN, 'build yamm-om and set YAMM_OM_BIN')
    async def test_two_clients_confirmed_archive_then_strm_and_on_demand_import(self):
        url = await self.start_service(self.root / 'server', admin='x' * 32)
        async with httpx.AsyncClient(base_url=url + '/api/om-cache/', trust_env=False,
                                    headers={'Authorization': 'Bearer ' + 'x' * 32}) as admin:
            a, b = [(await admin.post('clients', json={'name': name, 'write_qps': 20})).json()
                    for name in ('A', 'B')]
            self.assertTrue(a['client']['writable'] and b['client']['writable'])
            sender = OMRemote(self.cache, url, a['token'])
            self.addAsyncCleanup(sender.close)
            reader = OMCache(self.root / 'reader')
            self.addCleanup(reader.close)
            receiver = OMRemote(reader, url, b['token'])
            self.addAsyncCleanup(receiver.close)
            store = Store(self.root)
            self.addCleanup(store.db.close)
            drive = FakeDrive()
            drive.address, drive.directory_bytes = 'http://cd2', 0
            source = SOURCE + '/哥斯拉对碧奥兰蒂 (1989) [tmdbid-18289].mkv'
            drive.add(source, 'file')
            drive.entries[source] = replace(drive.entries[source], optical_hash=KEY[:2])

            def movie(req):
                if req.url.path == '/3/movie/18289':
                    return httpx.Response(200, json={'id': 18289, 'title': '哥斯拉对碧奥兰蒂',
                                                    'release_date': '1989-01-01', 'poster_path': '/art.jpg'})
                if req.url.path.endswith('/art.jpg'):
                    return httpx.Response(200, content=ASSETS['poster'])
                return httpx.Response(404)

            http = httpx.AsyncClient(transport=httpx.MockTransport(movie))
            self.addAsyncCleanup(http.aclose)
            organizer = Organizer(store, asyncio.Lock(), drive=lambda *_: drive, http=http, om_cache=self.cache)
            self.addAsyncCleanup(organizer.close)
            store.set('organizer_remote_rules', {'texts': [RULES], 'at': 1})
            organizer.save(dict(enabled=True, rename=True, stable_seconds=0, cd2_url=drive.address, cd2_token='mock',
                                tmdb_token='mock', source=SOURCE, archive=ARCHIVE, retired=RETIRED))
            self.cache.put((3, 'b' * 40, KEY[2], KEY[3]), 'local-only.strm', ASSETS)
            self.assertFalse(await sender.publish_next())
            await organizer.scan()
            self.assertEqual(store.rows('SELECT state FROM organizer_files')[0]['state'], 'done')
            self.assertTrue(await sender.publish_next())
            self.assertEqual(sender.progress()['pending'], 0)
            strm = Strm(store, organizer, self.root / 'out')
            await strm.http.aclose()
            strm.http, strm.om = http, self.cache
            strm.drive = lambda *_: drive
            strm.probe.available = lambda: True
            strm.probe.read = AsyncMock(return_value=ProbeResult(dict(state='ok', bytes=2048, container='mkv', ticks=123000,
                tracks=[dict(type='Video', codec='hevc', width=1920, height=1080)])))
            plan = strm.save(StrmSettings(name='A', source=ARCHIVE, mount='/library', output='test', probe=True))
            strm.start(plan)
            await strm.running
            self.assertEqual(store.rows('SELECT state,generated,issues FROM strm_runs')[0],
                             dict(state='done', generated=1, issues=0))
            self.assertTrue(await sender.publish_next())
            resource, miss = await reader.resolve_for_archive(*KEY[:3])
            self.assertIsNone(miss)
            self.assertEqual(set(resource['assets']), set(ASSETS))
            reader.record_archive(KEY, 'local.strm', resource['archive_metadata'])
            self.assertTrue(await receiver.fill(KEY, 'local.strm', need_media=True))
            self.assertFalse(await receiver.fill(KEY, 'local.strm', need_media=True))
            self.assertEqual(reader.lookup_resource(*KEY[:3]), resource)
            self.assertFalse(await receiver.publish_next())
            logs = (await admin.get('admin/logs')).json()['logs']
            self.assertEqual([row['operation'] for row in logs if row['user_id'] == b['client']['id']].count('download'), 3)
            self.assertEqual((await admin.get('admin/entries')).json()['total'], 1)

    @unittest.skipUnless(BIN, 'build yamm-om and set YAMM_OM_BIN')
    async def test_go_peer_roundtrip_organizer_and_strm_zero_tmdb_and_onemedia(self):
        url = await self.start_service(self.root / 'service')
        publisher = OMCache(self.root / 'publisher')
        self.addCleanup(publisher.close)
        sender = self.connect(cache=publisher, writer=True, url=url)
        await confirmed(publisher)
        publisher.put(KEY, 'original.strm', ASSETS)
        self.assertTrue(await sender.publish_next())
        self.assertFalse(await sender.publish_next())
        peer = self.connect(url=url)
        calls = []

        def forbidden(req):
            calls.append(req.url.path)
            return httpx.Response(503)

        store = Store(self.root)
        self.addCleanup(store.db.close)
        drive = FakeDrive()
        drive.address, drive.directory_bytes = 'http://cd2', 0
        source = SOURCE + '/无法从文件名辨认.mkv'
        drive.add(source, 'file')
        drive.entries[source] = replace(drive.entries[source], optical_hash=KEY[:2])
        http = httpx.AsyncClient(transport=httpx.MockTransport(forbidden))
        self.addAsyncCleanup(http.aclose)
        organizer = Organizer(store, asyncio.Lock(), drive=lambda *_: drive, http=http, om_cache=self.cache)
        self.addAsyncCleanup(organizer.close)
        store.set('organizer_remote_rules', {'texts': [RULES], 'at': 1})
        organizer.save(dict(enabled=True, rename=True, stable_seconds=0, cd2_url=drive.address, cd2_token='mock',
                            tmdb_token='mock', source=SOURCE, archive=ARCHIVE, retired=RETIRED))
        self.assertIsNone(self.cache.lookup_resource(*KEY[:3]))
        await organizer.scan()
        item = store.rows('SELECT state,destination FROM organizer_files WHERE source=?', (source,))[0]
        self.assertEqual(item['state'], 'done', item)
        self.assertIn('[tmdbid-18289]', item['destination'])
        self.assertEqual([w[0] for w in drive.writes if w[0] in ('move', 'rename')], ['move', 'rename'])
        strm = Strm(store, organizer, self.root / 'out')
        await strm.http.aclose()
        strm.http, strm.om = http, self.cache
        strm.drive = lambda *_: drive
        strm.probe.read = AsyncMock(side_effect=AssertionError('unexpected media read'))
        strm.probe.available = lambda: True
        for output in ('first', 'offline'):
            if output == 'offline':
                await peer.close()
            plan = strm.save(StrmSettings(name=output, source=ARCHIVE, mount='/library', output=output, probe=True))
            run = strm.start(plan)
            await strm.running
            result = store.rows('SELECT state,om_hits,generated,issues FROM strm_runs WHERE id=?', (run,))[0]
            self.assertEqual(result, dict(state='done', om_hits=1, generated=1, issues=0))
            root = self.root / 'out' / output
            self.assertEqual(next(root.rglob('*.nfo')).read_bytes(), ASSETS['nfo'])
            self.assertEqual(next(root.rglob('poster.jpg')).read_bytes(), ASSETS['poster'])
            self.assertEqual(next(root.rglob('*-mediainfo.json')).read_bytes(), ASSETS['mediainfo'])
            self.assertEqual(next(root.rglob('*.strm')).read_text(encoding='utf-8').strip(),
                             '/library' + item['destination'][len(ARCHIVE):])
        self.assertFalse(calls)
        strm.probe.read.assert_not_awaited()
        self.assertFalse(store.rows('SELECT * FROM strm_onemedia_reads'))
