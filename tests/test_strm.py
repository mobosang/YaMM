import asyncio
import hashlib
import json
import os
import tempfile
import time
import unittest
from pathlib import Path
from dataclasses import replace
from posixpath import dirname
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from xml.etree import ElementTree as ET

import httpx

from app import cd2_pb2 as cd2_wire
from app.cd2 import CD2, DirectoryPhase, DriveError, Entry
from app.dataplane_client import GoDataplaneClient
from app.mkv_p2 import Analysis
from app.organizer_lookup import TMDBRequestPool
from app.organizer_rules import Review
from app.store import Store
from app.strm import FLAG_FIELDS, Exports, Strm, StrmSettings
from app.strm_metadata import MIB, Probe, ProbeResult, StrmMetadata, compute_head_tail_hash, mediainfo
from app.playback_ranges import ByteSpan, PlaybackRanges


SOURCE = '/光鸭云盘/Media'
MOUNT = '/CloudNAS/CloudDrive' + SOURCE
MOVIE = '电影/作品 (2025) [tmdbid-123]'
FILE = MOVIE + '/作品.1080p.mkv'
STREAM = str(Path(FILE).with_suffix('.strm').as_posix())


class FakeDrive:
    address = 'http://cd2:19798'
    directory_bytes = 123

    def __init__(self):
        self.records = {path: Entry(path, path, directory=True)
                        for path in (SOURCE, SOURCE + '/电影', SOURCE + '/' + MOVIE)}
        self.records[SOURCE + '/' + FILE] = Entry(SOURCE + '/' + FILE, 'file-id', size=100_000, modified='1')
        self.download_link = AsyncMock()
        self.fail_list = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def stat(self, path):
        return self.records.get(path)

    async def children(self, path, refresh=False, *, limit=None):
        if self.fail_list:
            raise DriveError('listing failed')
        return [entry for entry in self.records.values() if dirname(entry.path) == path]


class StrmTestCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.shared = self.root / 'library'
        self.shared.mkdir()
        self.store = Store(self.root)
        self.addCleanup(self.store.db.close)
        org = SimpleNamespace(config=lambda _: {'cd2_url': 'http://cd2:19798', 'cd2_token': 'a-secret'},
                              recognition_config=lambda: {'tmdb_token': 'tmdb-secret'},
                              tmdb_pool=TMDBRequestPool(),
                              profiles=lambda: [{'id': 1, 'name': 'CD2', 'archive': SOURCE}])
        self.strm = Strm(self.store, org, self.root / 'strm', (self.shared,), self.root / 'om-cache')
        self.addCleanup(self.strm.om.close)
        await self.strm.http.aclose()
        self.drive = FakeDrive()
        self.strm.drive = lambda *a: self.drive
        self.requests = []
        self.emby_safe = False
        self.nova_readonly = False
        self.nova_response = 202
        self.nova_movie_root = '/nova-strm/电影'
        self.nova_movie_markers = False
        self.strm.http = httpx.AsyncClient(transport=httpx.MockTransport(self.upstream))
        self.addAsyncCleanup(self.strm.http.aclose)
        self.settings = StrmSettings(name='测试', source=SOURCE, mount=MOUNT, output='isolated')
        self.plan = self.strm.save(self.settings)
        self.out = self.root / 'strm/isolated'

    def upstream(self, request):
        self.requests.append(request)
        path = request.url.path
        if path == '/3/movie/123':
            return httpx.Response(200, json={'id': 123, 'title': '君 & 剑', 'release_date': '2025-07-01', 'poster_path': '/p.jpg',
                                            'backdrop_path': '/b.jpg', 'images': {'logos': [{'file_path': '/l.png'}]}})
        if request.url.host == 'image.tmdb.org':
            return httpx.Response(200, content=b'\x89PNG\r\n\x1a\nlogo' if path.endswith('.png') else b'\xff\xd8\xffimage')
        if path == '/emby/Library/VirtualFolders/Query':
            opts = {key: False for key in FLAG_FIELDS}
            opts['EnableRealtimeMonitor'] = not self.emby_safe
            return httpx.Response(200, json={'Items': [{'LibraryOptions': opts, 'Locations': ['/new/电影']}]})
        if path == '/emby/Library/Media/Updated':
            return httpx.Response(204)
        if path == '/api/v1/admin/libraries':
            mode = 'readonly' if self.nova_readonly else 'normal'
            libraries = [{'id': '43', 'type': 'movies', 'paths': [self.nova_movie_root],
                          'options': {'metadataMode': mode, 'scanRepair': False,
                                      'markerDetection': self.nova_movie_markers}}]
            if self.strm.nova_index:
                libraries.append({'id': '42', 'type': 'tvshows', 'paths': [self.strm.nova_index.as_posix()],
                                  'options': {'metadataMode': mode, 'scanRepair': False}})
            return httpx.Response(200, json={'items': libraries})
        if path in ('/api/v1/admin/libraries/42/scan', '/api/v1/admin/libraries/43/scan'):
            return httpx.Response(self.nova_response)
        return httpx.Response(404)

    async def scan(self, paths=()):
        run_id = self.strm.start(self.plan, paths=paths)
        await self.strm.running
        return self.store.rows('SELECT * FROM strm_runs WHERE id=?', (run_id,))[0]


class StrmTests(StrmTestCase):
    def test_head_tail_size_rejects_boolean(self):
        self.assertIsNone(compute_head_tail_hash([], True, b'x'))
        self.assertEqual(compute_head_tail_hash([], 1, b'x'), hashlib.sha256(b'xx').hexdigest())

    async def start_file_worker(self):
        client = GoDataplaneClient(self.root / 'links.sqlite3', state_db_path=self.root / 'state.sqlite3')
        self.addCleanup(client.stop)
        if not client.configured:
            self.skipTest('build sbtg-dataplane and set SBTG_DATAPLANE_BIN to run integration checks')
        self.assertTrue(await asyncio.to_thread(client.start))
        self.assertTrue(client.strm_files_enabled)
        self.strm.dataplane = client
        return client

    async def test_go_batch_rescan_matches_exact_pointers_and_preserves_manual_edits(self):
        self.drive.records = {SOURCE: self.drive.records[SOURCE]}
        folder, paths = self.add_series(range(1, 69))
        worker = await self.start_file_worker()
        with patch.object(StrmMetadata, 'describe', AsyncMock(return_value=(b'<episode/>', b'<tvshow/>', {}))):
            run = await self.scan()
            self.assertEqual((run['generated'], run['issues']), (68, 0))
            with patch.object(worker, 'post', wraps=worker.post) as post:
                run = await self.scan()
                self.assertEqual((run['unchanged'], run['issues']), (68, 0))
                self.assertEqual([len(c.args[1]['checks']) for c in post.call_args_list], [64, 4])
            parent = self.out / folder / 'Season 01'
            edited = parent / '样本 - S01E01.strm'
            missing = parent / '样本 - S01E02.nfo'
            edited.write_bytes(b'/manual/play.mkv\n')
            missing.unlink()
            run = await self.scan()
            self.assertEqual((run['issues'], run['generated'], run['unchanged']), (1, 1, 66))
            self.assertEqual(edited.read_bytes(), b'/manual/play.mkv\n')
            self.assertEqual(missing.read_bytes(), b'<episode/>')
            self.assertEqual((parent / '样本 - S01E68.strm').read_text(),
                             MOUNT + paths[-1][len(SOURCE):] + '\n')
            self.assertFalse(list(self.out.glob('.sbtg-strm-*')))

    async def test_local_inspection_rechecks_symlinks_and_mounts_after_prior_success(self):
        self.out.mkdir(parents=True, exist_ok=True)
        exports = Exports(self.out)
        exports.write('season/ep.strm', b'/ep.mkv')
        self.assertTrue(exports.is_file('season/ep.strm'))
        season = self.out / 'season'
        stat_path = os.lstat

        def switched(path):
            info = stat_path(path)
            if Path(path) == season:
                return SimpleNamespace(st_mode=info.st_mode, st_dev=info.st_dev + 1)
            return info

        with patch('app.strm.os.lstat', side_effect=switched), self.assertRaisesRegex(Review, '挂载点'):
            exports.file('season/ep.strm')
        season.rename(self.out / 'real')
        try:
            season.symlink_to(self.out / 'real', target_is_directory=True)
        except OSError:
            self.skipTest('symlinks unavailable')
        with self.assertRaisesRegex(Review, '符号链接'):
            exports.write('season/new.strm', b'/new.mkv')
        self.assertFalse((self.out / 'real/new.strm').exists())

    async def test_batch_walk_does_not_mix_siblings_with_their_parent(self):
        root = self.drive.records[SOURCE]
        tail = SOURCE + '/last.mkv'
        self.drive.records[tail] = Entry(tail, 'last')
        groups = [[item.path for item in batch] async for batch in self.strm.walk_batches(self.drive, root, {}, None)]
        self.assertEqual(groups, [[SOURCE + '/' + FILE], [tail]])

    async def test_go_prepared_files_are_not_published_when_source_changes(self):
        await self.start_file_worker()
        original = self.drive.stat

        async def changed(path):
            item = await original(path)
            if path == SOURCE + '/' + FILE:
                self.assertTrue(list(self.out.glob('.sbtg-strm-*/pointer')))
                return replace(item, size=item.size + 1)
            return item

        self.drive.stat = changed
        with patch.object(StrmMetadata, 'describe', AsyncMock(return_value=(b'<movie/>', None, {}))):
            run = await self.scan()
        self.assertEqual((run['generated'], run['issues']), (0, 1))
        self.assertFalse(list(self.out.iterdir()))
        row = self.store.rows('SELECT * FROM strm_items WHERE plan_id=?', (self.plan,))[0]
        self.assertIn('发生变化', row['message'])
        self.assertFalse(json.loads(row['artifacts']))

    async def test_go_streams_large_cached_bundle_and_rejects_corrupt_blob(self):
        source = SOURCE + '/' + FILE
        self.drive.records[source] = replace(self.drive.records[source], optical_hash=(3, '1' * 40))
        poster = b'\xff\xd8\xff' + b'p' * (1024 * 1024)
        with patch.object(StrmMetadata, 'image', AsyncMock(side_effect=[poster, b'background', b'logo'])):
            self.assertEqual((await self.scan())['generated'], 1)
        worker = await self.start_file_worker()
        self.requests.clear()
        self.plan = self.strm.save(self.settings.model_copy(update={'output': 'rebuilt'}))
        with patch.object(worker, 'post', wraps=worker.post) as post:
            run = await self.scan()
        self.assertEqual((run['om_hits'], run['generated'], run['issues']), (1, 1, 0))
        digest = hashlib.sha256(poster).hexdigest()
        self.assertEqual(post.call_args.args[1]['files']['poster'], {'blob': digest})
        self.assertEqual((self.root / 'strm/rebuilt' / MOVIE / 'poster.jpg').read_bytes(), poster)
        self.assertFalse(self.requests)
        (self.strm.om.blobs / digest[:2] / digest).write_bytes(b'?' + poster[1:])
        self.plan = self.strm.save(self.settings.model_copy(update={'output': 'corrupt'}))
        run = await self.scan()
        self.assertEqual((run['generated'], run['issues']), (0, 1))
        self.assertFalse(list((self.root / 'strm/corrupt').iterdir()))

    async def test_worker_invalid_write_receipt_is_never_published_or_notified(self):
        def partial(route, payload, **kwargs):
            (Path(payload['root']) / payload['stage'] / 'pointer').write_bytes(b'incomplete')
            return {'digests': {'pointer': 'f' * 64}}

        self.strm.dataplane = SimpleNamespace(active=True, strm_files_enabled=True, post=partial)
        run = await self.scan()
        self.assertEqual((run['issues'], run['generated']), (1, 0))
        self.assertFalse(list(self.out.iterdir()))
        row = self.store.rows('SELECT * FROM strm_items WHERE plan_id=?', (self.plan,))[0]
        self.assertIsNone(row['notice_due'])
        self.assertIn('回执不完整', row['message'])

    async def test_small_verified_om_bundle_rebuilds_without_per_episode_rpc(self):
        folder, paths = self.add_series(range(1, 6))
        with patch.object(StrmMetadata, 'describe', AsyncMock(side_effect=self.describe_episode)), \
                patch.object(StrmMetadata, 'image', AsyncMock(side_effect=lambda w, name, fmt: name.encode())):
            self.assertEqual((await self.scan(paths))['generated'], 5)

        def unexpected(*args, **kwargs):
            self.fail('small local bundle should not need a worker round trip')

        self.strm.dataplane = SimpleNamespace(active=True, strm_files_enabled=True, post=unexpected)
        self.plan = self.strm.save(self.settings.model_copy(update={'output': 'inline'}))
        run = await self.scan(paths)
        self.assertEqual((run['generated'], run['om_hits'], run['issues']), (5, 5, 0))
        target = self.root / 'strm/inline'
        for path in (self.out / folder).rglob('*'):
            if path.is_file():
                self.assertEqual(path.read_bytes(), (target / path.relative_to(self.out)).read_bytes())

    async def test_batch_checks_are_invalidated_after_a_rebuild(self):
        self.drive.records = {SOURCE: self.drive.records[SOURCE]}
        folder, _ = self.add_series(range(1, 5))
        with patch.object(StrmMetadata, 'describe', AsyncMock(return_value=(b'<episode/>', b'<tvshow/>', {}))):
            self.assertEqual((await self.scan())['generated'], 4)
        parent = self.out / folder / 'Season 01'
        (parent / '样本 - S01E01.nfo').unlink()
        edited = parent / '样本 - S01E02.strm'

        def checked(route, payload, **kwargs):
            flags = [not item['pointer'].endswith('E01.strm') for item in payload['checks']]
            edited.write_bytes(b'/changed-after-check.mkv\n')
            return {'valid': flags}

        self.strm.dataplane = SimpleNamespace(active=True, strm_files_enabled=True, post=checked)
        run = await self.scan()
        self.assertEqual((run['generated'], run['unchanged'], run['issues']), (1, 2, 1))
        self.assertEqual(edited.read_bytes(), b'/changed-after-check.mkv\n')

    async def test_batch_worker_failure_rechecks_locally_without_skipping_a_changed_pointer(self):
        self.drive.records = {SOURCE: self.drive.records[SOURCE]}
        folder, _ = self.add_series(range(1, 5))
        with patch.object(StrmMetadata, 'describe', AsyncMock(return_value=(b'<episode/>', b'<tvshow/>', {}))):
            self.assertEqual((await self.scan())['generated'], 4)
        edited = self.out / folder / 'Season 01' / '样本 - S01E01.strm'
        edited.write_bytes(b'/other.mkv\n')

        def timeout(*args, **kwargs):
            raise httpx.ReadTimeout('unavailable')

        self.strm.dataplane = SimpleNamespace(active=True, strm_files_enabled=True, post=timeout)
        with self.assertLogs('app.strm_io', level='WARNING'):
            run = await self.scan()
        self.assertEqual((run['unchanged'], run['issues']), (3, 1))
        self.assertEqual(edited.read_bytes(), b'/other.mkv\n')

    def add_series(self, episodes):
        folder = '电视剧/样本 [tmdbid-321]'
        for subdir in ('电视剧', folder, folder + '/Season 01'):
            path = SOURCE + '/' + subdir
            self.drive.records[path] = Entry(path, path, directory=True)
        paths = []
        for n in episodes:
            path = f'{SOURCE}/{folder}/Season 01/样本 - S01E{n:02d}.mkv'
            paths.append(path)
            self.drive.records[path] = Entry(path, str(n), size=12345, optical_hash=(3, f'{n:040x}'))
        return folder, paths

    @staticmethod
    async def describe_episode(rel, catalog):
        ep = catalog.episodes[0]
        artwork = {role: ('w', role, 'jpeg') for role in ('poster', 'fanart', 'logo')}
        artwork['still'] = ('w', f'still-{ep}', 'jpeg')
        return f'<episodedetails><title>{ep}</title></episodedetails>'.encode(), b'<tvshow/>', artwork

    async def test_episode_artwork_reused_on_generation_and_om_rebuild(self):
        folder, paths = self.add_series(range(1, 5))
        images = AsyncMock(side_effect=lambda width, name, fmt: name.encode())
        om = self.strm.om
        with patch.object(StrmMetadata, 'describe', AsyncMock(side_effect=self.describe_episode)), \
                patch.object(StrmMetadata, 'image', images), \
                patch.object(om, 'put_blob', wraps=om.put_blob) as put, \
                patch.object(om, 'read_blob', wraps=om.read_blob) as read:
            run = await self.scan(paths)
            self.assertEqual((run['generated'], run['issues']), (4, 0))
            self.assertEqual(images.await_count, 3 + len(paths))
            digests = set()
            for role in ('poster', 'fanart', 'logo'):
                self.assertEqual(sum(c.args[0] == role.encode() for c in put.call_args_list), 1)
                digests.add(hashlib.sha256(role.encode()).hexdigest())
            self.assertFalse(any(c.args[0] in digests for c in read.call_args_list))
            self.plan = self.strm.save(self.settings.model_copy(update={'output': 'rebuilt'}))
            run = await self.scan(paths)
            self.assertEqual((run['generated'], run['om_hits'], run['issues']), (4, 4, 0))
            self.assertEqual(images.await_count, 3 + len(paths))
            self.assertEqual(sum(c.args[0] in digests for c in read.call_args_list), 3)
        for n in range(1, 5):
            for root in (self.out, self.root / 'strm/rebuilt'):
                base = root / folder / 'Season 01' / f'样本 - S01E{n:02d}'
                self.assertEqual(base.with_suffix('.nfo').read_bytes(),
                                 f'<episodedetails><title>{n}</title></episodedetails>'.encode())
                self.assertEqual(base.with_name(base.name + '-thumb.jpg').read_bytes(), f'still-{n}'.encode())
                self.assertEqual((root / folder / 'poster.jpg').read_bytes(), b'poster')

    async def test_shared_artwork_detects_replacement_and_repairs_missing_files_across_pushes(self):
        folder, paths = self.add_series(range(1, 5))
        om = self.strm.om
        poster = self.out / folder / 'poster.jpg'
        images = AsyncMock(side_effect=lambda width, name, fmt: name.encode())
        with patch.object(StrmMetadata, 'describe', AsyncMock(side_effect=self.describe_episode)), \
                patch.object(StrmMetadata, 'image', images):
            self.assertEqual((await self.scan(paths[:1]))['generated'], 1)
            stamp = poster.stat().st_mtime_ns
            temp = poster.with_suffix('.new')
            temp.write_bytes(b'manual')
            os.utime(temp, ns=(stamp, stamp))
            temp.replace(poster)
            self.assertEqual((await self.scan(paths[1:2]))['generated'], 1)
            digest = hashlib.sha256(b'manual').hexdigest()
            blob = om.blobs / digest[:2] / digest
            self.assertEqual(blob.read_bytes(), b'manual')
            blob.unlink()
            self.assertEqual((await self.scan(paths[2:3]))['generated'], 1)
            self.assertEqual(blob.read_bytes(), b'manual')
            poster.unlink()
            with patch.object(om, 'read_blob', wraps=om.read_blob) as read:
                self.assertEqual((await self.scan(paths[3:]))['generated'], 1)
                self.assertEqual([c.args[0] for c in read.call_args_list if c.args[0]], [digest])
            self.assertEqual(poster.read_bytes(), b'manual')
            self.assertEqual(sum(c.args[1] == 'poster' for c in images.await_args_list), 1)

    async def test_missing_om_poster_does_not_count_as_a_hit_when_local_poster_exists(self):
        folder, paths = self.add_series([1])
        images = AsyncMock(side_effect=lambda width, name, fmt: name.encode())
        with patch.object(StrmMetadata, 'describe', AsyncMock(side_effect=self.describe_episode)), \
                patch.object(StrmMetadata, 'image', images):
            self.assertEqual((await self.scan(paths))['generated'], 1)
            digest = hashlib.sha256(b'poster').hexdigest()
            blob = self.strm.om.blobs / digest[:2] / digest
            blob.unlink()
            output = self.out / folder
            next(output.rglob('*.strm')).unlink()
            run = await self.scan(paths)
            self.assertEqual((run['generated'], run['issues'], run['om_hits']), (1, 0, 0))
            self.assertEqual(blob.read_bytes(), (output / 'poster.jpg').read_bytes())
            self.assertEqual(sum(c.args[1] == 'poster' for c in images.await_args_list), 1)

    async def test_handoff_reuses_one_listing_for_siblings_but_confirms_every_write(self):
        from app.strm_queue import handoff
        self.strm.save(self.settings.model_copy(update={'mode': 'push'}), self.plan)
        paths = [SOURCE + '/' + FILE]
        for n in range(2, 6):
            path = SOURCE + '/' + MOVIE + f'/作品.{n}.mkv'
            self.drive.records[path] = Entry(path, f'vid-{n}', size=100_000, modified='1')
            paths.append(path)
        with self.store.db as db:
            for path in paths:
                handoff(db, 1, path)
        self.drive.stat = AsyncMock(wraps=self.drive.stat)
        self.drive.children = AsyncMock(wraps=self.drive.children)
        self.assertEqual(set(self.strm.pending[self.plan]), set(paths))
        run = await self.scan(paths=paths)
        self.assertEqual(run['generated'], len(paths))
        self.assertNotIn(self.plan, self.strm.pending)
        self.drive.children.assert_awaited_once_with(SOURCE + '/' + MOVIE)
        lookups = [call.args[0] for call in self.drive.stat.await_args_list]
        self.assertEqual([lookups.count(path) for path in paths], [2, 1, 1, 1, 1])

    async def test_preview_generation_and_incremental_scan_without_video_requests(self):
        preview = await self.strm.preview(self.plan)
        self.assertEqual(preview['items'][0]['path'], MOUNT + '/' + FILE)
        self.assertEqual(preview['items'][0]['output'], (self.out / STREAM).as_posix())
        self.assertFalse(self.out.exists())
        self.assertEqual(self.requests, [])
        run = await self.scan()
        self.assertEqual((run['state'], run['generated'], run['probe_bytes']), ('done', 1, 0))
        calls = self.store.tmdb_calls(strm_plan_id=self.plan)['items']
        self.assertEqual([(r['operation'], r['credential_mask'], r['http_status']) for r in calls],
                         [('/movie/123', 'tmdb…cret', 200)])
        self.assertEqual(self.store.tmdb_calls(profile_id=1)['items'], [])
        self.assertEqual((self.out / STREAM).read_bytes(), (MOUNT + '/' + FILE + '\n').encode())
        self.assertEqual(ET.parse((self.out / STREAM).with_suffix('.nfo')).getroot().findtext('title'), '君 & 剑')
        self.assertEqual({file.name for file in (self.out / MOVIE).iterdir()},
                         {'作品.1080p.strm', '作品.1080p.nfo', 'poster.jpg', 'fanart.jpg', 'clearlogo.png'})
        count = len(self.requests)
        self.assertEqual((await self.scan())['unchanged'], 1)
        self.assertEqual(len(self.requests), count)
        self.drive.download_link.assert_not_called()

    async def test_generation_logs_keep_outputs_and_failures_without_logging_unchanged_files(self):
        generated = await self.scan()
        entry = self.strm.logs(self.plan)['events'][0]
        self.assertEqual((entry['run_id'], entry['state'], entry['source'], entry['output']),
                         (generated['id'], 'generated', SOURCE + '/' + FILE, (self.out / STREAM).as_posix()))
        await self.scan()
        logs = self.strm.logs(self.plan)
        self.assertEqual(logs['run']['unchanged'], 1)
        self.assertEqual(logs['events'], [entry])

        (self.out / STREAM).write_text('different source\n', encoding='utf-8')
        review = await self.scan()
        event = self.strm.logs(self.plan)['events'][0]
        self.assertEqual((event['run_id'], event['state']), (review['id'], 'review'))
        self.assertIn('同名 STRM', event['message'])
        self.assertEqual(self.strm.logs(self.plan, before=event['id'])['events'], [entry])

        self.drive.records.pop(SOURCE)
        failed = await self.scan()
        logs = self.strm.logs(self.plan)
        self.assertEqual((logs['run']['state'], logs['events'][0]['state'], logs['events'][0]['run_id']),
                         ('failed', 'failed', failed['id']))
        self.assertIn('CD2', logs['events'][0]['message'])
        self.strm.delete(self.plan)
        self.assertEqual(self.store.rows('SELECT id FROM strm_events'), [])
        self.assertEqual(self.store.tmdb_calls(strm_plan_id=self.plan)['items'], [])

    async def test_live_status_follows_the_resource_being_generated(self):
        describing = asyncio.Event()
        resume = asyncio.Event()
        describe = StrmMetadata.describe

        async def wait_for_metadata(metadata, rel, catalog):
            describing.set()
            await resume.wait()
            return await describe(metadata, rel, catalog)

        with patch.object(StrmMetadata, 'describe', wait_for_metadata):
            self.strm.start(self.plan)
            try:
                await asyncio.wait_for(describing.wait(), timeout=2)
                status = self.strm.live_status()
                self.assertEqual((status['plan_id'], status['resource']), (self.plan, FILE))
                self.assertEqual(status['step']['phase'], 'generating')
                self.assertEqual(status['step']['videos'], 1)
                self.assertFalse((self.out / STREAM).exists())
            finally:
                resume.set()
                await self.strm.running
        self.assertTrue((self.out / STREAM).exists())
        self.assertEqual(self.strm.live_status(), {'plan_id': None, 'resource': ''})

    async def test_stop_targets_only_the_requested_run_even_before_it_starts(self):
        run_id = self.strm.start(self.plan)
        self.assertFalse(self.strm.stop(self.plan + 1, run_id))
        self.assertTrue(self.strm.stop(self.plan, run_id))
        self.assertTrue(self.strm.stop(self.plan, run_id))
        await asyncio.wait_for(self.strm.running, 2)
        self.assertEqual(self.strm.logs(self.plan)['run']['state'], 'stopped')
        self.assertFalse((self.out / STREAM).exists())

        next_id = self.strm.start(self.plan)
        self.assertNotEqual(run_id, next_id)
        self.assertFalse(self.strm.stop(self.plan, run_id))
        await asyncio.wait_for(self.strm.running, 2)
        self.assertEqual(self.strm.logs(self.plan)['run']['state'], 'done')
        self.assertTrue((self.out / STREAM).is_file())

    async def test_stop_endpoint_cancels_directory_requests_without_pruning(self):
        from app.main import app

        self.strm.save(self.settings.model_copy(update={'mode': 'poll', 'poll_minutes': 7}), self.plan)
        await self.scan()
        self.drive.records.pop(SOURCE + '/' + FILE)
        listing = asyncio.Event()
        hold = asyncio.Event()

        async def children(path):
            listing.set()
            await hold.wait()
            return []

        self.drive.children = children
        run_id = self.strm.start(self.plan, trigger='poll')
        try:
            await asyncio.wait_for(listing.wait(), 2)
            self.assertEqual(self.strm.live_status()['run_id'], run_id)
            with patch.object(app.state, 'strm', self.strm, create=True):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://local',
                                             headers={'X-Sbtg-Client': 'web'}) as client:
                    response = await client.post('/api/strm/stop', params={'plan_id': self.plan, 'run_id': run_id})
            self.assertEqual((response.status_code, response.json()), (200, {'stopping': True}))
            await asyncio.wait_for(self.strm.running, 2)
        finally:
            hold.set()
            await self.strm.running

        run = self.strm.logs(self.plan)['run']
        self.assertEqual((run['state'], run['removed']), ('stopped', 0))
        self.assertTrue((self.out / STREAM).is_file())
        self.strm.next_full.clear()
        self.assertEqual(self.strm.next_full_scan(self.plan, self.strm.plan(self.plan)), run['finished'] + 420)

    async def test_stop_finishes_current_resource_before_leaving_generation(self):
        second = SOURCE + '/' + MOVIE + '/作品.2160p.mkv'
        self.drive.records[second] = Entry(second, 'second', size=100_000, modified='1')
        writing = asyncio.Event()
        completed = asyncio.Event()
        sync_subtitles = self.strm.sync_subtitles

        async def wait_for_subtitles(*args):
            writing.set()
            await completed.wait()
            return await sync_subtitles(*args)

        with patch.object(self.strm, 'sync_subtitles', wait_for_subtitles):
            run_id = self.strm.start(self.plan, trigger='push', paths=(SOURCE + '/' + MOVIE,))
            try:
                await asyncio.wait_for(writing.wait(), 2)
                self.assertTrue(self.strm.stop(self.plan, run_id))
                self.assertTrue(self.strm.live_status()['stopping'])
                self.assertEqual(self.strm.logs(self.plan)['run']['state'], 'stopping')
                self.assertFalse(self.strm.running.done())
            finally:
                completed.set()
                await asyncio.wait_for(self.strm.running, 2)

        run = self.strm.logs(self.plan)['run']
        self.assertEqual((run['state'], run['generated']), ('stopped', 1))
        self.assertTrue((self.out / STREAM).is_file())
        self.assertFalse((self.out / MOVIE / '作品.2160p.strm').exists())

    async def test_preview_exposes_directory_progress_for_the_requested_id(self):
        entered, release = asyncio.Event(), asyncio.Event()
        folder = SOURCE + '/电影'
        children = self.drive.children
        directory_phases = {}
        self.drive.directory_phase = directory_phases.get

        async def read(path):
            if path == folder:
                directory_phases[path] = DirectoryPhase.QUEUED
                entered.set()
                await release.wait()
                directory_phases.pop(path, None)
            return await children(path)

        self.drive.children = read
        preview_id = 'a' * 24
        request = asyncio.create_task(self.strm.preview(self.plan, preview_id))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            self.assertIsNone(self.strm.live_status('b' * 24)['preview'])
            progress = self.strm.live_status(preview_id)['preview']
            self.assertEqual((progress['phase'], progress['directory'], progress['directories']),
                             ('directory_queue', folder, 1))
        finally:
            release.set()
            result = await asyncio.wait_for(request, 2)
        self.assertEqual(result['items'][0]['path'], MOUNT + '/' + FILE)
        self.assertIsNone(self.strm.live_status(preview_id)['preview'])

    async def test_local_output_picker_and_generation_in_mounted_directory(self):
        library = self.shared / '1'
        library.mkdir()
        (self.shared / 'notes.txt').write_text('fixture')
        roots = self.strm.output_folders()['folders']
        self.assertIn(self.shared.as_posix(), {row['path'] for row in roots})
        listing = self.strm.output_folders(self.shared.as_posix())
        self.assertEqual([row['name'] for row in listing['folders']], ['1'])
        self.assertIsNone(listing['parent'])
        self.assertEqual(self.strm.output_folders(library.as_posix())['parent'], self.shared.as_posix())
        self.plan = self.strm.save(self.settings.model_copy(update={'output': library.as_posix()}))
        result = await self.scan()
        self.assertEqual((result['state'], result['generated']), ('done', 1))
        self.assertTrue((library / STREAM).is_file())
        self.assertFalse(self.out.exists())

    async def test_existing_relative_output_and_escape_rejection(self):
        await self.scan()
        equivalent = self.settings.model_copy(update={'output': self.out.as_posix()})
        self.assertEqual(self.strm.save(equivalent, self.plan), self.plan)
        self.assertEqual(self.strm.plan(self.plan)['output'], 'isolated')
        with self.assertRaisesRegex(ValueError, '重叠'):
            self.strm.save(equivalent)
        with self.assertRaises(ValueError):
            self.strm.output_folders(self.root.as_posix())
        escaped = self.shared.as_posix() + '/../state.sqlite3'
        with self.assertRaises(ValueError):
            self.strm.output_folders(escaped)
        with self.assertRaises(ValueError):
            self.strm.save(self.settings.model_copy(update={'output': escaped}))
        with self.assertRaises(ValueError):
            self.strm.save(self.settings.model_copy(update={'output': '/CloudNAS/CloudDrive/光鸭云盘'}))
        symlink = self.shared / 'shortcut'
        try:
            symlink.symlink_to(self.root, target_is_directory=True)
        except OSError:
            return
        self.assertEqual(self.strm.output_folders(self.shared.as_posix())['folders'], [])
        with self.assertRaisesRegex(ValueError, '符号链接'):
            self.strm.output_folders(symlink.as_posix())

    async def test_read_only_folder_can_be_selected_and_blocks_generation_before_network(self):
        library = self.shared / '1'
        library.mkdir()
        self.plan = self.strm.save(self.settings.model_copy(update={'output': library.as_posix(), 'probe': True}))
        access = os.access
        with patch('app.strm.os.access', side_effect=lambda path, mode: (
                False if Path(path) == library and mode & os.W_OK else access(path, mode))):
            self.assertFalse(self.strm.output_folders(library.as_posix())['writable'])
            run = await self.scan()
        self.assertEqual(run['state'], 'failed')
        self.assertIn('写入权限', run['message'])
        self.assertFalse(list(library.iterdir()))
        self.assertFalse(self.requests)
        self.drive.download_link.assert_not_called()

    async def test_prune_checks_source_and_preserves_modified_local_files(self):
        await self.scan()
        sidecar = (self.out / STREAM).with_suffix('.nfo')
        sidecar.write_bytes(b'user changes')
        del self.drive.records[SOURCE + '/' + FILE]
        self.drive.fail_list = True
        self.assertEqual((await self.scan())['state'], 'failed')
        self.assertTrue((self.out / STREAM).exists())
        self.drive.fail_list = False
        self.assertEqual((await self.scan(paths=(SOURCE + '/' + FILE,)))['removed'], 1)
        self.assertFalse((self.out / STREAM).exists())
        self.assertEqual(sidecar.read_bytes(), b'user changes')

    async def test_notify_is_targeted_and_waits_for_verified_json_and_library_settings(self):
        self.strm.probe = SimpleNamespace(available=lambda: True, read=AsyncMock(return_value=ProbeResult({
            'state': 'ok', 'bytes': 32768, 'container': {'Name': 'matroska'}, 'ticks': 100_000_000,
            'tracks': [{'type': 'Video', 'codec': 'h265', 'width': 1920, 'height': 1080},
                       {'type': 'Audio', 'codec': 'aac', 'channels': 2}]})))
        config = self.settings.model_copy(update={'probe': True, 'emby_notify': True, 'emby_delay': 0,
                                                  'emby_url': 'http://emby:8096', 'emby_token': 'test-key', 'emby_root': '/new'})
        self.strm.save(config, self.plan)
        run = await self.scan()
        self.assertEqual(run['probe_bytes'], 32768)
        self.assertEqual(self.strm.probe.read.await_args.args[-1], 5)
        self.assertNotIn('test-key', json.dumps(self.strm.status(self.plan)))
        sidecar = (self.out / STREAM).with_name('作品.1080p-mediainfo.json')
        media, = json.loads(sidecar.read_bytes())
        self.assertEqual(media['MediaSourceInfo']['MediaStreams'][0]['Width'], 1920)
        await self.strm.notify(self.plan, self.strm.plan(self.plan))
        self.assertFalse(any(r.method == 'POST' for r in self.requests))
        row = self.strm.status(self.plan)['items'][0]
        self.assertIn('实时监控', row['notice_status'])
        self.emby_safe = True
        self.assertEqual((await self.scan())['unchanged'], 1)
        self.strm.probe.read.assert_awaited_once()
        self.strm.update(self.plan, SOURCE + '/' + FILE, notice_due=time.time())
        await self.strm.notify(self.plan, self.strm.plan(self.plan))
        post, = [r for r in self.requests if r.method == 'POST']
        self.assertEqual(json.loads(post.content), {'Updates': [{'Path': '/new/' + STREAM, 'UpdateType': 'Created'}]})
        self.assertEqual(self.strm.status(self.plan)['items'][0]['notice_status'], 'Emby 已接收通知')

    async def test_unrelated_notifications_and_rename_both_sides(self):
        change = cd2_wire.FileSystemChange(changeType=cd2_wire.FileSystemChange.RENAME,
                                           path=SOURCE + '2/video.mkv', newPath=SOURCE + '/new/video.mkv')
        self.strm.queue(self.plan, SOURCE, change, 16)
        self.assertEqual(set(self.strm.pending[self.plan]), {SOURCE + '/new/video.mkv'})
        change.path = SOURCE + '/old/video.mp4'
        self.strm.queue(self.plan, SOURCE, change, 16)
        self.assertEqual(set(self.strm.pending[self.plan]), {change.path, change.newPath})

    async def test_burst_drains_exact_paths_in_bounded_batches(self):
        from app.strm_queue import enqueue_paths, ready_paths
        self.strm.save(self.settings.model_copy(update={'mode': 'push'}), self.plan)
        paths = [f'{SOURCE}/剧集{i:05d}/第1集.mkv' for i in range(5000)]
        db = self.store.db
        with db:
            enqueue_paths(db, self.plan, SOURCE, paths[:500], 0)
            enqueue_paths(db, self.plan, SOURCE, paths[500:501], 0)
            self.assertEqual(len(self.strm.pending[self.plan]), 501)
            enqueue_paths(db, self.plan, SOURCE, paths[501:], 0)
            enqueue_paths(db, self.plan, SOURCE, [paths[0]], time.time()+60, event=True)
        self.assertEqual(set(self.strm.pending[self.plan]), set(paths))
        self.assertEqual(self.strm.pending[self.plan][paths[0]], 0)
        self.drive.children = AsyncMock(side_effect=AssertionError('must not list the library'))
        self.drive.stat = AsyncMock(wraps=self.drive.stat)
        for offset in (0, 64):
            batch = ready_paths(db, self.plan, time.time())
            self.assertEqual(batch, paths[offset:offset+64])
            run = self.strm.start(self.plan, 'push', batch)
            await self.strm.running
            self.assertEqual(db.execute('SELECT state FROM strm_runs WHERE id=?', (run,)).fetchone()[0], 'done')
            self.assertEqual([c.args[0] for c in self.drive.stat.await_args_list], [SOURCE, *batch])
            self.drive.stat.reset_mock()
        self.assertEqual(set(self.strm.pending[self.plan]), set(paths[128:]))

    async def test_parent_batch_does_not_prune_unclaimed_or_deferred_video(self):
        from app.strm_queue import enqueue_paths, ready_paths
        self.strm.save(self.settings.model_copy(update={'mode': 'push'}), self.plan)
        self.assertEqual((await self.scan())['generated'], 1)
        parent, path = SOURCE + '/' + MOVIE, SOURCE + '/' + FILE
        self.drive.records.pop(path)
        db = self.store.db
        with db:
            enqueue_paths(db, self.plan, SOURCE, [parent, path], 0)
            enqueue_paths(db, self.plan, SOURCE, [f'{parent}/0-{i}.mkv' for i in range(63)], 0)
        batch = ready_paths(db, self.plan, time.time())
        self.assertIn(parent, batch)
        self.assertNotIn(path, batch)
        self.drive.children = AsyncMock(wraps=self.drive.children)
        self.strm.start(self.plan, 'push', batch)
        await self.strm.running
        self.drive.children.assert_awaited_once_with(parent)
        self.assertEqual(self.strm.pending[self.plan], {path: 0})
        self.assertTrue((self.out / STREAM).is_file())
        self.strm.defer_path(self.plan, path, 60)
        await self.scan()
        self.assertTrue((self.out / STREAM).is_file())
        self.assertEqual(ready_paths(db, self.plan, time.time()), [])
        self.strm.defer_path(self.plan, path, 0)
        self.strm.start(self.plan, 'push', [path])
        await self.strm.running
        self.assertFalse((self.out / STREAM).exists())
        self.assertNotIn(self.plan, self.strm.pending)

    async def test_inbox_import_is_bounded_and_keeps_rename_destinations(self):
        self.strm.save(self.settings.model_copy(update={'mode': 'push'}), self.plan)
        changes = [(f'{SOURCE}/{i}.mkv', f'{SOURCE}/new/{i}.mkv') for i in range(600)]
        with self.store.db as db:
            db.executemany("""INSERT INTO strm_push_inbox(plan_id,epoch,path,new_path,directory)
                SELECT id,push_epoch,?,?,0 FROM strm_plans WHERE id=?""",
                [(old, new, self.plan) for old, new in changes])
        self.strm.import_push_events(self.strm.plans())
        self.assertEqual(len(self.store.rows('SELECT id FROM strm_push_inbox')), 88)
        self.strm.import_push_events(self.strm.plans())
        self.assertFalse(self.store.rows('SELECT id FROM strm_push_inbox'))
        self.assertEqual(set(self.strm.pending[self.plan]), {p for pair in changes for p in pair})

    async def test_push_runner_rotates_between_plans_and_drains_remaining_batches(self):
        from app.strm_queue import enqueue_paths
        plan = self.settings.model_copy(update={'mode': 'push'})
        self.strm.save(plan, self.plan)
        other = self.strm.save(plan.model_copy(update={'name': '第二库', 'output': 'second'}))
        with self.store.db as db:
            for pid, size in [(self.plan, 130), (other, 2)]:
                paths = [f'{SOURCE}/目录{i}/视频.mkv' for i in range(size)]
                enqueue_paths(db, pid, SOURCE, paths, 0)

        self.strm.listen = lambda *_: asyncio.Event().wait()
        runner = asyncio.create_task(self.strm.run())
        try:
            async with asyncio.timeout(5):
                while self.strm.pending:
                    if runner.done():
                        await runner
                        self.fail('STRM runner stopped with pending paths')
                    await asyncio.sleep(.01)
            completed = self.store.rows("SELECT plan_id FROM strm_runs WHERE state='done' ORDER BY id")
            self.assertEqual([row['plan_id'] for row in completed], [self.plan, other, self.plan, self.plan])
        finally:
            runner.cancel()
            await asyncio.gather(runner, return_exceptions=True)

    async def test_shared_push_listing_only_targets_selected_episodes_and_verifies_writes(self):
        from app.strm_queue import enqueue_paths
        self.strm.save(self.settings.model_copy(update={'mode': 'push'}), self.plan)
        _, paths = self.add_series(range(1, 5))
        with self.store.db as db:
            enqueue_paths(db, self.plan, SOURCE, paths, 0)
        self.drive.stat = AsyncMock(wraps=self.drive.stat)
        self.drive.children = AsyncMock(wraps=self.drive.children)
        with patch.object(StrmMetadata, 'describe', AsyncMock(side_effect=self.describe_episode)), \
                patch.object(StrmMetadata, 'image', AsyncMock(return_value=b'image')):
            run = self.strm.start(self.plan, 'push', paths[:3])
            await self.strm.running
        self.assertEqual(self.store.rows('SELECT generated FROM strm_runs WHERE id=?', (run,)), [{'generated': 3}])
        self.assertEqual(self.strm.pending[self.plan], {paths[3]: 0})
        self.drive.children.assert_awaited_once_with(dirname(paths[0]), refresh=True)
        self.assertEqual([c.args[0] for c in self.drive.stat.await_args_list], [SOURCE, *paths[:3]])
        # A file omitted from the directory response needs an exact lookup.
        self.drive.children = AsyncMock(return_value=[self.drive.records[paths[0]]])
        self.drive.stat.reset_mock()
        run = self.strm.start(self.plan, 'push', paths[:2])
        await self.strm.running
        self.assertEqual([c.args[0] for c in self.drive.stat.await_args_list], [SOURCE, paths[1]])
        self.assertEqual(self.store.rows('SELECT unchanged FROM strm_runs WHERE id=?', (run,)), [{'unchanged': 2}])

    async def test_push_work_survives_restart_refire_and_plan_rebinding(self):
        self.strm.save(self.settings.model_copy(update={'mode': 'push'}), self.plan)
        path = SOURCE + '/' + FILE
        self.store.execute("INSERT INTO strm_push_inbox(plan_id,epoch,path,new_path,directory) "
                           "SELECT id,push_epoch,?,'',0 FROM strm_plans WHERE id=?", (path, self.plan))
        self.strm.import_push_events(self.strm.plans())
        reopened = Store(self.root)
        try:
            self.assertEqual(reopened.rows('SELECT path FROM strm_push_pending')[0]['path'], path)
            self.assertFalse(reopened.rows('SELECT * FROM strm_push_inbox'))
        finally:
            reopened.db.close()
        self.strm.defer_path(self.plan, path, 0)
        stat = self.drive.stat

        async def refire(name):
            if name == SOURCE:
                self.strm.defer_path(self.plan, path, 60)
            return await stat(name)

        self.drive.stat = refire
        self.strm.start(self.plan, 'push', (path,))
        await self.strm.running
        self.assertIn(path, self.strm.pending[self.plan])
        self.strm.save(self.settings.model_copy(update={'mode': 'manual'}), self.plan)
        self.assertNotIn(self.plan, self.strm.pending)

    async def test_failed_push_retried_and_acknowledged_after_success(self):
        self.strm.save(self.settings.model_copy(update={'mode': 'push'}), self.plan)
        path = SOURCE + '/' + MOVIE
        for failed in (True, False):
            self.strm.defer_path(self.plan, path, 0)
            self.drive.fail_list = failed
            self.strm.start(self.plan, 'push', (path,))
            await self.strm.running
            self.assertEqual(path in self.strm.pending.get(self.plan, {}), failed)

    def test_push_rescan_is_off_by_default_for_legacy_plans_and_can_be_enabled(self):
        push = self.settings.model_copy(update={'mode': 'push'})
        self.strm.save(push, self.plan)
        stored = self.strm.plan(self.plan)
        self.assertFalse(stored.pop('push_rescan_enabled'))
        self.store.execute('UPDATE strm_plans SET settings=? WHERE id=?', (json.dumps(stored), self.plan))
        self.strm.next_full[self.plan] = 0
        self.assertFalse(self.strm.status(self.plan)['settings']['push_rescan_enabled'])
        self.assertIsNone(self.strm.next_full_scan(self.plan, self.strm.plan(self.plan)))

        enabled = push.model_copy(update={'push_rescan_enabled': True, 'poll_minutes': 17})
        self.strm.save(enabled, self.plan)
        with patch('app.strm.time', SimpleNamespace(time=lambda: 1000)):
            due = self.strm.next_full_scan(self.plan, self.strm.plan(self.plan))
        self.assertEqual(due, 1000 + 17 * 60)
        self.strm.save(push.model_copy(update={'name': '改名'}), self.plan)
        self.assertEqual(self.strm.next_full_scan(self.plan, self.strm.plan(self.plan)), due)

        disabled = push.model_copy(update={'push_rescan_enabled': False})
        self.strm.save(disabled, self.plan)
        self.assertNotIn(self.plan, self.strm.next_full)
        self.assertIsNone(self.strm.next_full_scan(self.plan, self.strm.plan(self.plan)))
        self.assertEqual(self.strm.plan(self.plan)['poll_minutes'], 17)
        self.strm.save(disabled.model_copy(update={'mode': 'poll'}), self.plan)
        self.assertEqual(self.strm.next_full_scan(self.plan, self.strm.plan(self.plan)), 0)

    async def test_long_full_scan_reschedules_from_finish_and_push_does_not_postpone_it(self):
        self.strm.save(self.settings.model_copy(update={
            'mode': 'push', 'push_rescan_enabled': True, 'poll_minutes': 1,
        }), self.plan)
        now = 1000
        children = self.drive.children

        async def slow_children(path):
            nonlocal now
            if path == SOURCE:
                now += 180
            return await children(path)

        self.drive.children = slow_children
        with patch('app.strm.time', SimpleNamespace(time=lambda: now, monotonic=time.monotonic)):
            full = await self.scan()
            self.assertGreater(full['finished'] - full['started'], 60)
            due = full['finished'] + 60
            self.assertEqual(self.strm.next_full[self.plan], due)
            now += 1
            run_id = self.strm.start(self.plan, 'push', paths=(SOURCE + '/' + FILE,))
            await self.strm.running
            self.assertEqual(self.store.rows('SELECT finished FROM strm_runs WHERE id=?', (run_id,))[0]['finished'], now)
            self.assertEqual(self.strm.next_full[self.plan], due)
            self.strm.next_full.clear()
            self.assertEqual(self.strm.next_full_scan(self.plan, self.strm.plan(self.plan)), due)

    async def test_nova_indexes_only_changed_series_and_retries_readonly_refresh(self):
        show = '电视剧/样本 (2026) [tmdbid-321]'
        season = show + '/Season 01'
        for folder in ('电视剧', show, season):
            source = SOURCE + '/' + folder
            self.drive.records[source] = Entry(source, source, directory=True)
        files = [f'{season}/样本 - S01E{episode:02d}.mkv' for episode in (1, 2)]
        for episode, file in enumerate(files, 1):
            source = SOURCE + '/' + file
            self.drive.records[source] = Entry(source, f'episode-{episode}', size=1000, modified='1')
        index = self.root / 'nova-index'
        index.mkdir()
        self.strm.nova_index = index
        config = self.settings.model_copy(update={'emby_notify': True, 'notify_target': 'novaemby',
                                                  'emby_url': 'http://nova:8098', 'emby_token': 'test-key',
                                                  'emby_root': '/nova-strm', 'emby_delay': 0})
        self.strm.save(config, self.plan)
        with patch('app.strm.StrmMetadata.describe',
                   new=AsyncMock(return_value=(b'<episodedetails/>', b'<tvshow/>', {}))):
            run = await self.scan()
        self.assertEqual((run['state'], run['generated'], run['probe_bytes']), ('done', 3, 0))
        self.assertTrue((self.out / show / 'tvshow.nfo').is_file())
        for file in files:
            self.assertTrue((self.out / file).with_suffix('.strm').is_file())
        self.assertFalse(list(self.out.rglob('*-mediainfo.json')))

        plan = self.strm.plan(self.plan)
        await self.strm.notify(self.plan, plan)
        self.assertFalse(any(r.method == 'POST' for r in self.requests))
        self.assertFalse(list(index.iterdir()))
        states = self.strm.status(self.plan)['items']
        self.assertTrue(all('只读' in item['notice_status'] for item in states if item['source'].endswith(tuple(files))))
        for file in files:
            self.strm.update(self.plan, SOURCE + '/' + file, notice_due=time.time())

        self.nova_readonly = True
        self.nova_response = 409
        self.requests.clear()
        alias = index / Path(show).name
        with patch.object(self.strm, 'nova_alias', return_value=alias.as_posix()) as indexer:
            await self.strm.notify(self.plan, plan)
        self.assertEqual(indexer.call_args.args[2], '/nova-strm/' + show)
        post, = [r for r in self.requests if r.method == 'POST']
        self.assertEqual(json.loads(post.content), {'paths': [alias.as_posix()]})
        self.assertEqual(post.url.params['mode'], 'full')
        waiting = self.store.rows('SELECT notice_due FROM strm_items WHERE plan_id=? AND notice_due IS NOT NULL', (self.plan,))
        self.assertEqual(len(waiting), 2)
        self.assertTrue(all(row['notice_due'] > time.time() for row in waiting))

        self.nova_response = 202
        self.requests.clear()
        for file in files:
            self.strm.update(self.plan, SOURCE + '/' + file, notice_due=time.time())
        with patch.object(self.strm, 'nova_alias', return_value=alias.as_posix()):
            await self.strm.notify(self.plan, plan)
        post, = [r for r in self.requests if r.method == 'POST']
        self.assertEqual(json.loads(post.content), {'paths': [alias.as_posix()]})
        self.assertEqual((await self.scan())['unchanged'], 3)
        self.assertFalse(self.store.rows('SELECT 1 FROM strm_items WHERE notice_due IS NOT NULL'))
        self.drive.download_link.assert_not_called()

    async def test_nova_refreshes_only_movie_folder_without_index_or_media_reads(self):
        self.strm.nova_index = None
        self.nova_readonly = True
        self.nova_movie_markers = True
        config = self.settings.model_copy(update={'emby_notify': True, 'notify_target': 'novaemby',
                                                  'emby_url': 'http://nova:8098', 'emby_token': 'test-key',
                                                  'emby_root': '/nova-strm', 'emby_delay': 0})
        self.strm.save(config, self.plan)
        second = SOURCE + '/' + FILE.replace('1080p', '2160p')
        self.drive.records[second] = Entry(second, 'second-version', size=50_000, modified='1')
        run = await self.scan()
        self.assertEqual((run['generated'], run['probe_bytes']), (2, 0))
        plan = self.strm.plan(self.plan)
        await self.strm.notify(self.plan, plan)
        self.assertFalse(any(r.method == 'POST' for r in self.requests))
        self.assertTrue(all('片头检测' in item['notice_status'] for item in self.strm.status(self.plan)['items']))

        self.nova_movie_markers = False
        for source in (SOURCE + '/' + FILE, second):
            self.strm.update(self.plan, source, notice_due=time.time())
        await self.strm.notify(self.plan, plan)
        post, = [r for r in self.requests if r.method == 'POST']
        self.assertEqual(post.url.path, '/api/v1/admin/libraries/43/scan')
        self.assertEqual(json.loads(post.content), {'paths': ['/nova-strm/' + MOVIE]})
        self.assertTrue(all(item['notice_status'] == 'NovaEmby 已接收电影刷新' for item in self.strm.status(self.plan)['items']))
        self.assertFalse(self.store.rows('SELECT 1 FROM strm_items WHERE notice_due IS NOT NULL'))
        self.assertFalse(list(self.out.rglob('*-mediainfo.json')))
        self.drive.download_link.assert_not_called()

    async def test_nova_skips_a_movie_folder_that_is_the_library_root(self):
        self.nova_readonly = True
        self.nova_movie_root = '/nova-strm/' + MOVIE
        self.strm.save(self.settings.model_copy(update={'emby_notify': True, 'notify_target': 'novaemby',
                                                        'emby_url': 'http://nova:8098', 'emby_token': 'test-key',
                                                        'emby_root': '/nova-strm', 'emby_delay': 0}), self.plan)
        await self.scan()
        await self.strm.notify(self.plan, self.strm.plan(self.plan))
        self.assertFalse(any(r.method == 'POST' for r in self.requests))
        self.assertIn('找不到唯一', self.strm.status(self.plan)['items'][0]['notice_status'])

    async def test_budget_request_keeps_signed_link_inside_supported_cdn(self):
        link = cd2_wire.DownloadUrlPathInfo(directUrl='https://a.guangyacdn.com/video?token=test', userAgent='CD2',
                                            additionalHeaders={'Host': 'unrelated', 'Range': 'bytes=0-', 'Referer': 'example'})
        payload = Probe.request(link, 123, 5 * MIB)
        self.assertEqual(payload['Headers'], {'user-agent': 'CD2', 'referer': 'example'})
        link.directUrl = 'https://guangyacdn.com.other.example/video'
        with self.assertRaises(ValueError):
            Probe.request(link, 123, 5 * MIB)

    async def test_om_warms_from_existing_artifacts_and_reuses_a_renamed_optical_file(self):
        self.strm.probe = SimpleNamespace(available=lambda: True, read=AsyncMock(return_value=ProbeResult({
            'state': 'ok', 'bytes': 32768, 'container': {'Name': 'matroska'}, 'ticks': 100_000_000,
            'tracks': [{'type': 'Video', 'codec': 'h264', 'width': 1920, 'height': 1080},
                       {'type': 'Audio', 'codec': 'aac', 'channels': 2}]})))
        self.strm.save(self.settings.model_copy(update={'probe': True}), self.plan)
        initial = await self.scan()
        self.assertEqual(initial['probe_bytes'], 32768)
        self.assertEqual(self.strm.om.page(1)['total'], 0)
        source = SOURCE + '/' + FILE
        hash_ref = (3, 'a' * 40)
        entry = replace(self.drive.records[source], optical_hash=hash_ref)
        self.drive.records[source] = entry
        requests = len(self.requests)

        reused_existing = await self.scan()
        self.assertEqual((reused_existing['unchanged'], reused_existing['probe_bytes']), (1, 0))
        self.assertEqual(len(self.requests), requests)
        listing = self.strm.om.page(1)
        self.assertEqual(listing['total'], 1)
        self.assertEqual(set(listing['items'][0]['assets']), {'nfo', 'mediainfo', 'poster', 'fanart', 'logo'})

        new_file = MOVIE + '/重新命名.mkv'
        relocated = SOURCE + '/' + new_file
        self.drive.records[relocated] = replace(entry, path=relocated, id='second', modified='new')
        self.plan = self.strm.save(self.settings.model_copy(update={'output': 'regenerated', 'mount': '/另一容器/光鸭', 'probe': True}))
        run = await self.scan(paths=(relocated,))
        self.assertEqual((run['generated'], run['om_hits'], run['probe_bytes']), (1, 1, 0))
        self.assertEqual(len(self.requests), requests)
        self.strm.probe.read.assert_awaited_once()
        reads = self.store.rows('SELECT run_id,cd2_address,source,bytes,media_kind FROM strm_onemedia_reads')
        self.assertEqual(reads, [{'run_id': initial['id'], 'cd2_address': self.drive.address, 'source': source,
                                  'bytes': 32768, 'media_kind': 'movie'}])
        out = self.root / 'strm/regenerated' / MOVIE
        self.assertEqual((out / '重新命名.strm').read_text(encoding='utf-8').strip(), '/另一容器/光鸭/' + new_file)
        self.assertTrue((out / '重新命名-mediainfo.json').is_file())
        self.assertEqual((out / 'fanart.jpg').read_bytes(), (self.out / MOVIE / 'fanart.jpg').read_bytes())
        self.assertEqual(self.strm.om.page(1)['hits'], 1)
        key = (*hash_ref, entry.size, '["movie",123,null,[]]')
        self.assertIsNotNone(self.strm.om.lookup(key))
        self.assertIsNone(self.strm.om.lookup((2, *key[1:])))
        self.assertIsNone(self.strm.om.lookup((*key[:2], entry.size + 1, key[3])))

    def test_cd2_accepts_pikpak_sha1_for_optical_files_only(self):
        file = cd2_wire.CloudDriveFile(id='test', name='样例.mkv', fileType=cd2_wire.CloudDriveFile.File,
                                     size=4096, CloudAPI=cd2_wire.CloudAPI(name='光鸭云盘'), fileHashes={3: 'B' * 40})
        self.assertEqual(CD2.entry(file, '/挂载别名/样例.mkv').optical_hash, (3, 'b' * 40))
        file.CloudAPI.name = '其他网盘'
        self.assertIsNone(CD2.entry(file, '/其他网盘/样例.mkv').optical_hash)

    async def test_complete_probe_fits_p2_before_optional_raw_head(self):
        from app.playback_ranges import HEAD, PlaybackRanges
        from app.strm_metadata import complete_probe
        from tests.test_p2 import el, font, movie

        data = movie(padding=3*MIB, first=font()+bytes(1840*1024),
                     extra=el('ec', bytes(MIB)) + el('1c53bb6b', bytes(4096)))
        key = (2, hashlib.sha1(data).hexdigest())
        proof, spans = complete_probe(data, key, '"v1"', None)
        self.assertEqual(spans, [(0, data[:HEAD], '"v1"')])
        self.assertLess(2*MIB-HEAD, len(proof.prefix))
        self.assertLessEqual(len(proof.prefix), 2*MIB)
        cache = self.strm.playback_ranges = PlaybackRanges(self.root/'startup-test.sqlite3')
        cache.configure(2)
        self.store.set('nova_play_router', {'enabled': True})
        self.store.set('nova_cd2_compat', {'enabled': True})
        self.strm.probe = SimpleNamespace(available=lambda: True, read=AsyncMock(return_value=ProbeResult({
            'state': 'ok', 'bytes': len(data), 'container': {'Name': 'matroska'}, 'ticks': 100_000_000,
            'tracks': [{'type': 'Video', 'codec': 'hevc', 'width': 3840, 'height': 2160}]}, tuple(spans), proof)))
        source = SOURCE + '/' + FILE
        self.drive.records[source] = replace(self.drive.records[source], optical_hash=key, size=len(data))
        self.strm.save(self.settings.model_copy(update={'probe': True}), self.plan)
        self.assertEqual((await self.scan())['generated'], 1)
        self.strm.probe.read.assert_awaited_once()
        item, = cache.page(self.strm.om, 1, startup_only=True)['items']
        self.assertEqual(item['analysis']['reason'], 'verified')
        self.assertEqual(cache.summary()['bytes'], len(proof.prefix))
        cache.bind('movie', key, len(data), native=True)
        signature = hashlib.sha256(b'movie').hexdigest()
        self.assertEqual(cache.p2(signature).prefix, proof.prefix)
        self.assertIsNone(cache.read(signature, 0, 1))

    async def test_strm_records_verified_mkv_offsets_without_exporting_them_to_emby(self):
        from app.playback_ranges import ByteSpan, PlaybackRanges
        from app.mkv_p2 import Analysis
        self.strm.playback_ranges = PlaybackRanges(self.root/'startup-test.sqlite3')
        first = 57_568_416
        layout = dict(attachmentOffset=6896, attachmentBytes=57_561_512, attachmentEnd=first, clusterOffset=first)
        analysis = dict(layout, format='MKV', state='unverified', reason='dependencies')
        self.strm.probe = SimpleNamespace(available=lambda: True, read=AsyncMock(return_value=ProbeResult({
            'state': 'ok', 'bytes': 32768, 'container': {'Name': 'matroska'}, 'ticks': 100_000_000,
            'tracks': [{'type': 'Video', 'codec': 'hevc', 'width': 3840, 'height': 2160}],
            'mkvLayout': layout},
            (ByteSpan(0, b'head', ''), ByteSpan(first, bytes.fromhex('1f43b675'), '')), Analysis(analysis))))
        source = SOURCE + '/' + FILE
        hash_ref = (3, 'c' * 40)
        self.drive.records[source] = replace(self.drive.records[source], optical_hash=hash_ref, size=88_000_000)
        self.strm.save(self.settings.model_copy(update={'probe': True}), self.plan)
        result = await self.scan()
        self.assertEqual(result['generated'], 1)
        row, = self.strm.om.page(1, startup=self.strm.playback_ranges.catalog())['items']
        self.assertEqual(row['mkv_layout'], layout)
        self.assertEqual(row['startup']['cluster_bytes'], 4)
        item, = self.strm.playback_ranges.page(self.strm.om, 1, startup_only=True)['items']
        self.assertEqual(item['analysis'], analysis)
        self.assertNotIn('analysis', row)
        self.assertNotIn(b'clusterOffset', self.strm.om.lookup_mediainfo(*hash_ref, row['size']))

    async def test_shenyi_export_without_probe_or_promotion_to_primary(self):
        from test_om_media import sample, encoded
        source = SOURCE + '/' + FILE
        entry = replace(self.drive.records[source], optical_hash=(2, 'e' * 40))
        self.drive.records[source] = entry
        raw = sample()
        raw[0]['MediaSourceInfo']['Size'] = entry.size
        fp = (*entry.optical_hash, entry.size)
        om = self.strm.om
        self.assertTrue(om.import_shenyi(*fp, encoded(raw)))
        self.strm.probe = SimpleNamespace(available=lambda: True, read=AsyncMock())
        self.strm.save(self.settings.model_copy(update={'probe': True}), self.plan)
        result = await self.scan()
        self.assertEqual((result['generated'], result['probe_bytes']), (1, 0))
        self.strm.probe.read.assert_not_awaited()
        video = self.out / FILE
        self.assertEqual(video.with_name(video.stem + '-mediainfo.json').read_bytes(), om.lookup_mediainfo(*fp))
        self.assertNotIn('mediainfo', om.lookup(om.stored_key(*fp)))

    async def test_reuses_cached_mediainfo_after_identity_change_without_probing_cloud(self):
        self.strm.probe = SimpleNamespace(available=lambda: True, read=AsyncMock(return_value=ProbeResult({
            'state': 'ok', 'bytes': 32768, 'container': {'Name': 'matroska'}, 'ticks': 100_000_000,
            'tracks': [{'type': 'Video', 'codec': 'hevc', 'width': 3840, 'height': 2160, 'bitDepth': 10},
                       {'type': 'Audio', 'codec': 'aac', 'channels': 6}]})))
        source = SOURCE + '/' + FILE
        hash_ref = (3, 'c' * 40)
        self.drive.records[source] = replace(self.drive.records[source], optical_hash=hash_ref)
        self.strm.save(self.settings.model_copy(update={'probe': True, 'probe_mib': 10}), self.plan)
        first_run = await self.scan()
        self.assertEqual(first_run['probe_bytes'], 32768)
        self.assertEqual(self.strm.probe.read.await_args.args[-1], 10)

        # Simulate same video file re-identified under a different TMDB id (identity changes, sha1+size unchanged)
        other_movie = '电影/另一作品 (2025) [tmdbid-456]'
        other_file = other_movie + '/作品.4K.mkv'
        other_source = SOURCE + '/' + other_file
        self.drive.records[SOURCE + '/' + other_movie] = Entry(SOURCE + '/' + other_movie, 'dir-456', directory=True)
        self.drive.records[other_source] = replace(self.drive.records[source], path=other_source, id='file-456')
        with patch('app.strm.StrmMetadata.describe',
                   new=AsyncMock(return_value=(b'<movie><title>Other</title></movie>', None, {}))):
            second_run = await self.scan(paths=(other_source,))
        self.assertEqual((second_run['generated'], second_run['probe_bytes']), (1, 0))
        self.strm.probe.read.assert_awaited_once()
        sidecar = (self.out / other_file).with_name('作品.4K-mediainfo.json')
        self.assertTrue(sidecar.is_file())

    def test_mediainfo_supports_video_only_and_enriches_stream_fields(self):
        raw = mediainfo({
            'container': {'Name': 'mp4'}, 'ticks': 100_000_000,
            'tracks': [{'type': 'Video', 'codec': 'h265', 'width': 1920, 'height': 1080, 'bitDepth': 10}],
        }, 50_000_000)
        self.assertIsNotNone(raw)
        entry, = json.loads(raw)
        video_stream = entry['MediaSourceInfo']['MediaStreams'][0]
        self.assertEqual(video_stream['AspectRatio'], '16:9')
        self.assertTrue(video_stream['IsDefault'])
        self.assertIn('1080p', video_stream['DisplayTitle'])

        with_audio = mediainfo({
            'container': 'matroska', 'ticks': 100_000_000,
            'tracks': [{'type': 'Video', 'codec': 'hevc', 'width': 3840, 'height': 2160},
                       {'type': 'Audio', 'codec': 'eac3', 'channels': 6, 'language': 'chi'}],
        }, 80_000_000)
        audio_stream = json.loads(with_audio)[0]['MediaSourceInfo']['MediaStreams'][1]
        self.assertEqual(audio_stream['ChannelLayout'], '5.1')
        self.assertTrue(audio_stream['IsDefault'])

    def test_mediainfo_maps_hdr_codec_tags_disposition_and_chapters(self):
        raw = mediainfo({
            'container': 'matroska',
            'ticks': 72_000_000_000,
            'tracks': [
                {
                    'type': 'Video', 'codec': 'Hevc', 'codecTag': 'V_MPEGH/ISO/HEVC',
                    'title': 'Main Video', 'width': 3840, 'height': 2160, 'fps': 23.976,
                    'profile': 'Main 10', 'level': 153, 'bitDepth': 10, 'chroma': 'Yuv420',
                    'isInterlaced': False, 'sarWidth': 1, 'sarHeight': 1, 'bitRate': 18_500_000,
                    'color': {'primaries': 9, 'transfer': 16, 'matrix': 9, 'fullRange': False},
                    'isDefault': True, 'isForced': False, 'isHearingImpaired': False,
                },
                {
                    'type': 'Audio', 'codec': 'Unknown', 'codecTag': 'A_TRUEHD',
                    'title': 'Atmos 7.1', 'channels': 8, 'sampleRate': 48000, 'language': 'eng',
                    'isDefault': False, 'isForced': False, 'isHearingImpaired': False,
                },
                {
                    'type': 'Audio', 'codec': 'Unknown', 'codecTag': 'A_DTS',
                    'title': '国语配音', 'channels': 6, 'sampleRate': 48000, 'language': 'chi',
                    'isDefault': True, 'isForced': False, 'isHearingImpaired': False,
                },
                {
                    'type': 'Subtitle', 'codec': 'Unknown', 'codecTag': 'S_HDMV/PGS',
                    'title': '简体特效', 'language': 'chi',
                    'isDefault': False, 'isForced': True, 'isHearingImpaired': True,
                },
                {
                    'type': 'Subtitle', 'codec': 'Unknown', 'codecTag': 'S_TEXT/ASS',
                    'language': 'jpn',
                },
            ],
            'chapters': [
                {'startTicks': 0, 'title': 'Opening'},
                {'startTicks': 1_200_000_000, 'title': ''},
            ],
        }, 12_000_000_000)
        self.assertIsNotNone(raw)
        entry, = json.loads(raw)
        streams = entry['MediaSourceInfo']['MediaStreams']
        self.assertEqual(len(streams), 5)

        video = streams[0]
        self.assertEqual(video['Title'], 'Main Video')
        self.assertEqual(video['CodecTag'], 'V_MPEGH/ISO/HEVC')
        self.assertEqual(video['Level'], 153)
        self.assertEqual(video['PixelFormat'], 'yuv420p10le')
        self.assertFalse(video['IsInterlaced'])
        self.assertEqual(video['BitRate'], 18_500_000)
        self.assertEqual(video['ColorPrimaries'], 'bt2020')
        self.assertEqual(video['ColorTransfer'], 'smpte2084')
        self.assertEqual(video['ColorSpace'], 'bt2020nc')
        self.assertEqual(video['ColorRange'], 'tv')
        self.assertEqual(video['VideoRange'], 'HDR')
        self.assertEqual(video['VideoRangeType'], 'HDR10')
        self.assertEqual(video['DisplayTitle'], '2160p HEVC HDR10 10bit')

        truehd, dts, pgs, ass = streams[1], streams[2], streams[3], streams[4]
        self.assertEqual(truehd['Codec'], 'truehd')
        self.assertEqual(truehd['ChannelLayout'], '7.1')
        self.assertNotIn('IsDefault', truehd)
        self.assertEqual(dts['Codec'], 'dts')
        self.assertEqual(dts['Title'], '国语配音')
        self.assertTrue(dts['IsDefault'])
        self.assertEqual(pgs['Codec'], 'pgssub')
        self.assertTrue(pgs['IsForced'])
        self.assertTrue(pgs['IsHearingImpaired'])
        self.assertEqual(ass['Codec'], 'ass')

        self.assertEqual(entry['Chapters'], [
            {'StartPositionTicks': 0, 'Name': 'Opening'},
            {'StartPositionTicks': 1_200_000_000, 'Name': 'Chapter 2'},
        ])

        # HLG + non-square SAR check
        hlg_raw = mediainfo({
            'container': 'mp4', 'ticks': 10_000_000,
            'tracks': [{
                'type': 'Video', 'codec': 'Hevc', 'width': 1440, 'height': 1080,
                'sarWidth': 4, 'sarHeight': 3, 'bitDepth': 10, 'chroma': 'Yuv422',
                'color': {'primaries': 9, 'transfer': 18, 'matrix': 9, 'fullRange': True},
            }],
        }, 10_000_000)
        hlg_video = json.loads(hlg_raw)[0]['MediaSourceInfo']['MediaStreams'][0]
        self.assertEqual(hlg_video['AspectRatio'], '16:9')
        self.assertEqual(hlg_video['PixelFormat'], 'yuv422p10le')
        self.assertEqual(hlg_video['ColorRange'], 'pc')
        self.assertEqual(hlg_video['VideoRange'], 'HDR')
        self.assertEqual(hlg_video['VideoRangeType'], 'HLG')
        self.assertEqual(hlg_video['DisplayTitle'], '1080p HEVC HLG 10bit')

    def test_mediainfo_filters_referenced_chapter_track_without_renumbering_subtitles(self):
        result = mediainfo({
            'container': 'mp4', 'ticks': 20_000_000,
            'tracks': [
                {'type': 'Video', 'codec': 'h264', 'width': 320, 'height': 180},
                {'type': 'Subtitle', 'codec': 'Tx3g', 'codecTag': 'text', 'isChapterTrack': True},
                {'type': 'Subtitle', 'codec': 'Tx3g', 'codecTag': 'text', 'title': 'Dialogue', 'isForced': True},
                {'type': 'Audio', 'codec': 'aac', 'isDefault': True},
            ],
            'chapters': [{'startTicks': 0, 'title': 'Opening'}],
        }, 100_000)
        entry, = json.loads(result)
        streams = entry['MediaSourceInfo']['MediaStreams']
        self.assertEqual([stream['Index'] for stream in streams], [0, 2, 3])
        self.assertEqual(streams[1]['Codec'], 'tx3g')
        self.assertEqual(streams[1]['Title'], 'Dialogue')
        self.assertTrue(streams[1]['IsForced'])
        self.assertEqual(entry['Chapters'], [{'StartPositionTicks': 0, 'Name': 'Opening'}])

    async def test_downloads_multi_format_subtitles_and_syncs_updates_and_prune(self):
        sub_dir = SOURCE + '/' + MOVIE
        sub_contents = {
            sub_dir + '/作品.1080p.srt': b'1\n00:00:01,000 --> 00:00:02,000\nHello\n',
            sub_dir + '/作品.1080p.zh-CN.ass': b'[Script Info]\nTitle: CN\n',
            sub_dir + '/作品.1080p.sup': b'\x50\x47\x00\x01binary-pgs-subtitle',
            sub_dir + '/作品.1080p.vtt': b'WEBVTT\n\n00:00:01.000 --> 00:00:02.000\nHi\n',
        }
        for idx, (path, data) in enumerate(sub_contents.items(), 1):
            self.drive.records[path] = Entry(path, f'sub-{idx}', size=len(data), modified='m1')

        downloads = []

        async def fake_download_link(path):
            downloads.append(path)
            return SimpleNamespace(
                directUrl=f'https://cdn.example.test/dl/{Path(path).name}',
                downloadUrlPath='',
                additionalHeaders={'Referer': 'https://www.guangyapan.com/'},
                userAgent='TestAgent/1.0',
            )

        self.drive.download_link = AsyncMock(side_effect=fake_download_link)
        by_name = {Path(p).name: data for p, data in sub_contents.items()}
        base_upstream = self.upstream

        def upstream_with_subs(request):
            if request.url.host == 'cdn.example.test':
                name = request.url.path.rsplit('/', 1)[-1]
                if name in by_name:
                    return httpx.Response(200, content=by_name[name])
                return httpx.Response(404)
            return base_upstream(request)

        await self.strm.http.aclose()
        self.strm.http = httpx.AsyncClient(transport=httpx.MockTransport(upstream_with_subs))

        # 1. Initial scan downloads all multi-format subtitles to local STRM folder
        run1 = await self.scan()
        self.assertEqual(run1['generated'], 1)
        for path, data in sub_contents.items():
            local_sub = self.out / path[len(SOURCE) + 1:]
            self.assertTrue(local_sub.is_file(), f'missing {local_sub}')
            self.assertEqual(local_sub.read_bytes(), data)
        self.assertEqual(len(downloads), 4)

        # 2. Second scan with no changes downloads 0 subtitles
        run2 = await self.scan()
        self.assertEqual(run2['unchanged'], 1)
        self.assertEqual(len(downloads), 4)

        # 3. Add a new .ssa subtitle and remove .vtt in archive -> queue() enqueues parent dir & syncs incrementally
        new_sub = sub_dir + '/作品.1080p.eng.ssa'
        by_name['作品.1080p.eng.ssa'] = b'[Script Info]\nTitle: EN\n'
        self.drive.records[new_sub] = Entry(new_sub, 'sub-5', size=len(by_name['作品.1080p.eng.ssa']), modified='m2')
        del self.drive.records[sub_dir + '/作品.1080p.vtt']
        self.strm.queue(self.plan, SOURCE, SimpleNamespace(path=new_sub, newPath='', isDirectory=False), 10)
        self.assertIn(sub_dir, self.strm.pending[self.plan])

        run3 = await self.scan(paths=(sub_dir,))
        self.assertEqual(run3['generated'], 1)
        self.assertEqual(len(downloads), 5)
        self.assertTrue((self.out / MOVIE / '作品.1080p.eng.ssa').is_file())
        self.assertFalse((self.out / MOVIE / '作品.1080p.vtt').exists())

        # 4. Deleting the video prunes .strm AND all owned local subtitles
        del self.drive.records[SOURCE + '/' + FILE]
        run4 = await self.scan()
        self.assertEqual(run4['removed'], 1)
        self.assertFalse((self.out / STREAM).exists())
        self.assertFalse((self.out / MOVIE / '作品.1080p.srt').exists())
        self.assertFalse((self.out / MOVIE / '作品.1080p.zh-CN.ass').exists())
        self.assertFalse((self.out / MOVIE / '作品.1080p.sup').exists())
        self.assertFalse((self.out / MOVIE / '作品.1080p.eng.ssa').exists())

    async def test_replacement_transfers_artifacts_before_prune_even_for_file_push(self):
        await self.scan()
        old = SOURCE + '/' + FILE
        new = old[:-3] + 'mp4'
        self.drive.records[new] = replace(self.drive.records.pop(old), path=new, id='new')
        run = await self.scan(paths=(new, old))
        self.assertEqual((run['generated'], run['removed'], run['issues']), (1, 0, 0))
        self.assertEqual((self.out / STREAM).read_text(encoding='utf8').strip(), MOUNT + '/' + FILE[:-3] + 'mp4')
        self.assertTrue((self.out / STREAM).with_suffix('.nfo').is_file())
        self.assertEqual(self.strm.status()['stats']['total'], 1)
        self.assertEqual((await self.scan())['unchanged'], 1)
        # Even if the old pointer was lost, the sidecar must survive pruning.
        (self.out / STREAM).unlink()
        self.drive.records[old] = replace(self.drive.records.pop(new), path=old, id='back')
        run = await self.scan()
        self.assertEqual((run['generated'], run['removed'], run['issues']), (1, 0, 0))
        self.assertEqual((self.out / STREAM).read_text(encoding='utf8').strip(), MOUNT + '/' + FILE)
        self.assertTrue((self.out / STREAM).with_suffix('.nfo').is_file())

    async def test_replacement_protects_live_source_and_user_modified_pointer(self):
        await self.scan()
        old = SOURCE + '/' + FILE
        new = old[:-3] + 'mp4'
        self.drive.records[new] = replace(self.drive.records[old], path=new, id='new')
        self.assertEqual((await self.scan())['issues'], 1)
        self.assertEqual((self.out / STREAM).read_text(encoding='utf8').strip(), MOUNT + '/' + FILE)
        del self.drive.records[old]
        (self.out / STREAM).write_bytes(b'custom')
        self.assertEqual((await self.scan())['issues'], 1)
        self.assertEqual((self.out / STREAM).read_bytes(), b'custom')

    async def test_token_cannot_follow_disabled_notification_endpoint_change(self):
        old = self.settings.model_copy(update={
            'notify_target': 'novaemby', 'emby_url': 'http://old', 'emby_root': '/media',
            'emby_token': 'test-token', 'emby_notify': True})
        self.strm.save(old, self.plan)
        switched = old.model_copy(update={'emby_url': 'http://new', 'emby_token': ''})
        with self.assertRaisesRegex(ValueError, '服务已切换'):
            self.strm.save(switched, self.plan)
        self.strm.save(switched.model_copy(update={'emby_notify': False}), self.plan)
        self.assertFalse(self.strm.plan(self.plan)['emby_token'])
        with self.assertRaisesRegex(ValueError, '令牌'):
            self.strm.save(switched, self.plan)

    async def test_manual_retry_after_transient_probe_error(self):
        self.strm.save(self.settings.model_copy(update={'probe': True}), self.plan)
        self.strm.probe = SimpleNamespace(available=lambda: True, read=AsyncMock(side_effect=[
            ProbeResult({'state': 'link_error', 'bytes': 0}),
            ProbeResult({'state': 'ok', 'bytes': 4096, 'container': {'Name': 'mp4'}, 'ticks': 100_000_000,
             'tracks': [{'type': 'Video', 'codec': 'h264', 'width': 1920, 'height': 1080}]}),
        ]))
        self.assertEqual((await self.scan())['generated'], 1)
        self.assertEqual((await self.scan())['probe_bytes'], 4096)
        self.assertTrue((self.out / FILE).with_name('作品.1080p-mediainfo.json').is_file())
        self.assertEqual((await self.scan())['unchanged'], 1)
        self.assertEqual(self.strm.probe.read.await_count, 2)

    async def test_push_probe_transient_backoff_is_bounded(self):
        from app.strm_enrichment import enrich_one
        self.strm.save(self.settings.model_copy(update={'probe': True, 'mode': 'push'}), self.plan)
        self.strm.probe = SimpleNamespace(available=lambda: True,
                                         read=AsyncMock(return_value=ProbeResult({'state': 'timeout', 'bytes': 100})))
        source = SOURCE + '/' + FILE
        now = time.time()
        with patch('app.strm.time.time', side_effect=lambda: now):
            for count, delay in enumerate((60, 300, 1800, 3600, 7200), 1):
                self.strm.start(self.plan, 'push', (source,))
                await self.strm.running
                self.assertEqual(self.strm.probe.read.await_count, min(count - 1, 4))
                self.assertEqual(await enrich_one(self.strm), count <= 4)
                self.assertEqual(self.strm.probe.read.await_count, min(count, 4))
                self.assertNotIn(self.plan, self.strm.pending)
                self.strm.defer_path(self.plan, source, delay=0)
                self.strm.start(self.plan, 'push', (source,))
                await self.strm.running
                self.assertFalse(await enrich_one(self.strm))
                self.assertEqual(self.strm.probe.read.await_count, min(count, 4))
                due = self.store.rows('SELECT probe_due FROM strm_items')[0]['probe_due']
                self.assertEqual(due, now + delay if count < 4 else None)
                now += delay

    async def test_delete_plan_cancels_python_watcher(self):
        watcher = asyncio.create_task(asyncio.Event().wait())
        self.strm.watchers[self.plan] = (watcher, self.strm.plan(self.plan))
        self.strm.delete(self.plan)
        await asyncio.gather(watcher, return_exceptions=True)
        self.assertTrue(watcher.cancelled())
        self.assertFalse(self.strm.watchers)
        self.assertFalse(self.strm.plans())

    async def test_delete_plan_cleans_records_without_touching_local_files(self):
        await self.scan()
        self.assertTrue((self.out / STREAM).is_file())
        self.strm.plan_running = self.plan
        with self.assertRaisesRegex(ValueError, '正在生成'):
            self.strm.delete(self.plan)
        self.strm.plan_running = None

        self.strm.delete(self.plan)
        self.assertEqual(self.strm.plans(), {})
        self.assertEqual(self.store.rows('SELECT * FROM strm_items WHERE plan_id=?', (self.plan,)), [])
        self.assertEqual(self.store.rows('SELECT * FROM strm_runs WHERE plan_id=?', (self.plan,)), [])
        # Local generated STRM file is preserved
        self.assertTrue((self.out / STREAM).is_file())

    def test_deleted_plan_link_cannot_target_a_new_plan(self):
        other = self.strm.save(self.settings.model_copy(update={'output': 'another'}))
        self.strm.delete(other)
        self.strm.delete(self.plan)
        new = self.strm.save(self.settings)
        self.assertGreater(new, other)
        with self.assertRaisesRegex(ValueError, '不存在'):
            self.strm.delete(other)
        self.assertEqual(list(self.strm.plans()), [new])

    async def test_plan_cards_report_actual_schedule_pending_paths_and_scoped_latest_run(self):
        from app.strm_queue import handoff
        self.strm.save(self.settings.model_copy(update={'mode': 'poll', 'poll_minutes': 7}), self.plan)
        await self.scan()
        run = await self.scan()
        other = self.strm.save(self.settings.model_copy(update={
            'mode': 'push', 'output': 'other', 'push_token': 'test-push-secret', 'emby_token': 'test-emby-secret',
        }))
        with self.store.db as db:
            handoff(db, 1, SOURCE + '/' + FILE)
        schedule = dict(self.strm.next_full)
        poll, push = self.strm.status()['plans']
        self.assertEqual(poll['last_run']['id'], run['id'])
        self.assertEqual(poll['last_run']['state'], 'done')
        self.assertEqual(poll['next_full'], run['finished'] + 420)
        self.assertEqual((poll['profile_id'], poll['poll_minutes'], poll['pending_count']), (1, 7, 0))
        self.assertEqual((push['id'], push['push_rescan_enabled'], push['pending_count']), (other, False, 1))
        self.assertIsNone(push['last_run'])
        self.assertIsNone(push['next_full'])
        self.assertNotIn('test-push-secret', str(push))
        self.assertNotIn('test-emby-secret', str(push))
        self.assertEqual(self.strm.next_full, schedule)
        self.strm.delete(other)
        self.assertNotIn(other, self.strm.pending)

    async def test_status_reports_today_month_and_total_strm_counts(self):
        await self.scan()
        st = self.strm.status()
        self.assertEqual(st['stats'], {'today': 1, 'month': 1, 'total': 1})
        self.assertEqual((st['plans'][0]['today'], st['plans'][0]['month'], st['plans'][0]['total']), (1, 1, 1))
        # Backdate item to last year -> today/month become 0 while total stays 1
        self.store.execute('UPDATE strm_items SET updated=? WHERE plan_id=?', (time.time() - 400 * 86400, self.plan))
        st2 = self.strm.status()
        self.assertEqual(st2['stats'], {'today': 0, 'month': 0, 'total': 1})
