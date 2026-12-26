import hashlib
import json
import tempfile
import time
import unittest
from contextlib import asynccontextmanager, contextmanager
from dataclasses import replace
from pathlib import Path
from posixpath import basename, dirname, splitext
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call, patch

import asyncio
import grpc
import httpx

from app import cd2_pb2 as wire
from app.cd2 import (
    CD2, CD2RequestRate, DirectoryPhase, DriveError, Entry, GuangyaRequestQueue, IncompleteDirectory, _GuangyaSendClock,
    cd2_pipeline_pressure, cd2_read_lane, cd2_request_rate, update_cd2_request_qps,
)
from app.cleanup import targets_manifest
from app.cloud import Cloud
from app.directory_clear import DirectoryClear
from app.om_cache import OMCache
from app.om_remote import OMRemote
from app.organizer import Organizer, ScanProgress, ScanRun, ScanStopped, organizer_scope
from app.organizer_discovery import ScanCursor
from app.organizer_lookup import AI_TIMEOUT_REVIEW, LookupError, SeriesIdentities, TMDB, TMDBRequestPool, TMDBUnavailable
from app.organizer_nonmedia import clip_kind
from app.organizer_rules import Review, Rules, filename_quality, name_key, parse_name
from app.store import Store
from app.strm_metadata import StrmMetadata
from app.worker import Worker


RULES = '''
naming:
  - id: standard
    movie:
      folder: "{{title}} ({{year}}) [tmdbid-{{tmdbid}}]"
      file: "{{title}} ({{year}}).{{fileExt}}"
    tv:
      folder: "{{title}} ({{year}}) [tmdbid-{{tmdbid}}]/Season {{season02}}"
      file: "{{title}} - {{seasonEpisode}}.{{fileExt}}"
quality:
  - id: balanced
    min_score_diff: 2
    scoring:
      resolution: {enabled: true, weight: 10, priority: [2160p, 1080p]}
    exclude: {resolutions: [480p]}
mr:
  - pattern: ^Episode
    bind: {tmdb: 241, media: tv}
mp:
  - tmdb: 241
    from: {season: 1, ep: [3, 4]}
    to: {season: 2, ep: [1, 2]}
tmdb_override:
  - {media_type: movie, tmdb_id: 18289, title: 哥斯拉vs碧奥兰蒂}
'''
LOCAL_RULES = '''
mr:
  - pattern: '^第(\\d+)集'
    bind: {tmdb: 241, media: tv, season: 1, episode: "$1"}
'''
SOURCE = '/115open/待整理'
ARCHIVE = '/115open/Media'
RETIRED = '/115open/淘汰'
MOVIE = ARCHIVE + '/电影/哥斯拉vs碧奥兰蒂 (1989) [tmdbid-18289]'


class FakeDrive:
    def __init__(self):
        self.entries = {p: Entry(p, p + '-folder', True, account='test') for p in ('/115open', SOURCE, ARCHIVE, RETIRED)}
        self.writes = []
        self.fail_after = ''
        self.fail_before = ''
        self.rejected = ''

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    def add(self, path, id):
        self.entries[path] = Entry(path, id, size=9000, modified='stamp')

    def add_folder(self, path):
        self.entries[path] = Entry(path, path + '-folder', True)

    async def stat(self, path):
        return self.entries.get(path)

    async def children(self, path, refresh=False):
        if not (path in self.entries and self.entries[path].directory):
            raise DriveError('不存在的目录')
        return [item for p, item in self.entries.items() if dirname(p) == path]

    async def empty_directory(self, path):
        directory = await self.stat(path)
        if directory and directory.directory and not directory.read_only and not await self.children(path, refresh=True):
            return directory
        return None

    async def mkdir(self, parent, name):
        path = parent + '/' + name
        self.writes.append(('mkdir', path))
        self.add_folder(path)
        return True

    def change(self, method, source, dest):
        self.writes.append((method, source, dest))
        if source == self.fail_before:
            raise DriveError('模拟失去回执')
        if source == self.rejected:
            return False
        if dest in self.entries:
            raise AssertionError('重复提交占用的目标')
        self.entries[dest] = replace(self.entries.pop(source), path=dest)
        if source == self.fail_after:
            raise DriveError('模拟移动后超时')
        return True

    async def move(self, source, destination, *, before_send=None):
        if before_send is not None:
            before_send()
        return self.change('move', source, destination + '/' + basename(source))

    async def rename(self, source, name, *, before_send=None):
        if before_send is not None:
            before_send()
        return self.change('rename', source, dirname(source) + '/' + name)


class OrganizerTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.store = Store(Path(self.directory.name))
        self.addCleanup(self.store.db.close)
        self.drive = FakeDrive()
        self.tmdb_calls = []
        self.tmdb = httpx.AsyncClient(transport=httpx.MockTransport(self.tmdb_route))
        self.scan = Organizer(self.store, asyncio.Lock(), drive=lambda *_: self.drive, http=self.tmdb)
        self.addAsyncCleanup(self.scan.close)
        self.store.set('organizer_remote_rules', {'texts': [RULES], 'at': 1})
        self.scan.save({'enabled': True, 'cd2_url': 'http://cd2:19798', 'cd2_token': 'private-cd2',
                        'tmdb_token': 'private-tmdb', 'source': SOURCE, 'archive': ARCHIVE, 'retired': RETIRED})

    async def test_resume_full_scan_skips_confirmed_missing_directories_only(self):
        root = self.drive.entries[SOURCE]
        good = SOURCE + '/good'
        self.drive.add_folder(good)
        self.drive.add(good + '/movie.mkv', 'video')
        gone = [SOURCE + '/' + name for name in ('stale1', 'stale2', 'stale3')]
        pending = [good, *gone]
        cursor = ScanCursor(pending, {root.id}, pending_directory_ids={p: p+'-folder' for p in pending})
        run = ScanRun(self.scan.start(1), 1, cursor=ScanCursor.restore(cursor.snapshot()), resumed=True)
        reads, empty = [], []

        async def children(path, refresh=False):
            reads.append((path, refresh))
            if path in gone:
                raise DriveError('gone', operation='GetSubFiles', grpc_code='NOT_FOUND')
            return await self.drive.children(path, refresh=refresh)

        entries = [e.id async for e in self.scan.walk(SimpleNamespace(children=children), root, run,
                   concurrency=3, on_empty=lambda path, fid: empty.append(path))]
        self.assertEqual(entries, ['video'])
        self.assertEqual(reads.count((SOURCE, True)), 3)
        self.assertFalse(empty)
        self.assertEqual(run.cursor.pending, [])
        self.assertEqual(run.cursor.pending_directory_ids, {})
        self.assertFalse(self.drive.writes)

    async def test_full_scan_preserves_cursor_on_unconfirmed_missing_or_drive_error(self):
        root = self.drive.entries[SOURCE]
        folder = SOURCE + '/still-here'
        self.drive.add_folder(folder)
        for target, code in [(SOURCE, 'NOT_FOUND'), (folder, 'NOT_FOUND'), (folder, 'UNAVAILABLE'),
                             (folder, 'UNAUTHENTICATED')]:
            with self.subTest(target=target, code=code):
                run = ScanRun(1, 1, cursor=ScanCursor([target], {root.id}))
                async def children(path, refresh=False):
                    if path == target:
                        raise DriveError('failure', operation='GetSubFiles', grpc_code=code)
                    return await self.drive.children(path, refresh=refresh)
                with self.assertRaises(DriveError):
                    async for _ in self.scan.walk(SimpleNamespace(children=children), root, run):
                        self.fail('unverified listing')
                self.assertEqual(run.cursor.pending, [target])

    def test_folder_range_and_archive_quality_are_scope_and_identity_specific(self):
        folder = '/光鸭云盘/电影/_%📺'
        video = Entry('/目标/剧.mkv', '42', False, 10, 'v')
        def add(scope, suffix, state, quality, file_id='42', size=10):
            self.store.execute("""INSERT INTO organizer_files
                (scope,source,file_id,size,modified,state,destination,plan,created,updated)
                VALUES (?,?,?,?,'v',?,?,?,0,0)""",
                (scope, folder+suffix, file_id, size, state, video.path, json.dumps({'quality': quality})))
        add('a', '/1.mkv', 'done', 1)
        add('a', '/2.mkv', 'done', 2)
        add('a', '/3.mkv', 'done', 3, size=11)
        add('a', '/4.mkv', 'done', 4, file_id='43')
        add('b', '/5.mkv', 'done', 5)
        add('a', '0/6.mkv', 'waiting', 6)
        add('b', '/7.mkv', 'review', 7)
        self.assertFalse(self.scan.has_unfinished_files('a', folder))
        for state in ('waiting', 'planned', 'moving', 'uncertain', 'review'):
            add('a', '/子目录/'+state, state, 8)
            self.assertTrue(self.scan.has_unfinished_files('a', folder))
            self.store.execute("DELETE FROM organizer_files WHERE scope='a' AND state=?", (state,))
        self.assertEqual(self.scan.recorded_quality('a', video), 2)

    def tmdb_route(self, req):
        self.assertEqual(req.headers.get('Authorization'), 'Bearer private-tmdb')
        self.tmdb_calls.append(str(req.url))
        if req.url.path == '/3/movie/18289':
            return httpx.Response(200, json={'id': 18289, 'title': '哥斯拉对碧奥兰蒂', 'release_date': '1989-01-01'})
        if req.url.path == '/3/search/movie':
            return httpx.Response(200, json={'results': [{'id': 18289, 'title': '哥斯拉vs碧奥兰蒂', 'release_date': '1989-01-01'}]})
        if req.url.path == '/3/search/tv':
            return httpx.Response(200, json={'results': []})
        if req.url.path == '/3/tv/241':
            return httpx.Response(200, json={'id': 241, 'name': '样本剧', 'first_air_date': '2024-01-01'})
        if req.url.path == '/3/tv/241/season/2':
            return httpx.Response(200, json={'episodes': [{'episode_number': 1}, {'episode_number': 2}]})
        return httpx.Response(404)

    async def stabilize(self):
        await self.scan.scan()
        self.store.execute("UPDATE organizer_files SET created=0 WHERE state='waiting'")
        await self.scan.scan()

    async def test_om_miss_with_unconfirmed_move_does_not_publish(self):
        cache = OMCache(Path(self.directory.name) / 'om-cache')
        self.addCleanup(cache.close)
        calls = []

        def miss(req):
            calls.append(req.method)
            return httpx.Response(200, json={'resource': None})

        peer = OMRemote(cache, 'http://example.invalid', 'k' * 32, transport=httpx.MockTransport(miss))
        self.addAsyncCleanup(peer.close)
        self.scan.om_cache = cache
        self.scan.save({'stable_seconds': 0})
        path = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) [tmdbid-18289].mkv'
        self.drive.add(path, 'file-id')
        self.drive.entries[path] = replace(self.drive.entries[path], optical_hash=(3, 'a' * 40))
        self.drive.fail_before = path
        await self.scan.scan()
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files'), [{'state': 'uncertain'}])
        self.assertEqual(peer.progress()['pending'], 0)
        self.assertFalse(await peer.publish_next())
        self.assertEqual(calls, ['GET'])

    async def test_legacy_optical_cache_backfills_known_movie_once_and_then_organizes_without_tmdb(self):
        cache = OMCache(Path(self.directory.name) / 'om-cache')
        self.addCleanup(cache.close)
        self.scan.om_cache = cache
        self.scan.save({'stable_seconds': 0})
        sha1 = 'a' * 40
        size = 9000
        key = (3, sha1, size, '["movie",18289,null,[]]')
        cache.put(key, 'old.strm', {'nfo': b'<movie><title>Godzilla</title></movie>', 'mediainfo': b'{}'})
        legacy_assets = cache.lookup(key)
        first = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) [tmdbid-18289].mkv'
        self.drive.add(first, 'original-file-id')
        self.drive.entries[first] = replace(self.drive.entries[first], optical_hash=(3, sha1))
        await self.scan.scan()
        self.assertEqual([item['state'] for item in self.scan.status()['items']], ['done'])
        self.assertEqual(len(self.tmdb_calls), 1)
        self.assertIn('/movie/18289?', self.tmdb_calls[0])
        self.assertIn('append_to_response=keywords%2Ccredits', self.tmdb_calls[0])
        full = cache.lookup_resource(3, sha1, size)
        self.assertEqual(full['archive_metadata']['title'], '哥斯拉对碧奥兰蒂')
        self.assertEqual(full['assets'], legacy_assets)
        result = self.store.rows('SELECT plan FROM organizer_files WHERE source=?', (first,))[0]
        self.assertNotIn('om_archive', json.loads(result['plan']))

        new_archive = '/115open/再次归档'
        self.drive.add_folder(new_archive)
        self.scan.save({'archive': new_archive})
        second = SOURCE + '/无法从文件名辨认的另一份副本.mkv'
        self.drive.add(second, 'copied-file-id')
        self.drive.entries[second] = replace(self.drive.entries[second], optical_hash=(3, sha1))
        self.tmdb_calls.clear()
        await self.scan.scan()
        records = self.store.rows('SELECT state,destination FROM organizer_files WHERE source=?', (second,))
        self.assertEqual(records[0]['state'], 'done')
        self.assertTrue(records[0]['destination'].startswith(new_archive + '/'))
        learned = self.store.list_name_memory(query='无法从文件名辨认')['items'][0]
        self.assertEqual((learned['source_kind'], learned['level'], learned['verified_count']), ('om', 'L3', 1))
        self.assertEqual(self.tmdb_calls, [])

    async def test_partial_archive_metadata_only_requests_missing_tmdb_detail_parts(self):
        cache = OMCache(Path(self.directory.name) / 'om-cache')
        self.addCleanup(cache.close)
        self.scan.om_cache = cache
        sha1 = 'b' * 40
        key = (3, sha1, 9000, '["movie",18289,null,[]]')
        detail = TMDB.archive_snapshot({'id': 18289, 'title': '哥斯拉对碧奥兰蒂', 'release_date': '1989-01-01'},
                                       ('keywords',))
        cache.record_archive(key, 'legacy.strm', detail)
        entry = Entry(f'{SOURCE}/片名缺失.mkv', 'test-file', size=9000, optical_hash=(3, sha1))
        config = self.scan.config()
        rules = self.scan.rules(config)
        lookup = TMDB(self.tmdb, config, rules, store=self.store)
        recognized = await self.scan.identify_candidate(lookup, rules, config, entry)
        self.assertEqual(recognized.clues.tmdb, 18289)
        self.assertEqual(len(self.tmdb_calls), 1)
        request = httpx.URL(self.tmdb_calls[0])
        self.assertEqual(request.path, '/3/movie/18289')
        self.assertEqual(request.params['append_to_response'], 'credits')
        self.assertEqual(recognized.media['om_archive_metadata']['keywords'], None)
        self.assertIn('credits', recognized.media['om_archive_metadata'])

    async def test_name_memory_api_verifies_edit_and_keeps_multiple_aliases(self):
        from app.main import app

        alias = '異名片源'
        self.store.remember_name(name_key(alias), alias, 'movie', 100, '误识别的片名')
        initial = self.store.list_name_memory()['items'][0]
        transport = httpx.ASGITransport(app=app)
        with patch.object(app.state, 'store', self.store, create=True), patch.object(app.state, 'organizer', self.scan, create=True):
            async with httpx.AsyncClient(transport=transport, base_url='http://test', headers={'X-Sbtg-Client': 'web'}) as client:
                work = {'media_type': 'movie', 'tmdb_id': 18289}
                verified = await client.get('/api/organizer/memory/tmdb', params=work)
                self.assertEqual(verified.json()['title'], '哥斯拉对碧奥兰蒂')
                edit = {'raw_alias': alias, 'expected_version': initial['version'], **work}
                route = f'/api/organizer/memory/{initial["id"]}'
                saved = await client.put(route, json=edit)
                self.assertEqual(saved.status_code, 200, saved.text)
                self.assertEqual(saved.json()['source_kind'], 'manual')
                self.assertEqual((await client.put(route, json=edit)).status_code, 400)
                new_alias = {'raw_alias': '另一种片名', **work}
                self.assertEqual((await client.post('/api/organizer/memory', json=new_alias)).status_code, 200)
                self.assertEqual((await client.post('/api/organizer/memory', json=new_alias)).status_code, 400)
                invalid = await client.post('/api/organizer/memory', json={**new_alias, 'tmdb_id': 999999})
                self.assertEqual(invalid.status_code, 400)
                self.assertEqual((await client.get('/api/organizer/memory', params={'q': '18289'})).json()['total'], 2)

        self.store.remember_name(name_key(alias), alias, 'movie', 100, '误识别的片名')
        self.assertEqual(self.store.name_memory(initial['id'])['tmdb_id'], 18289)
        self.assertIsNone(self.store.recall_name_memory([name_key(alias)], kind_hint='movie', year_hint=2024))
        revisions = self.store.rows('SELECT action,before_value,after_value FROM organizer_name_memory_revisions ORDER BY id')
        self.assertEqual([row['action'] for row in revisions], ['learned', 'corrected', 'added'])
        self.assertEqual(json.loads(revisions[1]['before_value'])['tmdb_id'], 100)
        self.assertEqual({row['raw_alias'] for row in self.store.rows('SELECT * FROM organizer_name_memory_training')},
                         {alias, new_alias['raw_alias']})

        lookup = TMDB(self.tmdb, self.scan.config(), self.scan.rules(self.scan.config()), store=self.store)
        self.tmdb_calls.clear()
        clues, media = await lookup.recognize(Entry(f'{SOURCE}/{alias}.mkv', 'aliased', size=9000))
        self.assertEqual((clues.tmdb, media['memory_hit']['id']), (18289, initial['id']))
        self.assertEqual([httpx.URL(url).path for url in self.tmdb_calls], ['/3/movie/18289'])

    def test_legacy_alias_migration_preserves_corrections_and_quarantines_collisions(self):
        work = dict(title='旧片', original_title='Old', media_type='movie', tmdb_id=123, year=1989)
        row = self.store.save_name_memory('旧别名', '旧别名', work)
        self.store.save_name_memory('旧别名', '旧别名', {**work, 'tmdb_id': 456, 'title': '新片'},
                                    memory_id=row['id'], expected_version=row['version'])
        with self.store.db as db:
            db.execute('DELETE FROM name_rejections')
            db.execute('DELETE FROM name_chars')
            db.execute('DROP VIEW organizer_name_memory_training')
            db.execute('ALTER TABLE organizer_name_memory DROP COLUMN verified_count')
            db.executemany("""INSERT INTO organizer_name_memory
                (alias_key,raw_alias,media_type,tmdb_id,title,hits,created,updated)
                VALUES (?,?,'movie',?,'片名',500,0,0)""",
                [('旧记忆', '旧记忆🐷', 123), ('abc', 'ABC', 111), ('ａｂｃ', 'ＡＢＣ', 222)])
        for _ in range(2):
            migrated = Store(self.directory.name)
            try:
                self.assertTrue(migrated.rejected('旧别名', 'movie', 123))
                self.assertEqual(migrated.recall_name_memory(['旧别名'])['tmdb_id'], 456)
                self.assertIsNone(migrated.recall_name_memory(['旧记忆🐷']))
                self.assertEqual(migrated.title_context('旧记忆🐷')['memory_hints'][0]['level'], 'L3')
                self.assertFalse(migrated.title_context('abc'))
                self.assertEqual(migrated.list_name_memory()['total'], 4)
                self.assertEqual([r['tmdb_id'] for r in migrated.rows('SELECT * FROM organizer_name_memory_training')], [456])
            finally:
                migrated.db.close()

    async def test_alias_context_and_independent_evidence(self):
        from app.name_memory import memory_key, usable_alias
        for value in ('4K', '华语电影', '美国影片', '日韩动漫', 'L-洛奇系列', '最新电影', '2026年新番'):
            self.assertFalse(usable_alias(memory_key(value)), value)
        self.assertTrue(usable_alias(memory_key('F凡人修仙传动漫')))
        self.assertNotEqual(memory_key('DDA🐷崽'), memory_key('DDA🦌崽'))
        sample = dict(raw_alias='甲混写', title='甲作品', original_title='Alpha', media_type='movie',
                      tmdb_id=111, year=2025, source_kind='ai')
        for _ in range(2):
            self.store.learn_alias(sample, 'same-file')
        self.assertIsNone(self.store.recall_name_memory(['甲混写']))
        self.assertEqual(self.store.title_context('甲混写')['memory_hints'][0]['level'], 'L3')
        self.assertFalse(self.store.title_context('甲混写', 'tv'))
        self.assertFalse(self.store.title_context('甲混写', 'movie', 2024))
        self.store.learn_alias(sample, 'other-file')
        self.assertEqual(self.store.recall_name_memory(['甲混写'])['verified_count'], 2)
        self.assertIsNone(self.store.recall_name_memory(['甲混写2']))
        self.assertFalse(self.store.title_context('甲混写2'))
        context = self.store.title_context('甲混寫')
        self.assertEqual(context['memory_hints'][0]['level'], 'L4')
        self.assertEqual(context['restoration_examples'][0]['restored'], '甲作品')
        self.store.learn_alias({**sample, 'tmdb_id': 222}, 'third')
        self.assertIsNone(self.store.recall_name_memory(['甲混写']))
        self.assertFalse(self.store.title_context('甲混写'))

    async def test_rejected_alias_cannot_return_through_ai_or_stale_delete(self):
        work = dict(title='旧片', original_title='Old', media_type='movie', tmdb_id=18289, year=1989)
        row = self.store.save_name_memory('甲混写', '甲混写', work)
        self.store.delete_name_memory(row['id'], row['version'])
        other = self.store.save_name_memory('新映射', '新映射', work)
        with self.assertRaises(ValueError):
            self.store.delete_name_memory(other['id'], row['version'])
        self.assertEqual(self.store.name_memory(other['id'])['version'], other['version'])
        self.store.remember_name('甲混写', '甲混写', 'movie', 18289, '旧片')
        self.assertIsNone(self.store.recall_name_memory(['甲混写']))
        self.assertEqual(self.store.title_context('甲混写')['rejected_candidates'][0]['title'], '旧片')
        lookup = TMDB(self.tmdb, self.scan.config(), self.scan.rules(self.scan.config()), store=self.store)
        with patch.object(lookup, 'match', return_value=('movie', 18289)):
            with self.assertRaisesRegex(Review, '人工否定'):
                await lookup.recognize(Entry(SOURCE + '/甲混写.mkv', 'bad', size=9000))

    async def test_no_learning_before_archive_or_from_classification_folder(self):
        folder = SOURCE + '/华语电影'
        self.drive.add_folder(folder)
        file = folder + '/甲混写 [tmdbid-18289].mkv'
        self.drive.add(file, 'one')
        self.drive.rejected = file
        await self.stabilize()
        self.assertEqual(self.store.list_name_memory()['total'], 0)
        self.drive.rejected = ''
        self.drive.add(folder + '/乙混写 [tmdbid-18289].mkv', 'two')
        await self.stabilize()
        aliases = {m['raw_alias'] for m in self.store.list_name_memory()['items']}
        self.assertEqual(aliases, {'乙混写'})

    async def test_profile_cards_match_review_views_and_exclude_other_profiles(self):
        from app.main import app
        from app.organizer import RETIRE_CONFLICT_ERROR

        other = self.scan.create('另一方案', {}, copy_from=1)
        blank = self.scan.create('空白方案', {})
        for name, profile_id, state, extra in [
            ('识别失败', 1, 'review', {}),
            ('同名', 1, 'review', dict(plan='{}', message=RETIRE_CONFLICT_ERROR)),
            ('已开始移动', 1, 'review', dict(plan='{}', cursor=1, message=RETIRE_CONFLICT_ERROR)),
            ('回执', 1, 'uncertain', dict(review_action='remove')),
            ('已提交', 1, 'waiting', dict(review_action='reprocess')),
            ('已完成', 1, 'done', dict(review_action='reprocess')),
            ('自动完成', 1, 'done', {}),
            ('其他方案', other, 'review', {}),
        ]:
            path = f'{SOURCE}/{name}.mkv'
            self.drive.add(path, name)
            row = self.scan.discover('test', self.drive.entries[path], profile_id)
            self.scan.update(row['id'], state=state, **extra)
        run_id = self.scan.start(1)
        with patch.object(app.state, 'organizer', self.scan, create=True):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
                                         headers={'X-Sbtg-Client': 'web'}) as client:
                response = await client.get('/api/organizer/profiles')
                self.assertEqual(response.status_code, 200)
                self.assertNotIn('private-', response.text)
                overview = response.json()
                profiles = {p['id']: p for p in overview['profiles']}
                self.assertEqual(overview['live']['queued'][0]['run_id'], run_id)
                self.assertTrue(profiles[1]['next_scan'])
                self.assertEqual(profiles[1]['pending_count'], 2)
                self.assertEqual(profiles[1]['receipt_count'], 2)
                self.assertEqual(profiles[other]['pending_count'], 1)
                self.assertEqual(profiles[blank]['pending_count'], 0)
                self.assertEqual(profiles[blank]['receipt_count'], 0)
                self.assertFalse(profiles[other]['enabled'])
                for view, names in [('pending', ['识别失败', '同名']), ('receipts', ['回执', '已开始移动']),
                                    ('history', ['已提交', '已完成'])]:
                    listing = (await client.get(f'/api/organizer/review?profile_id=1&view={view}')).json()
                    self.assertEqual(listing['total'], len(names))
                    self.assertCountEqual([item['source'] for item in listing['items']],
                                          [f'{SOURCE}/{name}.mkv' for name in names])
                    self.assertTrue(all(item['actionable'] == (view == 'pending') for item in listing['items']))
                filtered = (await client.get('/api/organizer/review?profile_id=1&view=pending&q=同名')).json()
                self.assertEqual(filtered['total'], 1)
                self.assertEqual(filtered['pending_count'], 2)
                self.assertEqual((await client.get('/api/organizer/review?profile_id=1')).json()['total'], 6)
                self.assertEqual((await client.get('/api/organizer/review?view=bogus')).status_code, 422)

    async def test_stale_card_cannot_cancel_a_different_run(self):
        first = self.scan.start(1)
        self.scan.stop(1, queued_run_id=first)
        second = self.scan.start(1)
        due = self.scan.profile(1)['next_scan']
        with self.assertRaisesRegex(ValueError, '排队'):
            self.scan.stop(1, queued_run_id=first)
        self.assertEqual(self.scan.live_status()['queued'][0]['run_id'], second)
        self.store.execute("UPDATE organizer_runs SET state='running' WHERE id=?", (second,))
        with self.assertRaisesRegex(ValueError, '排队'):
            self.scan.stop(1, queued_run_id=second)
        self.assertEqual(self.scan.profile(1)['next_scan'], due)

    async def test_review_reprocess_bypasses_completed_history_and_archives_selected_file(self):
        from app.main import app

        self.scan.save({'stable_seconds': 0})
        path = f'{SOURCE}/重新核对 {{tmdb-18289}}.mkv'
        self.drive.add(path, 'reprocess-me')
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        old = self.scan.discover(scope, self.drive.entries[path])
        self.scan.update(old['id'], state='done', destination=f'{ARCHIVE}/历史记录.mkv')
        self.drive.add(f'{ARCHIVE}/历史记录.mkv', 'reprocess-me')
        review = self.scan.discover('prior-scope', self.drive.entries[path])
        self.scan.update(review['id'], state='review', message='请手动核对')
        with patch.object(app.state, 'organizer', self.scan, create=True):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
                                         headers={'X-Sbtg-Client': 'web'}) as client:
                listing = (await client.get('/api/organizer/review')).json()
                row = listing['items'][0]
                self.assertEqual((row['id'], row['actionable']), (review['id'], True))
                body = {'action': 'reprocess', 'expected_updated': row['updated']}
                route = f'/api/organizer/review/{review["id"]}'
                result = await client.post(route, json=body)
                self.assertEqual(result.status_code, 200, result.text)
                self.assertEqual(result.json()['state'], 'waiting')
                self.assertEqual((await client.post(route, json=body)).status_code, 400)

        self.scan.start(1)
        await self.scan.execute_run(self.scan.ready_run())
        rows = {row['id']: row for row in self.store.rows('SELECT * FROM organizer_files')}
        self.assertEqual((rows[review['id']]['state'], rows[review['id']]['review_action']), ('done', 'reprocess'))
        self.assertEqual(rows[old['id']]['state'], 'done')
        self.assertNotEqual(rows[old['id']]['scope'], scope)
        self.assertNotIn(path, self.drive.entries)
        self.assertIn(rows[review['id']]['destination'], self.drive.entries)
        self.assertIn(f'{ARCHIVE}/历史记录.mkv', self.drive.entries)

    async def test_review_remove_rechecks_lost_receipt_without_resending_move(self):
        path = f'{SOURCE}/选中视频.mkv'
        other = f'{SOURCE}/其他视频.mkv'
        self.drive.add(path, 'selected')
        self.drive.add(other, 'other')
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        job = self.scan.discover(scope, self.drive.entries[path])
        self.scan.update(job['id'], state='review')
        record = self.scan.review_records(1, 1, '')['items'][0]
        queued = await self.scan.queue_review_action(job['id'], 1, 'remove', record['updated'])
        self.assertEqual(queued['state'], 'planned')
        self.assertFalse(self.drive.writes)

        def current():
            return self.store.rows('SELECT * FROM organizer_files WHERE id=?', (job['id'],))[0]

        self.drive.fail_after = path
        await self.scan.apply(self.drive, current(), self.scan.config())
        self.assertEqual(current()['state'], 'uncertain')
        with self.assertRaisesRegex(ValueError, '回执待核对'):
            await self.scan.queue_review_action(job['id'], 1, 'reprocess', current()['updated'])
        await self.scan.apply(self.drive, current(), self.scan.config())
        retired = f'{RETIRED}/选中视频.mkv'
        self.assertEqual((current()['state'], current()['destination']), ('retired', retired))
        self.assertEqual([write for write in self.drive.writes if write[0] == 'move'], [('move', path, retired)])
        self.assertIn(other, self.drive.entries)

    async def test_review_remove_only_discards_confirmed_missing_source(self):
        path = f'{SOURCE}/待核实.mkv'
        self.drive.add(path, 'old')
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        row = self.scan.discover(scope, self.drive.entries[path])
        self.scan.update(row['id'], state='review')
        snapshot = self.scan.review_records(1, 1, '')['items'][0]
        args = (row['id'], 1, 'remove', snapshot['updated'])
        with patch.object(self.drive, 'children', side_effect=DriveError('timeout', grpc_code='UNAVAILABLE')):
            with self.assertRaisesRegex(ValueError, '无法核实'):
                await self.scan.queue_review_action(*args)
        del self.drive.entries[path]
        receipt = await self.scan.queue_review_action(*args)
        self.assertEqual(receipt['state'], 'skipped')
        self.assertFalse(self.drive.writes)

    async def test_review_rejects_replaced_source_and_preserves_paused_profile(self):
        path = f'{SOURCE}/后来替换.mkv'
        self.drive.add(path, 'old')
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        row = self.scan.discover(scope, self.drive.entries[path])
        self.scan.update(row['id'], state='review')
        snapshot = self.scan.review_records(1, 1, '')['items'][0]
        self.drive.add(path, 'new')
        with self.assertRaisesRegex(ValueError, '源文件已移动、变化'):
            await self.scan.queue_review_action(row['id'], 1, 'remove', snapshot['updated'])
        self.assertFalse(self.drive.writes)
        self.assertTrue(self.scan.review_records(1, 1, '')['items'][0]['actionable'])
        self.drive.add(path, 'old')
        self.store.execute('UPDATE organizer_profiles SET next_scan=NULL WHERE id=1')
        receipt = await self.scan.queue_review_action(row['id'], 1, 'remove', snapshot['updated'])
        self.assertIn('继续整理后执行', receipt['message'])
        self.assertIsNone(self.scan.profile(1)['next_scan'])

    async def test_split_editions_stop_before_wash_even_with_known_show(self):
        self.scan.save({'stable_seconds': 0, 'wash': True})
        folder = SOURCE + '/样本剧 第2季 [tmdbid-241]'
        self.drive.add_folder(folder)
        for index, label in enumerate(['第1期上', '第1期下', '第1期陪看', '花絮特辑1', 'S02E01（下）']):
            self.drive.add(f'{folder}/2026.12.12-{label}.mp4', str(index))
        with patch.object(self.scan, 'plan', side_effect=AssertionError('must not plan a move')):
            await self.scan.scan()
        rows = self.store.rows('SELECT state,message,plan FROM organizer_files')
        self.assertEqual(len(rows), 5)
        for row in rows:
            self.assertEqual(row['state'], 'review')
            self.assertIn('未参与洗版', row['message'])
            self.assertFalse(row['plan'])
        self.assertEqual(self.drive.writes, [])

    async def test_mixed_title_rules_preserve_raw_input_and_verify_tmdb_episode(self):
        requests = []
        folder = '【Y】ǒu 伱 白勺 Liàn 哥欠 第3季'
        filename = 'S03E05.1080p.mkv'

        def respond(request):
            requests.append(request.url.path)
            if request.url.host == 'ai.local':
                messages = json.loads(request.content)['messages']
                self.assertEqual(json.loads(messages[1]['content']), {
                    'filename': filename, 'directory': folder, 'parent': '待整理',
                    'relative_path': f'{folder}/{filename}',
                    'normalized_path': ['Y ǒu 伱 白勺 Liàn 哥欠 第3季', 'S03E05 1080p'],
                    'size_bytes': 9000,
                })
                for clue in ('白勺→的', '缺首字母', '🐷→猪→主', '完结季只表示进度'):
                    self.assertIn(clue, messages[0]['content'])
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'title': '有你的恋歌', 'en_title': '', 'media_type': 'tv', 'year': None, 'season': 3, 'episodes': [5],
                })}}]})
            if request.url.path == '/3/search/tv':
                if request.url.params.get('query') == '有你的恋歌':
                    return httpx.Response(200, json={'results': [{'id': 42, 'name': '有你的恋歌', 'first_air_date': '2025-01-01'}]})
                return httpx.Response(200, json={'results': []})
            if request.url.path == '/3/tv/42':
                return httpx.Response(200, json={'id': 42, 'name': '有你的恋歌', 'first_air_date': '2025-01-01'})
            if request.url.path == '/3/tv/42/season/3':
                return httpx.Response(200, json={'episodes': [{'episode_number': 5}]})
            return httpx.Response(404)

        self.scan.save_recognition({'ai_providers': [{'url': 'http://ai.local/v1/chat/completions', 'model': 'test'}]})
        config = self.scan.config()
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as http:
            lookup = TMDB(http, config, self.scan.rules(config), store=self.store, preview=True)
            entry = Entry(f'{SOURCE}/{folder}/{filename}', 'mixed', size=9000)
            clues, _ = await lookup.recognize(entry)
        self.assertEqual((clues.tmdb, clues.season, clues.episodes), (42, 3, (5,)))
        self.assertIn('/3/tv/42/season/3', requests)

    async def test_tmdb_coalesces_inflight_across_strm_and_organizer(self):
        started, gate = asyncio.Event(), asyncio.Event()
        calls = []
        async def respond(request):
            calls.append(request.url.path)
            started.set()
            await gate.wait()
            return httpx.Response(200, json={'id': 42})

        pool = TMDBRequestPool()
        config = {'tmdb_token': 'test'}
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            org = TMDB(client, config, None, pool=pool, store=self.store)
            strm = StrmMetadata(client, config, self.store, 1, pool=pool).tmdb
            first = asyncio.create_task(org.request('/movie/42', expected_id=42))
            await started.wait()
            second = asyncio.create_task(strm.request('/movie/42', expected_id=42))
            cancelled = asyncio.create_task(strm.request('/movie/42', expected_id=42))
            await asyncio.sleep(0)
            cancelled.cancel()
            gate.set()
            with self.assertRaises(asyncio.CancelledError):
                await cancelled
            a, b = await asyncio.gather(first, second)
            self.assertEqual(a, b)
            self.assertIsNot(a, b)
            self.assertEqual(len(calls), 1)
            self.assertEqual(len(self.store.rows('SELECT * FROM organizer_lookup_calls')), 1)
            self.assertFalse(pool.inflight)
            await strm.request('/movie/42', expected_id=42, language='en-US')
            self.assertEqual(len(calls), 2)

    async def test_tmdb_cancelled_leader_does_not_abort_waiters(self):
        started = asyncio.Event()
        async def respond(request):
            if not started.is_set():
                started.set()
                await asyncio.Event().wait()
            return httpx.Response(200, json={'id': 42})
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            lookup = TMDB(client, {'tmdb_token': 'test'}, None)
            leader = asyncio.create_task(lookup.request('/tv/42'))
            await started.wait()
            follower = asyncio.create_task(lookup.request('/tv/42'))
            await asyncio.sleep(0)
            leader.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await leader
            self.assertEqual(await asyncio.wait_for(follower, 1), {'id': 42})
            self.assertFalse(lookup.pool.inflight)

    async def test_tmdb_single_flight_failures_not_cached_and_credentials_isolated(self):
        calls = []
        async def respond(request):
            calls.append(request.headers['authorization'])
            await asyncio.sleep(0.01)
            return httpx.Response(503) if request.headers['authorization'] == 'Bearer busy' else httpx.Response(200, json={'id': 42})
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            pool = TMDBRequestPool()
            lookups = [TMDB(client, {'tmdb_token': token}, None, pool=pool) for token in ('busy','busy','other')]
            results = await asyncio.gather(*(o.request('/movie/42') for o in lookups), return_exceptions=True)
            self.assertTrue(all(isinstance(error, LookupError) for error in results[:2]))
            self.assertEqual(results[2], {'id':42})
            self.assertEqual(len(calls), 2)
            with self.assertRaises(LookupError):
                await lookups[0].request('/movie/42')
            self.assertEqual(len(calls), 3)

    async def test_wash_uses_resident_om_and_does_not_handoff_rejected_video(self):
        self.scan.save({'wash': True, 'stable_seconds': 0})
        cache = OMCache(Path(self.directory.name) / 'om-cache')
        self.addCleanup(cache.close)
        self.scan.om_cache = cache
        self.store.execute('INSERT INTO strm_plans(settings) VALUES (?)', (json.dumps(
            dict(profile_id=1, mode='push', source=ARCHIVE, name='库')),))
        old = self.old_movie('现存版本.mkv')
        sha = 'c' * 40
        self.drive.entries[old] = replace(self.drive.entries[old], optical_hash=(3, sha))
        info = {'Size': 9000, 'MediaStreams': [{'Type': 'Video', 'Width': 3840, 'Height': 2160}]}
        cache.put((3, sha, 9000, '["movie",18289,null,[]]'), 'old.strm',
                  {'nfo': b'<movie/>', 'mediainfo': json.dumps([{'MediaSourceInfo': info}]).encode()})
        self.drive.add(SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.mkv', 'new')
        await self.scan.scan()
        item = self.scan.recent_items(1)[0]
        self.assertEqual(item['state'], 'retired', item)
        self.assertTrue(item['om_scored'])
        self.assertIn(old, self.drive.entries)
        self.assertFalse(self.store.rows('SELECT * FROM strm_push_pending'))

    async def test_done_handoff_to_matching_push_only_and_progress_by_identity(self):
        from app.strm_queue import enqueue_paths
        for mode, profile, root in [('push', 1, ARCHIVE), ('manual', 1, ARCHIVE),
                                    ('push', 2, ARCHIVE), ('push', 1, ARCHIVE + '2')]:
            self.store.execute('INSERT INTO strm_plans(settings) VALUES (?)', (json.dumps(
                dict(profile_id=profile, mode=mode, source=root, name='库')),))
        self.scan.save({'stable_seconds': 0})
        self.drive.add(SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'new')
        await self.scan.scan()
        item = self.scan.recent_items(1)[0]
        self.assertEqual(item['state'], 'done')
        self.assertEqual(item['strm'][0]['state'], '已排队')
        dest = item['destination']
        with self.store.db as db:
            enqueue_paths(db, 1, ARCHIVE, [dest], time.time() + 16, event=True)
        self.assertEqual(self.store.rows('SELECT plan_id,path,due FROM strm_push_pending'),
                         [{'plan_id': 1, 'path': dest, 'due': 0}])
        self.store.execute('DELETE FROM strm_push_pending')
        self.store.execute("""INSERT INTO strm_items(plan_id,source,fingerprint,state,updated,om_status,notice_status)
                           VALUES(1,?,?,'done',?,'hit','已接收')""", (dest,json.dumps(['old',9000,'stamp']),time.time()))
        self.assertNotIn('notice', self.scan.recent_items(1)[0]['strm'][0])
        self.store.execute('UPDATE strm_items SET fingerprint=?', (json.dumps(['new',9000,'stamp']),))
        step = self.scan.recent_items(1)[0]['strm'][0]
        self.assertEqual((step['state'],step['om'],step['notice']), ('已生成','hit','已接收'))

    async def test_wash_uses_om_when_resolution_missing_and_blocks_conflicts(self):
        self.scan.save({'wash': True, 'stable_seconds': 0})
        cache = OMCache(Path(self.directory.name) / 'om-cache')
        self.addCleanup(cache.close)
        self.scan.om_cache = cache
        self.old_movie()
        for suffix, expected in [('1080p', 'review'), ('WEB-DL', 'done')]:
            name = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) ' + suffix + '.mkv'
            sha = ('a' if suffix == '1080p' else 'b') * 40
            self.drive.add(name, suffix)
            self.drive.entries[name] = replace(self.drive.entries[name], optical_hash=(3, sha))
            info = {'Size': 9000, 'MediaStreams': [{'Type':'Video','Width':3840,'Height':1600,'Codec':'hevc'}]}
            cache.put((3, sha, 9000, '["movie",18289,null,[]]'), 'old.strm',
                      {'nfo': b'<movie/>', 'mediainfo': json.dumps([{'MediaSourceInfo':info}]).encode()})
            await self.scan.scan()
            item = next(row for row in self.scan.recent_items(1) if row['source'] == name)
            self.assertEqual(item['state'], expected, item)
            if expected == 'review':
                self.assertFalse(self.drive.writes)
            else:
                self.assertTrue(item['om_scored'])

    async def test_tmdb_credentials_rotate_across_clients_and_cache_ignores_credentials(self):
        key = 'abcd' + '1' * 24 + 'fed0'
        bearer = 'eyJh-test-bearer-token-xY98'
        config = {'tmdb_credentials': [{'token': key, 'name': key}, {'token': bearer}]}
        used = []

        def respond(request):
            used.append((request.url.params.get('api_key'), request.headers.get('Authorization')))
            return httpx.Response(200, json={'title': 'Fixture'})

        pool = TMDBRequestPool()
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            organizer = TMDB(client, config, None, pool=pool, store=self.store, preview=True)
            strm = StrmMetadata(client, config, self.store, 1, pool=pool, plan_id=4).tmdb
            await organizer.request('/movie/1')
            await strm.request('/movie/2')
            await organizer.request('/movie/1')
            await strm.request('/movie/2')
            await organizer.request('/movie/3')
        self.assertEqual(used, [(key, None), (None, 'Bearer ' + bearer), (key, None)])
        organizer_calls = self.store.tmdb_calls(profile_id=1)['items']
        strm_calls = self.store.tmdb_calls(strm_plan_id=4)['items']
        self.assertEqual([row['credential_mask'] for row in organizer_calls], ['abcd…fed0', 'abcd…fed0'])
        self.assertEqual([row['credential_mask'] for row in strm_calls], ['eyJh…xY98'])
        self.assertEqual([(row['operation'], row['preview']) for row in organizer_calls],
                         [('/movie/3', 1), ('/movie/1', 1)])
        details = [self.store.organizer_call_detail(row['id']) for row in organizer_calls + strm_calls]
        self.assertNotIn(key, str(details))
        self.assertNotIn(bearer, str(details))

    async def test_tmdb_rate_limit_backoff_is_shared_by_all_credentials(self):
        now = 100.0
        attempts = []
        config = {'tmdb_credentials': [{'token': 'one'}, {'token': 'two'}]}

        async def advance(delay):
            nonlocal now
            now += delay

        def respond(request):
            attempts.append((now, request.headers['Authorization']))
            if request.url.path.endswith('/1'):
                return httpx.Response(429, headers={'Retry-After': '4'})
            return httpx.Response(200, json={'title': 'Fixture'})

        pool = TMDBRequestPool()
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            organizer = TMDB(client, config, None, pool=pool, store=self.store)
            strm = StrmMetadata(client, config, self.store, 1, pool=pool).tmdb
            with (patch('app.organizer_lookup.monotonic', side_effect=lambda: now),
                  patch('app.organizer_lookup.asyncio.sleep', side_effect=advance)):
                with self.assertRaisesRegex(LookupError, '限流'):
                    await organizer.request('/movie/1')
                await strm.request('/movie/2')
        self.assertEqual(attempts, [(100.0, 'Bearer one'), (104.0, 'Bearer two'), (108.0, 'Bearer one')])
        calls = self.store.rows('SELECT state,credential_mask FROM organizer_lookup_calls ORDER BY id')
        self.assertEqual([(row['state'], row['credential_mask']) for row in calls],
                         [('rate_limited', '••••'), ('rate_limited', '••••'), ('success', '••••')])

    async def test_tmdb_skips_rejected_credential_and_retries_temporary_network_error(self):
        config = {'tmdb_credentials': [{'token': 'bad-token'}, {'token': 'valid-token'}]}
        attempts = []

        def respond(request):
            authorization = request.headers['Authorization']
            attempts.append(authorization)
            if authorization == 'Bearer bad-token':
                return httpx.Response(401, text='Invalid bad-token')
            if len(attempts) == 2:
                raise httpx.ConnectError('error with valid-token', request=request)
            return httpx.Response(200, json={'title': 'Fixture'})

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            lookup = TMDB(client, config, None, store=self.store)
            await lookup.request('/movie/1')
            await lookup.request('/movie/2')
        self.assertEqual(attempts, ['Bearer bad-token', 'Bearer valid-token', 'Bearer valid-token', 'Bearer valid-token'])
        calls = self.store.rows('SELECT state,credential_mask,request_payload,response_detail FROM organizer_lookup_calls ORDER BY id')
        self.assertEqual([r['state'] for r in calls], ['http_error', 'network_error', 'success', 'success'])
        self.assertEqual([r['credential_mask'] for r in calls], ['bad-…oken', 'vali…oken', 'vali…oken', 'vali…oken'])
        for token in ('bad-token', 'valid-token'):
            self.assertNotIn(token, str(calls))

    async def test_preview_is_read_only_then_scheduled_scan_moves_and_records(self):
        name = '哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(SOURCE + '/' + name, 'new')
        preview = await self.scan.scan(preview=True)
        self.assertEqual(preview[0]['destination'], MOVIE + '/' + name)
        self.assertEqual(self.drive.writes, [])
        self.assertEqual(self.scan.status()['total'], 0)
        self.assertNotIn('private', str(self.scan.status()))
        await self.stabilize()
        self.assertIn(MOVIE + '/' + name, self.drive.entries)
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        await self.scan.scan()
        self.assertEqual([write[0] for write in self.drive.writes].count('move'), 1)

    async def test_local_rules_override_remote_and_verify_remapped_episode(self):
        self.scan.import_rules(LOCAL_RULES)
        self.scan.save({'categories': 'movie:\n  电影: {}\ntv:\n  电视剧/入库: {tmdb_id: 241}\n'})
        self.drive.add(SOURCE + '/第3集 1080p.mkv', 'new')
        await self.stabilize()
        self.assertIn(ARCHIVE + '/电视剧/入库/样本剧 (2024) [tmdbid-241]/Season 02/第3集 1080p.mkv', self.drive.entries)
        self.assertTrue(any('/tv/241/season/2' in path for path in self.tmdb_calls))

    def old_movie(self, name='现存版本 1080p.mkv', folder=MOVIE):
        self.drive.add_folder(dirname(folder))
        self.drive.add_folder(folder)
        path = folder + '/' + name
        self.drive.add(path, 'old')
        return path

    def native_cloud(self):
        self.store.set('guangya_mount', '/115open')
        self.store.set('cloud_cache_owner', 'owner')
        cloud = Cloud(self.store)
        self.addAsyncCleanup(cloud.http.aclose)
        cloud.operation_lock = self.scan.operation_lock
        self.scan.directory_clear = DirectoryClear(self.store, cloud)
        self.scan.save({'wash': True, 'retired': ''})

        async def listing(url, payload):
            parent = next(e for e in self.drive.entries.values() if e.id == payload['parentId'])
            return [{'fileId': e.id, 'fileName': e.name, 'fileSize': e.size, 'resType': 2 if e.directory else 1}
                    for e in await self.drive.children(parent.path)]

        async def recycle(ids, **kwargs):
            self.assertEqual(kwargs, {'expected_owner': 'owner'})
            for path, entry in list(self.drive.entries.items()):
                if entry.id in ids:
                    del self.drive.entries[path]
            return 'receipt'

        cloud.pages = AsyncMock(side_effect=listing)
        cloud.delete_cleanup_targets = AsyncMock(side_effect=recycle)
        cloud.task = AsyncMock(return_value=True)
        return cloud

    def test_fansub_underscore_episode(self):
        for n in (79, 140, 143):
            clues = parse_name(f'[HuangSubs]Perfect World_{n:03} [1080p AVC AAC]')
            self.assertEqual((clues.title, clues.season, clues.episodes), ('Perfect World', 1, (n,)))
        for stem in ('电影_2021', 'Film_1080', 'Movie_2', 'Video_265 [1080p]', '[Group]Movie_720 [1080p]'):
            self.assertFalse(parse_name(stem).episodes, stem)

    def duplicate_pair(self):
        incoming = SOURCE + '/[HuangSubs]Perfect World_140 [1080p AVC AAC].mkv'
        resident = ARCHIVE + '/完美世界 - S01E140.mkv'
        digest = (3, 'a' * 40)
        for path, fid in ((incoming, 'new'), (resident, 'old')):
            self.drive.entries[path] = Entry(path, fid, size=9000, modified='stamp', optical_hash=digest)
        self.store.execute("""INSERT INTO strm_items(plan_id,source,fingerprint,state,updated,om_hash)
            VALUES(1,?,?,'done',0,?)""", (resident, json.dumps(['old', 9000, 'stamp']), json.dumps(digest)))
        return incoming, resident

    def test_duration_only_from_matching_cached_fingerprint(self):
        incoming, resident = self.duplicate_pair()
        self.store.execute("UPDATE strm_items SET probe_result=?,probe_status='ready' WHERE source=?",
                           (json.dumps({'ticks': 12818150000}), resident))
        entry = self.drive.entries[incoming]
        self.assertEqual(self.scan.cached_duration(entry), 1282)
        self.assertIsNone(self.scan.cached_duration(replace(entry, size=9001)))
        self.assertIsNone(self.scan.cached_duration(replace(entry, optical_hash=(2, 'a'*40))))

    def test_invalid_probe_falls_through_to_local_om(self):
        incoming, _ = self.duplicate_pair()
        self.store.execute("UPDATE strm_items SET probe_result='{',probe_status='ready'")
        with patch.object(self.scan, 'om_cache') as cache:
            cache.lookup_mediainfo.return_value = json.dumps([
                {'MediaSourceInfo': {'Size': 9000, 'RunTimeTicks': 1200000000}}])
            self.assertEqual(self.scan.cached_duration(self.drive.entries[incoming]), 120)

    def test_invalid_probe_does_not_hide_next_matching_export(self):
        incoming, resident = self.duplicate_pair()
        self.store.execute("UPDATE strm_items SET probe_result='[]',probe_status='ready'")
        self.store.execute("""INSERT INTO strm_items(plan_id,source,fingerprint,state,updated,om_hash,probe_status,probe_result)
            SELECT plan_id,source||'.other',fingerprint,state,updated,om_hash,'ready',? FROM strm_items WHERE source=?""",
                           (json.dumps({'ticks': 1200000000}), resident))
        with patch.object(self.scan, 'indexed_exports', return_value=[(resident, 1), (resident+'.other', 1)]):
            self.assertEqual(self.scan.cached_duration(self.drive.entries[incoming]), 120)

    async def test_stale_hint_checked_once_per_plan(self):
        incoming, resident = self.duplicate_pair()
        movie = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.entries[movie] = replace(self.drive.entries.pop(incoming), path=movie)
        self.drive.entries.pop(resident)
        with (patch.object(self.scan, 'indexed_duplicate', wraps=self.scan.indexed_duplicate) as check,
              patch.object(self.scan, 'plan', wraps=self.scan.plan) as plan):
            await self.stabilize()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        self.assertGreater(plan.await_count, 0)
        self.assertEqual(check.await_count, plan.await_count)

    async def test_duplicate_wash_disabled_keeps_source(self):
        incoming, resident = self.duplicate_pair()
        self.scan.save({'wash': False})
        await self.stabilize()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'review')
        self.assertIn(incoming, self.drive.entries)
        self.assertIn(resident, self.drive.entries)
        self.assertFalse(self.tmdb_calls)

    async def queue_manual_group(self, count):
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        ids = [self.discard_candidate(f'manual{n}', scope)[0] for n in range(count)]
        await self.scan.batch_review_action(1, 'remove', ids)
        return ids

    async def test_manual_group_rechecks_changed_identity_and_shares_pending_receipt(self):
        cloud = self.native_cloud()
        await self.queue_manual_group(3)
        path = SOURCE + '/manual2.mp4'
        self.drive.entries[path] = replace(self.drive.entries[path], size=10000)
        cloud.task.return_value = False
        await self.scan.scan()
        self.assertEqual([c.args[0] for c in cloud.delete_cleanup_targets.await_args_list], [['manual0', 'manual1']])
        self.assertIn(path, self.drive.entries)
        cloud.task.reset_mock()
        cloud.task.return_value = True
        await self.scan.scan()
        self.assertEqual(cloud.delete_cleanup_targets.await_count, 1)
        self.assertEqual(cloud.task.await_count, 1)
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='retired'")), 2)

    async def test_tmdb_failure_does_not_drain_manual_removals(self):
        from app.organizer_lookup import TMDBUnavailable
        cloud = self.native_cloud()
        self.scan.save({'stable_seconds': 0})
        await self.queue_manual_group(19)
        self.drive.add(SOURCE + '/movie.mkv', 'other')
        listing = cloud.pages.side_effect

        failed = asyncio.Event()

        async def slow(*args):
            await failed.wait()
            return await listing(*args)

        async def unavailable(*args):
            failed.set()
            raise TMDBUnavailable('TMDB 超时')

        cloud.pages.side_effect = slow
        run_id = self.scan.start(1)
        with patch.object(self.scan, 'identify_candidate', side_effect=unavailable):
            await asyncio.wait_for(self.scan.execute_run(self.scan.ready_run()), 5)
        self.assertTrue(self.store.rows("SELECT 1 FROM organizer_scan_checkpoints WHERE run_id=? AND paused=1", (run_id,)))
        self.assertLessEqual(cloud.delete_cleanup_targets.await_count, 1)
        self.assertGreaterEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='planned'")), 11)

    async def test_music_clip_native_only_and_guarded(self):
        from app.organizer_nonmedia import clip_kind
        cloud = self.native_cloud()
        self.scan.save({'stable_seconds': 0})
        folder = SOURCE + '/Kpop Music Videos Master Bugs! Melon 2160p 4K 1080p'
        self.drive.add_folder(folder)
        path = folder + '/KISS OF LIFE - Shhh (Bugs! 2160p).mp4'
        self.drive.add(path, 'clip')
        entry = self.drive.entries[path]
        for name in ['Show - S02E03 (Bugs! 1080p)', 'Film - MV (2024)', 'Artist - Concert MV', 'Singer - MVP', 'Singer - 1x02 MV',
                     'Artist - Live (tmdbid=44) MV', 'KISS OF LIFE - Shhh']:
            self.assertIsNone(clip_kind(replace(entry, path=folder + '/' + name + '.mp4'), SOURCE, lambda e: None))
        for name, expected in [('Trailer Park Boys', None), ('Film - Official Trailer', '花絮或预告片')]:
            clip = replace(entry, path=SOURCE + '/Trailers/' + name + '.mp4')
            self.assertEqual(clip_kind(clip, SOURCE, lambda e: None), expected)
        master = replace(entry, path=folder + '/Artist - Title (Master 2160p).mp4', size=3 * 1024**3)
        self.assertEqual(clip_kind(master, SOURCE, lambda e: None), '音乐 MV')
        self.assertIsNone(clip_kind(replace(master, size=4 * 1024**3 + 1), SOURCE, lambda e: None))
        self.assertIsNone(clip_kind(replace(master, path=SOURCE + '/Movie/' + master.name), SOURCE, lambda e: None))
        self.assertIsNone(clip_kind(entry, SOURCE, lambda e: 1200))
        self.assertIsNone(clip_kind(replace(entry, path=SOURCE + '/' + entry.name), SOURCE, lambda e: None))
        with patch.object(self.scan, 'identify_candidate') as identify:
            await self.scan.scan()
            identify.assert_not_called()
        self.assertEqual(cloud.delete_cleanup_targets.await_args.args[0], ['clip'])
        self.assertEqual(self.store.rows("SELECT state FROM organizer_files")[0]['state'], 'retired')

    async def test_independent_checks_overlap_and_stall_alert_once(self):
        self.scan.save({'stable_seconds': 0})
        for i in range(4):
            folder = SOURCE + f'/Title-{i}'
            self.drive.add_folder(folder)
            self.drive.add(folder + '/movie.mp4', str(i))
        active = set()
        ready = asyncio.Event()
        release = asyncio.Event()

        async def blocked(lookup, rules, config, entry):
            active.add(entry.id)
            if len(active) == 4:
                ready.set()
            await release.wait()
            raise Review('mock')

        self.scan.start(1)
        with patch.object(self.scan, 'identify_candidate', side_effect=blocked), patch('app.organizer.CHECK_STALL_SECONDS', .02):
            task = asyncio.create_task(self.scan.execute_run(self.scan.ready_run()))
            try:
                await asyncio.wait_for(ready.wait(), 3)
                await asyncio.sleep(.12)
                self.assertEqual(len(self.store.rows("SELECT id FROM organizer_events WHERE message LIKE '%秒未推进%'")), 1)
            finally:
                release.set()
                await asyncio.wait_for(task, 5)

    async def test_clip_batch_does_not_recycle_replaced_sibling(self):
        cloud = self.native_cloud()
        self.scan.save({'stable_seconds': 0})
        folder = SOURCE + '/Music Videos'
        self.drive.add_folder(folder)
        for i in range(4):
            self.drive.add(folder + f'/Singer - Clip{i} (Bugs! 1080p).mp4', str(i))
        original = cloud.pages.side_effect
        path = folder + '/Singer - Clip2 (Bugs! 1080p).mp4'

        async def replaced(*args):
            await asyncio.sleep(.05)
            self.drive.add(path, 'changed')
            return await original(*args)

        cloud.pages.side_effect = replaced
        await self.scan.scan()
        deleted = [fid for c in cloud.delete_cleanup_targets.await_args_list for fid in c.args[0]]
        self.assertEqual(sorted(deleted), ['0', '1', '3'])
        self.assertIn(path, self.drive.entries)

    async def test_backlog_coalesces_missing_trees(self):
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        for i in range(20):
            self.scan.discover(scope, Entry(f'{SOURCE}/gone/s{i}/video.mp4', str(i), size=9000))
        original = self.drive.children
        with patch.object(self.drive, 'children', wraps=original) as listing:
            self.scan.start(1)
            await self.scan.execute_run(self.scan.ready_run())
        self.assertFalse([c for c in listing.await_args_list if '/gone' in c.args[0]])
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='waiting' AND retry_at>0")), 20)

    async def test_manual_recovery_yields_to_new_moves(self):
        cloud = self.native_cloud()
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        for n in range(34):
            path = SOURCE + f'/manual{n}.mp4'
            self.drive.add(path, f'm{n}')
            row = self.scan.discover(scope, self.drive.entries[path])
            self.scan.update(row['id'], state='review')
            selected = self.scan.review_records(1, 1, '')['items'][0]
            await self.scan.queue_review_action(row['id'], 1, 'remove', selected['updated'])
        self.duplicate_pair()
        self.scan.save({'stable_seconds': 0})
        listing = cloud.pages.side_effect

        from app.organizer import MoveQueue
        available = asyncio.Event()
        put = MoveQueue.put_nowait

        def observe(queue, move):
            put(queue, move)
            if move and move.entry.id == 'new':
                available.set()

        async def delayed(*args):
            await asyncio.wait_for(available.wait(), 3)
            return await listing(*args)

        cloud.pages.side_effect = delayed
        with patch.object(MoveQueue, 'put_nowait', observe):
            await asyncio.wait_for(self.scan.scan(), 5)
        self.assertEqual([c.args[0] for c in cloud.delete_cleanup_targets.await_args_list],
                         [[f'm{n}' for n in range(32)], ['new'], ['m32', 'm33']])

    async def test_reprocessed_duplicates_share_receipt_and_recheck(self):
        cloud = self.native_cloud()
        self.scan.save({'stable_seconds': 0})
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        for n in range(3):
            path = SOURCE + f'/哥斯拉vs碧奥兰蒂 (1989) 2160p.{n}.mkv'
            entry = Entry(path, f'new{n}', size=9000, modified='stamp', optical_hash=(3, str(n + 1) * 40))
            self.drive.entries[path] = entry
            self.drive.entries[ARCHIVE + f'/old{n}.mkv'] = replace(entry, path=ARCHIVE + f'/old{n}.mkv', id=f'old{n}')
            self.store.execute("""INSERT INTO strm_items(plan_id,source,fingerprint,state,updated,om_hash)
                VALUES(1,?,?,'done',0,?)""", (ARCHIVE + f'/old{n}.mkv', json.dumps([f'old{n}', 9000, 'stamp']),
                                             json.dumps(entry.optical_hash)))
            job = self.scan.discover(scope, entry)
            self.store.execute("UPDATE organizer_files SET review_action='reprocess' WHERE id=?", (job['id'],))
        listing = cloud.pages.side_effect

        async def delayed(*args):
            for _ in range(200):
                await asyncio.sleep(0)
            return await listing(*args)

        cloud.pages.side_effect = delayed
        run = ScanRun(self.scan.start(1), 1)
        with patch.object(self.scan, '_identify_media', side_effect=AssertionError('unexpected recognition')):
            await self.scan.scan(run=run)
        self.assertEqual(run.duplicate_skipped, 3)
        cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertCountEqual(cloud.delete_cleanup_targets.await_args.args[0], ['new0', 'new1', 'new2'])
        self.assertEqual(run.status({})['duplicate_retired'], 3)
        self.assertEqual(run.status({})['replanned'], 0)
        restored = ScanRun(run.id, 1)
        restored.restore(run.checkpoint())
        self.assertEqual(restored.status({})['duplicate_retired'], 3)

    async def test_reprocess_stale_duplicate_hint_still_refreshes_identity(self):
        cloud = self.native_cloud()
        incoming, resident = self.duplicate_pair()
        entry = self.drive.entries[incoming]
        config = self.scan.config()
        rules = self.scan.rules(config)
        hints = await self.scan.identify_candidate(None, rules, config, entry, refresh_identity=True)
        self.assertEqual(hints.duplicate_paths, (resident,))
        self.drive.entries[resident] = replace(self.drive.entries[resident], optical_hash=(2, 'a' * 40))
        with patch.object(self.scan, '_identify_media', side_effect=Review('refresh')) as identify:
            with self.assertRaisesRegex(Review, '单独识别'):
                await self.scan.plan(self.drive, None, rules, config, entry, 'scope', identified=hints, lookahead=True)
            identify.assert_not_awaited()
            with self.assertRaisesRegex(Review, 'refresh'):
                await self.scan.plan(self.drive, None, rules, config, entry, 'scope', identified=hints)
            identify.assert_awaited_once_with(None, rules, config, entry, refresh_identity=True)
        cloud.delete_cleanup_targets.assert_not_awaited()

    def discard_candidate(self, name, scope='old'):
        path = f'{SOURCE}/{name}.mp4'
        self.drive.add(path, name)
        entry = self.drive.entries[path]
        row = self.scan.discover(scope, entry)
        self.scan.update(row['id'], state='review')
        return row['id'], entry

    async def test_discard_skips_active_and_conflicting_siblings(self):
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        jobs = []
        for state in ('planned', 'moving', 'uncertain', 'waiting'):
            jid, entry = self.discard_candidate(state)
            jobs.append(jid)
            prior = self.scan.discover(scope if state == 'waiting' else 'other', entry)
            self.scan.update(prior['id'], state=state)
        valid, _ = self.discard_candidate('valid')
        result = await self.scan.batch_review_action(1, 'remove', [*jobs, valid])
        self.assertEqual(result['recycled'], 1)
        self.assertEqual({r['id'] for r in self.scan.review_records(1, 1, '', 'pending')['items']}, set(jobs))

    async def test_discard_preserves_completed_history_without_rolling_back_batch(self):
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        jobs = [self.discard_candidate('valid')[0]]
        history = {}
        for state in ('done', 'skipped', 'retired'):
            jid, entry = self.discard_candidate(state)
            jobs.append(jid)
            prior = self.scan.discover(scope, entry)
            self.scan.update(prior['id'], state=state)
            history[prior['id']] = state
        result = await self.scan.batch_review_action(1, 'remove', jobs)
        self.assertEqual(result['recycled'], 4)
        for jid, state in history.items():
            self.assertEqual(self.store.rows('SELECT state,scope FROM organizer_files WHERE id=?', (jid,)),
                             [{'state': state, 'scope': f'{scope}:completed:{jid}'}])

    async def test_discard_rechecks_configuration_after_listing(self):
        jid, _ = self.discard_candidate('changed')
        children = self.drive.children

        async def change_config(path, refresh=False):
            if path == SOURCE:
                self.scan.save({'enabled': False})
            return await children(path, refresh)

        with patch.object(self.drive, 'children', change_config):
            with self.assertRaises(ValueError):
                await self.scan.batch_review_action(1, 'remove', [jid])
        self.assertEqual(self.scan.review_records(1, 1, '', 'pending')['total'], 1)

    async def test_discard_empty_unsubmitted_plan_returns_to_review(self):
        jid, _ = self.discard_candidate('empty')
        self.scan.update(jid, state='planned', review_action='remove', plan='')
        row = self.store.rows('SELECT * FROM organizer_files WHERE id=?', (jid,))[0]
        await self.scan.apply(self.drive, row, self.scan.config())
        self.assertEqual(self.scan.review_records(1, 1, '', 'pending')['total'], 1)
        self.assertFalse(self.drive.writes)

    async def test_discard_snapshot_rejects_recycle_change_during_listing(self):
        self.native_cloud()
        jid, _ = self.discard_candidate('changed')
        preview = self.scan.discard_preview(1, '')
        expected = {r['id']: r['updated'] for r in preview.pop('items')}
        children = self.drive.children

        async def change_mount(path, refresh=False):
            if path == SOURCE:
                self.store.set('guangya_mount', '/other')
            return await children(path, refresh)

        with patch.object(self.drive, 'children', change_mount):
            with self.assertRaises(ValueError):
                await self.scan.batch_review_action(1, 'remove', [jid],
                    snapshot=SimpleNamespace(expected=expected, **preview))
        self.assertEqual(self.scan.review_records(1, 1, '', 'pending')['total'], 1)

    async def test_discard_preview_requires_enabled_target(self):
        self.scan.save({'enabled': False})
        with self.assertRaises(ValueError):
            self.scan.discard_preview(1, '')
        self.scan.save({'enabled': True, 'retired': '', 'wash': False})
        with self.assertRaises(ValueError):
            self.scan.discard_preview(1, '')

    async def test_discard_preview_across_pages_freezes_pending_only(self):
        cloud = self.native_cloud()
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)

        def add(n, state='review', message='匹配'):
            path = f'{SOURCE}/{n}.mp4'
            self.drive.add(path, str(n))
            row = self.scan.discover(scope, self.drive.entries[path])
            self.scan.update(row['id'], state=state, message=message)
            return row['id']

        ids = [add(i) for i in range(53)]
        add(54, 'uncertain')
        add(55, 'skipped')
        add(56, message='其他')
        preview = self.scan.discard_preview(1, '匹配')
        rows = preview.pop('items')
        self.assertEqual({r['id'] for r in rows}, set(ids))
        add(57)
        self.scan.update(ids[0], message='已修改', updated=1)
        del self.drive.entries[SOURCE + '/1.mp4']
        self.drive.add(SOURCE + '/2.mp4', 'replacement')
        self.drive.add(SOURCE + '/3.MP4', 'ambiguous')
        recycled = discarded = 0
        for start in range(0, len(rows), 50):
            expected = {r['id']: r['updated'] for r in rows[start:start + 50]}
            result = await self.scan.batch_review_action(1, 'remove', expected,
                snapshot=SimpleNamespace(expected=expected, **preview))
            recycled += result['recycled']
            discarded += result['discarded']
        self.assertEqual((recycled, discarded), (49, 1))
        self.assertEqual(self.scan.review_records(1, 1, '', 'pending')['total'], 5)
        cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_discard_keeps_unverified_directory(self):
        path = SOURCE + '/unknown/a.mp4'
        self.drive.add(path, 'a')
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        row = self.scan.discover(scope, self.drive.entries[path])
        self.scan.update(row['id'], state='review')
        result = await self.scan.batch_review_action(1, 'remove', [row['id']])
        self.assertEqual((result['recycled'], result['discarded']), (0, 0))
        self.assertEqual(self.scan.review_records(1, 1, '', 'pending')['total'], 1)

    async def test_manual_duplicate_requires_fresh_source_hash(self):
        cloud = self.native_cloud()
        incoming, resident = self.duplicate_pair()
        self.scan.save({'stable_seconds': 0})
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        row = self.scan.discover(scope, self.drive.entries[incoming])
        self.scan.update(row['id'], state='review', message='季集在 TMDB 上未能核实')
        await self.scan.batch_review_action(1, 'reprocess', [row['id']])
        original = self.scan.indexed_duplicate

        async def change_source(*args, **kwargs):
            plan = await original(*args, **kwargs)
            self.drive.entries[incoming] = replace(self.drive.entries[incoming], optical_hash=None)
            return plan

        with patch.object(self.scan, 'indexed_duplicate', side_effect=change_source) as check:
            await self.scan.scan()
        check.assert_awaited_once()
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files WHERE id=?', (row['id'],))[0]['state'], 'review')
        cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertIn(incoming, self.drive.entries)
        self.assertIn(resident, self.drive.entries)

    async def test_duplicate_stats_require_valid_hash_and_confirmed_receipt(self):
        cloud = self.native_cloud()
        self.scan.save({'stable_seconds': 0})
        incoming, resident = self.duplicate_pair()
        entry = self.drive.entries[incoming]
        self.assertFalse(self.scan.duplicate_paths(self.scan.config(), replace(entry, optical_hash=(3, '0' * 40))))
        cloud.task.return_value = False
        run = ScanRun(self.scan.start(1), 1)
        await self.scan.scan(run=run)
        self.assertEqual((run.duplicate_skipped, run.duplicate_retired), (1, 0))
        self.assertIn(resident, self.drive.entries)
        cloud.task.return_value = True
        self.store.execute('UPDATE organizer_files SET retry_at=0')
        await self.scan.scan(run=run)
        self.assertEqual((run.duplicate_skipped, run.duplicate_retired), (1, 1))
        cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_duplicate_legacy_plan_replans_once_then_converges(self):
        cloud = self.native_cloud()
        self.scan.save({'stable_seconds': 0})
        incoming, resident = self.duplicate_pair()
        config = self.scan.config()
        entry, copy = self.drive.entries[incoming], self.drive.entries[resident]
        plan = self.scan.duplicate_plan(config, self.scan.rules(config), entry, copy, [copy])
        del plan['duplicate_copy'], plan['wash_rule']
        job = self.scan.discover(organizer_scope(config, self.drive.entries[SOURCE], 1), entry)
        self.scan.update(job['id'], state='planned', plan=json.dumps(plan))
        run = ScanRun(self.scan.start(1), 1)
        await self.scan.scan(run=run)
        self.assertEqual((run.replanned, run.duplicate_retired), (1, 1))
        cloud.delete_cleanup_targets.assert_awaited_once_with(['new'], expected_owner='owner')
        self.assertIn(resident, self.drive.entries)

    async def test_duplicate_before_recognition(self):
        cloud = self.native_cloud()
        incoming, resident = self.duplicate_pair()
        with patch.object(TMDB, 'recognize', side_effect=Review('unexpected recognition')) as recognize:
            await self.stabilize()
        recognize.assert_not_awaited()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'retired')
        cloud.delete_cleanup_targets.assert_awaited_once_with(['new'], expected_owner='owner')
        self.assertIn(resident, self.drive.entries)
        self.assertNotIn(incoming, self.drive.entries)

    async def test_duplicate_rechecks_archive_hash_after_native_listing(self):
        cloud = self.native_cloud()
        incoming, resident = self.duplicate_pair()
        listing = cloud.pages.side_effect
        async def changed(*args):
            self.drive.entries[resident] = replace(self.drive.entries[resident], optical_hash=(3, 'b'*40))
            return await listing(*args)
        cloud.pages.side_effect = changed
        await self.stabilize()
        cloud.pages.assert_awaited()
        cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertIn(incoming, self.drive.entries)

    async def test_stale_duplicate_hint_falls_back_to_recognition(self):
        cloud = self.native_cloud()
        incoming, resident = self.duplicate_pair()
        self.drive.entries[resident] = replace(self.drive.entries[resident], optical_hash=(2, 'a'*40))
        async def fallback(*args, **kwargs):
            self.assertFalse(self.scan.operation_lock.locked())
            raise Review('normal recognition')

        with patch.object(TMDB, 'recognize', side_effect=fallback) as recognize:
            await self.stabilize()
        recognize.assert_awaited_once()
        cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertIn(incoming, self.drive.entries)

    async def test_native_upgrade_recycles_only_old_and_matched_subtitle(self):
        cloud = self.native_cloud()
        old = self.old_movie()
        self.drive.add(old[:-4] + '.zh.srt', 'subtitle')
        self.drive.add(MOVIE + '/其他.srt', 'other')
        self.drive.add(SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'new')
        await self.stabilize()
        cloud.delete_cleanup_targets.assert_awaited_once_with(['old', 'subtitle'], expected_owner='owner')
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        self.assertIn(MOVIE + '/其他.srt', self.drive.entries)
        self.assertFalse(any(w[-1].startswith(RETIRED) for w in self.drive.writes))

    def rejected_siblings(self):
        cloud = self.native_cloud()
        self.scan.import_rules('quality:\n  - {id: balanced, exclude: {resolutions: [2160p]}}\n')
        self.old_movie()
        for n in range(4):
            self.drive.add(SOURCE + f'/哥斯拉vs碧奥兰蒂 (1989) 2160p.{n}.mkv', f'new{n}')
        # Let the checker fill its bounded queue while the native listing is pending.
        listing = cloud.pages.side_effect
        async def delayed(*args):
            for _ in range(100):
                await asyncio.sleep(0)
            return await listing(*args)
        cloud.pages.side_effect = delayed
        return cloud

    async def test_wash_lookahead_tmdb_failure_pauses_before_recycling(self):
        cloud = self.rejected_siblings()
        await self.scan.scan()
        self.store.execute('UPDATE organizer_files SET created=created-60')
        original = self.scan.plan
        attempts = []

        async def plan(*args, **kwargs):
            if args[4].id == 'new1':
                attempts.append(args[4].id)
                raise TMDBUnavailable('TMDB 请求超时')
            return await original(*args, **kwargs)

        run_id = self.scan.start(1)
        with patch.object(self.scan, 'plan', plan):
            await self.scan.execute_run(self.scan.ready_run())
        self.assertEqual(attempts, ['new1'])
        cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertEqual(self.scan.live_status()['resumable'][0]['run_id'], run_id)

    async def test_native_batch_receipt_is_shared_and_durable(self):
        cloud = self.rejected_siblings()
        cloud.task.return_value = False
        await self.stabilize()
        rows = self.store.rows('SELECT * FROM organizer_files')
        self.assertEqual([r['state'] for r in rows], ['uncertain'] * 4)
        self.assertEqual(len({json.loads(r['plan'])['steps'][0]['clear_id'] for r in rows}), 1)
        cloud.pages.assert_awaited_once()
        cloud.task.assert_awaited_once()
        cloud.task.return_value = True
        await self.scan.scan()
        self.assertEqual(self.store.rows("SELECT count(*) AS n FROM organizer_files WHERE state='retired'")[0]['n'], 4)
        cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertCountEqual(cloud.delete_cleanup_targets.await_args.args[0], [f'new{i}' for i in range(4)])
        self.assertEqual(cloud.task.await_count, 2)

    async def test_native_batch_pending_recovery_only_polls_once(self):
        cloud = self.rejected_siblings()
        cloud.task.return_value = False
        await self.stabilize()
        await self.scan.scan()
        self.assertEqual(cloud.task.await_count, 2)
        cloud.delete_cleanup_targets.assert_awaited_once()
        rows = self.store.rows('SELECT state,retry_at FROM organizer_files')
        self.assertTrue(all(r['state'] == 'uncertain' and r['retry_at'] > time.time() for r in rows))

    async def pending_native_batch(self):
        cloud = self.rejected_siblings()
        cloud.task.return_value = False
        await self.stabilize()
        self.store.execute("UPDATE directory_clear_parts SET next_at=0")
        return cloud

    async def test_receipt_worker_defers_and_settles_without_rediscovery(self):
        cloud = await self.pending_native_batch()
        for n, delay in enumerate((10, 30, 60, 120, 300, 300), 1):
            now = time.time()
            self.assertTrue(await self.scan.receipts.step())
            self.assertFalse(await self.scan.receipts.step())
            rows = self.store.rows("SELECT retry_count,retry_at FROM organizer_files")
            self.assertTrue(all(r['retry_count'] == n and r['retry_at'] >= now+delay for r in rows))
            self.store.execute("UPDATE directory_clear_parts SET next_at=0")
        cloud.task.return_value = True
        self.assertTrue(await self.scan.receipts.step())
        self.assertFalse(await self.scan.receipts.step())
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='retired' AND retry_at=0")), 4)
        cloud.delete_cleanup_targets.assert_awaited_once()
        cloud.pages.assert_awaited_once()

    async def test_receipt_worker_shared_poll_and_rejection(self):
        from app.cloud import TaskFailed
        cloud = await self.pending_native_batch()
        started, finish = asyncio.Event(), asyncio.Event()

        async def failed(task, *, owner):
            started.set()
            await finish.wait()
            raise TaskFailed('terminal')

        cloud.task.side_effect = failed
        worker = asyncio.create_task(self.scan.receipts.step())
        await asyncio.wait_for(started.wait(), 2)
        token = self.store.rows('SELECT clear_id FROM directory_clear_parts')[0]['clear_id']
        waiter = asyncio.create_task(self.scan.directory_clear.file_receipt(token, 'owner'))
        await asyncio.sleep(0)
        waiter.cancel()
        finish.set()
        await asyncio.gather(waiter, return_exceptions=True)
        self.assertTrue(await worker)
        self.assertEqual(cloud.task.await_count, 2)
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='review'")), 4)
        cloud.delete_cleanup_targets.assert_awaited_once()

    async def test_receipt_worker_checks_owner_claim_and_task(self):
        cloud = await self.pending_native_batch()
        def changed(task, *, owner):
            self.store.set('cloud_cache_owner', 'changed')
            return True
        cloud.task.side_effect = changed
        self.assertFalse(await self.scan.receipts.step())
        self.assertFalse(await self.scan.receipts.step())
        self.store.set('cloud_cache_owner', 'owner')
        self.store.execute("UPDATE directory_clear_parts SET task=''")
        self.assertFalse(await self.scan.receipts.step())
        self.store.execute("UPDATE directory_clear_parts SET task='receipt'")
        self.store.execute('DELETE FROM directory_clear_claims')
        self.assertFalse(await self.scan.receipts.step())
        self.assertEqual(len(self.store.rows("SELECT id FROM organizer_files WHERE state='uncertain'")), 4)
        self.assertEqual(cloud.task.await_count, 2)

    async def test_native_batch_partial_stage_rolls_back_claims(self):
        cloud = self.rejected_siblings()
        listing = cloud.pages.side_effect
        async def change(*args):
            result = await listing(*args)
            if cloud.pages.await_count == 1:
                self.store.execute("UPDATE organizer_files SET state='review' WHERE file_id='new1'")
            return result
        cloud.pages.side_effect = change
        await self.stabilize()
        self.assertFalse(self.store.rows("SELECT 1 FROM directory_clear_claims WHERE file_id IN ('new0','new1')"))
        self.assertFalse(any('new0' in c.args[0] or 'new1' in c.args[0]
                             for c in cloud.delete_cleanup_targets.await_args_list))

    async def test_native_batch_unknown_submission_never_repeats(self):
        cloud = self.rejected_siblings()
        cloud.delete_cleanup_targets.side_effect = TimeoutError()
        await self.stabilize()
        await self.scan.scan()
        cloud.delete_cleanup_targets.assert_awaited_once()
        cloud.task.assert_not_awaited()
        for row in self.store.rows('SELECT * FROM organizer_files'):
            self.assertEqual(row['state'], 'uncertain')
            self.assertTrue(json.loads(row['plan'])['receipt_hold'])

    async def test_native_batch_preserves_mismatched_sibling(self):
        cloud = self.rejected_siblings()
        listing = cloud.pages.side_effect
        async def mismatch(*args):
            rows = await listing(*args)
            for row in rows:
                if row['fileId'] == 'new2':
                    row['fileSize'] += 1
            return rows
        cloud.pages.side_effect = mismatch
        await self.stabilize()
        self.assertEqual([e.id for e in self.drive.entries.values() if e.id.startswith('new')], ['new2'])
        self.assertEqual(self.store.rows("SELECT state FROM organizer_files WHERE file_id='new2'")[0]['state'], 'review')

    async def test_native_batch_rechecks_each_archive_and_respects_batch_size(self):
        cloud = self.rejected_siblings()
        for n in range(4, 10):
            self.drive.add(SOURCE + f'/哥斯拉vs碧奥兰蒂 (1989) 2160p.{n}.mkv', f'new{n}')
        second = ARCHIVE + '/电影/另一部电影 (1990) [tmdbid-999]'
        self.old_movie(folder=second)
        identify = self.scan.identify_candidate
        async def different(*args, **kwargs):
            result = await identify(*args, **kwargs)
            if int(args[3].id[-1]) % 2:
                result = replace(result, relative=second[len(ARCHIVE)+1:], clues=replace(result.clues, tmdb=999))
            return result
        children = self.drive.children
        refreshes = []
        async def listing(path, refresh=False):
            if path == SOURCE and refresh:
                for _ in range(200):
                    await asyncio.sleep(0)
            if path in (MOVIE, second) and refresh:
                refreshes.append(path)
            return await children(path, refresh)
        with patch.object(self.scan, 'identify_candidate', different), patch.object(self.drive, 'children', listing):
            await self.stabilize()
        self.assertEqual([len(c.args[0]) for c in cloud.delete_cleanup_targets.await_args_list], [10])
        self.assertEqual(cloud.task.await_count, 1)
        self.assertEqual(refreshes.count(MOVIE), 2)
        self.assertEqual(refreshes.count(second), 2)

    async def test_native_batch_changed_archive_never_deletes_candidate(self):
        cloud = self.rejected_siblings()
        listing = cloud.pages.side_effect
        async def changed(*args):
            rows = await listing(*args)
            self.drive.entries.pop(MOVIE + '/现存版本 1080p.mkv', None)
            return rows
        cloud.pages.side_effect = changed
        await self.stabilize()
        self.assertEqual(self.store.rows("SELECT state FROM organizer_files WHERE file_id='new0'")[0]['state'], 'review')
        self.assertTrue(any(v.id == 'new0' for v in self.drive.entries.values()))
        for c in cloud.delete_cleanup_targets.await_args_list:
            self.assertNotIn('new0', c.args[0])

    async def test_native_batch_overlaps_independent_folder_with_receipt(self):
        cloud = self.rejected_siblings()
        folder = SOURCE + '/另一目录'
        self.drive.add_folder(folder)
        self.drive.add(folder + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'other')
        other_started = asyncio.Event()
        overlap = []
        submit = cloud.delete_cleanup_targets.side_effect
        async def observed(ids, **kwargs):
            if 'other' in ids:
                other_started.set()
            return await submit(ids, **kwargs)
        async def receipt(task, *, owner):
            if not overlap:
                overlap.append(False)  # claim the first poll before another receipt can start
                await asyncio.wait_for(other_started.wait(), 2)
                overlap[0] = True
            return True
        cloud.delete_cleanup_targets.side_effect = observed
        cloud.task.side_effect = receipt
        await self.stabilize()
        self.assertEqual(overlap, [True])
        self.assertEqual(self.store.rows("SELECT count(*) AS n FROM organizer_files WHERE state='retired'")[0]['n'], 5)

    async def test_native_batch_tv_episodes_are_verified_individually(self):
        cloud = self.native_cloud()
        self.scan.save({'stable_seconds': 0})
        self.scan.import_rules('quality:\n  - {id: balanced, exclude: {resolutions: [2160p]}}\n')
        folder = SOURCE + '/样本剧 (2024) [tmdbid-241]'
        season = ARCHIVE + '/电视剧/样本剧 (2024) [tmdbid-241]/Season 02'
        for path in (folder, dirname(dirname(season)), dirname(season), season):
            self.drive.add_folder(path)
        for n in (1, 2, 9):
            name = f'样本剧.S02E{n:02d}'
            self.drive.add(folder + '/' + name + '.2160p.mkv', f'new{n}')
            self.drive.add(season + '/' + name + '.1080p.mkv', f'old{n}')
        listing = cloud.pages.side_effect
        async def delayed(*args):
            for _ in range(100):
                await asyncio.sleep(0)
            return await listing(*args)
        cloud.pages.side_effect = delayed
        await self.scan.scan()
        states = {r['file_id']: r['state'] for r in self.store.rows('SELECT file_id,state FROM organizer_files')}
        self.assertEqual(states, {'new1': 'retired', 'new2': 'retired', 'new9': 'review'})
        cloud.delete_cleanup_targets.assert_awaited_once()
        self.assertCountEqual(cloud.delete_cleanup_targets.await_args.args[0], ['new1', 'new2'])

    async def test_native_rejection_waits_for_receipt_without_resubmitting(self):
        cloud = self.native_cloud()
        cloud.task.side_effect = [False, True]
        self.scan.import_rules('quality:\n  - {id: balanced, exclude: {resolutions: [2160p]}}\n')
        old = self.old_movie()
        self.drive.add(SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'new')
        await self.stabilize()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'uncertain')
        await self.scan.scan()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'retired')
        cloud.delete_cleanup_targets.assert_awaited_once_with(['new'], expected_owner='owner')
        self.assertEqual(cloud.task.await_count, 2)
        self.assertIn(old, self.drive.entries)
        self.assertFalse(self.drive.writes)

    async def test_native_manual_recycle_success_ignores_stale_listing(self):
        cloud = self.native_cloud()
        path = SOURCE + '/selected.mp4'
        self.drive.add(path, 'selected')
        entry = self.drive.entries[path]
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        job = self.scan.discover(scope, entry)
        self.scan.update(job['id'], state='review')
        review = self.scan.review_records(1, 1, '')
        self.assertTrue(review['native_recycle'])
        await self.scan.queue_review_action(job['id'], 1, 'remove', review['items'][0]['updated'])
        await self.scan.apply(self.drive, self.store.rows('SELECT * FROM organizer_files')[0], self.scan.config())
        row = self.store.rows('SELECT * FROM organizer_files')[0]
        self.assertEqual(row['state'], 'retired')
        with patch.object(self.drive, 'stat') as stat:
            self.assertFalse(await self.scan.returned_to_source(self.drive, entry, row))
            stat.assert_not_awaited()
        cloud.delete_cleanup_targets.assert_awaited_once_with(['selected'], expected_owner='owner')
        self.assertFalse(self.drive.writes)

    async def test_native_manual_remove_missing_receipt_never_resends(self):
        cloud = self.native_cloud()
        cloud.delete_cleanup_targets.side_effect = TimeoutError()
        path = SOURCE + '/selected.mp4'
        self.drive.add(path, 'selected')
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        job = self.scan.discover(scope, self.drive.entries[path])
        self.scan.update(job['id'], state='review')
        record = self.scan.review_records(1, 1, '')['items'][0]
        await self.scan.queue_review_action(job['id'], 1, 'remove', record['updated'])
        for _ in range(2):
            row = self.store.rows('SELECT * FROM organizer_files')[0]
            await self.scan.apply(self.drive, row, self.scan.config())
        cloud.delete_cleanup_targets.assert_awaited_once_with(['selected'], expected_owner='owner')
        self.assertEqual(self.scan.status()['items'][0]['state'], 'uncertain')
        self.assertFalse(self.drive.writes)

    async def test_native_same_name_upgrade_waits_for_confirmed_recycle(self):
        cloud = self.native_cloud()
        self.scan.save({'rename': True})
        old = self.old_movie('哥斯拉vs碧奥兰蒂 (1989).mkv')
        new = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(new, 'new')
        old_facts = filename_quality('old.1080p.mkv', self.scan.rules(self.scan.config()))
        self.scan.recorded_quality = lambda scope, entry: old_facts
        cloud.task.side_effect = [False, True]
        await self.stabilize()
        self.assertEqual(self.drive.writes, [('move', new, MOVIE + '/' + basename(new))])
        await self.scan.scan()
        self.assertEqual(self.drive.entries[old].id, 'new')
        cloud.delete_cleanup_targets.assert_awaited_once_with(['old'], expected_owner='owner')
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')

    async def test_native_account_change_blocks_retirement(self):
        cloud = self.native_cloud()
        old = self.old_movie()
        self.drive.add(SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'new')
        listing = cloud.pages.side_effect

        async def switch_owner(*args):
            self.store.set('cloud_cache_owner', 'changed')
            return await listing(*args)

        cloud.pages.side_effect = switch_owner
        await self.stabilize()
        cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertIn(old, self.drive.entries)
        self.assertEqual(self.scan.status()['items'][0]['state'], 'review')

    async def test_native_residue_blocks_new_video_before_submit(self):
        cloud = self.native_cloud()
        folder = SOURCE + '/片名'
        self.drive.add_folder(folder)
        self.drive.add(folder + '/poster.jpg', 'poster')
        self.drive.add(folder + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'new')
        self.scan.save({'stable_seconds': 0})
        self.scan.start(1)
        await self.scan.execute_run(self.scan.ready_run())
        fid = self.drive.entries[folder].id
        cloud.folders = AsyncMock(side_effect=[
            [{'id': self.drive.entries[SOURCE].id, 'name': basename(SOURCE)}],
            [{'id': fid, 'name': basename(folder)}]])
        cloud.cleanup_manifest = AsyncMock(return_value=json.dumps([
            [fid, 'poster', 1, 'poster.jpg', 9000], [fid, 'added', 1, 'new.mp4', 123]]))
        await self.scan.directory_clear.step_organizer_empty(self.scan)
        cloud.cleanup_manifest.assert_awaited_once()
        cloud.delete_cleanup_targets.assert_not_awaited()
        self.assertEqual(self.store.rows('SELECT state FROM directory_clears')[0]['state'], 'blocked')

    async def test_upgrade_moves_new_then_old_into_configured_directory(self):
        self.scan.save({'wash': True})
        old = self.old_movie()
        new = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(new, 'new')
        await self.stabilize()
        motions = [w for w in self.drive.writes if w[0] == 'move']
        self.assertEqual([m[1] for m in motions], [new, old])
        self.assertEqual(self.drive.entries[motions[0][2]].id, 'new')
        self.assertEqual(motions[1][2], RETIRED + '/' + basename(old))
        record = self.scan.status()['items'][0]
        self.assertEqual(record['state'], 'done')
        self.assertIn('最低分差', record['message'])
        self.assertEqual(record['retired'][0]['source'], old)

    async def test_wash_reuses_archive_listing_for_move_checks(self):
        self.scan.save({'wash': True, 'stable_seconds': 0})
        old = self.old_movie()
        new = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(new, 'new')
        children = self.drive.children
        archive_reads = []

        async def record_children(path, refresh=False):
            if path == MOVIE:
                archive_reads.append((len(self.drive.writes), refresh))
            return await children(path, refresh=refresh)

        self.drive.children = record_children
        await self.scan.scan()

        self.assertEqual([write[1] for write in self.drive.writes], [new, old])
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        self.assertEqual(archive_reads, [(0, True), (1, True), (2, True)])

    async def test_replay_quarantines_truncated_source_without_blocking_other_movies(self):
        self.scan.save({'stable_seconds': 0, 'organizer_strategy': 'local_index'})
        directory = SOURCE + '/2011'
        blocked = directory + '/预留 (2011) 1080p.mkv'
        healthy = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add_folder(directory)
        self.drive.add(blocked, 'hold')
        self.drive.add(healthy, 'healthy')
        original = self.drive.children

        async def page(path, refresh=False):
            if path == directory:
                raise IncompleteDirectory('仅第一页')
            return await original(path, refresh)

        run = ScanRun(self.scan.start(1), 1, resumed=True)
        run.pending_entries[blocked] = self.drive.entries[blocked]
        with patch.object(self.drive, 'children', side_effect=page):
            await self.scan.scan(run=run)
        records = {r['source']: r for r in self.store.rows('SELECT * FROM organizer_files')}
        self.assertEqual(records[healthy]['state'], 'done')
        self.assertEqual(records[blocked]['state'], 'waiting')
        self.assertIn('源目录待复核', records[blocked]['message'])
        self.assertGreater(records[blocked]['retry_at'], records[blocked]['updated'])
        self.assertIn(blocked, self.drive.entries)
        self.assertFalse(run.pending_entries)
        restored = ScanRun(run.id, 1)
        restored.restore(run.checkpoint())
        self.assertEqual(restored.pending_entries[blocked].id, 'hold')
        self.assertEqual(restored.cursor.pending, [directory])

    async def test_failure_after_walk_keeps_deferred_only_checkpoint(self):
        self.scan.save({'stable_seconds': 0, 'organizer_strategy': 'local_index'})
        pending = Entry(SOURCE + '/暂缓.mkv', '773', size=100)

        async def fail_after_walk(*, run, **_):
            run.cursor = None
            run.deferred_entries[pending.path] = pending
            raise DriveError('收尾失败')

        with patch.object(self.scan, 'scan', side_effect=fail_after_walk):
            run_id = self.scan.start(1)
            await self.scan.execute_run(self.scan.ready_run())
        self.assertEqual(self.store.rows('SELECT state FROM organizer_runs WHERE id=?', (run_id,))[0]['state'], 'failed')
        saved, = self.store.rows('SELECT payload FROM organizer_scan_checkpoints WHERE run_id=?', (run_id,))
        restored = ScanRun(run_id, 1)
        restored.restore(saved['payload'])
        self.assertEqual(restored.pending_entries[pending.path], pending)

    async def test_partial_branch_keeps_same_run_and_retries_only_after_cooldown(self):
        self.scan.save({'stable_seconds': 0, 'organizer_strategy': 'local_index',
                        'enabled': True, 'full_scan': True})
        hidden = SOURCE + '/影视大包'
        self.drive.add_folder(hidden)
        movie = hidden + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(movie, 'movie')
        original = self.drive.children

        async def truncated(path, refresh=False):
            if path == hidden:
                raise IncompleteDirectory('仅返回100条')
            return await original(path, refresh)

        with patch.object(self.drive, 'children', side_effect=truncated):
            run_id = self.scan.start(1)
            await self.scan.execute_run(self.scan.ready_run())
        saved = self.store.rows('SELECT * FROM organizer_scan_checkpoints')[0]
        cursor = json.loads(saved['payload'])['walk']
        self.assertEqual((saved['run_id'], saved['paused'], cursor['pending']), (run_id, 0, [hidden]))
        self.assertEqual(cursor['pending_directory_ids'][hidden], self.drive.entries[hidden].id)
        due = self.scan.profile(1)['next_scan']
        self.assertGreater(due, time.time() + 890)
        self.scan.schedule_due(due-1)
        self.assertIsNone(self.scan.ready_run())
        self.scan.schedule_due(due+1)
        resumed = self.scan.ready_run()
        self.assertEqual(resumed['id'], run_id)
        await self.scan.execute_run(resumed)
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_scan_checkpoints'))
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files WHERE source=?', (movie,))[0]['state'], 'done')

    async def test_archive_not_found_before_submission_isolated_from_rest_of_run(self):
        self.scan.save({'stable_seconds': 0, 'organizer_strategy': 'local_index'})
        self.drive.add_folder(dirname(MOVIE))
        self.drive.add_folder(MOVIE)
        incoming = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(incoming, 'candidate')
        original = self.drive.children

        async def missing(path, refresh=False):
            if path == MOVIE and refresh:
                error = DriveError('目录不可见', operation='GetSubFiles', grpc_code='NOT_FOUND')
                error.directory = path
                raise error
            return await original(path, refresh)

        with patch.object(self.drive, 'children', side_effect=missing):
            run_id = self.scan.start(1)
            await self.scan.execute_run(self.scan.ready_run())
        run = self.store.rows('SELECT * FROM organizer_runs WHERE id=?', (run_id,))[0]
        self.assertEqual(run['state'], 'done', run['message'])
        row = self.store.rows('SELECT * FROM organizer_files WHERE source=?', (incoming,))[0]
        self.assertEqual((row['state'], row['cursor'], row['plan']), ('waiting', 0, ''))
        self.assertGreater(row['retry_at'], row['updated'])
        self.assertIn('归档目录待复核', row['message'])
        self.assertFalse(self.drive.writes)

    async def test_new_archive_reuses_parent_check_and_reads_move_and_rename_receipts(self):
        self.scan.save({'wash': True, 'rename': True, 'stable_seconds': 0})
        parent = dirname(MOVIE)
        self.drive.add_folder(parent)
        source = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        final = MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).mkv'
        self.drive.add(source, 'new')
        parent_refreshes, receipt_reads = [], []
        children = self.drive.children

        async def record_children(path, refresh=False):
            if path == parent and refresh:
                parent_refreshes.append(len(self.drive.writes))
            if path in (SOURCE, MOVIE) and self.drive.writes and self.drive.writes[-1][0] in ('move', 'rename'):
                receipt_reads.append((self.drive.writes[-1][0], path, refresh))
            return await children(path, refresh=refresh)

        with (patch.object(self.drive, 'stat', wraps=self.drive.stat) as stat,
              patch.object(self.drive, 'children', side_effect=record_children)):
            await self.scan.scan()

        self.assertEqual([write[0] for write in self.drive.writes], ['mkdir', 'move', 'rename'])
        self.assertEqual(self.drive.entries[final].id, 'new')
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        self.assertEqual([call.args[0] for call in stat.await_args_list], [SOURCE, ARCHIVE])
        self.assertEqual(parent_refreshes, [0, 1])
        self.assertEqual(receipt_reads, [('move', SOURCE, True), ('move', MOVIE, True), ('rename', MOVIE, True)])

    async def test_archive_found_by_parent_refresh_is_checked_against_wash_rules(self):
        self.scan.save({'wash': True, 'stable_seconds': 0})
        parent = dirname(MOVIE)
        self.drive.add_folder(parent)
        source = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 480p.mkv'
        old = MOVIE + '/现有版本 1080p.mkv'
        self.drive.add(source, 'new')
        children = self.drive.children

        async def reveal_archive(path, refresh=False):
            if path == parent and refresh and MOVIE not in self.drive.entries:
                self.drive.add_folder(MOVIE)
                self.drive.add(old, 'old')
            return await children(path, refresh=refresh)

        with patch.object(self.drive, 'children', side_effect=reveal_archive):
            await self.scan.scan()

        self.assertEqual(self.drive.entries[old].id, 'old')
        self.assertEqual(self.drive.writes, [('move', source, RETIRED + '/' + basename(source))])
        self.assertEqual(self.scan.status()['items'][0]['state'], 'retired')

    async def test_archive_found_by_parent_refresh_checks_final_name_before_the_first_write(self):
        self.scan.save({'wash': False, 'rename': True, 'stable_seconds': 0})
        parent = dirname(MOVIE)
        self.drive.add_folder(parent)
        source = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        occupied = MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).mkv'
        self.drive.add(source, 'new')
        children = self.drive.children

        async def reveal_conflict(path, refresh=False):
            if path == parent and refresh and MOVIE not in self.drive.entries:
                self.drive.add_folder(MOVIE)
                self.drive.add_folder(occupied)
            return await children(path, refresh=refresh)

        with patch.object(self.drive, 'children', side_effect=reveal_conflict):
            await self.scan.scan()

        self.assertEqual(self.drive.entries[source].id, 'new')
        self.assertTrue(self.drive.entries[occupied].directory)
        self.assertEqual(self.drive.writes, [])
        row = self.store.rows('SELECT state,message,plan FROM organizer_files')[0]
        self.assertEqual(row['state'], 'review')
        self.assertIn('归档文件名与目标中的其他文件冲突', row['message'])
        self.assertEqual(row['plan'], '')

    async def test_unsubmitted_archive_plan_reuses_parent_check_after_resume(self):
        self.scan.save({'wash': True, 'stable_seconds': 0})
        self.drive.add_folder(dirname(MOVIE))
        name = '哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(SOURCE + '/' + name, 'new')
        with patch.object(self.scan, 'active_deletion', return_value=True):
            await self.scan.scan()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'planned')
        self.assertEqual(self.drive.writes, [])

        with (patch.object(self.drive, 'stat', wraps=self.drive.stat) as stat,
              patch.object(self.drive, 'children', wraps=self.drive.children) as children):
            await self.scan.scan()

        self.assertEqual(self.drive.entries[MOVIE + '/' + name].id, 'new')
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        self.assertNotIn(MOVIE, [call.args[0] for call in stat.await_args_list])
        self.assertEqual(sum(call.args[0] == dirname(MOVIE) and call.kwargs.get('refresh', False)
                             for call in children.await_args_list), 2)

    async def test_unresolved_receipt_backs_off_only_after_first_reconciliation(self):
        self.scan.save({'stable_seconds': 0})
        path = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(path, 'new')
        self.drive.fail_before = path
        await self.scan.scan()

        def current():
            return self.store.rows('SELECT * FROM organizer_files WHERE source=?', (path,))[0]

        self.assertEqual((current()['state'], current()['retry_at']), ('uncertain', 0))
        with patch.object(self.scan, 'apply', wraps=self.scan.apply) as apply:
            for count, minutes in enumerate((15, 30, 60, 120, 240, 360, 360), 1):
                self.store.execute('UPDATE organizer_files SET retry_at=0')
                await self.scan.scan()
                row = current()
                self.assertEqual(row['retry_count'], count)
                self.assertAlmostEqual(row['retry_at'] - row['updated'], minutes * 60, delta=2)
                await self.scan.scan()
                self.assertEqual(apply.await_count, count)
        moves = [w for w in self.drive.writes if w[0] == 'move']
        self.assertEqual(len(moves), 1)
        self.drive.entries[moves[0][2]] = replace(self.drive.entries.pop(path), path=moves[0][2])
        self.store.execute('UPDATE organizer_files SET retry_at=0')
        await self.scan.scan()
        self.assertEqual((current()['state'], current()['retry_count'], current()['retry_at']), ('done', 0, 0))

    async def test_missing_backlog_parent_defers_only_not_found_and_rediscovery_bypasses_delay(self):
        parent = SOURCE + '/电影'
        path = parent + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.scan.save({'stable_seconds': 0})
        self.drive.add(path, 'new')
        scope = organizer_scope(self.scan.config(), self.drive.entries[SOURCE], 1)
        self.scan.discover(scope, self.drive.entries.pop(path))
        self.drive.entries.pop(parent, None)
        original = self.drive.children
        attempts = []
        async def listing(directory, refresh=False):
            if directory == parent and directory not in self.drive.entries:
                attempts.append(directory)
                code = 'UNAVAILABLE' if len(attempts) == 1 else 'NOT_FOUND'
                raise DriveError(code, operation='GetSubFiles', grpc_code=code)
            return await original(directory, refresh)
        self.drive.children = listing

        async def run():
            self.scan.start(1)
            await self.scan.execute_run(self.scan.ready_run())
            return self.store.rows('SELECT * FROM organizer_files WHERE source=?', (path,))[0]

        self.assertEqual((await run())['retry_count'], 0)
        first = await run()
        self.assertEqual(first['retry_count'], 1)
        self.assertEqual((await run())['updated'], first['updated'])
        self.assertEqual(len(attempts), 2)
        self.store.execute('UPDATE organizer_files SET retry_at=0')
        self.assertEqual((await run())['retry_count'], 2)
        self.drive.add_folder(parent)
        self.drive.add(path, 'new')
        row = await run()
        self.assertEqual((row['state'], row['retry_count'], row['retry_at']), ('done', 0, 0))

    async def test_source_uncertainty_is_reconciled_without_resubmission(self):
        self.scan.save({'wash': True})
        old = self.old_movie()
        new = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(new, 'new')
        self.drive.fail_after = new
        await self.stabilize()
        self.assertIn(old, self.drive.entries)
        self.assertEqual(self.scan.status()['items'][0]['state'], 'uncertain')
        await self.scan.scan()
        self.assertNotIn(old, self.drive.entries)
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        self.assertEqual([m[1] for m in self.drive.writes if m[0] == 'move'], [new, old])

    async def test_move_that_times_out_in_cd2_queue_remains_retryable(self):
        self.scan.save({'stable_seconds': 0})
        source = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(source, 'new')
        real_move = self.drive.move
        self.drive.move = AsyncMock(side_effect=DriveError('等待光鸭 CD2 请求名额超时'))
        await self.scan.scan()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'planned')
        self.assertIn(source, self.drive.entries)
        self.assertFalse(any(write[0] == 'move' for write in self.drive.writes))

        self.drive.move = real_move
        await self.scan.scan()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        self.assertEqual([write[1] for write in self.drive.writes if write[0] == 'move'], [source])

    async def test_equal_quality_retires_candidate_and_unconfirmed_upgrade_keeps_resident(self):
        self.scan.save({'wash': True})
        old = self.old_movie()
        candidate = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.mkv'
        self.drive.add(candidate, 'same')
        await self.stabilize()
        discarded = RETIRED + '/' + basename(candidate)
        record = self.scan.status()['items'][0]
        self.assertEqual((record['state'], record['destination']), ('retired', discarded))
        self.assertIn('最低分差', record['message'])
        self.assertIn(discarded, self.drive.entries)
        self.assertEqual(self.drive.writes, [('move', candidate, discarded)])
        new = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(new, 'new')
        self.drive.fail_before = new
        await self.stabilize()
        await self.scan.scan()
        self.assertIn(old, self.drive.entries)
        self.assertIn(new, self.drive.entries)
        self.assertEqual([m[1] for m in self.drive.writes if m[0] == 'move'], [candidate, new])

    async def test_unmarked_sdr_competes_with_explicit_sdr_without_changing_metadata(self):
        self.scan.save({'wash': True, 'stable_seconds': 0})
        self.scan.import_rules("""
quality:
  - id: balanced
    version:
      enabled: true
      unmatched: skip
      slots:
        - match: {hdr: [SDR]}
    scoring:
      resolution: {enabled: true, weight: 10, priority: [2160p, 1080p]}
""")
        old = self.old_movie('现存版本 1080p SDR.mkv')
        self.drive.add(SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'new')
        await self.scan.scan()
        row = self.store.rows("SELECT state,plan FROM organizer_files WHERE file_id='new'")[0]
        self.assertEqual(row['state'], 'done')
        self.assertNotIn(old, self.drive.entries)
        plan = json.loads(row['plan'])
        self.assertTrue(plan['wash_assumed_sdr'])
        self.assertFalse(plan['quality']['hdr'])
        self.assertFalse(plan['quality']['dynamicRange'])

    async def test_unmarked_resident_and_incoming_share_sdr_slot(self):
        self.scan.save({'wash': True, 'stable_seconds': 0})
        self.scan.import_rules("""
quality:
  - id: balanced
    version:
      enabled: true
      unmatched: skip
      slots:
        - match: {resolution: [1080p], hdr: [SDR]}
    min_score_diff: 2
    scoring:
      resolution: {enabled: true, weight: 10, priority: [2160p, 1080p]}
""")
        old = self.old_movie()
        self.drive.add(SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.mkv', 'same')
        await self.scan.scan()
        row = self.store.rows("SELECT state,message FROM organizer_files WHERE file_id='same'")[0]
        self.assertEqual(row['state'], 'retired')
        self.assertIn('最低分差', row['message'])
        self.assertIn(old, self.drive.entries)

    def test_sdr_fallback_preserves_explicit_and_measured_range(self):
        from app.organizer import wash_scoring_facts
        rules = self.scan.rules(self.scan.config())
        for tag in ('SDR', 'HDR', 'HDR10', 'HDR10+', 'HLG', 'Dolby Vision', 'DoVi.P8'):
            facts = filename_quality('片名.2160p.' + tag + '.mkv', rules)
            self.assertTrue(facts['hdr'])
            self.assertEqual(wash_scoring_facts(facts)['hdr'], facts['hdr'])
        candidate = Entry('/样本.mkv', 'id', size=9000, optical_hash=(3, 'c' * 40))
        self.scan.om_cache = Mock()
        info = {'Size': 9000, 'MediaStreams': [{'Type': 'Video', 'Width': 3840, 'Height': 2160,
                                               'VideoRangeType': 'Dolby Vision'}]}
        self.scan.om_cache.lookup_mediainfo.return_value = json.dumps([{'MediaSourceInfo': info}])
        measured = self.scan.wash_facts(candidate, {'hdr': '', 'dynamicRange': ''})
        scored = wash_scoring_facts(measured)
        self.assertEqual((scored['hdr'], scored['dynamicRange']), ('Dolby Vision', 'Dolby Vision'))
        self.assertEqual(wash_scoring_facts({}), {'hdr': 'SDR', 'dynamicRange': 'SDR'})

    async def test_previous_slot_rejection_is_reconsidered_and_logged(self):
        self.scan.save({'wash': True})
        self.scan.import_rules('''
quality:
  - id: balanced
    name: 杜比视界收藏
    version:
      enabled: true
      unmatched: skip
      slots:
        - match: {hdr: [Dolby Vision]}
''')
        old = self.old_movie('现存版本 2160p Dolby Vision.mkv')
        src = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        dest = RETIRED + '/' + basename(src)
        self.drive.add(src, 'new')
        await self.scan.scan()
        self.store.execute("UPDATE organizer_files SET state='review',message='候选文件未命中洗版版本槽位',created=0")
        preview = (await self.scan.scan(preview=True))[0]
        self.assertTrue(preview['retire_candidate'])
        self.assertEqual(preview['destination'], dest)
        self.assertEqual(self.drive.writes, [])

        run_id = self.scan.start(1)
        await self.scan.execute_run(self.store.rows('SELECT * FROM organizer_runs WHERE id=?', (run_id,))[0])
        logs = self.scan.logs(1, 1, run_id, 1)
        self.assertIn('已淘汰 1 个', logs['run']['message'])
        reason = '洗版未通过 · 杜比视界收藏 · 候选文件未命中洗版版本槽位 · 分辨率 2160p · 动态范围 SDR（默认）'
        self.assertTrue(any(event['message'] == f'已淘汰 {src} → {dest} · {reason}' for event in logs['events']))
        row = self.store.rows('SELECT state,cursor,plan FROM organizer_files')[0]
        self.assertEqual((row['state'], row['cursor']), ('retired', 1))
        self.assertTrue(json.loads(row['plan'])['steps'][0]['retire'])
        self.assertIn(dest, self.drive.entries)
        self.assertIn(old, self.drive.entries)

    async def test_first_episode_archives_even_with_other_episodes_and_wash_enabled(self):
        self.scan.save({'wash': True})
        self.scan.import_rules(LOCAL_RULES + '''
quality:
  - id: balanced
    exclude: {resolutions: [480p]}
    version:
      enabled: true
      unmatched: skip
      slots:
        - match: {hdr: [Dolby Vision]}
''')
        category = ARCHIVE + '/电视剧'
        series = category + '/样本剧 (2024) [tmdbid-241]'
        season = series + '/Season 02'
        for path in (category, series, season):
            self.drive.add_folder(path)
        old = season + '/样本剧 - S02E02.mkv'
        self.drive.add(old, 'another-episode')
        name = '第3集 480p.mkv'
        src, dest = SOURCE + '/' + name, season + '/' + name
        self.drive.add(src, 'new')
        await self.scan.scan()
        self.store.execute("UPDATE organizer_files SET state='review',message='候选文件未命中洗版版本槽位',created=0")
        preview = (await self.scan.scan(preview=True))[0]
        self.assertEqual(preview['destination'], dest)
        self.assertEqual(preview['retired'], [])
        await self.scan.scan()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        self.assertEqual(self.drive.writes, [('move', src, dest)])
        self.assertIn(old, self.drive.entries)

    async def test_rejected_new_slot_move_is_reconciled_once(self):
        self.scan.save({'wash': True})
        self.scan.import_rules('''
quality:
  - id: balanced
    version: {enabled: true, dimensions: [resolution], max_versions: 1}
''')
        old = self.old_movie()
        src = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(src, 'new')
        self.drive.fail_after = src
        await self.stabilize()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'uncertain')
        await self.scan.scan()
        record = self.scan.status()['items'][0]
        self.assertEqual(record['state'], 'retired')
        self.assertIn('版本数量上限', record['message'])
        self.assertIn(record['destination'], self.drive.entries)
        self.assertIn(old, self.drive.entries)
        self.assertEqual([m[1] for m in self.drive.writes if m[0] == 'move'], [src])

    async def test_wash_requiring_media_probe_stays_in_source(self):
        self.scan.save({'wash': True})
        self.scan.import_rules('quality:\n  - {id: balanced, source_extract_metadata: true}\n')
        old = self.old_movie()
        src = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(src, 'new')
        await self.stabilize()
        record = self.scan.status()['items'][0]
        self.assertEqual(record['state'], 'review')
        self.assertIn('媒体探测', record['message'])
        self.assertIn(old, self.drive.entries)
        self.assertIn(src, self.drive.entries)
        self.assertEqual(self.drive.writes, [])

    async def test_unsubmitted_rejection_checks_changed_rule_before_move(self):
        self.scan.save({'wash': True})
        self.scan.import_rules('quality:\n  - {id: balanced, exclude: {resolutions: [2160p]}}\n')
        old = self.old_movie()
        name = '哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        src = SOURCE + '/' + name
        self.drive.add(src, 'new')
        with patch.object(self.scan, 'active_deletion', return_value=True):
            await self.stabilize()
        record = self.scan.status()['items'][0]
        self.assertEqual(record['state'], 'planned')
        pending = json.loads(self.store.rows('SELECT plan FROM organizer_files')[0]['plan'])
        self.assertIn('排除条件', pending['message'])
        self.scan.import_rules('')
        await self.scan.scan()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        retired_old = RETIRED + '/' + basename(old)
        self.assertEqual([m for m in self.drive.writes if m[0] == 'move'],
                         [('move', src, MOVIE + '/' + name), ('move', old, retired_old)])

    async def test_flat_retirement_conflict_renames_with_stable_suffix_and_preserves_existing_file(self):
        self.scan.save({'wash': True})
        old = self.old_movie()
        source = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        target = RETIRED + '/' + basename(old)
        self.drive.add(source, 'new')
        with patch.object(self.scan, 'active_deletion', return_value=True):
            await self.stabilize()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'planned')
        self.drive.add(target, 'unrelated')
        await self.scan.scan()
        record = self.scan.status()['items'][0]
        self.assertEqual(record['state'], 'done')
        stem, ext = splitext(basename(old))
        suffixed = f'{RETIRED}/{stem} [{record["id"]}]{ext}'
        self.assertEqual(self.drive.entries[target].id, 'unrelated')
        self.assertEqual(self.drive.entries[suffixed].id, 'old')
        self.assertEqual(record['retired'][0]['destination'], suffixed)
        self.assertEqual(record['retired'][0]['conflict_path'], target)

    async def test_legacy_retirement_replans_only_when_no_move_was_submitted(self):
        self.scan.save({'wash': True})
        self.scan.import_rules('quality:\n  - {id: balanced, exclude: {resolutions: [2160p, 480p]}}\n')
        self.old_movie()
        pending = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        in_flight = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 480p.mkv'
        self.drive.add(pending, 'pending')
        self.drive.add(in_flight, 'in-flight')
        with patch.object(self.scan, 'active_deletion', return_value=True):
            await self.stabilize()
        legacy = RETIRED + '/电影/' + basename(MOVIE)
        self.drive.add_folder(dirname(legacy))
        self.drive.add_folder(legacy)
        rows = self.store.rows('SELECT id,source,plan,state FROM organizer_files')
        self.assertEqual(len(rows), 2)
        for row in rows:
            self.assertEqual(row['state'], 'planned')
            plan = json.loads(row['plan'])
            target = legacy + '/' + basename(row['source'])
            plan['destination'] = plan['retired'][0]['destination'] = plan['steps'][0]['destination'] = target
            state = 'uncertain' if row['source'] == in_flight else 'planned'
            self.scan.update(row['id'], plan=json.dumps(plan), destination=target, state=state)
        old_target = legacy + '/' + basename(in_flight)
        self.drive.entries[old_target] = replace(self.drive.entries.pop(in_flight), path=old_target)
        await self.scan.scan()
        fresh_target = RETIRED + '/' + basename(pending)
        self.assertEqual(self.drive.writes, [('move', pending, fresh_target)])
        records = self.store.rows('SELECT state,destination FROM organizer_files')
        self.assertEqual({(row['state'], row['destination']) for row in records},
                         {('retired', fresh_target), ('retired', old_target)})

    async def test_unsubmitted_rejection_is_replanned_when_archived_version_disappears(self):
        self.scan.save({'wash': True})
        old = self.old_movie()
        name = '哥斯拉vs碧奥兰蒂 (1989) 480p.mkv'
        src = SOURCE + '/' + name
        self.drive.add(src, 'new')
        with patch.object(self.scan, 'active_deletion', return_value=True):
            await self.stabilize()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'planned')
        del self.drive.entries[old]
        await self.scan.scan()
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        self.assertEqual(self.drive.writes, [('move', src, MOVIE + '/' + name)])

    async def test_same_output_name_stages_new_file_before_retirement(self):
        self.scan.save({'wash': True, 'rename': True})
        old = self.old_movie('哥斯拉vs碧奥兰蒂 (1989).mkv')
        new = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(new, 'new')
        rules = self.scan.rules(self.scan.config())
        old_facts = filename_quality('old.1080p.mkv', rules)
        original_quality = self.scan.recorded_quality
        self.scan.recorded_quality = lambda scope, entry: old_facts if entry.id == 'old' else original_quality(scope, entry)
        await self.stabilize()
        motions = [w for w in self.drive.writes if w[0] in ('move', 'rename')]
        self.assertEqual([m[0] for m in motions], ['move', 'move', 'rename'])
        self.assertEqual(self.drive.entries[old].id, 'new')
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')

    async def test_explicit_cd2_rejection_keeps_both_files(self):
        self.scan.save({'wash': True})
        old = self.old_movie()
        new = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(new, 'new')
        self.drive.rejected = new
        await self.stabilize()
        await self.scan.scan()
        self.assertEqual([m[1] for m in self.drive.writes if m[0] == 'move'], [new])
        self.assertIn(old, self.drive.entries)
        self.assertIn(new, self.drive.entries)
        entry = self.scan.status()['items'][0]
        self.assertEqual(entry['state'], 'review')
        self.assertIn('CD2 拒绝操作', entry['message'])

    def test_quality_uses_the_source_rule_unknown_position(self):
        rules = self.scan.rules(self.scan.config())
        priorities = ['BluRay', 'Unknown', 'WEB-DL']
        rule = {'scoring': {'source': {'enabled': True, 'weight': 2, 'priority': priorities}}}
        candidate = filename_quality('movie.BluRay.mkv', rules)
        resident = filename_quality('movie.mkv', rules)
        result = rules.compare(rule, candidate, resident)
        self.assertTrue(result.accepted)
        self.assertEqual(result.score, 9)

    def test_reused_rule_aliases_and_ordered_category_rules(self):
        rules = Rules([RULES], LOCAL_RULES, '''movie:
  电影/日本: {origin_country: JP}
  电影/欧美: {origin_country: US}
  电影/日本: {original_language: ja}
tv:
  电视剧: {}
''')
        clues = rules.name_rules('第3集 1080p')
        self.assertEqual(rules.remap(clues), replace(clues, season=2, episodes=(1,)))
        tagged = rules.name_rules('样本剧 [tmdbid-241] S01E03.mkv')
        self.assertEqual((tagged.title, tagged.tmdb, tagged.episodes), ('样本剧', 241, (3,)))
        media = {'id': 18289, 'title': '电影', 'original_title': 'Original', 'year': 1989, 'original_language': 'ja'}
        self.assertEqual(rules.category('movie', media), '电影/日本')

    def test_mediatidy_classification_year_and_optional_conditions_are_applied(self):
        rules = Rules([RULES], '', '''movie:
  电影/亚洲电影:
    year: 2019-2099
    original_language?: ja,ko
    origin_country?: JP,KR
  电影/欧美电影/2019年及以后欧美电影:
    year: 2019-2099
    original_language?: en,fr
    origin_country?: US,GB
  电影/未分类: {}
''')
        movie = {'title':'蜘蛛侠：崭新之日', 'original_title':'Spider-Man', 'id':969681,
                 'year':2026, 'original_language':'en', 'origin_country':[]}
        self.assertEqual(rules.category('movie', movie), '电影/欧美电影/2019年及以后欧美电影')
        self.assertEqual(rules.category('movie', {**movie, 'year': 2018}), '电影/未分类')

    async def test_concert_rule_requests_keywords_with_tmdb_detail(self):
        rules = Rules([RULES], '', 'movie: {电影: {concert: true}}')
        lookup = TMDB(self.tmdb, self.scan.config(), rules, store=self.store)
        await lookup.detail('movie', 18289)
        self.assertEqual(len(self.tmdb_calls), 1)
        self.assertEqual(httpx.URL(self.tmdb_calls[0]).params['append_to_response'], 'keywords')

    def test_concert_requires_performance_evidence_and_regional_match(self):
        categories = '''movie:
  电影/演唱会/港台: {genre_ids: "10402,!16", concert: true, origin_country: "HK,TW,MO"}
  电影/演唱会/大陆: {genre_ids: "10402,!16", concert: true, origin_country: CN}
  电影/演唱会/欧美: {genre_ids: "10402,!16", concert: true, origin_country: "US,GB"}
  电影/华语/2000年之前大陆电影: {origin_country: CN, year: 1550-1999}
  电影/其他: {}
'''
        rules = Rules([RULES], '', categories)
        film = dict(id=92990, title='黄土地', original_title='Yellow Earth', year=1984,
                    genres=[{'id': n} for n in (18, 10402, 36)], origin_country=['CN'])
        self.assertEqual(rules.category('movie', film, 'Yellow Earth (1984).mkv'), '电影/华语/2000年之前大陆电影')
        for text in ('歌手传记', 'Live', 'The Tourist', 'A Disconcerting Story', '歌剧魅影'):
            movie = dict(film, title=text, keywords=['music documentary', 'tour', 'k-pop'])
            self.assertEqual(rules.category('movie', movie, '/演唱会/传记.mkv'), '电影/华语/2000年之前大陆电影')
        for field, value in [('title', '巡回演唱會'), ('original_title', 'Live at the Arena'),
                             ('keywords', {'keywords': [{'name': 'Concert Film'}]}),
                             ('keywords', {'results': [{'name': 'live performance'}]})]:
            self.assertEqual(rules.category('movie', {**film, field: value}), '电影/演唱会/大陆')
        self.assertEqual(rules.category('movie', film, 'artist.World.Tour.1080p.mkv'), '电影/演唱会/大陆')
        us = dict(film, id=115194, title='Elvis Lives The 25th Anniversary Concert', origin_country=['US'])
        self.assertEqual(rules.category('movie', us), '电影/演唱会/欧美')
        self.assertEqual(rules.category('movie', dict(us, genres=[{'id': 10402}, {'id': 16}])), '电影/其他')
        with self.assertRaisesRegex(ValueError, 'concert'):
            Rules([RULES], '', 'movie: {电影: {concert: maybe}}')

    async def test_confirmed_previous_file_can_be_organized_again_after_returning(self):
        name = '哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        src, dst = SOURCE + '/' + name, MOVIE + '/' + name
        self.drive.add(src, 'same-id')
        await self.stabilize()
        self.assertIn(dst, self.drive.entries)
        self.drive.entries[src] = replace(self.drive.entries.pop(dst), path=src)
        await self.stabilize()
        self.assertIn(dst, self.drive.entries)
        self.assertEqual(self.scan.status()['total'], 2)

    def test_existing_configuration_and_history_migrate_and_can_be_copied(self):
        original = self.scan.config()
        self.scan.discover('legacy-scope', Entry(SOURCE + '/旧记录.mkv', 'old', size=1))
        self.store.set('organizer', original)
        self.store.execute('DELETE FROM organizer_profiles')
        self.store.execute("DELETE FROM settings WHERE key='organizer_recognition'")
        migrated = Organizer(self.store, asyncio.Lock(), http=self.tmdb)
        self.assertEqual(migrated.config(), original)
        self.assertEqual(migrated.status()['total'], 1)
        copy_id = migrated.create('副本', {}, 1)
        self.assertEqual(migrated.config(copy_id), {**original, 'enabled': False})
        self.assertEqual(migrated.status(profile_id=copy_id)['total'], 0)
        with self.assertRaisesRegex(ValueError, '目录.*重叠'):
            migrated.save({'enabled': True}, copy_id)
        migrated.save_recognition({'tmdb_token': 'shared-replacement', 'ai_url': 'https://example.com/v1/chat/completions',
                                   'ai_model': 'test-model', 'ai_token': 'shared-private'})
        self.assertEqual(migrated.config()['tmdb_token'], migrated.config(copy_id)['tmdb_token'])
        self.assertNotIn('shared-private', str(migrated.status(profile_id=copy_id)))
        self.assertNotIn('tmdb_token', migrated.profile(copy_id)['settings'])

    async def start_scheduler(self):
        self.scan.next_sync = time.time() + 300
        task = asyncio.create_task(self.scan.run())

        async def shutdown():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

        self.addAsyncCleanup(shutdown)

    async def wait_for_run(self, run_id):
        async def completed():
            while True:
                run = self.store.rows('SELECT * FROM organizer_runs WHERE id=?', (run_id,))[0]
                if run['finished'] is not None:
                    return run
                await asyncio.sleep(.01)
        return await asyncio.wait_for(completed(), 2)

    def guangya_worker(self):
        source, archive = '/光鸭云盘/待整理', '/光鸭云盘/归档'
        for path in ('/光鸭云盘', source, archive):
            self.drive.add_folder(path)
        self.scan.save({'source': source, 'archive': archive, 'retired': '/光鸭云盘/淘汰'})
        cloud = Cloud(self.store)
        cloud.operation_lock = self.scan.operation_lock
        self.addAsyncCleanup(cloud.http.aclose)
        return Worker(self.store, cloud, organizer=self.scan)

    def transfer_job(self, share_id, folder='/待整理', parent='parent'):
        return self.store.enqueue({'share_id': share_id, 'url': 'https://example.com/' + share_id, 'code': ''},
                                  {'id': 1, 'target_id': parent, 'target_name': folder}, 1)

    async def test_organizer_waits_for_receipts_and_releases_only_its_directory(self):
        worker = self.guangya_worker()
        source = self.scan.config()['source']
        candidate = source + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(candidate, 'incoming')
        incoming = self.transfer_job('in-flight')
        queued = self.transfer_job('next')
        nested = self.transfer_job('nested', '/待整理/剧集')
        sibling = self.transfer_job('other', '/待整理备份')
        self.store.update_job(incoming, status='submitted', remote_task='cloud-task')
        worker.cloud.task = AsyncMock(return_value=True)

        run_id = self.scan.start(1, 'scheduled')
        self.assertIsNone(self.scan.ready_run())
        self.assertIn('等待在途', self.scan.logs(1, 1, run_id, 1)['run']['message'])
        self.assertEqual(worker.next_jobs('queued')[0]['id'], sibling)
        self.assertEqual(worker.next_jobs('submitted')[0]['id'], incoming)
        self.assertTrue(self.scan.holds_transfer('/待整理/剧集'))
        self.assertIn(candidate, self.drive.entries)

        other_source = '/光鸭云盘/另一方案'
        self.drive.add_folder(other_source)
        second = self.scan.create('另一方案', {'source': other_source}, 1)
        self.scan.save({'enabled': True}, second)
        other_run = self.scan.start(second)
        self.assertEqual(self.scan.ready_run()['id'], other_run)
        await self.start_scheduler()
        self.assertEqual((await self.wait_for_run(other_run))['state'], 'done')
        self.assertEqual(self.scan.logs(1, 1, run_id, 1)['run']['state'], 'queued')

        await worker.process(worker.next_jobs('submitted')[0])
        worker.cloud.task.assert_awaited_once_with('cloud-task')
        self.assertEqual(self.scan.ready_run()['id'], run_id)
        self.assertEqual(worker.next_jobs('queued')[0]['id'], sibling)
        self.scan.save({'stable_seconds': 0})
        self.scan.wake.set()
        self.assertEqual((await self.wait_for_run(run_id))['state'], 'done')

        self.assertEqual(self.scan.logs(1, 1, run_id, 1)['run']['message'], '已整理 1 个 · 待处理 0 个')
        self.assertEqual(self.scan.status()['items'][0]['state'], 'done')
        self.assertEqual(worker.next_jobs('queued')[0]['id'], queued)
        self.assertFalse(self.scan.holds_transfer('/待整理'))
        self.assertEqual(self.store.rows('SELECT status FROM jobs WHERE id=?', (nested,))[0]['status'], 'queued')

    async def test_interrupted_organizer_keeps_transfer_held_until_recovery_scan(self):
        worker = self.guangya_worker()
        run_id = self.scan.start(1)
        self.store.execute("UPDATE organizer_runs SET state='running' WHERE id=?", (run_id,))
        self.store.execute('UPDATE organizer_profiles SET next_scan=? WHERE id=1', (time.time()+300,))
        queued = self.transfer_job('after-restart')

        recovered = Organizer(self.store, self.scan.operation_lock, drive=lambda *_: self.drive)
        self.addAsyncCleanup(recovered.close)
        worker.organizer = recovered
        self.assertEqual(recovered.logs(1, 1, run_id, 1)['run']['state'], 'interrupted')
        self.assertEqual(worker.next_jobs('queued'), [])
        recovered_id = recovered.start(1, 'scheduled')
        await recovered.execute_run(recovered.ready_run())
        self.assertEqual(recovered.logs(1, 1, recovered_id, 1)['run']['state'], 'done')
        self.assertEqual(worker.next_jobs('queued')[0]['id'], queued)

    async def test_transfer_prepared_during_scan_queue_is_deferred_without_using_quota(self):
        worker = self.guangya_worker()
        queued = self.transfer_job('about-to-submit')
        job = worker.next_jobs('queued')[0]
        worker.cloud.share_size = AsyncMock(return_value=100)
        worker.cloud.submit = AsyncMock()

        async def prepare(*_, **__):
            self.scan.start(1)
            return 'access', ['file-id'], '排队样本'

        worker.cloud.prepare = AsyncMock(side_effect=prepare)
        await worker.process(job)
        worker.cloud.submit.assert_not_awaited()
        row = self.store.rows('SELECT status,attempts,transfer_bytes FROM jobs WHERE id=?', (queued,))[0]
        self.assertEqual(row, {'status': 'queued', 'attempts': 0, 'transfer_bytes': None})
        self.assertEqual(self.store.transfer_quota()['used_bytes'], 0)

    async def test_auto_cleanup_protects_unseen_nested_media_in_the_organizer_source(self):
        worker = self.guangya_worker()
        self.store.set('auto_cleanup', True)
        folders = {'parent': [{'fileId': 'source', 'fileName': '待整理', 'resType': 2},
                              {'fileId': 'other', 'fileName': '其他', 'resType': 2}],
                   'source': [{'fileId': 'season', 'fileName': 'Season 01', 'resType': 2}],
                   'season': [{'fileId': 'watch', 'fileName': '等待发现.mkv', 'resType': 1, 'fileSize': 12}],
                   'other': [{'fileId': 'safe', 'fileName': '其他目录的电影.mkv', 'resType': 1, 'fileSize': 34}]}

        async def list_folder(_, params):
            return folders[params['parentId']]

        worker.cloud.pages = AsyncMock(side_effect=list_folder)
        worker.cloud.delete_cleanup_targets = AsyncMock(return_value='cleanup-task')
        job = self.transfer_job('unseen-tree', '/')
        targets = [{'id': 'source', 'name': '待整理'}, {'id': 'other', 'name': '其他'}]
        manifest = await targets_manifest(worker.cloud, 'parent', targets)
        self.store.update_job(job, status='success', completed_at=time.time()-3700, cleanup_state='pending',
                              cleanup_manifest=manifest, cleanup_targets=json.dumps(targets))
        await worker.cleanup_due()
        worker.cloud.delete_cleanup_targets.assert_not_awaited()
        row = self.store.rows('SELECT cleanup_state,cleanup_error,cleanup_next FROM jobs WHERE id=?', (job,))[0]
        self.assertEqual(row['cleanup_state'], 'pending')
        self.assertIn('待整理视频', row['cleanup_error'])
        self.assertGreater(row['cleanup_next'], time.time())

        folders['season'] = []
        self.store.update_job(job, cleanup_next=0)
        await worker.cleanup_due()
        worker.cloud.delete_cleanup_targets.assert_awaited_once_with(['source', 'other'])

    async def test_save_cd2_qps_updates_active_run_and_keeps_legacy_prefetch(self):
        self.scan.save({'scan_concurrency': 6})
        config = self.scan.config(1)
        self.assertEqual(config['cd2_request_qps'], 2)
        run = ScanRun(1, 1)
        run.progress.queues = asyncio.Queue(1), asyncio.Queue(1)
        self.scan.drive = lambda address, token: CD2(address, token, guangya_mount='/115open')
        self.scan.active_run = run
        try:
            async with self.scan.scan_drive(config, run):
                self.assertEqual(run.status(config)['pipeline']['qps_limit'], 2)
                self.scan.save({'cd2_request_qps': 7})
                self.assertEqual(run.status(config)['pipeline']['qps_limit'], 5)
                self.assertEqual(self.scan.config(1)['cd2_request_qps'], 5)
                self.assertFalse(run.stop.is_set())
                self.assertEqual(self.scan.config(1)['scan_concurrency'], 6)
                with patch('app.cd2.get_running_loop', side_effect=RuntimeError('no running event loop')):
                    self.scan.save({'cd2_request_qps': 3})
                self.assertEqual(run.status(config)['pipeline']['qps_limit'], 3)
                with self.assertRaisesRegex(ValueError, 'CD2 请求并发数'):
                    self.scan.save({'cd2_request_qps': 0})
                self.assertEqual(self.scan.config(1)['cd2_request_qps'], 3)
        finally:
            self.scan.active_run = None

    async def test_manual_start_rechecks_new_files_and_records_run_details(self):
        candidate = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(candidate, 'new')
        self.scan.save({'stable_seconds': 1})
        await self.start_scheduler()
        run_id = self.scan.start(1)
        result = await self.wait_for_run(run_id)
        self.assertEqual(result['state'], 'done')
        self.assertIn('已整理 1 个', result['message'])
        events = self.scan.logs(1, 1, run_id, 1)['events']
        self.assertTrue(any('等待稳定' in event['message'] for event in events))
        self.assertTrue(any(candidate in event['message'] and event['message'].startswith('已整理') for event in events))
        calls = self.store.organizer_calls('tmdb', 1, run_id, 1)['items']
        self.assertTrue(calls)
        self.assertTrue(all(call['run_id'] == run_id and not call['preview'] for call in calls))
        self.assertEqual(self.store.organizer_calls('ai', 1, run_id, 1)['items'], [])

    async def test_preview_records_ai_fallback_and_tmdb_without_credentials(self):
        self.scan.save_recognition({'ai_url': 'https://model.example/v1/chat/completions', 'ai_model': 'mock', 'ai_token': 'private-ai'})
        filename = '无法识别的样本 (1989).mkv'
        self.drive.add(SOURCE + '/' + filename, 'new')
        original = self.scan.http

        def respond(request):
            if request.url.host == 'model.example':
                self.assertEqual(request.headers.get('authorization'), 'Bearer private-ai')
                return httpx.Response(200, json={'choices': [{'message': {'content':
                    '{"title":"哥斯拉vs碧奥兰蒂","year":1989,"media_type":"movie"}'}}]})
            if request.url.params.get('query') == '无法识别的样本':
                return httpx.Response(200, json={'results': []})
            return self.tmdb_route(request)

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            self.scan.http = client
            try:
                preview = await self.scan.scan(preview=True)
            finally:
                self.scan.http = original
        self.assertEqual(preview[0]['tmdb'], 18289)
        ai = self.store.organizer_calls('ai', 1, None, 1)['items']
        self.assertEqual([(row['filename'], row['state'], row['http_status'], row['preview']) for row in ai],
                         [(filename, 'success', 200, 1)])
        combined = self.store.organizer_calls(None, None, None, 1)
        self.assertTrue(any(row['state'] == 'no_result' for row in combined['items']))
        self.assertTrue(all(row['run_id'] is None and row['elapsed_ms'] >= 0 for row in combined['items']))
        self.assertNotIn('private-', str(combined))
        self.assertNotIn('https://model.example', str(combined))

    async def test_tmdb_timeout_retries_then_pauses_and_resumes_same_run(self):
        self.scan.save({'stable_seconds': 0})
        self.drive.add(SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'new')
        run_id = self.scan.start(1)
        with patch.object(self.tmdb, 'get', side_effect=httpx.ReadTimeout('secret')) as request, \
                patch('app.organizer_lookup.asyncio.sleep', new_callable=AsyncMock) as wait:
            await self.scan.execute_run(self.scan.ready_run())
        self.assertEqual(request.await_count, 3)
        self.assertEqual([c for c in wait.await_args_list if c.args[0]], [call(10), call(30)])
        row = self.store.rows('SELECT state,message FROM organizer_runs WHERE id=?', (run_id,))[0]
        self.assertEqual(row['state'], 'paused')
        self.assertIn('TMDB', row['message'])
        self.assertEqual(self.store.rows('SELECT paused FROM organizer_scan_checkpoints WHERE run_id=?',
                                         (run_id,))[0]['paused'], 1)
        self.assertFalse(self.drive.writes)
        self.assertEqual(self.scan.start(1), run_id)
        await self.scan.execute_run(self.scan.ready_run())
        self.assertEqual(self.store.rows('SELECT state FROM organizer_files')[0]['state'], 'done')

    async def test_tmdb_retry_recovers_per_request_and_logs_attempts(self):
        lookup = TMDB(self.tmdb, self.scan.config(), None, run_id=42, store=self.store)
        ok = httpx.Response(200, json={'id': 1})
        with patch.object(self.tmdb, 'get', side_effect=[httpx.ConnectTimeout('slow'), httpx.Response(504),
                                                         ok, httpx.Response(408), ok]), \
                patch('app.organizer_lookup.asyncio.sleep', new_callable=AsyncMock) as wait:
            for path in ('/movie/1', '/tv/1'):
                self.assertEqual(await lookup.request(path), {'id': 1})
        self.assertEqual(wait.await_args_list, [call(10), call(30), call(10)])
        rows = self.store.rows('SELECT state FROM organizer_lookup_calls ORDER BY id')
        self.assertEqual([r['state'] for r in rows], ['timeout', 'timeout', 'success', 'timeout', 'success'])

    async def test_tmdb_http_timeout_outside_organizer_does_not_retry(self):
        for options in ({'preview': True}, {'strm_plan_id': 1}):
            for status in (408, 504):
                lookup = TMDB(self.tmdb, self.scan.config(), None, run_id=42, **options)
                with self.subTest(options=options, status=status), \
                        patch.object(self.tmdb, 'get', return_value=httpx.Response(status)) as request, \
                        patch('app.organizer_lookup.asyncio.sleep') as wait:
                    with self.assertRaises(LookupError):
                        await lookup.request('/movie/1')
                    request.assert_awaited_once()
                    wait.assert_not_awaited()

    async def test_tmdb_connect_error_backoff_is_interruptible(self):
        self.scan.save({'stable_seconds': 0})
        self.drive.add(SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'new')
        run_id = self.scan.start(1)
        started = asyncio.Event()
        original_note = self.scan.note

        def note(run, message, level='info'):
            original_note(run, message, level)
            if 'TMDB 连接失败，10 秒后重试' in message:
                started.set()

        with patch.object(self.tmdb, 'get', side_effect=httpx.ConnectError('secret')) as request, \
                patch.object(self.scan, 'note', note):
            task = asyncio.create_task(self.scan.execute_run(self.scan.ready_run()))
            try:
                await asyncio.wait_for(started.wait(), 3)
                self.scan.stop(1, pause=True)
                await asyncio.wait_for(task, 3)
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(request.await_count, 1)
        self.assertFalse(self.scan.tmdb_pool.inflight)
        self.assertEqual(self.scan.live_status()['resumable'][0]['run_id'], run_id)

    async def test_call_history_counts_transport_requests_and_keeps_timeout_result(self):
        def respond(request):
            if request.url.path.endswith('/2'):
                raise httpx.ReadTimeout('token in exception body', request=request)
            return httpx.Response(200, json={'id': 1})

        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            lookup = TMDB(client, self.scan.config(), self.scan.rules(self.scan.config()), store=self.store)
            await lookup.request('/movie/1', '样本.mkv')
            await lookup.request('/movie/1', '另一个文件.mkv')
            with self.assertRaises(LookupError):
                await lookup.request('/movie/2', '超时样本.mkv')

        calls = self.store.organizer_calls('tmdb', 1, None, 1)['items']
        self.assertEqual([(row['state'], row['http_status']) for row in calls],
                         [('timeout', None), ('timeout', None), ('success', 200)])
        self.assertNotIn('token in exception body', str(calls))

    async def test_tmdb_season_not_found_is_reused_within_one_scan(self):
        path = '/tv/241/season/3'
        filenames = ('样本剧 - S03E01.mkv', '样本剧 - S03E02.mkv')
        responses = iter((httpx.Response(404), httpx.Response(200, json={'episodes': [{'episode_number': 1}]})))
        config = self.scan.config()
        rules = self.scan.rules(config)

        async with httpx.AsyncClient(transport=httpx.MockTransport(lambda request: next(responses))) as client:
            lookup = TMDB(client, config, rules, store=self.store, run_id=1)
            for filename in filenames:
                self.assertIsNone(await lookup.request(path, filename))
            next_scan = TMDB(client, config, rules, store=self.store, run_id=2)
            self.assertEqual(await next_scan.request(path, filenames[0]), {'episodes': [{'episode_number': 1}]})

        calls = self.store.organizer_calls('tmdb', 1, None, 1)['items']
        self.assertEqual([(row['run_id'], row['state'], row['http_status']) for row in calls],
                         [(2, 'success', 200), (1, 'no_result', 404)])

    async def test_ai_timeout_records_review_and_finishes_the_rest_of_the_run(self):
        self.scan.save({'stable_seconds': 0})
        self.scan.save_recognition({'ai_url': 'https://model.example/v1/chat/completions', 'ai_model': 'mock'})
        stalled = SOURCE + '/需要 AI 的样本 (1989).mkv'
        candidate = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(stalled, 'stalled')
        self.drive.add(candidate, 'ready')

        def respond(request):
            if request.url.host == 'model.example':
                raise httpx.ReadTimeout('private exception text', request=request)
            if request.url.params.get('query') == '需要 AI 的样本':
                return httpx.Response(200, json={'results': []})
            return self.tmdb_route(request)

        original = self.scan.http
        async with httpx.AsyncClient(transport=httpx.MockTransport(respond)) as client:
            self.scan.http = client
            try:
                run_id = self.scan.start(1)
                await self.scan.execute_run(self.scan.ready_run())
                next_run = self.scan.start(1, 'scheduled')
                await self.scan.execute_run(self.scan.ready_run())
            finally:
                self.scan.http = original

        logs = self.scan.logs(1, 1, run_id, 1)
        self.assertEqual(logs['run']['state'], 'done')
        self.assertTrue(any(stalled in event['message'] and AI_TIMEOUT_REVIEW in event['message'] for event in logs['events']))
        row = self.store.rows('SELECT state,plan,message FROM organizer_files WHERE source=?', (stalled,))[0]
        self.assertEqual(row, {'state': 'review', 'plan': '', 'message': AI_TIMEOUT_REVIEW})
        self.assertIn(stalled, self.drive.entries)
        self.assertIn(MOVIE + '/' + basename(candidate), self.drive.entries)
        calls = self.store.organizer_calls('ai', 1, None, 1)['items']
        self.assertEqual([(call['run_id'], call['state']) for call in calls], [(run_id, 'timeout')])
        self.assertEqual(self.scan.logs(1, 1, next_run, 1)['run']['state'], 'done')

    async def test_stop_waits_for_inflight_move_and_another_profile_still_runs(self):
        self.scan.save({'wash': True})
        old = self.old_movie()
        new = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(new, 'new')
        await self.scan.scan()
        self.store.execute("UPDATE organizer_files SET created=0 WHERE state='waiting'")

        entered, release = asyncio.Event(), asyncio.Event()
        original_move = self.drive.move

        async def wait_for_receipt(source, folder, *, before_send=None):
            if before_send is not None:
                before_send()
            if source == new:
                entered.set()
                await release.wait()
            return await original_move(source, folder)

        self.drive.move = wait_for_receipt
        other_source = '/115open/另一目录'
        self.drive.add_folder(other_source)
        second = self.scan.create('另一方案', {'source': other_source}, 1)
        self.scan.save({'enabled': True}, second)
        await self.start_scheduler()
        first_run = self.scan.start(1)
        await asyncio.wait_for(entered.wait(), 2)
        cancelled = self.scan.start(second)
        self.scan.stop(second)
        self.assertEqual((await self.wait_for_run(cancelled))['state'], 'stopped')
        self.store.execute('UPDATE organizer_profiles SET next_scan=0 WHERE id=?', (second,))
        self.scan.stop(1)
        self.assertEqual(self.scan.status()['profile']['run_state'], 'stopping')
        release.set()
        result = await self.wait_for_run(first_run)
        self.assertEqual(result['state'], 'stopped')
        self.assertIn(old, self.drive.entries)
        self.assertNotIn(new, self.drive.entries)
        self.assertEqual(self.scan.status(profile_id=second)['items'], [])
        second_run = await asyncio.wait_for(self.next_scheduled_run(second), 2)
        self.assertEqual((await self.wait_for_run(second_run))['state'], 'done')
        with self.assertRaisesRegex(ValueError, '不属于'):
            self.scan.logs(second, 1, first_run, 1)
        self.assertEqual((await self.wait_for_run(self.scan.start(1)))['state'], 'done')
        self.assertNotIn(old, self.drive.entries)
        self.assertEqual([w[1] for w in self.drive.writes if w[0] == 'move'], [new, old])

    async def next_scheduled_run(self, profile_id):
        while True:
            rows = self.store.rows("SELECT id FROM organizer_runs WHERE profile_id=? AND trigger='scheduled'", (profile_id,))
            if rows:
                return rows[0]['id']
            await asyncio.sleep(.01)

    async def test_mp_wash_mode_skips_tmdb_lookup_and_runs_mediatidy_wash_scoring(self):
        self.scan.save({'mode': 'mp_wash', 'tmdb_token': '', 'enabled': True, 'wash': True,
                        'retired': RETIRED, 'source': SOURCE, 'archive': ARCHIVE})
        rel = '电影/流浪地球 (2019) [tmdbid-535167]'
        for base in (SOURCE, ARCHIVE):
            self.drive.add_folder(f'{base}/电影')
            self.drive.add_folder(f'{base}/{rel}')
        old_path = f'{ARCHIVE}/{rel}/流浪地球.1080p.WEB-DL.mkv'
        new_path = f'{SOURCE}/{rel}/流浪地球.2160p.BluRay.REMUX.mkv'
        self.drive.entries[old_path] = Entry(old_path, 'old-id', size=2_000_000_000, modified='1')
        self.drive.entries[new_path] = Entry(new_path, 'new-id', size=20_000_000_000, modified='2')
        await self.scan.scan()
        self.store.execute('UPDATE organizer_files SET created=created-60')
        await self.scan.scan()
        self.assertEqual(self.store.rows('SELECT * FROM organizer_lookup_calls'), [])
        self.assertIn(f'{ARCHIVE}/{rel}/流浪地球.2160p.BluRay.REMUX.mkv', self.drive.entries)
        self.assertNotIn(old_path, self.drive.entries)
        self.assertTrue(any(p.startswith(RETIRED + '/') and p.endswith('/流浪地球.1080p.WEB-DL.mkv') for p in self.drive.entries))

    async def test_mp_wash_mode_sends_untagged_file_to_review(self):
        self.scan.save({'mode': 'mp_wash', 'tmdb_token': '', 'enabled': True,
                        'source': SOURCE, 'archive': ARCHIVE, 'retired': RETIRED})
        self.drive.add_folder(f'{SOURCE}/电影')
        self.drive.add_folder(f'{SOURCE}/电影/无编号电影 (2025)')
        untagged = f'{SOURCE}/电影/无编号电影 (2025)/movie.mkv'
        self.drive.add(untagged, 'untagged-id')
        await self.scan.scan()
        self.store.execute('UPDATE organizer_files SET created=created-60')
        await self.scan.scan()
        item = self.scan.status()['items'][0]
        self.assertEqual(item['state'], 'review')
        self.assertIn('TMDB', item['message'])
        self.assertIn(untagged, self.drive.entries)

    async def test_external_mode_protects_cleanup_without_blocking_transfers_or_scanning(self):
        self.scan.save({'mode': 'external', 'tmdb_token': '', 'enabled': True, 'wash': False,
                        'retired': '', 'source': '/光鸭云盘/待整理', 'archive': '/光鸭云盘/Media'})
        with self.assertRaisesRegex(ValueError, '外部整理模式'):
            self.scan.start(1)
        self.assertFalse(self.scan.holds_transfer('/待整理'))
        job = {'target_name': '/待整理', 'cleanup_folder': 'f1', 'cleanup_name': '未移走.mkv', 'cleanup_targets': ''}
        manifest = json.dumps(['parent', 'f1', 1, '未移走.mkv', 100, ''])
        self.assertTrue(self.scan.protects_cleanup(job, manifest))

    def test_metainfo_parses_fansub_bilingual_specials_and_cn_seasons(self):
        anime = parse_name('[ANi] 葬送的芙莉莲 - 01 [1080P][Baha][WEB-DL][AAC]')
        self.assertEqual((anime.title, anime.season, anime.episodes, anime.kind), ('葬送的芙莉莲', 1, (1,), 'tv'))

        bilingual = parse_name('流浪地球2.The.Wandering.Earth.II.2023.2160p.WEB-DL.DDP5.1.HDR-FRDS')
        self.assertEqual((bilingual.title, bilingual.en_title, bilingual.year), ('流浪地球2', 'The Wandering Earth II', 2023))

        xep = parse_name('庆余年.1x03-04.2160p.高码.国语中字')
        self.assertEqual((xep.title, xep.season, xep.episodes), ('庆余年', 1, (3, 4)))

        cn_season = parse_name('第05集.2160p', '庆余年 第二季 (2024)')
        self.assertEqual((cn_season.title, cn_season.year, cn_season.season, cn_season.episodes), ('庆余年', 2024, 2, (5,)))

        special = parse_name('进击的巨人.SP01.1080p')
        self.assertEqual((special.title, special.season, special.episodes), ('进击的巨人', 0, (1,)))

    async def test_tmdb_bilingual_scoring_year_drift_and_series_folder_cache(self):
        searches = []

        def handler(request):
            path = request.url.path
            if path.startswith('/3/search/'):
                searches.append((path, request.url.params.get('query'), request.url.params.get('year')))
            if path == '/3/search/movie' and request.url.params.get('query') == 'Dune Part Two':
                return httpx.Response(200, json={'results': [
                    {'id': 693134, 'title': '沙丘：第二部', 'original_title': 'Dune: Part Two', 'release_date': '2024-02-27'}
                ]})
            if path == '/3/search/movie' and request.url.params.get('query') == '影展佳片':
                if request.url.params.get('year') == '2023':
                    return httpx.Response(200, json={'results': []})
                return httpx.Response(200, json={'results': [
                    {'id': 777, 'title': '影展佳片', 'original_title': 'Festival Film', 'release_date': '2024-03-01'}
                ]})
            if path == '/3/search/tv' and request.url.params.get('query') == '庆余年':
                return httpx.Response(200, json={'results': [
                    {'id': 95001, 'name': '庆余年', 'original_name': 'Joy of Life', 'first_air_date': '2019-11-26'}
                ]})
            if path == '/3/tv/95001/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': 1}, {'episode_number': 2}]})
            if path == '/3/tv/95001':
                return httpx.Response(200, json={'id': 95001, 'name': '庆余年', 'original_name': 'Joy of Life', 'first_air_date': '2019-11-26'})
            return httpx.Response(200, json={'results': []})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            lookup = TMDB(client, {'tmdb_token': 'test-token'}, Rules([RULES], '', ''))
            # 1. Bilingual movie matches via en_title even when cn_title differs from TMDB zh title
            clues = parse_name('沙丘2.Dune.Part.Two.2024.2160p.WEB-DL')
            self.assertEqual(await lookup.match(clues, '沙丘2.Dune.Part.Two.2024.2160p.WEB-DL.mkv'), ('movie', 693134))
            # 2. +/-1 year release drift fallback
            drift = parse_name('影展佳片.2023.1080p')
            self.assertEqual(await lookup.match(drift, '影展佳片.2023.1080p.mkv'), ('movie', 777))
            # 3. Series folder cache: episode 2 reuses verified TV show without another /search/tv
            ep1 = Entry('/115open/待整理/庆余年 (2019)/Season 01/S01E01.mkv', 'e1', size=100)
            ep2 = Entry('/115open/待整理/庆余年 (2019)/Season 01/S01E02.mkv', 'e2', size=100)
            c1, m1 = await lookup.recognize(ep1)
            tv_searches_after_ep1 = sum(1 for p, _, _ in searches if p == '/3/search/tv')
            c2, m2 = await lookup.recognize(ep2)
            tv_searches_after_ep2 = sum(1 for p, _, _ in searches if p == '/3/search/tv')
            self.assertEqual((c1.tmdb, c1.episodes, m1['title']), (95001, (1,), '庆余年'))
            self.assertEqual((c2.tmdb, c2.episodes, m2['title']), (95001, (2,), '庆余年'))
            self.assertEqual(tv_searches_after_ep1, tv_searches_after_ep2)

    async def test_verified_release_survives_turns_and_keeps_episode_proofs_local(self):
        counts = ScanRun(1, 1).index_counts
        identities = SeriesIdentities().bind(('profile', 'root', 1), counts)
        root = '/光鸭云盘/待整理'

        def item(n, *, year=2024, season=1, tag=''):
            name = f'样本剧.{year}.S{season:02}E{n:02}.1080p{tag}.mkv'
            return Entry(f'{root}/批次{n}/样本剧/{name}', str(n), size=100)

        async def match(*args, **kwargs):
            await asyncio.sleep(0)
            return 'tv', 241

        identify = AsyncMock(side_effect=match)
        async def season(path, *args, **kwargs):
            number = int(path.rsplit('/', 1)[1])
            return {'season_number': number, 'episodes': [{'episode_number': n} for n in (1, 2, 3, 4, 6)]}

        def turn():
            lookup = TMDB(None, {'source': root}, Rules([RULES], '', ''), run_id=1)
            lookup.series_identities = identities
            lookup.match = identify
            lookup.detail = AsyncMock(return_value={'id': 241, 'name': '样本剧', 'first_air_date': '2024-01-01'})
            lookup.request = AsyncMock(side_effect=season)
            return lookup

        a, b = await asyncio.gather(turn().recognize(item(1)), turn().recognize(item(2)))
        self.assertEqual((a[0].episodes, b[0].episodes), ((1,), (2,)))
        identify.assert_awaited_once()
        self.assertEqual(counts['series_identity_wait'], 1)
        # The third original episode maps to a different season via MP.
        lookup = turn()
        c, _ = await lookup.recognize(item(3))
        self.assertEqual((c.season, c.episodes), (2, (1,)))
        self.assertEqual(lookup.request.await_args.args[0], '/tv/241/season/2')
        identify.assert_awaited_once()
        self.assertEqual(counts['series_identity_reuse'], 2)
        identities.bind(('profile', 'new-root', 1), counts)
        self.assertFalse(identities.titles)
        await turn().recognize(item(1))
        with self.assertRaisesRegex(Review, '季集在 TMDB'):
            await turn().recognize(item(5))
        self.assertEqual(identify.await_count, 2)
        # A remake, a missing year or an explicit ID cannot borrow the show.
        await turn().recognize(item(6, year=1999))
        await turn().recognize(item(6, year=''))
        await turn().recognize(item(6, tag=' [tmdbid-241]'))
        self.assertEqual(identify.await_count, 5)
        self.assertFalse(identities.locks)

    async def test_series_release_does_not_spread_failure_or_mixed_identity(self):
        root = '/光鸭云盘/待整理'
        shared = SeriesIdentities()
        lookup = TMDB(None, {'source': root}, Rules([RULES], '', ''), run_id=2)
        lookup.series_identities = shared
        lookup.match = AsyncMock(side_effect=[TMDBUnavailable('timeout'), ('tv', 242), ('tv', 243), ('tv', 242)])
        lookup.detail = AsyncMock(return_value={'name': '样本剧', 'first_air_date': '2024-01-01'})
        lookup.request = AsyncMock(return_value={'episodes': [{'episode_number': 1}]})

        def item(n):
            return Entry(f'{root}/批次{n}/样本剧/样本剧.2024.S01E01.mkv', str(n), size=110)

        with self.assertRaises(TMDBUnavailable):
            await lookup.recognize(item(1))
        self.assertFalse(shared.titles)
        self.assertFalse(shared.locks)
        await lookup.recognize(item(2))
        with patch.object(lookup, '_sibling_status', return_value=(None, True)):
            c, _ = await lookup.recognize(item(3))
            self.assertEqual(c.tmdb, 243)
        self.assertEqual((await lookup.recognize(item(4)))[0].tmdb, 242)
        self.assertEqual(lookup.match.await_count, 4)
        self.assertEqual(shared.counts['series_identity_reuse'], 0)

    async def test_series_cache_does_not_reuse_different_release_year(self):
        def handler(request):
            if request.url.path in ('/3/tv/241', '/3/tv/242'):
                fid = int(request.url.path.rsplit('/', 1)[1])
                year = 2024 if fid == 241 else 1999
                return httpx.Response(200, json={'id': fid, 'name': '样本剧', 'first_air_date': f'{year}-01-01'})
            if '/season/' in request.url.path:
                return httpx.Response(200, json={'air_date': '2025-01-01',
                                                'episodes': [{'episode_number': 1}, {'episode_number': 2}]})
            return httpx.Response(200, json={'results': []})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            folder = '/光鸭云盘/待整理/混放目录/样本剧'
            for fid, first, other in ((241, 2024, 1999), (242, 1999, 2024)):
                lookup = TMDB(client, {'tmdb_token': 'test-token'}, Rules([RULES], '', ''))
                await lookup.recognize(Entry(f'{folder} ({first}) S02E01 [tmdbid-{fid}].mkv', 'a', size=100))
                self.assertTrue(lookup.series_cache)
                with self.assertRaises(Review):
                    await lookup.recognize(Entry(f'{folder} ({other}) S02E02.mkv', 'b', size=100))
                for year, season in ((2025, 2), (first, 1)):
                    clues, _ = await lookup.recognize(Entry(f'{folder} ({year}) S0{season}E02.mkv', 'c', size=100))
                    self.assertEqual(clues.tmdb, fid)

    async def test_ai_disambiguates_colliding_tmdb_candidates_and_rejects_hallucinated_ids(self):
        ai_reply = {'media_type': 'movie', 'id': 2002}

        def handler(request):
            if request.url.path == '/3/search/movie':
                return httpx.Response(200, json={'results': [
                    {'id': 1001, 'title': '沙丘', 'original_title': 'Dune', 'release_date': '1984-12-14', 'overview': '老版'},
                    {'id': 2002, 'title': '沙丘', 'original_title': 'Dune', 'release_date': '2021-10-22', 'overview': '新版'},
                ]})
            if request.url.path == '/3/search/tv':
                return httpx.Response(200, json={'results': []})
            if request.url.path == '/v1/chat/completions':
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps(ai_reply)}}]})
            return httpx.Response(404)

        cfg = {'tmdb_token': 'test-token', 'ai_url': 'http://ai.local/v1/chat/completions', 'ai_model': 'gpt-test', 'ai_token': ''}
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            lookup = TMDB(client, cfg, Rules([RULES], '', ''))
            clues = parse_name('沙丘.2160p.HDR')
            self.assertEqual(await lookup.match(clues, '沙丘.2160p.HDR.mkv'), ('movie', 2002))
            # Hallucinated ID not in TMDB candidates must be rejected safely
            ai_reply['id'] = 999999
            with self.assertRaisesRegex(Exception, '同名'):
                await lookup.match(clues, '沙丘.2160p.HDR.mkv')

    async def test_numeric_episode_filename_and_obfuscated_folder_default_season_one(self):
        parsed = parse_name('10 4K', 'B 不为亻知的🥁🔟（2026）')
        self.assertEqual((parsed.episodes, parsed.season, parsed.year, parsed.kind), ((10,), 1, 2026, 'tv'))

        def handler(request):
            if request.url.path == '/v1/chat/completions':
                body = json.loads(request.content)
                if 'candidates' in body['messages'][1]['content']:
                    return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({'media_type': 'tv', 'id': 8888})}}]})
                # Even if AI returns season=null with episodes=[10], organizer_lookup defaults season=1.
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'title': '不为人知的故事', 'en_title': '', 'year': 2026,
                    'media_type': 'tv', 'season': None, 'episodes': [10],
                })}}]})
            if request.url.path == '/3/search/tv':
                if request.url.params.get('query') == '不为人知的故事':
                    return httpx.Response(200, json={'results': [
                        {'id': 8888, 'name': '不为人知的故事', 'original_name': 'Untold Story', 'first_air_date': '2026-01-15'}
                    ]})
                return httpx.Response(200, json={'results': []})
            if request.url.path == '/3/tv/8888/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': 10}]})
            if request.url.path == '/3/tv/8888':
                return httpx.Response(200, json={'id': 8888, 'name': '不为人知的故事', 'original_name': 'Untold Story', 'first_air_date': '2026-01-15'})
            return httpx.Response(200, json={'results': []})

        cfg = {'tmdb_token': 'test-token', 'ai_url': 'http://ai.local/v1/chat/completions', 'ai_model': 'gpt-test', 'ai_token': ''}
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            lookup = TMDB(client, cfg, Rules([RULES], '', ''))
            entry = Entry('/光鸭云盘/Media待刮削/B 不为亻知的🥁🔟（2026）/10 4K.mkv', 'f10', size=100)
            clues, media = await lookup.recognize(entry)
            self.assertEqual((clues.tmdb, clues.season, clues.episodes, media['title']), (8888, 1, (10,), '不为人知的故事'))

    async def test_numbered_episode_titles_share_verified_show_after_first_retired(self):
        self.scan.save({'wash': True, 'rename': True, 'stable_seconds': 0})
        self.scan.save_recognition({'ai_url': 'http://ai.local/v1/chat/completions', 'ai_model': 'qwen'})
        folder = SOURCE + '/【G】灮 阝月 ZHi 夕 卜'
        season = ARCHIVE + '/电视剧/光阴之外 (2025) [tmdbid-281233]/Season 01'
        for path in (folder, dirname(dirname(season)), dirname(season), season):
            self.drive.add_folder(path)
        self.drive.add(season + '/光阴之外 - S01E01.2160p.mkv', 'resident')
        names = [
            '01 为.了.活.着~[4K][HEVC.AAC][2025-12-28].mp4',
            '13 我应该在船底~[4K][HEVC.AAC][2026.03.14].mp4',
            '14 “坚不可摧”的盟友~ [4K][HEVC.AAC][2026.03.21].mp4',
            '15 欠我的都得还 [4K][HEVC.AAC][2026.03.28].mp4',
            '28~[4K][HEVC.AAC][2026.06.27].mp4',
            '51~[4K][HEVC.AAC][2026.12.05].mp4',
        ]
        for name in names:
            self.drive.add(f'{folder}/{name}', name[:2])
        calls, ai = [], []
        show = {'id': 281233, 'name': '光阴之外', 'first_air_date': '2025-12-28'}

        def handler(request):
            if request.url.host == 'ai.local':
                filename = json.loads(json.loads(request.content)['messages'][1]['content'])['filename']
                ai.append(filename)
                answer = {'title': '光阴之外', 'year': 2025, 'media_type': 'tv',
                          'season': 1, 'episodes': [int(filename[:2])]}
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps(answer)}}]})
            path = request.url.path
            calls.append((path, request.url.params.get('query')))
            if path == '/3/tv/281233/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': i} for i in range(1, 52)]})
            if path == '/3/tv/281233':
                return httpx.Response(200, json=show)
            matched = path == '/3/search/tv' and request.url.params.get('query') == '光阴之外'
            return httpx.Response(200, json={'results': [show] if matched else []})

        await self.scan.http.aclose()
        self.scan.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        await self.scan.scan()
        self.assertEqual(ai, [names[0]])
        self.assertFalse(any(path == '/3/search/movie' for path, _ in calls))
        self.assertEqual(calls.count(('/3/tv/281233/season/1', None)), 1)
        self.assertEqual(calls.count(('/3/tv/281233', None)), 1)
        self.assertFalse(any(query and query[:2].isdigit() for _, query in calls))
        self.assertIn(RETIRED + '/' + names[0], self.drive.entries)
        for name in names[1:]:
            dest = f'{season}/光阴之外 - S01E{name[:2]}.mp4'
            self.assertEqual(self.drive.entries[dest].id, name[:2])
        self.assertEqual(self.store.list_name_memory()['total'], 0)

    async def test_numbered_release_checks_each_episode_and_does_not_cache_unverified_ai(self):
        folder = SOURCE + '/待还原剧名/Season 02'
        config = {**self.scan.config(), 'ai_url': 'http://ai.local', 'ai_model': 'test'}

        def handler(request):
            if request.url.path == '/3/search/tv' and request.url.params.get('query') == '样本剧':
                return httpx.Response(200, json={'results': [{'id': 241, 'name': '样本剧'}]})
            return self.tmdb_route(request)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            lookup = TMDB(client, config, Rules([RULES], '', ''), store=self.store)
            guesses = [parse_name('样本剧.S02E02'), parse_name('错误候选.S02E01'), parse_name('样本剧.S02E02')]
            with patch.object(lookup, 'ai', side_effect=guesses) as ai:
                with self.assertRaisesRegex(Review, '集号与 AI'):
                    await lookup.recognize(Entry(folder + '/01 先行版~[4K].mp4', 'early'))
                with self.assertRaisesRegex(Review, '暂无唯一'):
                    await lookup.recognize(Entry(folder + '/01 开篇~[4K].mp4', '1'))
                clues, media = await lookup.recognize(Entry(folder + '/02 再遇~[4K].mp4', '2'))
                self.assertEqual((clues.tmdb, clues.season, clues.episodes), (241, 2, (2,)))
                self.assertEqual(media['alias_sample']['raw_alias'], '待还原剧名')
                with self.assertRaisesRegex(Review, '季集在 TMDB 上未能核实'):
                    await lookup.recognize(Entry(folder + '/99~[4K].mp4', '99'))
                self.assertEqual(ai.await_count, 3)

    async def test_special_sort_number_cannot_become_regular_by_ai_om_or_duplicate_hint(self):
        config, rules = self.scan.config(), Rules([RULES], '', '')
        lookup = TMDB(self.tmdb, config, rules, store=self.store)
        lookup.ai, lookup.match = AsyncMock(), AsyncMock()
        resource = {'identity': dict(media_type='tv', tmdb_id=240193, season=1, episodes=[32])}
        for name in ('14-番外1', '32-番外 阿.离.惊.鸿.舞', '43-虎年特别篇', '94-番 外 特.別.篇',
                     '番外第1话', '32-番外 S01E32', '02 番外~[4K]'):
            entry = Entry(f'{SOURCE}/王者？别闹！/001-050/{name}.mp4', '32', size=200, modified='stamp')
            with self.subTest(name=name), self.assertRaisesRegex(Review, '番外'):
                await lookup.recognize(entry, cached_resource=resource)
            with patch.object(self.scan, 'duplicate_paths') as hints:
                with self.assertRaisesRegex(Review, '番外'):
                    await self.scan.identify_candidate(lookup, rules, config, entry)
                hints.assert_not_called()
        lookup.ai.assert_not_awaited()
        lookup.match.assert_not_awaited()
        self.assertFalse(self.tmdb_calls)
        extra = replace(entry, path=SOURCE + '/花絮/32-番外 花絮.mp4')
        self.assertIsNone(clip_kind(extra, SOURCE, lambda _: 60))

    async def test_explicit_episode_before_special_caption_and_season_zero_remain_distinct(self):
        lookup = TMDB(self.tmdb, self.scan.config(), Rules([RULES], '', ''), store=self.store)
        lookup.match = AsyncMock(return_value=('tv', 240193))
        lookup.detail = AsyncMock(return_value={'name': '王者？别闹！', 'first_air_date': '2017-06-03'})
        lookup.ai = AsyncMock()
        for name, season, number in (
                ('35-第32话 正片', 1, 32), ('47-第43話 正片', 1, 43),
                ('53-第49话 兔年特别篇', 1, 49), ('66-WangZhe？BieNao！第62话 龙年新春特别篇', 1, 62),
                ('新春特别篇.S00E03', 0, 3), ('番外.SP02', 0, 2)):
            lookup.request = AsyncMock(return_value={'season_number': season, 'episodes': [{'episode_number': number}]})
            file = Entry(f'{SOURCE}/王者？别闹！/{name}.mp4', str(number))
            clues, _ = await lookup.recognize(file)
            self.assertEqual((clues.season, clues.episodes), (season, (number,)), name)
            self.assertEqual(lookup.request.await_args.args[0], f'/tv/240193/season/{season}')
        lookup.ai.assert_not_awaited()

    async def test_old_misnumbered_special_blocks_wash_of_regular_episode(self):
        config = dict(self.scan.config(), wash=True, rename=True)
        rules = Rules([RULES], '', '')
        lookup = TMDB(self.tmdb, config, rules, store=self.store)
        lookup.match = AsyncMock(return_value=('tv', 240193))
        lookup.detail = AsyncMock(return_value={'name': '王者？别闹！', 'first_air_date': '2017-06-03'})
        lookup.request = AsyncMock(return_value={'episodes': [{'episode_number': 32}]})
        series = ARCHIVE + '/电视剧/王者？别闹！ (2017) [tmdbid-240193]'
        folder = series + '/Season 01'
        for path in (ARCHIVE + '/电视剧', series, folder):
            self.drive.add_folder(path)
        old = folder + '/王者？别闹！ - S01E32 - 1080p.mp4'
        self.drive.add(old, 'special')
        source = replace(self.drive.entries[old], path=SOURCE + '/32-番外 阿离.mp4')
        row = self.scan.discover('scope', source)
        self.scan.update(row['id'], state='done', destination=old)
        regular = replace(source, path=SOURCE + '/35-第32话 正片 2160p.mp4', id='regular')
        with self.assertRaisesRegex(Review, '历史番外'):
            await self.scan.plan(self.drive, lookup, rules, config, regular, 'scope')
        self.assertFalse(self.drive.writes)

    async def test_numbered_release_respects_other_titles_specials_and_mixed_folders(self):
        lookup = TMDB(self.tmdb, self.scan.config(), Rules([RULES], '', ''), store=self.store)
        folder = SOURCE + '/样本剧/Season 02'
        with patch.object(lookup, 'match', return_value=('tv', 241)):
            await lookup.recognize(Entry(folder + '/01 开篇~[4K].mp4', '1'))

        async def independent(path):
            with patch.object(lookup, 'match', side_effect=Review('独立识别')) as match:
                with self.assertRaisesRegex(Review, '独立识别'):
                    await lookup.recognize(Entry(path, 'independent'))
                parent = dirname(path)
                original = parse_name(splitext(basename(path))[0], basename(parent), basename(dirname(parent)))
                self.assertEqual(match.await_args.args[0], original, path)

        with self.assertRaisesRegex(Review, '番外'):
            await lookup.recognize(Entry(folder + '/02 番外~[4K].mp4', 'special'))
        for filename in ('12 Angry Men (1957).mkv', '02 另一部 (2008)~[4K].mp4', '02 另一部~[4K][1999].mp4',
                         '02 特辑~[4K].mp4', '02-03 连集~[4K].mp4',
                         '02 SP01~[4K].mp4', '02 另一部 S01E02~[4K].mp4', '02 其他 [tmdbid-77]~[4K].mp4'):
            await independent(folder + '/' + filename)
        for base in (SOURCE, SOURCE + '/电影/某影片', SOURCE + '/多部合集', SOURCE + '/样本剧/Season 00'):
            await independent(base + '/02 单独作品~[4K].mp4')

        # A movie discovered in this scan disqualifies even a previously verified folder.
        await lookup.recognize(Entry(folder + '/哥斯拉vs碧奥兰蒂 (1989) [tmdbid-18289].mkv', 'movie'))
        await independent(folder + '/02 另一部~[4K].mp4')

        # The same exclusion applies to mixed history in a fresh scan.
        for fid in (241, 999):
            record = self.scan.discover('history', Entry(f'{folder}/{fid}.mkv', str(fid), size=9000), 1)
            self.scan.update(record['id'], state='done', plan=json.dumps({'tmdb': fid, 'kind': 'tv'}))
        lookup = TMDB(self.tmdb, self.scan.config(), Rules([RULES], '', ''), store=self.store)
        await independent(folder + '/02 另一部~[4K].mp4')

    async def test_numbered_release_honors_corrected_and_rejected_file_aliases(self):
        lookup = TMDB(self.tmdb, self.scan.config(), Rules([RULES], '', ''), store=self.store)
        folder = SOURCE + '/样本剧'
        with patch.object(lookup, 'match', return_value=('tv', 241)):
            await lookup.recognize(Entry(folder + '/03 开篇~[4K].mp4', '3'))
        # Existing rules remap episodes 3 and 4 to S02E01 and S02E02.
        episode = Entry(folder + '/04 单片~[4K].mp4', '4')
        original = dict(title='样本剧', original_title='样本剧', media_type='tv', tmdb_id=241, year=2024)
        record = self.store.save_name_memory('04单片', '04 单片~', original)
        self.store.delete_name_memory(record['id'], record['version'])
        with self.assertRaisesRegex(Review, '人工否定'):
            await lookup.recognize(episode)
        corrected = dict(title='哥斯拉vs碧奥兰蒂', original_title='Godzilla', media_type='movie', tmdb_id=18289, year=1989)
        self.store.save_name_memory('04单片', '04 单片~', corrected)
        clues, media = await lookup.recognize(episode)
        self.assertEqual((clues.kind, clues.tmdb, clues.episodes), ('movie', 18289, ()))
        self.assertEqual(media['memory_hit']['raw_alias'], '04 单片~')

    async def test_obfuscated_series_folder_calls_ai_only_once_across_episodes(self):
        ai_calls = 0

        def handler(request):
            nonlocal ai_calls
            if request.url.path == '/v1/chat/completions':
                ai_calls += 1
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'title': '沧元图', 'en_title': '', 'year': 2023,
                    'media_type': 'tv', 'season': 1, 'episodes': [98],
                })}}]})
            if request.url.path == '/3/search/tv' and request.url.params.get('query') == '沧元图':
                return httpx.Response(200, json={'results': [
                    {'id': 229999, 'name': '沧元图', 'original_name': '沧元图', 'first_air_date': '2023-06-22'}
                ]})
            if request.url.path == '/3/tv/229999/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': 98}, {'episode_number': 99}]})
            if request.url.path == '/3/tv/229999':
                return httpx.Response(200, json={'id': 229999, 'name': '沧元图', 'original_name': '沧元图', 'first_air_date': '2023-06-22'})
            return httpx.Response(200, json={'results': []})

        cfg = {'tmdb_token': 'test-token', 'ai_url': 'http://ai.local/v1/chat/completions', 'ai_model': 'gpt-test', 'ai_token': ''}
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            lookup = TMDB(client, cfg, Rules([RULES], '', ''))
            ep98 = Entry('/光鸭云盘/Media待刮削/C倉○🤮/EP98.4K.mp4', 'e98', size=100)
            ep99 = Entry('/光鸭云盘/Media待刮削/C倉○🤮/EP99.4K.mp4', 'e99', size=100)
            c98, m98 = await lookup.recognize(ep98)
            c99, m99 = await lookup.recognize(ep99)
            self.assertEqual((c98.tmdb, c98.episodes, m98['title']), (229999, (98,), '沧元图'))
            self.assertEqual((c99.tmdb, c99.episodes, m99['title']), (229999, (99,), '沧元图'))
            self.assertEqual(ai_calls, 1)

    async def test_tagged_obfuscated_folder_disambiguates_movie_vs_tv_by_year(self):
        requests = []

        def handler(request):
            requests.append(request.url.path)
            if request.url.path == '/3/movie/23168':
                return httpx.Response(200, json={'id': 23168, 'title': '城中大盗', 'original_title': 'The Town', 'release_date': '2010-09-15'})
            if request.url.path == '/3/tv/23168':
                return httpx.Response(200, json={'id': 23168, 'name': '某部老剧', 'original_name': 'Old Show', 'first_air_date': '1995-01-01'})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            lookup = TMDB(client, {'tmdb_token': 'test-token'}, Rules([RULES], '', ''))
            entry = Entry(f'{SOURCE}/🎬MOVIE - 电影/C_中=大盗 (2010) [tmdbid=23168]/movie.2160p.mkv', 'm1', size=100)
            clues, media = await lookup.recognize(entry)
            self.assertEqual((clues.kind, clues.tmdb, media['title'], media['year']), ('movie', 23168, '城中大盗', 2010))
        self.assertEqual(requests, ['/3/movie/23168', '/3/tv/23168'])

    async def test_verified_movie_directory_and_title_use_only_movie_endpoints(self):
        requests = []
        movie = {'id': 25539, 'title': '奇谋妙计五福星', 'original_title': 'Winners & Sinners',
                 'release_date': '1983-07-07'}

        def handler(request):
            path = request.url.path
            requests.append(path)
            if path == '/3/movie/25539':
                return httpx.Response(200, json=movie)
            if path == '/3/search/movie':
                return httpx.Response(200, json={'results': [movie]})
            if path == '/3/tv/25539':
                return httpx.Response(200, json={'id': 25539, 'name': '同编号剧集', 'first_air_date': '1995-01-01'})
            return httpx.Response(200, json={'results': []})

        samples = (
            ('奇谋妙计五福星 (1983) [tmdbid-25539]/Winners.&.Sinners.BluRay.mkv', ['/3/movie/25539']),
            ('合集/Winners.&.Sinners.1983.1080p.mkv', ['/3/search/movie', '/3/movie/25539']),
        )
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            for path, expected in samples:
                with self.subTest(path=path):
                    requests.clear()
                    lookup = TMDB(client, {'tmdb_token': 'test-token'}, Rules([RULES], '', ''))
                    entry = Entry(f'{SOURCE}/🎬MOVIE - 电影/{path}', 'm1', size=100)
                    clues, media = await lookup.recognize(entry)
                    self.assertEqual((clues.kind, clues.tmdb, media['year']), ('movie', 25539, 1983))
                    self.assertEqual(requests, expected)

    async def test_short_episode_marker_uses_tv_and_missing_movie_falls_back(self):
        requests = []

        def handler(request):
            path = request.url.path
            requests.append(path)
            if path == '/3/tv/123':
                return httpx.Response(200, json={'id': 123, 'name': '测试剧集', 'first_air_date': '2020-01-01'})
            if path == '/3/tv/123/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': 1}]})
            return httpx.Response(404)

        folder = f'{SOURCE}/🎬MOVIE - 电影/测试剧集 (2020) [tmdbid-123]'
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            lookup = TMDB(client, {'tmdb_token': 'test-token'}, Rules([RULES], '', ''))
            entry = Entry(f'{folder}/测试剧集.S1E1.1080p.mkv', 'series1', size=100)
            clues, _ = await lookup.recognize(entry)
            self.assertEqual((clues.kind, clues.season, clues.episodes), ('tv', 1, (1,)))
            self.assertEqual(requests, ['/3/tv/123', '/3/tv/123/season/1'])

            requests.clear()
            lookup = TMDB(client, {'tmdb_token': 'test-token'}, Rules([RULES], '', ''))
            entry = Entry(f'{folder}/测试剧集.1080p.mkv', 'series2', size=100)
            with self.assertRaisesRegex(Review, '季集尚未识别'):
                await lookup.recognize(entry)
            self.assertEqual(requests, ['/3/movie/123', '/3/tv/123'])

    async def test_series_directory_confirms_tv_before_probing_movie(self):
        requests = []

        def handler(request):
            requests.append(request.url.path)
            return httpx.Response(200, json={'id': 123, 'name': '测试剧集', 'first_air_date': '2020-01-01'})

        path = f'{SOURCE}/📺TV DRAMA - 电视剧/测试剧集 (2020) [tmdbid-123]/video.mkv'
        clues = parse_name('video', '测试剧集 (2020) [tmdbid-123]')
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            lookup = TMDB(client, {'tmdb_token': 'test-token'}, Rules([RULES], '', ''))
            self.assertEqual(await lookup.match(clues, 'video.mkv', source_path=path), ('tv', 123))
        self.assertEqual(requests, ['/3/tv/123'])

    async def test_guangya_166_falls_back_to_english_folder_and_resumes_rename(self):
        self.scan.save({'mode': 'builtin', 'enabled': True, 'rename': True, 'wash': False,
                        'source': SOURCE, 'archive': ARCHIVE, 'retired': ''})
        self.drive.add(f'{SOURCE}/树大招风.2016.2160p.mkv', 'trivisa-1')

        orig_mkdir = self.drive.mkdir
        orig_rename = self.drive.rename

        async def mkdir_166(parent, name):
            if '树大招风' in name:
                raise DriveError('CD2 CreateFolder 被光鸭拒绝（166：名称不可用，请更换后重试）',
                                 operation='CreateFolder', grpc_code='INTERNAL',
                                 detail='166 名称不可用，请更换后重试', upstream_code=166)
            return await orig_mkdir(parent, name)

        async def rename_166(source, name, *, before_send=None):
            if before_send is not None:
                before_send()
            if '树大招风' in name:
                raise DriveError('CD2 RenameFile 被光鸭拒绝（166：名称不可用，请更换后重试）',
                                 operation='RenameFile', grpc_code='INTERNAL',
                                 detail='166 名称不可用，请更换后重试', upstream_code=166)
            return await orig_rename(source, name)

        self.drive.mkdir = mkdir_166
        self.drive.rename = rename_166

        def tmdb_handler(request):
            lang = request.url.params.get('language')
            if request.url.path == '/3/search/movie':
                return httpx.Response(200, json={'results': [
                    {'id': 380762, 'title': '树大招风', 'original_title': 'Trivisa', 'release_date': '2016-04-07'}
                ]})
            if request.url.path == '/3/movie/380762':
                title = 'Trivisa' if lang == 'en-US' else '树大招风'
                return httpx.Response(200, json={'id': 380762, 'title': title, 'original_title': 'Trivisa', 'release_date': '2016-04-07'})
            return httpx.Response(200, json={'results': []})

        await self.scan.http.aclose()
        self.scan.http = httpx.AsyncClient(transport=httpx.MockTransport(tmdb_handler))
        await self.scan.scan()
        self.store.execute('UPDATE organizer_files SET created=created-60')
        await self.scan.scan()

        expected = f'{ARCHIVE}/电影/Trivisa (2016) [tmdbid-380762]/Trivisa (2016).mkv'
        self.assertIn(expected, self.drive.entries)
        row = self.scan.status()['items'][0]
        self.assertEqual((row['state'], row['destination']), ('done', expected))
        # Ensure MoveFile was called only once (RenameFile 166 resumed from rename step, never re-moved)
        moves = [w for w in self.drive.writes if w[0] == 'move']
        self.assertEqual(len(moves), 1)

    async def test_guangya_166_tv_episodes_reuse_english_folder_and_failure_does_not_block_others(self):
        self.scan.save({'mode': 'builtin', 'enabled': True, 'rename': True, 'wash': False,
                        'source': SOURCE, 'archive': ARCHIVE, 'retired': ''})
        self.drive.add(f'{SOURCE}/萤火虫之婚.S01E01.2160p.mkv', 'fw-1')
        self.drive.add(f'{SOURCE}/萤火虫之婚.S01E02.2160p.mkv', 'fw-2')
        self.drive.add(f'{SOURCE}/禁止片名.2025.mkv', 'blocked-1')

        orig_mkdir = self.drive.mkdir
        orig_rename = self.drive.rename
        mkdir_calls = []

        async def mkdir_166(parent, name):
            mkdir_calls.append(name)
            if any(word in name for word in ('萤火虫之婚', '禁止片名', 'Blocked Film')):
                raise DriveError('CD2 CreateFolder 被光鸭拒绝（166：名称不可用）',
                                 operation='CreateFolder', grpc_code='INTERNAL',
                                 detail='166 名称不可用', upstream_code=166)
            return await orig_mkdir(parent, name)

        async def rename_166(source, name, *, before_send=None):
            if before_send is not None:
                before_send()
            if '萤火虫之婚' in name:
                raise DriveError('CD2 RenameFile 被光鸭拒绝（166：名称不可用）',
                                 operation='RenameFile', grpc_code='INTERNAL',
                                 detail='166 名称不可用', upstream_code=166)
            return await orig_rename(source, name)

        self.drive.mkdir = mkdir_166
        self.drive.rename = rename_166

        def tmdb_handler(request):
            lang = request.url.params.get('language')
            if request.url.path == '/3/search/tv' and request.url.params.get('query') == '萤火虫之婚':
                return httpx.Response(200, json={'results': [
                    {'id': 320909, 'name': '萤火虫之婚', 'original_name': 'Firefly Wedding', 'first_air_date': '2026-01-01'}
                ]})
            if request.url.path == '/3/tv/320909/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': 1}, {'episode_number': 2}]})
            if request.url.path == '/3/tv/320909':
                name = 'Firefly Wedding' if lang == 'en-US' else '萤火虫之婚'
                return httpx.Response(200, json={'id': 320909, 'name': name, 'original_name': 'Firefly Wedding', 'first_air_date': '2026-01-01'})
            if request.url.path == '/3/search/movie' and request.url.params.get('query') == '禁止片名':
                return httpx.Response(200, json={'results': [
                    {'id': 990001, 'title': '禁止片名', 'original_title': 'Blocked Film', 'release_date': '2025-05-01'}
                ]})
            if request.url.path == '/3/movie/990001':
                title = 'Blocked Film' if lang == 'en-US' else '禁止片名'
                return httpx.Response(200, json={'id': 990001, 'title': title, 'original_title': 'Blocked Film', 'release_date': '2025-05-01'})
            return httpx.Response(200, json={'results': []})

        await self.scan.http.aclose()
        self.scan.http = httpx.AsyncClient(transport=httpx.MockTransport(tmdb_handler))
        await self.scan.scan()
        self.store.execute('UPDATE organizer_files SET created=created-60')
        await self.scan.scan()

        ep1 = f'{ARCHIVE}/电视剧/Firefly Wedding (2026) [tmdbid-320909]/Season 01/Firefly Wedding - S01E01.mkv'
        ep2 = f'{ARCHIVE}/电视剧/Firefly Wedding (2026) [tmdbid-320909]/Season 01/Firefly Wedding - S01E02.mkv'
        self.assertIn(ep1, self.drive.entries)
        self.assertIn(ep2, self.drive.entries)
        # Episode 2 reused the existing Firefly Wedding folder (only 1 failed Chinese mkdir attempt)
        self.assertEqual(sum(1 for name in mkdir_calls if '萤火虫之婚' in name), 1)
        by_src = {row['source']: row for row in self.scan.status()['items']}
        blocked = by_src[f'{SOURCE}/禁止片名.2025.mkv']
        self.assertEqual(blocked['state'], 'review')
        self.assertIn('CreateFolder', blocked['message'])
        self.assertIn('Blocked Film', blocked['message'])

    def test_cd2_rpc_error_preserves_guangya_166_and_operation(self):
        class FakeRpcError:
            def code(self):
                return grpc.StatusCode.INTERNAL
            def details(self):
                return 'rpc error: code = 166, msg = 名称不可用，请更换后重试'

        err = CD2.rpc_error(FakeRpcError(), operation='CreateFolder')
        self.assertTrue(err.is_name_rejected)
        self.assertEqual((err.operation, err.upstream_code, err.grpc_code), ('CreateFolder', 166, 'INTERNAL'))
        move_err = CD2.rpc_error(FakeRpcError(), operation='MoveFile')
        self.assertFalse(move_err.is_name_rejected)

    async def test_multi_ai_providers_save_mask_tokens_and_failover_strictly_on_unavailability(self):
        self.scan.save_recognition({'ai_providers': [
            {'name': '主力Qwen', 'url': 'http://ai1.local/v1/chat/completions', 'model': 'qwen', 'token': 'sec-1'},
            {'name': '备用DeepSeek', 'url': 'http://ai2.local/v1/chat/completions', 'model': 'ds', 'token': 'sec-2'},
            {'name': '兜底OpenAI', 'url': 'http://ai3.local/v1/chat/completions', 'model': 'gpt', 'token': 'sec-3'},
        ]})
        public = self.scan.status()['settings']['ai_providers']
        self.assertEqual(len(public), 3)
        self.assertTrue(all(p['token_set'] and 'token' not in p for p in public))
        # Re-saving with blank tokens keeps existing saved tokens
        self.scan.save_recognition({'ai_providers': [
            {'name': '主力Qwen', 'url': 'http://ai1.local/v1/chat/completions', 'model': 'qwen', 'token': None},
            {'name': '备用DeepSeek', 'url': 'http://ai2.local/v1/chat/completions', 'model': 'ds', 'token': ''},
            {'name': '兜底OpenAI', 'url': 'http://ai3.local/v1/chat/completions', 'model': 'gpt', 'token': None},
        ]})
        saved_providers = self.scan.recognition_config()['ai_providers']
        self.assertEqual([p['token'] for p in saved_providers], ['sec-1', 'sec-2', 'sec-3'])

        called = []
        mode = {'scenario': 'primary_ok'}

        def handler(request):
            host = request.url.host
            called.append(host)
            if mode['scenario'] == 'primary_ok':
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'title': '沧元图', 'en_title': '', 'year': 2023, 'media_type': 'tv', 'season': 1, 'episodes': [1],
                })}}]})
            if mode['scenario'] == 'failover_to_third':
                if host == 'ai1.local':
                    raise httpx.ReadTimeout('timeout')
                if host == 'ai2.local':
                    return httpx.Response(503, text='unavailable')
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'title': '大主宰', 'en_title': '', 'year': 2023, 'media_type': 'tv', 'season': 2, 'episodes': [50],
                })}}]})
            if mode['scenario'] == 'disambiguate_healthy_null':
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'media_type': None, 'id': None,
                })}}]})
            if mode['scenario'] == 'disambiguate_failover':
                if host == 'ai1.local':
                    return httpx.Response(500, text='down')
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'media_type': 'movie', 'id': 2002,
                })}}]})
            return httpx.Response(404)

        cfg = {'tmdb_token': 'test-token', 'ai_providers': saved_providers}
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            lookup = TMDB(client, cfg, Rules([RULES], '', ''))
            # 1. Primary healthy -> never calls #2 or #3
            clues = await lookup.ai('EP01.mp4', 'C倉○🤮', 'Media待刮削')
            self.assertEqual(clues.title, '沧元图')
            self.assertEqual(called, ['ai1.local'])

            # 2. #1 timeout, #2 HTTP 503 -> falls back sequentially to #3
            called.clear()
            mode['scenario'] = 'failover_to_third'
            clues = await lookup.ai('S02E50.mp4', 'DDA🐷崽', 'Media待刮削')
            self.assertEqual((clues.title, clues.season, clues.episodes), ('大主宰', 2, (50,)))
            self.assertEqual(called, ['ai1.local', 'ai2.local', 'ai3.local'])

            # 3. Disambiguate: #1 healthy and returns null -> does NOT call #2/#3
            called.clear()
            mode['scenario'] = 'disambiguate_healthy_null'
            candidates = [('movie', 2002, {'title': '沙丘', 'release_date': '2021-10-22'})]
            self.assertIsNone(await lookup.ai_disambiguate('沙丘.mkv', parse_name('沙丘'), candidates))
            self.assertEqual(called, ['ai1.local'])

            # 4. Disambiguate: #1 HTTP 500 -> fails over to #2 and picks verified ID
            called.clear()
            mode['scenario'] = 'disambiguate_failover'
            self.assertEqual(await lookup.ai_disambiguate('沙丘.mkv', parse_name('沙丘'), candidates), ('movie', 2002))
            self.assertEqual(called, ['ai1.local', 'ai2.local'])

    async def test_moves_residual_parent_folder_only_after_all_videos_organized(self):
        processed = '/115open/已整理残留'
        self.drive.add_folder(processed)
        with self.assertRaisesRegex(ValueError, '重叠'):
            self.scan.save({'processed_dir': ARCHIVE + '/sub'})
        self.scan.save({'mode': 'mp_wash', 'tmdb_token': '', 'enabled': True, 'wash': False,
                        'retired': '', 'source': SOURCE, 'archive': ARCHIVE, 'processed_dir': processed})

        # Folder A: 2 videos + 1 non-video residue -> all videos organized -> parent folder moved to processed_dir
        folder_a = f'{SOURCE}/电视剧/庆余年 (2019) [tmdbid-95001]'
        season_a = f'{folder_a}/Season 01'
        self.drive.add_folder(f'{SOURCE}/电视剧')
        self.drive.add_folder(folder_a)
        self.drive.add_folder(season_a)
        self.drive.add(f'{season_a}/S01E01.mkv', 'q1')
        self.drive.add(f'{season_a}/S01E02.mkv', 'q2')
        self.drive.entries[f'{folder_a}/readme.txt'] = Entry(f'{folder_a}/readme.txt', 'txt1', size=50, modified='1')

        # Folder B: 1 valid video + 1 untagged video (goes to review) -> parent folder MUST NOT move
        folder_b = f'{SOURCE}/电影'
        sub_b = f'{folder_b}/混合包'
        self.drive.add_folder(folder_b)
        self.drive.add_folder(sub_b)
        self.drive.add(f'{sub_b}/流浪地球 (2019) [tmdbid-535167].mkv', 'b1')
        self.drive.add(f'{sub_b}/无编号视频.mkv', 'b2')

        await self.scan.scan()
        self.store.execute('UPDATE organizer_files SET created=created-60')
        await self.scan.scan()

        # Folder A's top-level dir under SOURCE ('/115open/待整理/电视剧') has 0 videos left -> moved!
        self.assertIn(f'{processed}/电视剧', self.drive.entries)
        self.assertNotIn(f'{SOURCE}/电视剧', self.drive.entries)
        # Folder B's top-level dir under SOURCE ('/115open/待整理/电影') still has an unorganized video -> preserved!
        self.assertIn(f'{SOURCE}/电影', self.drive.entries)
        self.assertNotIn(f'{processed}/电影', self.drive.entries)

    async def test_moves_only_confirmed_empty_nested_folders_when_sibling_needs_review(self):
        self.scan.save({'mode': 'mp_wash', 'wash': False, 'processed_dir': RETIRED})
        category = f'{SOURCE}/电影'
        parent = f'{category}/地区'
        folders = {
            'empty': f'{parent}/流浪地球 (2019) [tmdbid-535167]',
            'residue': f'{parent}/哥斯拉 (1989) [tmdbid-123]',
            'new_arrival': f'{parent}/沙丘 (2021) [tmdbid-438631]',
            'conflict': f'{parent}/信条 (2020) [tmdbid-577922]',
        }
        for folder in (category, parent, *folders.values()):
            self.drive.add_folder(folder)
        for name, folder in folders.items():
            self.drive.add(f'{folder}/影片.mkv', name)
        self.drive.add(f'{parent}/无编号视频.mkv', 'review')
        self.drive.add(f'{folders["residue"]}/readme.txt', 'untouched')
        self.drive.add_folder(f'{RETIRED}/{basename(folders["conflict"])}')

        await self.scan.scan()
        self.store.execute('UPDATE organizer_files SET created=created-60')
        check_empty = self.drive.empty_directory

        async def check_with_arrival(path):
            if path == folders['new_arrival']:
                self.drive.add(f'{path}/刚转存.mkv', 'new')
            return await check_empty(path)

        with patch.object(self.drive, 'empty_directory', side_effect=check_with_arrival) as check:
            await self.scan.scan()

        self.assertCountEqual([call.args[0] for call in check.await_args_list], [folders['empty'], folders['new_arrival']])
        target = f'{RETIRED}/{basename(folders["empty"])}'
        self.assertIn(('move', folders['empty'], target), self.drive.writes)
        self.assertNotIn(folders['empty'], self.drive.entries)
        for folder in (category, folders['residue'], folders['new_arrival'], folders['conflict']):
            self.assertIn(folder, self.drive.entries)
        self.assertIn(f'{folders["new_arrival"]}/刚转存.mkv', self.drive.entries)
        self.assertEqual({item['state'] for item in self.scan.status()['items']}, {'done', 'review'})

    async def test_non_guangya_scan_moves_empty_folders_in_parallel_with_video_discovery(self):
        processed = '/115open/整理后残留'
        self.scan.save({'mode': 'mp_wash', 'wash': False, 'scan_concurrency': 1, 'processed_dir': processed,
                        'stable_seconds': 0})
        later = f'{SOURCE}/稍后扫描'
        video = f'{later}/流浪地球 (2019) [tmdbid-535167].mkv'
        parent = f'{SOURCE}/电影'
        empty = f'{parent}/旧空片名'
        another = f'{parent}/另一个空片名'
        stale = f'{parent}/有新内容'
        replaced = f'{parent}/同路径已替换'
        conflict = f'{parent}/同名'
        transfer_target = f'{parent}/接收转存'
        self.scan.is_transfer_destination = lambda path: path == transfer_target
        for folder in (later, parent, transfer_target, conflict, stale, replaced, empty, another,
                       f'{RETIRED}/同名', processed):
            self.drive.add_folder(folder)
        self.drive.add(video, 'new-video')
        self.drive.add(f'{stale}/新到字幕.srt', 'new')

        await self.scan.scan(preview=True)
        self.assertEqual(self.drive.writes, [])
        children = self.drive.children
        move_file = self.drive.move
        dest = f'{RETIRED}/旧空片名'
        other_dest = f'{RETIRED}/另一个空片名'
        reading_retired, release_retired, video_submitted = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def list_with_stale_empty(path, refresh=False):
            if path == RETIRED and refresh:
                reading_retired.set()
                await release_retired.wait()
                self.drive.entries[replaced] = replace(self.drive.entries[replaced], id='replacement-folder')
            if path == stale and not refresh:
                return []
            return await children(path, refresh=refresh)

        async def watch_move(source, destination, *, before_send=None):
            result = await move_file(source, destination, before_send=before_send)
            if source == video:
                video_submitted.set()
            return result

        with (patch.object(self.drive, 'children', side_effect=list_with_stale_empty) as lists,
              patch.object(self.drive, 'stat', wraps=self.drive.stat) as stats,
              patch.object(self.drive, 'move', side_effect=watch_move)):
            task = asyncio.create_task(self.scan.scan())
            try:
                await asyncio.wait_for(reading_retired.wait(), 3)
                await asyncio.wait_for(video_submitted.wait(), 3)
                self.assertIn(empty, self.drive.entries)
            finally:
                release_retired.set()
                await asyncio.wait_for(task, 3)
        self.assertEqual(lists.await_args_list.count(call(RETIRED, refresh=True)), 1)
        # A move to the common recycle directory only does a point lookup to verify its receipt.
        for destination in (dest, other_dest):
            self.assertEqual(stats.await_args_list.count(call(destination)), 1)
        moves = [write[1:] for write in self.drive.writes if write[0] == 'move' and write[1] in (another, empty, conflict)]
        self.assertEqual(moves[:2], [(another, other_dest), (empty, dest)])
        self.assertEqual(len(moves), 3)
        duplicate_source, duplicate_target = moves[2]
        self.assertEqual(duplicate_source, conflict)
        self.assertTrue(duplicate_target.startswith(f'{RETIRED}/同名空目录-'))
        self.assertTrue(duplicate_target.endswith('/同名'))
        self.assertIn(duplicate_target, self.drive.entries)
        self.assertNotIn(empty, self.drive.entries)
        self.assertNotIn(another, self.drive.entries)
        self.assertNotIn(f'{processed}/旧空片名', self.drive.entries)
        self.assertIn(stale + '/新到字幕.srt', self.drive.entries)
        self.assertEqual(self.drive.entries[replaced].id, 'replacement-folder')
        self.assertIn(transfer_target, self.drive.entries)
        self.assertNotIn(conflict, self.drive.entries)
        self.assertEqual(self.drive.entries[f'{RETIRED}/同名'].id, f'{RETIRED}/同名-folder')
        self.assertIn(SOURCE, self.drive.entries)

        with patch.object(self.drive, 'children', wraps=children) as listing:
            await self.scan.scan()
        self.assertNotIn(empty, [call.args[0] for call in listing.await_args_list])

    async def test_pause_keeps_queued_empty_folders_for_resume(self):
        self.scan.save({'mode': 'mp_wash', 'stable_seconds': 0})
        folders = (f'{SOURCE}/第一处空目录', f'{SOURCE}/第二处空目录')
        for folder in folders:
            self.drive.add_folder(folder)
        listing = self.drive.children
        retired_started, release = asyncio.Event(), asyncio.Event()

        async def slow_retired_listing(path, refresh=False):
            if path == RETIRED:
                retired_started.set()
                await release.wait()
            return await listing(path, refresh=refresh)

        run_id = self.scan.start(1)
        with patch.object(self.drive, 'children', side_effect=slow_retired_listing):
            task = asyncio.create_task(self.scan.execute_run(self.scan.ready_run()))
            try:
                await asyncio.wait_for(retired_started.wait(), 3)

                async def discovery_finished():
                    while not self.scan.active_run.progress.discovery_done:
                        await asyncio.sleep(.01)

                await asyncio.wait_for(discovery_finished(), 3)
                self.scan.stop(1, pause=True)
                await asyncio.wait_for(task, 3)
            finally:
                release.set()
                if not task.done():
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(self.drive.writes, [])
        payload = self.store.rows('SELECT payload FROM organizer_scan_checkpoints WHERE run_id=?', (run_id,))[0]['payload']
        self.assertEqual(list(json.loads(payload)['pending_empty_folders'].items()),
                         [(folder, self.drive.entries[folder].id) for folder in reversed(folders)])
        self.assertEqual(self.scan.start(1), run_id)
        with patch.object(self.drive, 'children', wraps=listing) as lists:
            await self.scan.execute_run(self.scan.ready_run())
        self.assertNotIn(SOURCE, [call.args[0] for call in lists.await_args_list])
        self.assertEqual(self.drive.writes, [('move', folder, f'{RETIRED}/{basename(folder)}') for folder in reversed(folders)])

    async def test_guangya_empty_scan_uses_native_recycle_and_refreshes_only_parent(self):
        self.store.set('guangya_mount', '/115open')
        self.store.save_cloud_token({'access_token': 'test', 'expires_at': time.time() + 3600}, new_session=True)
        self.scan.save({'mode': 'mp_wash', 'stable_seconds': 0})
        cloud = Cloud(self.store)
        self.addAsyncCleanup(cloud.http.aclose)
        cloud.operation_lock = self.scan.operation_lock
        self.scan.directory_clear = clear = DirectoryClear(self.store, cloud)
        parent = f'{SOURCE}/影片'
        empty = f'{parent}/旧空目录'
        self.drive.add_folder(parent)
        self.drive.add_folder(empty)
        folder_id = self.drive.entries[empty].id
        remote = {
            '': [self.drive.entries[SOURCE]],
            self.drive.entries[SOURCE].id: [self.drive.entries[parent]],
            self.drive.entries[parent].id: [self.drive.entries[empty]],
            folder_id: [],
        }
        receipt = {'status': 1}

        async def native_api(url, payload, token, *, before_send=None, probe=False):
            if url.endswith(('/file/delete_file', '/get_task_status')):
                self.assertTrue(probe)
                self.assertIsNotNone(before_send)
                before_send()
            if url.endswith('/file/get_file_list'):
                children = remote[payload['parentId']]
                return {'data': {'list': [{'fileId': entry.id, 'fileName': entry.name, 'resType': 2}
                                          for entry in children]} if children else {}}
            if url.endswith('/file/delete_file'):
                self.assertEqual(payload, {'fileIds': [folder_id]})
                self.assertEqual(self.store.rows('SELECT state FROM directory_clear_parts')[0]['state'], 'deleting')
                return {'data': {'taskId': 'native-recycle'}}
            self.assertTrue(url.endswith('/get_task_status'))
            self.assertEqual(payload, {'taskId': 'native-recycle'})
            return {'data': receipt}

        with patch.object(cloud, 'raw', side_effect=native_api) as requests:
            run_id = self.scan.start(1)
            await self.scan.execute_run(self.scan.ready_run())
            self.assertEqual(self.drive.writes, [])
            requests.assert_not_awaited()
            self.assertIsNone(clear.latest())
            self.assertFalse(await clear.step())

            with patch.object(self.drive, 'children', wraps=self.drive.children) as listings:
                await clear.step_organizer_empty(self.scan)
                self.store.execute('UPDATE directory_clear_parts SET next_at=0')
                await clear.step_organizer_empty(self.scan)
                listings.assert_not_awaited()
                receipt['status'] = 2
                del self.drive.entries[empty]
                self.store.execute('UPDATE directory_clear_parts SET next_at=0')
                await clear.step_organizer_empty(self.scan)
                listings.assert_awaited_once_with(parent, refresh=True)
            self.assertEqual([args.args[0].rsplit('/', 1)[-1] for args in requests.await_args_list],
                             ['get_file_list'] * 4 + ['delete_file', 'get_task_status', 'get_task_status'])
        self.assertEqual(self.store.rows('SELECT state FROM directory_clears'), [{'state': 'done'}])
        self.assertIn('光鸭原生回收站', self.scan.logs(1, 1, run_id, 1)['events'][0]['message'])
        self.assertIn(SOURCE, self.drive.entries)
        self.assertIn(RETIRED, self.drive.entries)

    async def test_guangya_recycles_folders_emptied_by_organizing(self):
        self.store.set('guangya_mount', '/115open')
        self.store.set('cloud_cache_owner', 'owner')
        self.scan.save({'mode': 'mp_wash', 'stable_seconds': 0, 'retired': '', 'processed_dir': RETIRED})
        cloud = Cloud(self.store)
        self.addAsyncCleanup(cloud.http.aclose)
        cloud.operation_lock = self.scan.operation_lock
        self.scan.directory_clear = clear = DirectoryClear(self.store, cloud)
        top = f'{SOURCE}/电影'
        series = f'{SOURCE}/剧集'
        season = f'{series}/Season 05'
        finished_series = f'{SOURCE}/已入库的剧'
        finished_season = f'{finished_series}/Season 01'
        residual = f'{SOURCE}/带说明的电影'
        for folder in (top, series, season, finished_series, finished_season, residual):
            self.drive.add_folder(folder)
        self.drive.add(f'{top}/流浪地球 [tmdbid-535167].mkv', 'movie')
        self.drive.add(f'{season}/样本剧.S05E01 [tmdbid-241].mkv', 'episode')
        self.drive.add(f'{series}/待确认.mkv', 'review')
        self.drive.add(f'{finished_season}/另一部剧.S01E01 [tmdbid-123].mkv', 'last-episode')
        self.drive.add(f'{residual}/信条 [tmdbid-577922].mkv', 'movie-with-readme')
        self.drive.add(f'{residual}/说明.txt', 'readme')

        run_id = self.scan.start(1)
        await self.scan.execute_run(self.scan.ready_run())
        jobs = self.store.rows('SELECT items FROM directory_clears WHERE organizer_run_id=?', (run_id,))
        empty_folders = (top, season, finished_season, residual)
        self.assertCountEqual([json.loads(job['items'])[0]['path'] for job in jobs], empty_folders)
        self.assertTrue(all(folder in self.drive.entries for folder in (*empty_folders, finished_series)))
        self.assertFalse(any(w[1] == residual for w in self.drive.writes))
        cloud.cleanup_manifest = AsyncMock(return_value=json.dumps([
            [self.drive.entries[residual].id, 'readme', 1, '说明.txt', 9000, None, None, None]]))

        parents = {'': '/115open', **{self.drive.entries[path].id: path for path in (SOURCE, series, finished_series)}}

        async def list_folders(parent):
            return [{'id': entry.id, 'name': entry.name}
                    for entry in await self.drive.children(parents[parent]) if entry.directory]

        cloud.folders = AsyncMock(side_effect=list_folders)
        cloud.directory_is_empty = AsyncMock(return_value=True)
        cloud.delete_cleanup_targets = AsyncMock(return_value='native-recycle')
        for _ in empty_folders:
            await clear.step_organizer_empty(self.scan)
        self.assertCountEqual(cloud.delete_cleanup_targets.await_args_list,
                              [call([self.drive.entries[folder].id], expected_owner='owner') for folder in empty_folders])

        cloud.task = AsyncMock(return_value=True)
        self.store.execute('UPDATE directory_clear_parts SET next_at=0')
        for folder in empty_folders:
            del self.drive.entries[folder]
            await clear.step_organizer_empty(self.scan)
        self.scan.save({'retired': RETIRED})
        next_run = self.scan.start(1)
        await self.scan.execute_run(self.scan.ready_run())
        jobs = self.store.rows('SELECT items FROM directory_clears WHERE organizer_run_id=?', (next_run,))
        self.assertEqual([json.loads(job['items'])[0]['path'] for job in jobs], [finished_series])

    async def test_full_move_queue_pauses_new_directory_prefetch(self):
        self.scan.save({'mode': 'mp_wash', 'wash': False, 'stable_seconds': 0, 'scan_concurrency': 1})
        known = f'{SOURCE}/已登记'
        later = f'{SOURCE}/尚未预读'
        video = f'{known}/流浪地球 (2019) [tmdbid-535167].mkv'
        for folder in (known, later):
            self.drive.add_folder(folder)
        self.drive.add(video, 'waiting-video')
        config, root = self.scan.config(), self.drive.entries[SOURCE]
        identity = [config['cd2_url'], root.path, root.id, root.account]
        scope = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
        self.scan.discover(scope, self.drive.entries[video])
        self.scan.start(1)
        allow_root, moving, finish_move, listed = (asyncio.Event() for _ in range(4))
        list_children, move_file = self.drive.children, self.drive.move

        async def watch_listing(path, refresh=False):
            if path == SOURCE:
                await allow_root.wait()
            elif path in (known, later) and not refresh:
                listed.set()
            return await list_children(path, refresh=refresh)

        async def hold_move(path, destination, *, before_send=None):
            if path == video:
                moving.set()
                await finish_move.wait()
            return await move_file(path, destination, before_send=before_send)

        async def reached_child_directory():
            while self.scan.active_run.progress.current_directory not in (known, later):
                await asyncio.sleep(.001)

        with (patch('app.organizer.MOVE_QUEUE_SIZE', 1),
              patch.object(self.drive, 'children', side_effect=watch_listing),
              patch.object(self.drive, 'move', side_effect=hold_move)):
            task = asyncio.create_task(self.scan.execute_run(self.scan.ready_run()))
            try:
                await asyncio.wait_for(moving.wait(), 3)
                allow_root.set()
                await asyncio.wait_for(reached_child_directory(), 3)
                self.assertFalse(listed.is_set())
            finally:
                allow_root.set()
                finish_move.set()
                await asyncio.wait_for(task, 3)
        self.assertTrue(listed.is_set())

    async def test_empty_folder_waits_while_videos_are_queued_to_move(self):
        self.scan.save({'mode': 'mp_wash', 'wash': False, 'stable_seconds': 0, 'scan_concurrency': 1})
        media = f'{SOURCE}/影片'
        empty = f'{SOURCE}/旧空目录'
        first = f'{media}/流浪地球 (2019) [tmdbid-535167].mkv'
        second = f'{media}/流浪地球2 (2023) [tmdbid-842675].mkv'
        for folder in (media, empty):
            self.drive.add_folder(folder)
        self.drive.add(first, 'first-video')
        self.drive.add(second, 'second-video')
        target_read, finish_target, first_move, finish_first = (asyncio.Event() for _ in range(4))
        list_children, move_file, empty_directory = self.drive.children, self.drive.move, self.drive.empty_directory
        operations = []

        async def hold_recycle_listing(path, refresh=False):
            if path == RETIRED:
                target_read.set()
                await finish_target.wait()
            if path == media:
                await target_read.wait()
            return await list_children(path, refresh=refresh)

        async def watch_move(path, destination, *, before_send=None):
            if path in (first, second):
                operations.append(path)
            if path == first:
                first_move.set()
                await finish_first.wait()
            return await move_file(path, destination, before_send=before_send)

        async def watch_empty(path):
            if path == empty:
                operations.append(path)
            return await empty_directory(path)

        async def second_is_queued():
            while self.scan.active_run.progress.queues[1].empty():
                await asyncio.sleep(.001)

        self.scan.start(1)
        with (patch.object(self.drive, 'children', side_effect=hold_recycle_listing),
              patch.object(self.drive, 'move', side_effect=watch_move),
              patch.object(self.drive, 'empty_directory', side_effect=watch_empty)):
            task = asyncio.create_task(self.scan.execute_run(self.scan.ready_run()))
            try:
                await asyncio.wait_for(first_move.wait(), 3)
                await asyncio.wait_for(second_is_queued(), 3)
                finish_target.set()
                await asyncio.sleep(.01)
            finally:
                finish_target.set()
                finish_first.set()
                await asyncio.wait_for(task, 3)
        self.assertEqual(operations, [first, second, empty])

    async def test_empty_folder_recycling_falls_back_to_point_lookup_when_target_listing_fails(self):
        self.scan.save({'mode': 'mp_wash'})
        folder = f'{SOURCE}/空片名'
        existing = f'{RETIRED}/空片名'
        self.drive.add_folder(folder)
        self.drive.add_folder(existing)
        listing = self.drive.children

        async def list_without_retired(path, refresh=False):
            if path == RETIRED and refresh:
                raise DriveError('淘汰目录本次列表不可用')
            return await listing(path, refresh=refresh)

        with patch.object(self.drive, 'children', side_effect=list_without_retired) as lists:
            await self.scan.scan()
        self.assertEqual(lists.await_args_list.count(call(RETIRED, refresh=True)), 1)
        moves = [entry for entry in self.drive.writes if entry[0] == 'move']
        self.assertEqual(len(moves), 1)
        self.assertTrue(moves[0][2].startswith(f'{RETIRED}/同名空目录-'))
        self.assertIn(moves[0][2], self.drive.entries)
        self.assertIn(existing, self.drive.entries)

    async def test_empty_folder_keeps_source_when_destination_appears_after_batch_lookup(self):
        self.scan.save({'mode': 'mp_wash'})
        folder = f'{SOURCE}/空片名'
        destination = f'{RETIRED}/空片名'
        self.drive.add_folder(folder)
        empty_directory, move_file = self.drive.empty_directory, self.drive.move

        async def verify_and_add_conflict(path):
            result = await empty_directory(path)
            if path == folder:
                self.drive.add_folder(destination)
            return result

        async def skip_existing(source, parent, *, before_send=None):
            if f'{parent}/{basename(source)}' in self.drive.entries:
                return False
            return await move_file(source, parent, before_send=before_send)

        with (patch.object(self.drive, 'empty_directory', side_effect=verify_and_add_conflict),
              patch.object(self.drive, 'move', side_effect=skip_existing) as moves):
            await self.scan.scan()
        moves.assert_awaited_once()
        self.assertIn(folder, self.drive.entries)
        self.assertEqual(self.drive.entries[destination].id, destination + '-folder')

    async def test_retirement_suffix_increments_on_double_conflict_and_case_collision(self):
        self.scan.save({'wash': True})
        self.old_movie()
        # Rejected candidate (480p excluded) collides in RETIRED with both original name and [id] suffix (case-insensitive)
        candidate = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 480p.mkv'
        self.drive.add(candidate, 'cand-480p')
        await self.scan.scan()
        jid = self.scan.status()['items'][0]['id']
        self.drive.add(f'{RETIRED}/哥斯拉vs碧奥兰蒂 (1989) 480p.mkv', 'existing-1')
        self.drive.add(f'{RETIRED}/哥斯拉vs碧奥兰蒂 (1989) 480P [{jid}].mkv', 'existing-2')
        self.drive.add(f'{SOURCE}/哥斯拉vs碧奥兰蒂 (1989) 480p [{jid}-2].MKV', 'source-case-clash')
        self.store.execute('UPDATE organizer_files SET created=created-60')
        await self.scan.scan()

        expected = f'{RETIRED}/哥斯拉vs碧奥兰蒂 (1989) 480p [{jid}-3].mkv'
        self.assertIn(expected, self.drive.entries)
        self.assertEqual(self.drive.entries[expected].id, 'cand-480p')
        self.assertEqual(self.drive.entries[f'{RETIRED}/哥斯拉vs碧奥兰蒂 (1989) 480p.mkv'].id, 'existing-1')
        row = next(item for item in self.scan.status()['items'] if item['id'] == jid)
        self.assertEqual((row['state'], row['destination']), ('retired', expected))

    async def test_retirement_resumes_after_rename_restart_and_unconfirmed_move(self):
        self.scan.save({'wash': True})
        self.old_movie()
        candidate = SOURCE + '/哥斯拉vs碧奥兰蒂 (1989) 480p.mkv'
        self.drive.add(candidate, 'cand-id')
        self.drive.add(f'{RETIRED}/哥斯拉vs碧奥兰蒂 (1989) 480p.mkv', 'existing-id')
        await self.scan.scan()
        jid = self.scan.status()['items'][0]['id']
        self.store.execute('UPDATE organizer_files SET created=created-60')

        # 1) Simulate crash right AFTER source rename succeeded (move fails with DriveError)
        orig_move = self.drive.move
        async def fail_move_once(src, dst, *, before_send=None):
            if before_send is not None:
                before_send()
            self.drive.move = orig_move
            raise DriveError('timeout during move')
        self.drive.move = fail_move_once
        await self.scan.scan()

        renamed_src = f'{SOURCE}/哥斯拉vs碧奥兰蒂 (1989) 480p [{jid}].mkv'
        final_dst = f'{RETIRED}/哥斯拉vs碧奥兰蒂 (1989) 480p [{jid}].mkv'
        self.assertIn(renamed_src, self.drive.entries)
        self.assertEqual(self.drive.entries[renamed_src].id, 'cand-id')
        row = self.store.rows('SELECT state,cursor FROM organizer_files WHERE id=?', (jid,))[0]
        self.assertEqual((row['state'], row['cursor']), ('uncertain', 1))

        # 2) Simulate CD2 move actually succeeded on server while client saw timeout (uncertain at move step)
        await orig_move(renamed_src, RETIRED)
        self.assertIn(final_dst, self.drive.entries)
        # On recovery scan, Organizer verifies file ID at destination and marks retired without touching existing-id
        await self.scan.scan()
        recovered = self.scan.status()['items'][0]
        self.assertEqual((recovered['state'], recovered['destination']), ('retired', final_dst))
        self.assertEqual(self.drive.entries[f'{RETIRED}/哥斯拉vs碧奥兰蒂 (1989) 480p.mkv'].id, 'existing-id')

    async def test_targeted_retry_recovers_only_unsubmitted_retire_conflict_review(self):
        now = time.time()
        stuck_id = self.store.execute(
            """INSERT INTO organizer_files(scope,source,profile_id,file_id,size,modified,state,destination,plan,cursor,message,created,updated)
               VALUES ('s','/a.mkv',1,'f1',100,'1','review','/r/a.mkv','{"steps":[]}',0,'淘汰目录已存在同名文件',?,?)""",
            (now, now),
        ).lastrowid
        other_planned_id = self.store.execute(
            """INSERT INTO organizer_files(scope,source,profile_id,file_id,size,modified,state,destination,plan,cursor,message,created,updated)
               VALUES ('s','/b.mkv',1,'f2',100,'1','review','/r/b.mkv','{"steps":[]}',0,'其他待核对原因',?,?)""",
            (now, now),
        ).lastrowid
        moved_id = self.store.execute(
            """INSERT INTO organizer_files(scope,source,profile_id,file_id,size,modified,state,destination,plan,cursor,message,created,updated)
               VALUES ('s','/c.mkv',1,'f3',100,'1','review','/r/c.mkv','{"steps":[]}',1,'淘汰目录已存在同名文件',?,?)""",
            (now, now),
        ).lastrowid

        items = {item['id']: item for item in self.scan.status()['items']}
        self.assertTrue(items[stuck_id]['retryable'])
        self.assertFalse(items[other_planned_id]['retryable'])
        self.assertFalse(items[moved_id]['retryable'])

        self.scan.retry(stuck_id, 1)
        row = self.store.rows('SELECT state,plan,destination,cursor,message FROM organizer_files WHERE id=?', (stuck_id,))[0]
        self.assertEqual(row, {'state': 'waiting', 'plan': '', 'destination': '', 'cursor': 0, 'message': ''})

        with self.assertRaisesRegex(ValueError, '尚未提交移动'):
            self.scan.retry(other_planned_id, 1)
        with self.assertRaisesRegex(ValueError, '尚未提交移动'):
            self.scan.retry(moved_id, 1)

    async def test_sibling_confirmed_tmdb_reused_for_ep166_with_zero_ai_calls_and_conflict_guards(self):
        ai_calls = 0
        folder = f'{SOURCE}/D鬥锣DA🦌2'
        self.drive.add_folder(folder)
        ep166 = f'{folder}/EP166.4K.mp4'
        self.drive.add(ep166, 'ep166-id')
        now = time.time()
        # Seed confirmed sibling records EP165 and EP167 for TMDB 228429
        r165 = self.store.execute(
            """INSERT INTO organizer_files(scope,source,profile_id,file_id,size,modified,state,destination,plan,cursor,message,created,updated)
               VALUES ('s',?,1,'e165',100,'1','done',?,?,1,'ok',?,?)""",
            (f'{folder}/EP165.4K.mp4', f'{ARCHIVE}/电视剧/斗罗大陆Ⅱ绝世唐门 (2023) [tmdbid-228429]/Season 01/EP165.mp4',
             json.dumps({'tmdb': 228429, 'kind': 'tv', 'title': '斗罗大陆Ⅱ绝世唐门'}), now, now),
        ).lastrowid
        r167 = self.store.execute(
            """INSERT INTO organizer_files(scope,source,profile_id,file_id,size,modified,state,destination,plan,cursor,message,created,updated)
               VALUES ('s',?,1,'e167',100,'1','done',?,?,1,'ok',?,?)""",
            (f'{folder}/EP167.4K.mp4', f'{ARCHIVE}/电视剧/斗罗大陆Ⅱ绝世唐门 (2023) [tmdbid-228429]/Season 01/EP167.mp4',
             json.dumps({'tmdb': 228429, 'kind': 'tv', 'title': '斗罗大陆Ⅱ绝世唐门'}), now, now),
        ).lastrowid

        def handler(request):
            nonlocal ai_calls
            if request.url.path == '/v1/chat/completions':
                ai_calls += 1
                raise httpx.ReadTimeout('should not call ai')
            if request.url.path == '/3/tv/228429/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': 165}, {'episode_number': 166}, {'episode_number': 167}]})
            if request.url.path == '/3/tv/228429':
                return httpx.Response(200, json={'id': 228429, 'name': '斗罗大陆Ⅱ绝世唐门', 'original_name': '斗罗大陆2', 'first_air_date': '2023-06-24'})
            if request.url.path == '/3/tv/555555/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': 166}]})
            if request.url.path == '/3/tv/555555':
                return httpx.Response(200, json={'id': 555555, 'name': '显式剧集', 'original_name': 'Explicit Show', 'first_air_date': '2024-01-01'})
            return httpx.Response(200, json={'results': []})

        cfg = {'tmdb_token': 'test-token', 'ai_url': 'http://ai.local/v1/chat/completions', 'ai_model': 'qwen', 'ai_token': ''}
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            lookup = TMDB(client, cfg, Rules([RULES], '', ''), store=self.store, profile_id=1)
            # 1) EP166 reuses 228429 with 0 AI calls
            clues, media = await lookup.recognize(Entry(ep166, 'ep166-id', size=100))
            self.assertEqual((clues.tmdb, clues.season, clues.episodes, media['title']), (228429, 1, (166,), '斗罗大陆Ⅱ绝世唐门'))
            self.assertEqual(ai_calls, 0)
            self.assertEqual(media['reused_evidence']['records'], [r165, r167])

            # 2) Explicit [tmdbid-555555] overrides sibling evidence
            explicit = Entry(f'{folder}/EP166 [tmdbid-555555].mp4', 'exp-id', size=100)
            c_exp, m_exp = await lookup.recognize(explicit)
            self.assertEqual((c_exp.tmdb, m_exp['title']), (555555, '显式剧集'))

            # 3) Missing episode (EP999 not in TMDB season 1) falls back to normal AI flow
            lookup.series_cache.clear()
            with self.assertRaisesRegex(Exception, '超时'):
                await lookup.recognize(Entry(f'{folder}/EP999.4K.mp4', 'e999', size=100))
            self.assertEqual(ai_calls, 1)

            # 4) Conflicting sibling TMDB IDs disable reuse
            self.store.execute(
                """INSERT INTO organizer_files(scope,source,profile_id,file_id,size,modified,state,destination,plan,cursor,message,created,updated)
                   VALUES ('s',?,1,'e168',100,'1','done',?,?,1,'ok',?,?)""",
                (f'{folder}/EP168.4K.mp4', f'{ARCHIVE}/电视剧/另一部剧 (2024) [tmdbid-999999]/Season 01/EP168.mp4',
                 json.dumps({'tmdb': 999999, 'kind': 'tv', 'title': '另一部剧'}), now, now),
            )
            self.assertIsNone(lookup.sibling_series_evidence(folder, ep166))

    async def test_ai_timeout_continues_scan_and_backfills_once_sibling_confirms(self):
        await self.check_ai_backfill(pause=False)

    async def test_ai_backfill_tmdb_pause_preserves_marker_and_resumes(self):
        await self.check_ai_backfill(pause=True)

    async def check_ai_backfill(self, *, pause):
        self.scan.save({'mode': 'builtin', 'enabled': True, 'rename': False, 'wash': False,
                        'source': SOURCE, 'archive': ARCHIVE, 'retired': ''})
        self.scan.save_recognition({'ai_url': 'http://ai.local/v1/chat/completions', 'ai_model': 'qwen', 'ai_token': ''})
        folder = f'{SOURCE}/D鬥锣DA🦌2'
        self.drive.add_folder(folder)
        ep166 = f'{folder}/EP166.4K.mp4'
        ep167 = f'{folder}/EP167.4K.mp4'
        self.drive.add(ep166, 'e166')
        self.drive.add(ep167, 'e167')
        ai_calls = []

        def handler(request):
            if request.url.path == '/v1/chat/completions':
                body = json.loads(request.content)
                fname = json.loads(body['messages'][1]['content'])['filename']
                ai_calls.append(fname)
                if fname == 'EP166.4K.mp4':
                    raise httpx.ReadTimeout('ai timeout on ep166')
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'title': '斗罗大陆Ⅱ绝世唐门', 'en_title': '', 'year': 2023,
                    'media_type': 'tv', 'season': 1, 'episodes': [167],
                })}}]})
            if request.url.path == '/3/search/tv' and request.url.params.get('query') == '斗罗大陆Ⅱ绝世唐门':
                return httpx.Response(200, json={'results': [
                    {'id': 228429, 'name': '斗罗大陆Ⅱ绝世唐门', 'original_name': '斗罗大陆2', 'first_air_date': '2023-06-24'}
                ]})
            if request.url.path == '/3/tv/228429/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': 166}, {'episode_number': 167}]})
            if request.url.path == '/3/tv/228429':
                return httpx.Response(200, json={'id': 228429, 'name': '斗罗大陆Ⅱ绝世唐门', 'original_name': '斗罗大陆2', 'first_air_date': '2023-06-24'})
            return httpx.Response(200, json={'results': []})

        await self.scan.http.aclose()
        self.scan.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        await self.scan.scan()
        self.store.execute('UPDATE organizer_files SET created=created-60')
        run_id = self.scan.start(1)
        if pause:
            original = self.scan.plan

            async def plan(*args, **kwargs):
                if args[4].path == ep166 and not kwargs.get('identified'):
                    raise TMDBUnavailable('TMDB 请求超时')
                return await original(*args, **kwargs)

            with patch.object(self.scan, 'plan', plan):
                await self.scan.execute_run(self.scan.ready_run())
            row = self.store.rows('SELECT state,message FROM organizer_files WHERE source=?', (ep166,))[0]
            self.assertEqual((row['state'], row['message']), ('review', AI_TIMEOUT_REVIEW))
            self.assertEqual(self.scan.start(1), run_id)
        await self.scan.execute_run(self.scan.ready_run())

        items = {row['source']: row for row in self.scan.status()['items']}
        self.assertEqual(items[ep167]['state'], 'done')
        self.assertEqual(items[ep166]['state'], 'done')
        # EP166 timed out once, EP167 succeeded, then EP166 backfilled without calling AI again
        self.assertEqual(ai_calls.count('EP166.4K.mp4'), 1)
        events = [e['message'] for e in self.scan.logs(1, 1, run_id, 1)['events']]
        self.assertTrue(any('228429' in msg and 'S01E166' in msg for msg in events))

    async def test_timestamp_only_drift_with_same_sha1_waits_and_moves_once_while_others_proceed(self):
        self.scan.save({'mode': 'mp_wash', 'tmdb_token': '', 'enabled': True, 'wash': False,
                        'retired': '', 'source': SOURCE, 'archive': ARCHIVE})
        rel = '电视剧/药屋少女的呢喃 (2023) [tmdbid-211089]/Season 01'
        folder = f'{SOURCE}/{rel}'
        self.drive.add_folder(f'{SOURCE}/电视剧')
        self.drive.add_folder(f'{SOURCE}/电视剧/药屋少女的呢喃 (2023) [tmdbid-211089]')
        self.drive.add_folder(folder)
        ep50 = f'{folder}/S01E50.mkv'
        ep51 = f'{folder}/S01E51.mkv'
        sha50 = (3, 'a' * 40)
        sha51 = (3, 'b' * 40)
        self.drive.entries[ep50] = Entry(ep50, 'id-50', size=1000, modified='2026-12-05T16:16:50Z', optical_hash=sha50)
        self.drive.entries[ep51] = Entry(ep51, 'id-51', size=1000, modified='2026-12-05T16:16:50Z', optical_hash=sha51)
        await self.scan.scan()
        self.store.execute('UPDATE organizer_files SET created=created-60')

        # Simulate CD2 bumping writeTime on ep50 between plan() and apply() while ID/size/SHA-1 stay identical
        orig_children = self.drive.children
        bumped = {'done': False}
        parent_refreshes = 0

        async def children_with_drift(path, refresh=False):
            nonlocal parent_refreshes
            if path == folder and refresh:
                parent_refreshes += 1
                # First refresh is the shared parent refresh before planning; bump timestamp on the second refresh (inside apply)
                if parent_refreshes == 2 and not bumped['done'] and ep50 in self.drive.entries:
                    bumped['done'] = True
                    self.drive.entries[ep50] = replace(self.drive.entries[ep50], modified='2026-12-05T16:18:37Z')
            return await orig_children(path, refresh=refresh)

        self.drive.children = children_with_drift
        await self.scan.scan()

        # ep51 succeeded immediately; ep50 reverted to waiting (same record, updated modified)
        by_src = {row['source']: row for row in self.scan.status()['items']}
        self.assertEqual(by_src[ep51]['state'], 'done')
        self.assertEqual(by_src[ep50]['state'], 'waiting')
        self.assertIn('等待文件稳定', by_src[ep50]['message'])
        ep50_id = by_src[ep50]['id']

        # Simulate service restart while ep50 is waiting for stability; follow-up scan archives ep50 once using the SAME record
        restarted = Organizer(self.store, asyncio.Lock(), drive=lambda *_: self.drive, http=self.tmdb)
        self.store.execute('UPDATE organizer_files SET created=created-60 WHERE id=?', (ep50_id,))
        await restarted.scan()
        by_src = {row['source']: row for row in restarted.status()['items']}
        self.assertEqual(by_src[ep50]['id'], ep50_id)
        self.assertEqual(by_src[ep50]['state'], 'done')
        ep50_moves = [w for w in self.drive.writes if w[0] == 'move' and w[1] == ep50]
        self.assertEqual(len(ep50_moves), 1)
        writes_after_archive = len(self.drive.writes)

        # Duplicate push / rescan after archival must be a no-op (no repeat move or duplicate done record)
        await restarted.scan()
        self.assertEqual(len(self.drive.writes), writes_after_archive)
        self.assertEqual(len([row for row in restarted.status()['items'] if row['state'] == 'done']), 2)

    async def test_timestamp_drift_blocks_when_sha1_changed_or_missing(self):
        self.scan.save({'mode': 'mp_wash', 'tmdb_token': '', 'enabled': True, 'wash': False,
                        'retired': '', 'source': SOURCE, 'archive': ARCHIVE})
        rel = '电影/校验片 (2025) [tmdbid-70001]'
        folder = f'{SOURCE}/{rel}'
        self.drive.add_folder(f'{SOURCE}/电影')
        self.drive.add_folder(folder)
        replaced = f'{folder}/replaced.mkv'
        no_sha = f'{folder}/nosha.mkv'
        self.drive.entries[replaced] = Entry(replaced, 'r1', size=500, modified='t1', optical_hash=(3, 'c' * 40))
        self.drive.entries[no_sha] = Entry(no_sha, 'r2', size=500, modified='t1', optical_hash=None)
        await self.scan.scan()
        self.store.execute('UPDATE organizer_files SET created=created-60')

        orig_children = self.drive.children
        refreshes = {'n': 0}

        async def children_mutate_in_apply(path, refresh=False):
            if path == folder and refresh:
                refreshes['n'] += 1
                if refreshes['n'] >= 2:
                    if replaced in self.drive.entries:
                        self.drive.entries[replaced] = replace(self.drive.entries[replaced], modified='t2', optical_hash=(3, 'd' * 40))
                    if no_sha in self.drive.entries:
                        self.drive.entries[no_sha] = replace(self.drive.entries[no_sha], modified='t2', optical_hash=None)
            return await orig_children(path, refresh=refresh)

        self.drive.children = children_mutate_in_apply
        await self.scan.scan()

        by_src = {row['source']: row for row in self.scan.status()['items']}
        self.assertEqual(by_src[replaced]['state'], 'review')
        self.assertIn('SHA-1 已变化', by_src[replaced]['message'])
        self.assertEqual(by_src[no_sha]['state'], 'review')
        self.assertIn('缺少可信 SHA-1', by_src[no_sha]['message'])
        self.assertEqual([w for w in self.drive.writes if w[0] == 'move'], [])

    async def test_archives_and_renames_multi_format_subtitles_alongside_video(self):
        self.scan.save({'rename': True})
        folder = SOURCE + '/电影包'
        self.drive.add_folder(folder)
        self.drive.add_folder(folder + '/Subs')
        video_name = '哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(folder + '/' + video_name, 'vid-1')
        self.drive.add(folder + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.srt', 'sub-1')
        self.drive.add(folder + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.zh-CN.ass', 'sub-2')
        self.drive.add(folder + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.sup', 'sub-3')
        self.drive.add(folder + '/Subs/chs.srt', 'sub-4')

        await self.stabilize()

        self.assertIn(MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).mkv', self.drive.entries)
        self.assertIn(MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).srt', self.drive.entries)
        self.assertIn(MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).zh-CN.ass', self.drive.entries)
        self.assertIn(MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).sup', self.drive.entries)
        self.assertIn(MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).chs.srt', self.drive.entries)

    async def test_delete_profile_guards_and_cascade_cleanup(self):
        # Cannot delete the only remaining organizer profile
        with self.assertRaisesRegex(ValueError, '至少保留一个整理方案'):
            self.scan.delete(1)

        p2 = self.scan.create('临时验收方案', {'source': '/115open/待整理2', 'archive': '/115open/Media2'}, copy_from=1)
        # Bound STRM plan blocks organizer profile deletion
        self.store.execute('INSERT INTO strm_plans(settings) VALUES (?)', (json.dumps({'profile_id': p2}),))
        with self.assertRaisesRegex(ValueError, 'STRM 方案绑定'):
            self.scan.delete(p2)
        self.store.execute('DELETE FROM strm_plans')

        # Active/queued run blocks deletion
        self.scan.save({'enabled': True}, p2)
        run_id = self.scan.start(p2)
        with self.assertRaisesRegex(ValueError, '正在运行或排队中'):
            self.scan.delete(p2)
        self.store.execute("UPDATE organizer_runs SET state='done' WHERE id=?", (run_id,))

        # Deleting p2 removes its runs/files/profile cleanly
        self.scan.delete(p2)
        self.assertEqual([p['id'] for p in self.scan.profiles()], [1])
        self.assertEqual(self.store.rows('SELECT * FROM organizer_runs WHERE profile_id=?', (p2,)), [])

        # Deleting profile #1 when another profile exists succeeds and status(profile_id=1) falls back cleanly
        p3 = self.scan.create('主用方案', {'source': '/115open/待整理3', 'archive': '/115open/Media3'}, copy_from=1)
        self.scan.delete(1)
        status = self.scan.status(1, 1)
        self.assertEqual(status['profile']['id'], p3)

    async def test_delete_profile_from_card_keeps_files_and_rejects_stale_delete(self):
        from app.main import app

        other = self.scan.create('临时方案', {}, copy_from=1)
        path = SOURCE + '/保留.mkv'
        self.drive.add(path, 'original')
        row = self.scan.discover('temporary', self.drive.entries[path], other)
        self.scan.update(row['id'], state='review')
        self.store.execute("INSERT INTO organizer_runs(profile_id,trigger,state,created) VALUES (?,'manual','paused',0)", (other,))
        self.store.execute("INSERT INTO organizer_scan_checkpoints VALUES (?,1,'{}',1,0,1,0)", (other,))
        nova = AsyncMock()
        with patch.object(app.state, 'organizer', self.scan, create=True), patch.object(app.state, 'nova_cd2', nova, create=True):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test',
                                         headers={'X-Sbtg-Client': 'web'}) as client:
                url = f'/api/organizer/profiles/{other}'
                self.assertEqual((await client.delete(url)).json(), {'ok': True})
                overview = (await client.get('/api/organizer/profiles')).json()
                self.assertEqual([p['id'] for p in overview['profiles']], [1])
                self.assertFalse(overview['live']['resumable'])
                self.assertFalse(self.store.rows('SELECT id FROM organizer_files WHERE profile_id=?', (other,)))
                self.assertIn(path, self.drive.entries)
                self.assertEqual((await client.delete('/api/organizer/profiles/1')).status_code, 400)
                replacement = self.scan.create('新方案', {}, copy_from=1)
                self.assertEqual((await client.delete(url)).status_code, 400)
                self.assertEqual(self.scan.profile(replacement)['name'], '新方案')
                nova.arefresh_runtime.assert_awaited_once()

    async def test_deleted_first_profile_stays_deleted_after_restart(self):
        from app.organizer_traffic import OrganizerTraffic

        other = self.scan.create('保留方案', {}, copy_from=1)
        self.scan.delete(1)
        restarted = Organizer(self.store, asyncio.Lock(), http=self.tmdb)
        self.assertEqual([p['id'] for p in restarted.profiles()], [other])
        self.assertEqual(restarted.config(), restarted.config(other))
        with self.assertRaisesRegex(ValueError, '不存在'):
            restarted.config(1)
        traffic = OrganizerTraffic(self.store, restarted)
        self.assertEqual(traffic.status()['settings']['profile_id'], other)
        self.assertFalse(traffic.config()['enabled'])

    async def test_delete_profile_respects_active_traffic_binding(self):
        from app.organizer_traffic import OrganizerTraffic

        other = self.scan.create('采样方案', {}, copy_from=1)
        traffic = OrganizerTraffic(self.store, self.scan)
        traffic.save({'enabled': True, 'profile_id': other, 'reset_day': 7})
        with self.assertRaisesRegex(ValueError, '流量统计'):
            self.scan.delete(other)
        self.assertEqual(traffic.config()['profile_id'], other)
        traffic.save({'enabled': False})
        self.scan.delete(other)
        self.assertEqual(traffic.status()['settings']['profile_id'], 1)
        self.assertEqual(traffic.config()['reset_day'], 7)

    async def test_live_status_reports_running_and_queued_progress(self):
        from app.organizer import ScanRun
        idle = self.scan.status()['live']
        self.assertIsNone(idle['running'])
        self.assertEqual(idle['queued'], [])

        run_id = self.scan.start(1)
        queued = self.scan.status()['live']
        self.assertIsNone(queued['running'])
        self.assertEqual(len(queued['queued']), 1)
        self.assertEqual(queued['queued'][0]['run_id'], run_id)

        run = ScanRun(run_id, 1)
        run.scanned = 5
        run.processed = 3
        run.stability_due['/尚未稳定.mkv'] = time.time() + 5
        run.results = {10: 'done', 11: 'done', 12: 'review'}
        run.set_stage('applying', '正在移动至 电影.mkv', '电影.mkv')
        run.push_event('info', '已整理 电影.mkv')
        self.scan.active_run = run
        self.store.execute("UPDATE organizer_runs SET state='running' WHERE id=?", (run_id,))
        try:
            live = self.scan.status()['live']['running']
            self.assertEqual(live['run_id'], run_id)
            self.assertEqual(live['phase'], 'applying')
            self.assertEqual(live['phase_label'], '移动与重命名')
            self.assertEqual(live['current_file'], '电影.mkv')
            self.assertEqual(live['scanned'], 5)
            self.assertEqual(live['counts']['done'], 2)
            self.assertEqual(live['counts']['review'], 1)
            self.assertEqual(live['counts']['unstable'], 1)
            self.assertEqual(live['recent'][0]['message'], '已整理 电影.mkv')
        finally:
            self.scan.active_run = None

    async def test_wash_retires_old_companion_subtitles_before_archiving_new_subtitles(self):
        self.scan.save({'wash': True, 'rename': True})
        self.drive.add_folder(ARCHIVE + '/电影')
        self.drive.add_folder(MOVIE)
        # Existing 1080p movie + companion subtitles in archive
        self.drive.add(MOVIE + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.mkv', 'old-vid')
        self.drive.add(MOVIE + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.srt', 'old-sub-1')
        self.drive.add(MOVIE + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.zh-CN.ass', 'old-sub-2')
        # Unrelated subtitle in archive must NOT be touched
        self.drive.add(MOVIE + '/other-movie.srt', 'other-sub')
        # Pre-existing collision in retired folder for old-sub-1
        self.drive.add(RETIRED + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.srt', 'pre-existing-retired-sub')

        # Incoming 2160p movie + new subtitles in source folder
        folder = SOURCE + '/洗版包'
        self.drive.add_folder(folder)
        self.drive.add(folder + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv', 'new-vid')
        self.drive.add(folder + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.srt', 'new-sub-1')
        self.drive.add(folder + '/哥斯拉vs碧奥兰蒂 (1989) 2160p.zh-CN.ass', 'new-sub-2')

        await self.stabilize()

        # New video + new subtitles archived under renamed target
        self.assertEqual(self.drive.entries[MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).mkv'].id, 'new-vid')
        self.assertEqual(self.drive.entries[MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).srt'].id, 'new-sub-1')
        self.assertEqual(self.drive.entries[MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).zh-CN.ass'].id, 'new-sub-2')
        # Old subtitles moved out of archive to retired (with collision suffix for old-sub-1)
        self.assertNotIn(MOVIE + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.srt', self.drive.entries)
        self.assertNotIn(MOVIE + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.zh-CN.ass', self.drive.entries)
        self.assertEqual(self.drive.entries[RETIRED + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.zh-CN.ass'].id, 'old-sub-2')
        retired_sub1 = [e for p, e in self.drive.entries.items() if p.startswith(RETIRED + '/') and e.id == 'old-sub-1']
        self.assertEqual(len(retired_sub1), 1)
        self.assertIn('[', retired_sub1[0].name)
        # Pre-existing retired file and unrelated archive subtitle preserved
        self.assertEqual(self.drive.entries[RETIRED + '/哥斯拉vs碧奥兰蒂 (1989) 1080p.srt'].id, 'pre-existing-retired-sub')
        self.assertIn(MOVIE + '/other-movie.srt', self.drive.entries)

    async def test_ai_timeout_is_configurable_and_applied_to_requests(self):
        self.assertEqual(self.scan.status()['settings']['ai_timeout'], 30)
        with self.assertRaisesRegex(ValueError, '5～300'):
            self.scan.save_recognition({'ai_timeout': 4})
        with self.assertRaisesRegex(ValueError, '5～300'):
            self.scan.save_recognition({'ai_timeout': 301})
        self.scan.save_recognition({
            'ai_timeout': 60,
            'ai_providers': [{'name': '本地主力', 'url': 'http://ai.local/v1/chat/completions', 'model': 'qwen', 'token': 'k'}],
        })
        self.assertEqual(self.scan.status()['settings']['ai_timeout'], 60)

        seen_timeouts = []

        async def fake_post(url, *, headers=None, timeout=None, json=None):
            seen_timeouts.append(timeout)
            return httpx.Response(200, json={'choices': [{'message': {'content': '{"title":"测试片","en_title":"Test","year":2025,"media_type":"movie","season":null,"episodes":[]}'}}]})

        lookup = TMDB(SimpleNamespace(post=fake_post), self.scan.config(1), self.scan.rules(self.scan.config(1)))
        clues = await lookup.ai('mystery.mkv', 'dir', 'parent')
        self.assertEqual(clues.title, '测试片')
        self.assertEqual(seen_timeouts, [60])

    async def test_lookup_call_detail_records_request_and_response_without_secrets(self):
        self.scan.save_recognition({
            'ai_timeout': 45,
            'ai_providers': [{'name': '本地主力', 'url': 'http://ai.local/v1/chat/completions', 'model': 'qwen', 'token': 'super-secret-token'}],
        })

        async def fake_post(url, *, headers=None, timeout=None, json=None):
            return httpx.Response(200, json={'choices': [{'message': {
                'reasoning_content': '分析文件名得出片名',
                'content': '{"title":"测试片","en_title":"Test","year":2025,"media_type":"movie","season":null,"episodes":[]}',
            }}]})

        lookup = TMDB(SimpleNamespace(post=fake_post), self.scan.config(1), self.scan.rules(self.scan.config(1)),
                      store=self.store, profile_id=1, run_id=9)
        await lookup.ai('mystery.mkv', 'dir', 'parent')

        calls = self.store.organizer_calls('ai', 1, 9, 1)['items']
        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0]['has_detail'])
        detail = self.store.organizer_call_detail(calls[0]['id'])
        self.assertIn('mystery.mkv', detail['request_payload'])
        self.assertNotIn('super-secret-token', detail['request_payload'])
        self.assertIn('分析文件名得出片名', detail['response_detail'])
        self.assertIn('测试片', detail['response_detail'])

    async def test_rag_name_memory_persists_but_fuzzy_recall_requires_ai(self):
        self.scan.save({'rename': True})
        self.scan.save_recognition({
            'ai_providers': [{'name': '本地AI', 'url': 'http://ai.local/v1/chat/completions', 'model': 'qwen', 'token': 'k'}],
        })
        ai_calls = []

        def handler(request: httpx.Request):
            if request.url.host == 'ai.local':
                body = json.loads(request.content.decode())
                user_msg = json.loads(body['messages'][1]['content'])
                ai_calls.append((user_msg['directory'], user_msg['filename']))
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'title': '古月风华录', 'en_title': '', 'year': 2026,
                    'media_type': 'tv', 'season': 1, 'episodes': [1],
                }, ensure_ascii=False)}}]})
            if request.url.path == '/3/search/tv':
                q = request.url.params.get('query', '')
                if q == '古月风华录':
                    return httpx.Response(200, json={'results': [{'id': 99001, 'name': '古月风华录', 'first_air_date': '2026-03-01'}]})
                return httpx.Response(200, json={'results': []})
            if request.url.path == '/3/tv/99001/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': i} for i in range(1, 6)]})
            if request.url.path == '/3/tv/99001':
                return httpx.Response(200, json={'id': 99001, 'name': '古月风华录', 'original_name': '古月风华录', 'first_air_date': '2026-03-01'})
            return httpx.Response(200, json={'results': []})

        await self.scan.http.aclose()
        self.scan.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))

        # Round 1: obfuscated folder "谷月封滑路" -> AI decodes once, verified on TMDB, persisted to memory
        f1 = SOURCE + '/谷月封滑路'
        self.drive.add_folder(f1)
        self.drive.add(f1 + '/01.mkv', 'ep1')
        await self.stabilize()
        self.assertEqual(len(ai_calls), 1)
        mem = self.store.list_name_memory()['items']
        self.assertTrue(any(m['raw_alias'] == '谷月封滑路' and m['tmdb_id'] == 99001 for m in mem))

        # A similar title can only provide context, never choose an identity.
        f2 = SOURCE + '/谷月封滑路4K'
        self.drive.add_folder(f2)
        self.drive.add(f2 + '/02.mkv', 'ep2')
        await self.stabilize()
        self.assertEqual(len(ai_calls), 2)
        self.assertIn(ARCHIVE + '/电视剧/古月风华录 (2026) [tmdbid-99001]/Season 01/古月风华录 - S01E02.mkv', self.drive.entries)
        mem_after = self.store.list_name_memory()['items']
        self.assertEqual(len(mem_after), 2)
        self.assertEqual(mem_after[0]['hits'], 0)
        self.store.delete_name_memory(mem_after[0]['id'], mem_after[0]['version'])
        self.assertEqual(self.store.list_name_memory()['total'], 1)

    async def test_same_scan_folder_ai_cache_avoids_repeat_inference_on_tmdb_miss(self):
        self.scan.save_recognition({
            'ai_providers': [{'name': '本地AI', 'url': 'http://ai.local/v1/chat/completions', 'model': 'qwen', 'token': 'k'}],
        })
        ai_calls = []

        def handler(request: httpx.Request):
            if request.url.host == 'ai.local':
                body = json.loads(request.content.decode())
                user_msg = json.loads(body['messages'][1]['content'])
                ai_calls.append(user_msg['filename'])
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'title': '未收录测试剧', 'en_title': '', 'year': None,
                    'media_type': 'tv', 'season': 1, 'episodes': [1],
                }, ensure_ascii=False)}}]})
            return httpx.Response(200, json={'results': []})

        await self.scan.http.aclose()
        self.scan.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))

        folder = SOURCE + '/谷月封滑路'
        self.drive.add_folder(folder)
        for idx in (1, 2, 3):
            self.drive.add(f'{folder}/0{idx}.mkv', f'ep-{idx}')
        await self.stabilize()
        # Even though TMDB has no match for "未收录测试剧", AI is called only ONCE for the whole folder!
        self.assertEqual(len(ai_calls), 1)

    async def test_rag_injects_memory_hints_into_ai_prompt_for_moderate_variants(self):
        self.scan.save({'rename': True})
        self.scan.save_recognition({
            'ai_providers': [{'name': '本地AI', 'url': 'http://ai.local/v1/chat/completions', 'model': 'qwen', 'token': 'k'}],
        })
        # Seed verified alias memory for "谷月封滑路" -> "古月风华录"
        self.store.remember_name('谷月封滑路', '谷月封滑路', 'tv', 99001, '古月风华录', '', 2026, 'ai')
        captured_inputs = []

        def handler(request: httpx.Request):
            if request.url.host == 'ai.local':
                body = json.loads(request.content.decode())
                user_msg = json.loads(body['messages'][1]['content'])
                captured_inputs.append(user_msg)
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps({
                    'title': '古月风华录', 'en_title': '', 'year': 2026,
                    'media_type': 'tv', 'season': 1, 'episodes': [3],
                }, ensure_ascii=False)}}]})
            if request.url.path == '/3/search/tv':
                if request.url.params.get('query') == '古月风华录':
                    return httpx.Response(200, json={'results': [{'id': 99001, 'name': '古月风华录', 'first_air_date': '2026-03-01'}]})
                return httpx.Response(200, json={'results': []})
            if request.url.path == '/3/tv/99001/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': i} for i in range(1, 6)]})
            if request.url.path == '/3/tv/99001':
                return httpx.Response(200, json={'id': 99001, 'name': '古月风华录', 'original_name': '古月风华录', 'first_air_date': '2026-03-01'})
            return httpx.Response(200, json={'results': []})

        await self.scan.http.aclose()
        self.scan.http = httpx.AsyncClient(transport=httpx.MockTransport(handler))

        # New moderate variant "谷月风滑" (below 0.78 direct bypass, above 0.35 RAG hint threshold)
        f = SOURCE + '/谷月风滑'
        self.drive.add_folder(f)
        self.drive.add(f + '/03.mkv', 'ep3')
        await self.stabilize()

        self.assertEqual(len(captured_inputs), 1)
        self.assertIn('memory_hints', captured_inputs[0])
        self.assertEqual(captured_inputs[0]['memory_hints'][0]['raw_alias'], '谷月封滑路')
        self.assertEqual(captured_inputs[0]['memory_hints'][0]['title'], '古月风华录')
        # The new variant "谷月风滑" is also learned into persistent memory after TMDB verification!
        aliases = {m['raw_alias'] for m in self.store.list_name_memory()['items']}
        self.assertIn('谷月风滑', aliases)


class CD2TestClock:
    def __init__(self, now_ns=0):
        self.now_ns = now_ns

    async def advance(self, delay):
        self.now_ns += round(delay * 1_000_000_000)
        await asyncio.sleep(0)

    @contextmanager
    def patched(self):
        with (patch('app.cd2.monotonic_ns', new=lambda: self.now_ns),
              patch('app.cd2._guangya_send_clock', new_callable=_GuangyaSendClock)):
            yield


class CD2ProtocolTests(unittest.IsolatedAsyncioTestCase):
    def test_shared_qps_counts_each_admission_once_in_a_sliding_second(self):
        clock = _GuangyaSendClock()
        for i in range(6):
            now = i * 200_000_000
            clock.admit(now)
            clock.record(now)  # The dispatch acknowledgement is not a second request.
        self.assertEqual(clock.status(now), {'requests': 6, 'qps': 5, 'peak': 5, 'limit': 5})
        self.assertEqual(clock.status(now+1_000_000_000), {'requests': 6, 'qps': 0, 'peak': 5, 'limit': 5})

    async def test_streamed_directory_counts_original_wire_bytes_and_keeps_fingerprints(self):
        page = wire.SubFilesReply()
        first = page.subFiles.add(id='1', name='片名.mkv', fileType=wire.CloudDriveFile.File,
                                  fullPathName='/in/片名.mkv', size=42, fileHashes={2: '0'*40, 3: 'A'*40})
        first.CloudAPI.CopyFrom(wire.CloudAPI(name='GuangyaPan', userName='owner', readOnly=True))
        first.writeTime.FromJsonString('2025-01-01T07:08:09.123456789Z')
        page.subFiles.add(id='2', name='季', fullPathName='/in/季/', isDirectory=True)
        page.subFiles.add(id='3', name='hidden', isForbidden=True)
        # Explicit default fileType on an ID-less row disappears on reserialization.
        packets = [b'\x0a\x05\x12\x01x\x28\x00', b'', page.SerializeToString()]
        requests = []

        async def stream(request, context):
            requests.append((request.path, request.forceRefresh, request.checkExpires))
            for packet in packets:
                yield packet

        server = grpc.aio.server()
        server.add_generic_rpc_handlers((grpc.method_handlers_generic_handler('clouddrive.CloudDriveFileSrv', {
            'GetSubFiles': grpc.unary_stream_rpc_method_handler(
                stream, request_deserializer=wire.ListSubFileRequest.FromString),
        }),))
        port = server.add_insecure_port('127.0.0.1:0')
        await server.start()
        try:
            async with CD2(f'http://127.0.0.1:{port}', 'test') as drive:
                self.assertEqual(await drive.children('/in', refresh=True), [
                    Entry('/in/片名.mkv', '1', False, 42, '2025-01-01T07:08:09.123456789Z', True,
                          'owner', (3, 'a'*40)),
                    Entry('/in/季', '2', True),
                ])
                self.assertEqual(requests, [('/in', True, True)])
                self.assertEqual(drive.directory_bytes, sum(map(len, packets)))
                self.assertEqual(drive.directory_metrics().directory_requests, 1)
        finally:
            await server.stop(0)

    async def test_directory_yields_between_batches_and_cancel_releases_phase(self):
        page = wire.SubFilesReply()
        for i in range(600):
            page.subFiles.add(id=str(i), name=str(i))
        progress = []

        async def stream(*args, **kwargs):
            asyncio.get_running_loop().call_soon(lambda: progress.append(convert.call_count))
            yield page.SerializeToString()

        async with CD2('http://127.0.0.1:19798', 'test') as drive:
            with (patch.object(drive, 'method', return_value=stream),
                  patch.object(drive, 'entry', wraps=drive.entry) as convert):
                entries = await drive.children('/in')
                self.assertEqual([e.id for e in entries], list(map(str, range(600))))
                self.assertTrue(0 < progress[0] < 600)
                task = asyncio.create_task(drive.children('/in'))
                await asyncio.sleep(0)
                self.assertEqual(drive.directory_phase('/in'), DirectoryPhase.RESPONSE)
                task.cancel()
                with self.assertRaises(asyncio.CancelledError):
                    await task
                self.assertIsNone(drive.directory_phase('/in'))

    async def test_directory_rejects_invalid_paths_and_truncated_refresh(self):
        reply = wire.SubFilesReply()
        row = reply.subFiles.add(id='id')
        packets = []

        async def stream(*args, **kwargs):
            for packet in packets:
                yield packet

        async with CD2('http://127.0.0.1:19798', 'test') as drive:
            with patch.object(drive, 'method', return_value=stream):
                for name in ('', '.', '..', 'dir/name', 'dir\\name', 'a\0b', 'a\x1fb'):
                    row.name = name
                    packets[:] = [reply.SerializeToString()]
                    with self.assertRaises(ValueError):
                        await drive.children('/in')
                row.name, row.fullPathName = 'name', '/other/name'
                packets[:] = [reply.SerializeToString()]
                with self.assertRaises(DriveError):
                    await drive.children('/in')
                with (patch.object(drive, 'stat', return_value=Entry('/in', 'folder', True)),
                      patch.object(drive, 'entry', side_effect=AssertionError('no projection for occupancy'))):
                    self.assertIsNone(await drive.empty_directory('/in'))
                    packets.append(b'\x0a\x02\x01')
                    with self.assertRaises(DriveError) as caught:
                        await drive.empty_directory('/in')
                    self.assertEqual(caught.exception.operation, 'GetSubFiles')
                    self.assertIsNone(drive.directory_phase('/in'))

    async def test_directory_empty_checks_all_raw_cd2_entries(self):
        responses = [wire.SubFilesReply()]
        stat = wire.CloudDriveFile(id='folder', isDirectory=True)

        async def list_files(request, **kwargs):
            self.assertTrue(request.forceRefresh)
            for response in responses:
                yield response.SerializeToString()

        async def find_path(request, **kwargs):
            return stat

        async with CD2('http://127.0.0.1:19798', 'test') as drive:
            with patch.object(drive, 'method', side_effect=lambda name, reply, stream=False: list_files if stream else find_path):
                self.assertEqual((await drive.empty_directory('/115/in')).id, 'folder')
                responses.append(wire.SubFilesReply(subFiles=[wire.CloudDriveFile(
                    id='hidden', name='unavailable.mkv', isForbidden=True,
                )]))
                self.assertEqual(await drive.children('/115/in', refresh=True), [])
                self.assertIsNone(await drive.empty_directory('/115/in'))
                responses.clear()
                stat.isDirectory = False
                stat.fileType = wire.CloudDriveFile.File
                self.assertIsNone(await drive.empty_directory('/115/in'))

    async def test_pause_after_enqueue_blocks_the_native_move_before_it_is_sent(self):
        queued, admit = asyncio.Event(), asyncio.Event()
        send = AsyncMock(return_value=wire.FileOperationResult(success=True))
        check = Mock(side_effect=ScanStopped)

        @asynccontextmanager
        async def slot(lane, regulated):
            self.assertEqual(lane, 'mutation')
            self.assertTrue(regulated)
            queued.set()
            await admit.wait()
            yield

        async with CD2('http://127.0.0.1:19798', 'test') as drive:
            with patch.object(drive, 'request_slot', side_effect=slot), patch.object(drive, 'method', return_value=send):
                move = asyncio.create_task(drive.move('/光鸭云盘/in/a.mkv', '/光鸭云盘/Media', before_send=check))
                try:
                    await asyncio.wait_for(queued.wait(), 2)
                    check.assert_not_called()
                    self.assertEqual(drive.pipeline_qps()['moving'], 0)
                    admit.set()
                    with self.assertRaises(ScanStopped):
                        await asyncio.wait_for(move, 2)
                    check.assert_called_once_with()
                    send.assert_not_awaited()
                    self.assertEqual(drive.pipeline_qps()['moving'], 0)
                finally:
                    admit.set()
                    await asyncio.gather(move, return_exceptions=True)

    async def test_pipeline_qps_counts_dispatched_requests_in_the_last_second(self):
        now = 10.0
        source = '/115/in'

        async def list_files(request, **kwargs):
            yield wire.SubFilesReply().SerializeToString()

        async def operate(request, **kwargs):
            return wire.FileOperationResult(success=True)

        async with CD2('http://127.0.0.1:19798', 'test') as drive:
            with (patch('app.cd2.monotonic', side_effect=lambda: now),
                  patch('app.cd2.monotonic_ns', side_effect=lambda: round(now * 1_000_000_000)),
                  patch.object(drive, 'method', side_effect=lambda name, reply, stream=False: list_files if stream else operate)):
                await drive.children(source)
                now = 10.25
                await drive.children(source)
                with cd2_read_lane('status'):
                    await drive.children(source, refresh=True)
                with cd2_read_lane('status', borrow_idle=True):
                    await drive.children(source, refresh=True)
                await drive.move(source + '/a.mkv', '/115/archive')
                with cd2_read_lane('receipt'):
                    await drive.children('/115/archive', refresh=True)
                self.assertEqual(drive.pipeline_qps(), {'discovery': 2, 'checking': 1, 'moving': 3})
                now = 11.0
                self.assertEqual(drive.pipeline_qps(), {'discovery': 1, 'checking': 1, 'moving': 3})
                now = 11.25
                self.assertEqual(drive.pipeline_qps(), {'discovery': 0, 'checking': 0, 'moving': 0})

    def test_request_rate_rejects_invalid_initial_values_and_updates(self):
        rate = CD2RequestRate(2)
        rate.record(0)
        for value in (0, -1, True, 1.0, '2'):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    CD2RequestRate(value)
                with self.assertRaises(ValueError):
                    rate.update_qps(value)
                self.assertEqual(rate.qps, 2)
                self.assertEqual(rate.available_at(1), 500_000_000)

    async def test_raising_qps_wakes_a_request_waiting_for_quota(self):
        rate = CD2RequestRate(1)
        rate.record(0)
        clock = CD2TestClock(now_ns=500_000_000)
        queue = GuangyaRequestQueue()
        waiting = asyncio.Event()
        wait_for_turn = queue.wait_for_turn

        async def wait_past_test_timeout(_delay):
            waiting.set()
            await wait_for_turn(30)

        async def use_slot():
            async with queue.slot('directory'):
                self.assertEqual(rate.qps, 2)

        with (clock.patched(),
              patch('app.cd2.guangya_request_queue', return_value=queue),
              patch.object(queue, 'wait_for_turn', new=wait_past_test_timeout),
              cd2_request_rate(rate)):
            request = asyncio.create_task(use_slot())
            try:
                await asyncio.wait_for(waiting.wait(), 2)
                self.assertFalse(request.done())
                update_cd2_request_qps(rate, 2)
                await asyncio.wait_for(request, 2)
            finally:
                if not request.done():
                    request.cancel()
                    await asyncio.gather(request, return_exceptions=True)

    async def test_configured_qps_is_shared_between_all_pipeline_stages(self):
        source = '/光鸭云盘/in'
        for limit in (1, 2, 4, 5, 7):
            with self.subTest(limit=limit):
                clock = CD2TestClock()
                starts = []
                peaks = []
                queue = GuangyaRequestQueue()
                rate = CD2RequestRate(limit)

                async def list_files(request, **kwargs):
                    starts.append(clock.now_ns)
                    yield wire.SubFilesReply().SerializeToString()

                async def find_path(request, **kwargs):
                    starts.append(clock.now_ns)
                    return wire.CloudDriveFile()

                async def move_file(request, **kwargs):
                    starts.append(clock.now_ns)
                    return wire.FileOperationResult(success=True)

                def method(name, reply, stream=False):
                    if stream:
                        return list_files
                    return move_file if name == 'MoveFile' else find_path

                async def send(drive, lane):
                    with cd2_read_lane(lane, borrow_idle=lane == 'directory'):
                        if lane == 'directory':
                            await drive.children(source)
                        elif lane == 'mutation':
                            await drive.move(source + '/a.mkv', '/光鸭云盘/archive')
                        else:
                            await drive.stat(source + '/a.mkv')
                    qps = drive.pipeline_qps()
                    peaks.append(sum(qps.values()))

                async with CD2('http://127.0.0.1:19798', 'test') as drive:
                    with (clock.patched(),
                          patch('app.cd2.guangya_request_queue', return_value=queue),
                          patch.object(queue, 'wait_for_turn', new=clock.advance),
                          patch.object(drive, 'method', side_effect=method),
                          cd2_request_rate(rate)):
                        lanes = ('directory', 'status', 'mutation', 'receipt') * 4
                        await asyncio.gather(*(send(drive, lane) for lane in lanes))
                        self.assertEqual(len(starts), len(lanes))
                        self.assertEqual(max(peaks), min(limit, 5))
                        self.assertEqual(max(sum(t - 1_000_000_000 < start <= t for start in starts) for t in starts),
                                         min(limit, 5))

                        starts.clear()
                        peaks.clear()
                        clock.now_ns += 1_000_000_000
                        await asyncio.gather(*(send(drive, 'directory') for _ in range(limit + 2)))
                        self.assertEqual(max(peaks), min(limit, 5))

                        # Lowering the active limit must also honor requests sent before the edit.
                        update_cd2_request_qps(rate, 1)
                        last_before_edit = starts[-1]
                        await send(drive, 'directory')
                        self.assertGreaterEqual(starts[-1] - last_before_edit, 1_000_000_000)
                        self.assertEqual(peaks[-1], 1)

    async def test_configured_organizer_prioritizes_moves_then_checks_then_discovery(self):
        clock = CD2TestClock()
        starts = []
        queue = GuangyaRequestQueue()

        async def send(name, lane, *, preflight=False):
            async with queue.slot(lane, borrow_idle=preflight):
                starts.append((name, clock.now_ns))

        with (clock.patched(), patch.object(queue, 'wait_for_turn', new=clock.advance),
              cd2_request_rate(CD2RequestRate(4))):
            await asyncio.gather(send('discovery', 'directory'), send('check', 'status'),
                                 send('preflight', 'status', preflight=True), send('move', 'mutation'),
                                 send('receipt', 'receipt'))
        names = [name for name, _ in starts]
        self.assertEqual(names[0], 'receipt')
        self.assertCountEqual(names[1:3], ['preflight', 'move'])
        self.assertEqual(names[3:], ['check', 'discovery'])
        self.assertEqual([at for _, at in starts], [n * 250_000_000 for n in range(5)])

    async def test_long_write_queue_cannot_starve_stability_or_directory_reads(self):
        clock = CD2TestClock()
        queue = GuangyaRequestQueue()
        starts = []

        async def send(name, lane):
            async with queue.slot(lane, borrow_idle=name == 'preflight'):
                starts.append((name, clock.now_ns))

        with (clock.patched(), patch.object(queue, 'wait_for_turn', new=clock.advance),
              cd2_request_rate(CD2RequestRate(4))):
            await asyncio.gather(send('stable', 'status'), send('walk', 'directory'),
                                 *(send('preflight', 'status') for _ in range(128)))
        self.assertEqual([name for name, _ in starts[:20]], ['preflight'] * 20)
        self.assertCountEqual([name for name, _ in starts[20:22]], ['stable', 'walk'])
        self.assertEqual([t for _, t in starts], [n * 250_000_000 for n in range(130)])

    async def test_high_qps_organizer_keeps_strm_gap_and_shared_backoff(self):
        clock = CD2TestClock()
        starts = []
        queue = GuangyaRequestQueue()
        rate = CD2RequestRate(7)

        async def send(name, lane, request_rate=None):
            with cd2_request_rate(request_rate):
                async with queue.slot(lane):
                    starts.append((name, clock.now_ns))

        with clock.patched(), patch.object(queue, 'wait_for_turn', new=clock.advance):
            await send('receipt', 'receipt', rate)
            await asyncio.gather(
                send('strm', 'directory'),
                *(send('organizer', lane, rate) for lane in ('directory', 'status') * 6),
            )
            before_backoff = clock.now_ns
            CD2.observe_rate_limit(Mock(code=lambda: grpc.StatusCode.RESOURCE_EXHAUSTED), regulated=True)
            await asyncio.gather(send('strm', 'directory'), send('receipt', 'receipt', rate))
            if queue.pump is not None:
                await queue.pump

        self.assertEqual(starts[:2], [('receipt', 0), ('strm', 200_000_000)])
        organizer_starts = [at for name, at in starts if name == 'organizer']
        self.assertEqual(len(organizer_starts), 12)
        self.assertEqual(min(b - a for a, b in zip(organizer_starts, organizer_starts[1:])), rate.interval_ns)
        self.assertEqual(starts[-2:], [
            ('receipt', before_backoff + 5_000_000_000),
            ('strm', before_backoff + 5_200_000_000),
        ])

    async def test_same_directory_reads_report_response_until_last_request_finishes(self):
        path = '/115/in'
        entered = [asyncio.Event(), asyncio.Event()]
        release = [asyncio.Event(), asyncio.Event()]
        calls = 0

        async def list_files(request, **kwargs):
            nonlocal calls
            index = calls
            calls += 1
            entered[index].set()
            await release[index].wait()
            yield wire.SubFilesReply().SerializeToString()

        async with CD2('http://127.0.0.1:19798', 'test') as drive:
            with patch.object(drive, 'method', return_value=list_files):
                reads = [asyncio.create_task(drive.children(path)) for _ in range(2)]
                try:
                    await asyncio.wait_for(asyncio.gather(*(event.wait() for event in entered)), 2)
                    release[0].set()
                    await asyncio.wait_for(reads[0], 2)
                    self.assertIs(drive.directory_phase(path), DirectoryPhase.RESPONSE)
                finally:
                    for event in release:
                        event.set()
                    await asyncio.wait_for(asyncio.gather(*reads), 2)
                self.assertIsNone(drive.directory_phase(path))
                self.assertEqual(drive.directory_metrics().directory_requests, 2)

    async def test_shared_budget_keeps_a_slot_for_receipts_and_preserves_fifo(self):
        clock = CD2TestClock()
        requests = []
        queue = GuangyaRequestQueue()
        release = asyncio.Event()
        all_admitted = asyncio.Event()

        async def request(lane, name):
            async with queue.slot(lane):
                requests.append((lane, name, clock.now_ns))
                if len(requests) == 5:
                    all_admitted.set()
                await release.wait()

        with clock.patched(), patch.object(queue, 'wait_for_turn', new=clock.advance):
            tasks = [
                asyncio.create_task(request(lane, name)) for lane, name in (
                    ('directory', 'first'), ('directory', 'second'), ('directory', 'cancelled'),
                    ('directory', 'last'), ('status', 'check'), ('mutation', 'move'), ('receipt', 'verify'),
                )
            ]
            try:
                await asyncio.wait_for(all_admitted.wait(), timeout=2)
                self.assertEqual([n for l, n, _ in requests if l == 'directory'], ['first', 'second'])
                self.assertEqual(sum(state['active'] for state in queue.status().values()), 5)
                self.assertEqual(queue.status()['receipt']['active'], 1)
                tasks[2].cancel()
            finally:
                release.set()
                await asyncio.gather(*tasks, return_exceptions=True)
            self.assertEqual([n for l, n, _ in requests if l == 'directory'], ['first', 'second', 'last'])
            starts = [at for _, _, at in requests]
            self.assertTrue(all(b - a >= 200_000_000 for a, b in zip(starts, starts[1:])))
            self.assertEqual(sum(state['active'] + state['queued'] for state in queue.status().values()), 0)

    async def test_move_preflight_borrows_idle_rate_without_delaying_the_next_receipt(self):
        clock = CD2TestClock()
        starts = []
        queue = GuangyaRequestQueue()
        preflights_sent = asyncio.Event()
        receipt_queued = asyncio.Event()

        async def wait_for_turn(delay):
            if len(starts) == 3 and not receipt_queued.is_set():
                preflights_sent.set()
                await receipt_queued.wait()
                return
            await clock.advance(delay)

        async def request(lane, name, *, borrow_idle=False):
            async with queue.slot(lane, borrow_idle=borrow_idle):
                starts.append((name, clock.now_ns))

        with clock.patched(), patch.object(queue, 'wait_for_turn', new=wait_for_turn):
            tasks = [asyncio.create_task(request('status', str(index), borrow_idle=True)) for index in range(4)]
            try:
                await asyncio.wait_for(preflights_sent.wait(), timeout=2)
                tasks.append(asyncio.create_task(request('receipt', 'receipt')))
                tasks.append(asyncio.create_task(request('status', 'ordinary')))
                await asyncio.sleep(0)
                receipt_queued.set()
                await asyncio.wait_for(asyncio.gather(*tasks), timeout=2)
            finally:
                receipt_queued.set()
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)

        self.assertEqual(starts, [
            ('0', 0), ('1', 200_000_000), ('2', 400_000_000),
            ('receipt', 600_000_000), ('3', 800_000_000), ('ordinary', 1_000_000_000),
        ])

    async def test_idle_discovery_rate_advances_checks_and_writes_then_returns_to_discovery(self):
        clock = CD2TestClock()
        starts = []
        queue = GuangyaRequestQueue()

        async def send(lane):
            async with queue.slot(lane):
                starts.append((lane, clock.now_ns))

        with clock.patched(), patch.object(queue, 'wait_for_turn', new=clock.advance):
            for lane in ('status', 'status', 'mutation', 'mutation'):
                await send(lane)
            await asyncio.gather(send('directory'), send('receipt'))

        self.assertEqual(starts, [
            ('status', 0), ('status', 200_000_000),
            ('mutation', 400_000_000), ('mutation', 1_200_000_000),
            ('receipt', 1_400_000_000), ('directory', 1_600_000_000),
        ])

    async def test_preflight_can_use_its_loan_while_a_regular_check_is_first(self):
        clock = CD2TestClock()
        starts = []
        queue = GuangyaRequestQueue()

        async def send(name, *, preflight=False):
            async with queue.slot('status', borrow_idle=preflight):
                starts.append((name, clock.now_ns))

        with clock.patched(), patch.object(queue, 'wait_for_turn', new=clock.advance):
            await send('initial')
            await asyncio.gather(send('ordinary'), send('preflight', preflight=True))

        self.assertEqual(starts, [('initial', 0), ('preflight', 200_000_000), ('ordinary', 400_000_000)])

    async def test_full_pipeline_queues_get_extra_sends_until_they_drain(self):
        from app.organizer_checks import Check

        clock = CD2TestClock()
        starts = []
        requests = GuangyaRequestQueue()
        checks, moves = asyncio.Queue(2), asyncio.Queue(2)
        checks.put_nowait('check queued')
        moves.put_nowait('move queued')
        progress = ScanProgress(queues=(checks, moves), active_checks=(Check('active check', '', None),),
                                moving_file='active move')

        async def send(lane):
            async with CD2.request_slot(lane, regulated=True):
                starts.append((lane, clock.now_ns))

        lanes = ('directory', 'status', 'mutation')
        with (clock.patched(),
              patch('app.cd2.guangya_request_queue', return_value=requests),
              patch.object(requests, 'wait_for_turn', new=clock.advance),
              cd2_pipeline_pressure(progress.queue_at_capacity)):
            for lane in lanes:
                await send(lane)
            await asyncio.gather(*(send(lane) for lane in lanes))
            self.assertEqual(starts, [
                ('directory', 0), ('status', 200_000_000), ('mutation', 400_000_000),
                ('mutation', 600_000_000), ('status', 800_000_000), ('directory', 1_000_000_000),
            ])

            progress.active_checks = ()
            progress.moving_file = ''
            clock.now_ns = 2_000_000_000
            starts.clear()
            for lane in lanes:
                await send(lane)
            await asyncio.gather(*(send(lane) for lane in lanes))
            self.assertEqual(starts, [
                ('directory', 2_000_000_000), ('status', 2_200_000_000), ('mutation', 2_400_000_000),
                ('directory', 3_000_000_000), ('status', 3_200_000_000), ('mutation', 3_400_000_000),
            ])

    async def test_discovery_borrows_idle_rate_only_while_other_lanes_are_empty(self):
        clock = CD2TestClock()
        starts = []
        queue = GuangyaRequestQueue()
        directories_sent = asyncio.Event()
        status_queued = asyncio.Event()
        release_status = asyncio.Event()

        async def wait_for_turn(delay):
            if len(starts) == 4 and not status_queued.is_set():
                directories_sent.set()
                await status_queued.wait()
                return
            await clock.advance(delay)

        async def directory(index):
            with cd2_read_lane('directory', borrow_idle=True):
                async with CD2.request_slot('directory', regulated=True):
                    starts.append((index, clock.now_ns))

        async def status():
            async with queue.slot('status'):
                starts.append(('status', clock.now_ns))
                await release_status.wait()

        with (clock.patched(),
              patch('app.cd2.guangya_request_queue', return_value=queue),
              patch.object(queue, 'wait_for_turn', new=wait_for_turn)):
            reads = [asyncio.create_task(directory(index)) for index in range(6)]
            status_task = None
            try:
                await asyncio.wait_for(directories_sent.wait(), timeout=2)
                status_task = asyncio.create_task(status())
                await asyncio.sleep(0)
                status_queued.set()
                await asyncio.wait_for(asyncio.gather(*reads), timeout=2)
            finally:
                status_queued.set()
                release_status.set()
                for task in reads:
                    task.cancel()
                if status_task is not None:
                    reads.append(status_task)
                await asyncio.gather(*reads, return_exceptions=True)

        self.assertEqual(starts, [
            (0, 0), (1, 250_000_000), (2, 500_000_000), (3, 750_000_000),
            ('status', 950_000_000), (4, 1_750_000_000), (5, 2_750_000_000),
        ])

    async def test_guangya_directory_rate_is_shared_across_clients_and_mounts(self):
        clock = CD2TestClock()
        sent = []

        async def wait_for_turn(queue, delay):
            await clock.advance(delay)

        async def list_files(request, **kwargs):
            sent.append((request.path, clock.now_ns))
            yield wire.SubFilesReply().SerializeToString()

        async with (
            CD2('http://127.0.0.1:19798', 'organizer') as organizer,
            CD2('http://127.0.0.1:19798', 'strm', guangya_mount='/挂载/光鸭') as strm,
        ):
            with (patch.object(organizer, 'method', return_value=list_files),
                  patch.object(strm, 'method', return_value=list_files),
                  clock.patched(),
                  patch.object(GuangyaRequestQueue, 'wait_for_turn', new=wait_for_turn)):
                paths = ['/光鸭云盘'] + [f'/光鸭云盘/整理/{i}' for i in range(3)]
                alias_paths = [f'/挂载/光鸭/STRM/{i}' for i in range(3)]
                await asyncio.gather(*(organizer.children(path) for path in paths),
                                     *(strm.children(path, refresh=True) for path in alias_paths))
                self.assertCountEqual([path for path, _ in sent], paths + alias_paths)
                times = [started for _, started in sent]
                self.assertTrue(all(later - earlier >= 1_000_000_000 for earlier, later in zip(times, times[1:])))

                before = clock.now_ns
                await organizer.children('/光鸭云盘2/其他网盘')
                await strm.children('/115/Media')
                self.assertEqual(clock.now_ns, before)

    async def test_uses_native_rpc_and_skip_on_conflict(self):
        received = []
        async def move(request, context):
            received.append((request, dict(context.invocation_metadata())))
            return wire.FileOperationResult(success=True)
        api = grpc.aio.server()
        api.add_generic_rpc_handlers((grpc.method_handlers_generic_handler('clouddrive.CloudDriveFileSrv', {
            'MoveFile': grpc.unary_unary_rpc_method_handler(move, request_deserializer=wire.MoveFileRequest.FromString,
                                                           response_serializer=wire.FileOperationResult.SerializeToString)
        }),))
        port = api.add_insecure_port('127.0.0.1:0')
        await api.start()
        self.addAsyncCleanup(api.stop, 0)
        async with CD2(f'http://127.0.0.1:{port}', 'test') as drive:
            self.assertTrue(await drive.move('/115/a.mkv', '/115/movies'))
            paths = ['/光鸭云盘/in/1.mkv', '/光鸭云盘/in/2.mkv']
            self.assertTrue(await drive.move_many(paths, '/光鸭云盘/Media'))
        grouped, _ = received[1]
        self.assertEqual(list(grouped.theFilePaths), paths)
        self.assertEqual(grouped.conflictPolicy, wire.MoveFileRequest.Skip)
        self.assertFalse(grouped.moveAcrossClouds)
        request, headers = received[0]
        self.assertEqual((list(request.theFilePaths), request.destPath), (['/115/a.mkv'], '/115/movies'))
        self.assertEqual(request.conflictPolicy, wire.MoveFileRequest.Skip)
        self.assertTrue(request.HasField('moveAcrossClouds'))
        self.assertFalse(request.moveAcrossClouds)
        self.assertEqual(headers['authorization'], 'Bearer test')
