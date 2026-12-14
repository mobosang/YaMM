import asyncio
import json
import signal
import socket
import sqlite3
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest import mock

import httpx
from fastapi.testclient import TestClient

from app.cd2 import DriveError, Entry
from app.nova_play_router import (
    NovaPlayRouterService,
    NovaPlayRouterSettings,
    RouterRuntime,
    create_app,
    item_matches_prefixes,
)
from app.organizer import Organizer, ScanRun, ScanStopped
from app.organizer_rules import Clues, Review
from app.store import Store
from app.strm import Strm, StrmSettings
from tests.test_organizer_perf import CountingFakeDrive


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


class ReviewFixesRegressionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name)
        self.store = Store(self.data)
        self.organizer = Organizer(self.store, asyncio.Lock())

    async def asyncTearDown(self):
        await self.organizer.close()
        self.store.db.close()
        self.tmp.cleanup()

    def test_p1_guangya_mount_change_blocked_when_profiles_reference_old_mount(self):
        import app.main as main_mod

        headers = {'X-Sbtg-Client': 'web'}
        orig_data = main_mod.DATA
        main_mod.DATA = self.data / 'guard-e2e'
        try:
            with TestClient(main_mod.app) as client:
                # Configure profile 1 referencing /光鸭云盘/in
                r_prof = client.post('/api/organizer/settings?profile_id=1', json={
                    'cd2_url': 'http://127.0.0.1:19798',
                    'cd2_token': 'tok',
                    'source': '/光鸭云盘/in',
                    'archive': '/光鸭云盘/Media',
                }, headers=headers)
                self.assertEqual(r_prof.status_code, 200)

                # Changing guangya_mount must be rejected while profile still uses /光鸭云盘/
                r_bad = client.post('/api/settings/guangya-mount', json={'path': '/OtherMount'}, headers=headers)
                self.assertEqual(r_bad.status_code, 400)
                self.assertIn('/光鸭云盘', r_bad.json()['detail'])
        finally:
            main_mod.DATA = orig_data

    def test_recognition_http_writers_check_version_and_keep_the_stored_token(self):
        import app.main as main_mod

        headers = {'X-Sbtg-Client': 'web'}
        recognition = '/api/organizer/recognition'
        settings = '/api/organizer/settings?profile_id=1'
        with mock.patch.object(main_mod, 'DATA', self.data / 'recognition-e2e'), TestClient(main_mod.app) as client:
            saved = client.post(recognition, headers=headers, json={
                'expected_version': 0,
                'ai_providers': [{'name': 'Primary', 'url': 'https://ai.test/v1/chat/completions',
                                  'model': 'initial', 'token': 'test-key', 'keep_token': False}],
            })
            self.assertEqual(saved.status_code, 200)
            version = saved.json()['recognition_version']
            provider, = saved.json()['ai_providers']
            self.assertTrue(provider['id'])
            self.assertTrue(provider['token_set'])
            self.assertNotIn('test-key', saved.text)
            edited = {**provider, 'model': 'edited', 'token': '', 'keep_token': True}

            unversioned = client.post(settings, headers=headers, json={'ai_providers': [edited]})
            self.assertEqual(unversioned.status_code, 400)
            updated = client.post(settings, headers=headers, json={'expected_version': version, 'ai_providers': [edited]})
            self.assertEqual(updated.status_code, 200)
            for path in (recognition, settings):
                stale = client.post(path, headers=headers, json={
                    'expected_version': version, 'ai_providers': [{**edited, 'keep_token': False}],
                })
                self.assertEqual(stale.status_code, 400)

            ordinary = client.post(settings, headers=headers, json={'minutes': 11})
            self.assertEqual(ordinary.status_code, 200)
            status = client.get('/api/organizer', headers=headers).json()['settings']
            self.assertEqual(status['recognition_version'], version + 1)
            self.assertEqual(status['ai_providers'], [{**provider, 'model': 'edited'}])
            self.assertEqual(status['minutes'], 11)
            no_change = client.post(recognition, headers=headers, json={
                'expected_version': version + 1, 'ai_providers': [edited],
            })
            self.assertEqual(no_change.status_code, 200)
            self.assertEqual(no_change.json()['recognition_version'], version + 1)

    def test_tmdb_credentials_keep_tokens_by_id_and_legacy_save_preserves_other_rows(self):
        import app.main as main_mod

        headers = {'X-Sbtg-Client': 'web'}
        path = '/api/organizer/recognition'
        with mock.patch.object(main_mod, 'DATA', self.data / 'tmdb-pool-e2e'), TestClient(main_mod.app) as client:
            initial = client.post(path, headers=headers, json={
                'expected_version': 0, 'tmdb_token': 'old-tmdb-token',
                'ai_providers': [{'url': 'https://ai.test/v1/chat/completions', 'model': 'fixture', 'token': 'ai-test-token'}],
            })
            self.assertEqual(initial.status_code, 200)
            initial = initial.json()
            existing, = initial['tmdb_credentials']
            pool = client.post(path, headers=headers, json={
                'expected_version': initial['recognition_version'],
                'tmdb_credentials': [{**existing, 'token': ''}, {'name': 'Second', 'token': 'second-tmdb-token'}],
            })
            self.assertEqual(pool.status_code, 200)
            self.assertNotIn('tmdb-token', pool.text)
            saved = pool.json()
            self.assertEqual(saved['ai_providers'], initial['ai_providers'])
            self.assertEqual(saved['tmdb_credentials'][0], existing)
            self.assertEqual(len(saved['tmdb_credentials']), 2)
            read_recognition = main_mod.app.state.organizer.recognition_config
            self.assertEqual(client.portal.call(read_recognition)['tmdb_token'], 'old-tmdb-token')

            stale = client.post(path, headers=headers, json={'expected_version': initial['recognition_version'],
                                                             'tmdb_token': 'stale-tmdb-token'})
            self.assertEqual(stale.status_code, 400)
            legacy = client.post(path, headers=headers, json={'expected_version': saved['recognition_version'],
                                                              'tmdb_token': 'new-tmdb-token'})
            self.assertEqual(legacy.status_code, 200)
            self.assertEqual(legacy.json()['tmdb_credentials'], saved['tmdb_credentials'])
            removed = client.post(path, headers=headers, json={
                'expected_version': legacy.json()['recognition_version'],
                'tmdb_credentials': [saved['tmdb_credentials'][1]],
            })
            self.assertEqual(removed.status_code, 200)
            current = client.portal.call(read_recognition)
            self.assertEqual(current['tmdb_token'], 'second-tmdb-token')
            self.assertEqual(current['ai_token'], 'ai-test-token')
            settings = client.get('/api/organizer', headers=headers).json()['settings']
            self.assertEqual(settings['tmdb_credentials'], [saved['tmdb_credentials'][1]])
            self.assertNotIn('second-tmdb-token', json.dumps(settings))

    def test_tmdb_history_http_keeps_old_logs_and_paginates_without_mixing_sources(self):
        import app.main as main_mod

        data = self.data / 'tmdb-call-history'
        data.mkdir()
        with closing(sqlite3.connect(data / 'state.sqlite3')) as db:
            db.executescript("""CREATE TABLE organizer_lookup_calls (
                id INTEGER PRIMARY KEY, profile_id INTEGER, run_id INTEGER, preview INTEGER,
                provider TEXT, operation TEXT, filename TEXT, started REAL,
                state TEXT, http_status INTEGER, elapsed_ms INTEGER);
                INSERT INTO organizer_lookup_calls VALUES
                (1,1,100,0,'tmdb','/movie/1','old.mkv',1,'success',200,5);""")
        with mock.patch.object(main_mod, 'DATA', data), TestClient(main_mod.app) as client:
            def seed():
                store = main_mod.app.state.store
                store.execute("INSERT INTO strm_plans(id,settings) VALUES (2,'{}')")
                with store.db:
                    store.db.executemany("""INSERT INTO organizer_lookup_calls
                        (profile_id,preview,provider,operation,filename,started,credential_mask,strm_plan_id)
                        VALUES (?,?,?,?,?,?,?,?)""", [
                            *[(1,1,'tmdb','/search/movie','title.mkv',2,'abcd…0123',None)] * 20,
                            (2,1,'tmdb','/movie/3','other-profile.mkv',3,'0000…ffff',None),
                            (1,0,'tmdb','/movie/2','strm.mkv',4,'eyJh…0987',2),
                            (1,0,'ai','/chat/completions','ai.mkv',5,'',None),
                        ])

            client.portal.call(seed)
            headers = {'X-Sbtg-Client': 'web'}
            path = '/api/organizer/tmdb-calls?profile_id=1'
            latest = client.get(path, headers=headers).json()
            self.assertEqual([row['filename'] for row in latest['items']], ['title.mkv'] * 20)
            earlier = client.get(f"{path}&before={latest['next_before']}", headers=headers).json()
            self.assertEqual([(row['filename'], row['credential_mask']) for row in earlier['items']], [('old.mkv', '')])
            self.assertEqual(earlier['before'], latest['next_before'])
            self.assertIsNone(earlier['next_before'])
            strm = client.get('/api/strm/tmdb-calls?plan_id=2', headers=headers).json()
            self.assertEqual([(row['filename'], row['credential_mask']) for row in strm['items']],
                             [('strm.mkv', 'eyJh…0987')])

    def test_failed_recognition_version_write_rolls_back_both_settings(self):
        original_minutes = self.organizer.config()['minutes']
        initial = self.organizer.save_recognition({'tmdb_token': 'initial-key'})
        version = initial['recognition_version']
        self.store.db.execute("""CREATE TRIGGER fail_recognition_version BEFORE INSERT ON settings
            WHEN NEW.key='organizer_recognition_version' BEGIN SELECT RAISE(ABORT, 'test version write failure'); END""")
        with self.assertRaises(sqlite3.IntegrityError):
            self.organizer.save_recognition({'tmdb_token': 'new-key', 'expected_version': version})
        with self.assertRaises(sqlite3.IntegrityError):
            self.organizer.save({'tmdb_token': 'new-key', 'expected_version': version, 'minutes': 11})
        self.assertEqual(self.organizer.recognition_config()['tmdb_token'], 'initial-key')
        self.assertEqual(self.organizer.recognition_version(), version)
        self.assertEqual(self.organizer.config()['minutes'], original_minutes)

    async def test_p1_malformed_episode_range_does_not_abort_whole_scan(self):
        raw = CountingFakeDrive({
            '/光鸭云盘/in': [
                Entry('/光鸭云盘/in/ShowA', 'd-show', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/in/ShowA': [
                Entry('/光鸭云盘/in/ShowA/ShowA S01E10-E08.mkv', 'f-bad', False, 1000, '2026-01-01T00:00:00Z', False, 'acc1', None),
                Entry('/光鸭云盘/in/ShowA/ShowA S01E01.mkv', 'f-ok', False, 1000, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/Media': [],
        })
        self.organizer.import_rules("naming:\n  - id: standard\n    name: 标准\n    movie: '{{title}}/{{title}}'\n    tv: '{{title}}/Season {{season}}/{{title}} S{{season}}E{{episode}}'\n")
        self.organizer.drive = lambda *a, **kw: raw
        self.organizer.save_recognition({'tmdb_token': 'tok'})
        self.organizer.save({
            'enabled': True,
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'cd2tok',
            'source': '/光鸭云盘/in',
            'archive': '/光鸭云盘/Media',
            'stable_seconds': 0,
        }, 1)

        async def fake_recognize(ent):
            if 'E10-E08' in ent.name:
                raise ValueError('集号范围不明确')
            raise ValueError('mock review')

        with mock.patch('app.organizer_lookup.TMDB.recognize', side_effect=fake_recognize):
            await self.organizer.scan(preview=False, profile_id=1)

        rows = {r['source']: r['state'] for r in self.store.rows('SELECT source, state FROM organizer_files')}
        self.assertEqual(rows['/光鸭云盘/in/ShowA/ShowA S01E10-E08.mkv'], 'review')
        self.assertEqual(rows['/光鸭云盘/in/ShowA/ShowA S01E01.mkv'], 'review')

    def test_p1_router_auto_prefixes_exclude_non_guangya_115_plans(self):
        self.organizer.save_recognition({'tmdb_token': 'tmdb-tok'})
        self.organizer.save({
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'cd2-tok',
            'source': '/光鸭云盘/in',
            'archive': '/光鸭云盘/Media',
        }, 1)
        strm = Strm(self.store, self.organizer, self.data / 'strm')
        # Plan 1: Guangya
        strm.save(StrmSettings(
            name='Guangya Plan',
            profile_id=1,
            source='/光鸭云盘/Media',
            mount='/CloudNAS/光鸭云盘/Media',
            output='guangya',
            emby_notify=True,
            notify_target='novaemby',
            emby_url='http://127.0.0.1:8098',
            emby_token='tok-a',
            emby_root='/strm/guangya',
        ))
        # Plan 2: 115
        strm.save(StrmSettings(
            name='115 Plan',
            profile_id=1,
            source='/115/Media',
            mount='/CloudNAS/115/Media',
            output='115',
            emby_notify=True,
            notify_target='novaemby',
            emby_url='http://127.0.0.1:8098',
            emby_token='tok-a',
            emby_root='/strm/115',
        ))

        svc = NovaPlayRouterService(self.store, strm)
        prefixes = svc.effective_prefixes({'auto_sync_strm_prefixes': True, 'extra_direct_prefixes': []})
        self.assertIn('/strm/guangya/', prefixes)
        self.assertIn('/CloudNAS/光鸭云盘/Media/', prefixes)
        self.assertNotIn('/strm/115/', prefixes)
        self.assertNotIn('/CloudNAS/115/Media/', prefixes)

    async def test_p2_targeted_walk_propagates_drive_error_instead_of_empty(self):
        class FailingDrive:
            async def children(self, path, refresh=False):
                raise DriveError('timeout')

        root = Entry('/光鸭云盘/in', 'd0', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None)
        with self.assertRaises(DriveError):
            [e async for e in self.organizer.walk_targeted(FailingDrive(), root, {'/光鸭云盘/in/a.mkv'})]

    def test_p2_saving_legacy_strm_plan_without_nova_index_preserves_pending_notice(self):
        self.organizer.save_recognition({'tmdb_token': 'tmdb-tok'})
        self.organizer.save({
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'cd2-tok',
            'source': '/光鸭云盘/in',
            'archive': '/光鸭云盘/Media',
        }, 1)
        strm = Strm(self.store, self.organizer, self.data / 'strm')
        # Insert a legacy plan JSON missing 'nova_series_index'
        legacy = {
            'name': 'Legacy', 'profile_id': 1, 'source': '/光鸭云盘/Media',
            'mount': '/CloudNAS/光鸭云盘/Media', 'output': 'legacy',
            'mode': 'manual', 'poll_minutes': 30, 'push_delay': 30, 'push_token': '',
            'probe': False, 'probe_mib': 5, 'emby_notify': True, 'notify_target': 'novaemby',
            'emby_url': 'http://127.0.0.1:8098', 'emby_token': 'tok', 'emby_root': '/strm/legacy',
            'emby_delay': 10,
        }
        plan_id = self.store.execute('INSERT INTO strm_plans(settings) VALUES (?)', (json.dumps(legacy),)).lastrowid
        self.store.execute(
            """INSERT INTO strm_items(plan_id, source, state, notice_due, notice_status, updated)
               VALUES (?, '/光鸭云盘/Media/a.mkv', 'done', ?, 'pending', ?)""",
            (plan_id, time.time() + 60, time.time()),
        )
        # Re-save with empty nova_series_index (same effective value)
        strm.save(StrmSettings(**legacy, nova_series_index=''), plan_id)
        row = self.store.rows('SELECT notice_due, notice_status FROM strm_items WHERE plan_id=?', (plan_id,))[0]
        self.assertIsNotNone(row['notice_due'])
        self.assertEqual(row['notice_status'], 'pending')

    async def test_p2_router_token_not_borrowed_across_instances_and_stale_inflight_not_cached(self):
        self.organizer.save_recognition({'tmdb_token': 'tmdb-tok'})
        self.organizer.save({
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'cd2-tok',
            'source': '/光鸭云盘/in',
            'archive': '/光鸭云盘/Media',
        }, 1)
        strm = Strm(self.store, self.organizer, self.data / 'strm')
        strm.save(StrmSettings(
            name='Instance A',
            profile_id=1,
            source='/光鸭云盘/Media',
            mount='/CloudNAS/光鸭云盘/Media',
            output='a',
            emby_notify=True,
            notify_target='novaemby',
            emby_url='http://nova-a:8098',
            emby_token='secret-a',
            emby_root='/strm/a',
        ))
        svc = NovaPlayRouterService(self.store, strm)
        # Switching direct_upstream to nova-b with blank token must NOT borrow secret-a
        cfg_b = svc.validate(NovaPlayRouterSettings(
            enabled=False,
            default_upstream='http://rt:29990',
            direct_upstream='http://nova-b:8098',
            nova_api_key='',
        ))
        self.assertEqual(svc.effective_api_key(cfg_b), '')

        # Generation guard: in-flight item lookup from old generation must not pollute cache after update()
        rt = RouterRuntime('http://rt:29990', 'http://nova-a:8098', ('/strm/a/',), 'secret-a')
        started = asyncio.Event()
        release = asyncio.Event()

        async def handler(request: httpx.Request):
            if request.url.path == '/emby/Items':
                started.set()
                await release.wait()
                return httpx.Response(200, json={'Items': [{'Path': '/strm/a/movie.strm'}]})
            return httpx.Response(200, content=b'ok')

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        app = create_app('http://rt:29990', 'http://nova-a:8098', ('/strm/a/',), 'secret-a',
                         http_client=client, runtime=rt)
        app.state.client = client
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as api_client:
            req_task = asyncio.create_task(api_client.get('/emby/videos/42/stream.mkv'))
            await asyncio.wait_for(started.wait(), timeout=3.0)
            rt.update('http://rt:29990', 'http://nova-b:8098', ('/strm/b/',), '')
            release.set()
            await asyncio.wait_for(req_task, timeout=3.0)
        await client.aclose()
        # Stale lookup result must NOT be written into new generation's cache
        self.assertNotIn('42', rt.cache)

    async def test_p2_embedded_router_does_not_steal_sigterm_handler(self):
        strm = Strm(self.store, self.organizer, self.data / 'strm')
        svc = NovaPlayRouterService(self.store, strm)
        port = free_port()
        before_sigint = signal.getsignal(signal.SIGINT)
        try:
            st = await svc.save(NovaPlayRouterSettings(
                enabled=True,
                listen_host='127.0.0.1',
                listen_port=port,
                default_upstream='http://127.0.0.1:29990',
                direct_upstream='http://127.0.0.1:8098',
            ))
            self.assertTrue(st['running'])
            self.assertIs(signal.getsignal(signal.SIGINT), before_sigint)
        finally:
            await svc.stop()

    async def test_p2_second_movie_in_same_folder_archives_generic_subtitle_using_post_move_snapshot(self):
        raw = CountingFakeDrive({
            '/光鸭云盘/in/Pack': [
                Entry('/光鸭云盘/in/Pack/MovieA.mkv', 'f1', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
                Entry('/光鸭云盘/in/Pack/MovieB.mkv', 'f2', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
                Entry('/光鸭云盘/in/Pack/English.srt', 's1', False, 200, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/Media': [
                Entry('/光鸭云盘/Media/电影', 'd-cat', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/Media/电影': [
                Entry('/光鸭云盘/Media/电影/MovieA (2025) [tmdbid-1]', 'd-a', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
                Entry('/光鸭云盘/Media/电影/MovieB (2025) [tmdbid-2]', 'd-b', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/Media/电影/MovieA (2025) [tmdbid-1]': [],
            '/光鸭云盘/Media/电影/MovieB (2025) [tmdbid-2]': [],
        })
        self.organizer.save_recognition({'tmdb_token': 'tok'})
        self.organizer.save({
            'enabled': True,
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'cd2tok',
            'source': '/光鸭云盘/in',
            'archive': '/光鸭云盘/Media',
            'rename': False,
            'stable_seconds': 0,
        }, 1)
        cfg = self.organizer.config(1)
        # Pre-move snapshot has both MovieA and MovieB
        refreshed_parents = {'/光鸭云盘/in/Pack': list(raw.tree['/光鸭云盘/in/Pack'])}

        def make_plan(entry, dest_dir, tmdb_id, title):
            dest = dest_dir + '/' + entry.name
            return {
                'title': title, 'tmdb': tmdb_id, 'kind': 'movie', 'year': 2025,
                'incoming': {'path': entry.path, 'id': entry.id, 'directory': False, 'size': entry.size,
                             'modified': entry.modified, 'read_only': False, 'account': 'acc1', 'optical_hash': None},
                'settings': {k: cfg[k] for k in ('cd2_url', 'source', 'archive', 'retired', 'wash', 'mode')},
                'quality': {}, 'destination': dest, 'replacement': dest, 'retired': [], 'message': 'ok',
                'steps': [{'mode': 'move', 'source': entry.path, 'destination': dest,
                           'entry': {'path': entry.path, 'id': entry.id, 'size': entry.size, 'modified': entry.modified},
                           'retire': False}],
            }

        e1 = raw.tree['/光鸭云盘/in/Pack'][0]
        r1 = self.organizer.discover('sc', e1, 1)
        p1 = make_plan(e1, '/光鸭云盘/Media/电影/MovieA (2025) [tmdbid-1]', 1, 'MovieA')
        await self.organizer.apply(raw, {**r1, 'state': 'planned', 'plan': json.dumps(p1)}, cfg,
                                   refreshed_parents=refreshed_parents)
        # After MovieA moves, MovieB is still in Pack (1 video left) -> English.srt is NOT archived with MovieA
        # wait: post-move snapshot after MovieA has 1 video (MovieB), so video_count <= 1? Let's verify MovieB gets it when Pack has 0 videos left
        e2 = [e for e in raw.tree['/光鸭云盘/in/Pack'] if e.name == 'MovieB.mkv'][0]
        r2 = self.organizer.discover('sc', e2, 1)
        p2 = make_plan(e2, '/光鸭云盘/Media/电影/MovieB (2025) [tmdbid-2]', 2, 'MovieB')
        await self.organizer.apply(raw, {**r2, 'state': 'planned', 'plan': json.dumps(p2)}, cfg,
                                   refreshed_parents=refreshed_parents)
        # English.srt must have been archived (no longer left stranded in /光鸭云盘/in/Pack)
        remaining_subs = [e.name for e in raw.tree['/光鸭云盘/in/Pack'] if e.name.endswith('.srt')]
        self.assertEqual(remaining_subs, [])

    async def test_stop_cancels_and_awaits_current_recognition(self):
        raw = CountingFakeDrive({
            '/光鸭云盘/in': [
                Entry(f'/光鸭云盘/in/Movie{i}.2025.mkv', f'f{i}', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None)
                for i in range(1, 6)
            ],
            '/光鸭云盘/Media': [],
        })
        self.organizer.import_rules("naming:\n  - id: standard\n    name: 标准\n    movie: '{{title}}/{{title}}'\n    tv: '{{title}}/Season {{season}}/{{title}} S{{season}}E{{episode}}'\n")
        self.organizer.drive = lambda *a, **kw: raw
        self.organizer.save_recognition({'tmdb_token': 'tok'})
        self.organizer.save({
            'enabled': True, 'cd2_url': 'http://127.0.0.1:19798', 'cd2_token': 'cd2tok',
            'source': '/光鸭云盘/in', 'archive': '/光鸭云盘/Media', 'stable_seconds': 0,
        }, 1)

        in_flight = 0
        recognition_started = asyncio.Event()
        started = []
        run = ScanRun(id=1, profile_id=1)

        async def slow_recognize(entry):
            nonlocal in_flight
            started.append(entry.name)
            in_flight += 1
            recognition_started.set()
            try:
                await asyncio.Future()
            finally:
                in_flight -= 1

        with mock.patch('app.organizer_lookup.TMDB.recognize', side_effect=slow_recognize):
            scan_task = asyncio.create_task(self.organizer.scan(preview=False, profile_id=1, run=run))
            try:
                await asyncio.wait_for(recognition_started.wait(), timeout=3)
                run.stop.set()
                with self.assertRaises(ScanStopped):
                    await asyncio.wait_for(scan_task, timeout=3)
            finally:
                if not scan_task.done():
                    scan_task.cancel()
                await asyncio.gather(scan_task, return_exceptions=True)
        self.assertEqual(in_flight, 0)
        self.assertEqual(started, ['Movie1.2025.mkv'])
        self.assertEqual(raw.move_calls, [])

    async def test_retest2_naming_rule_bound_episode_reuses_sibling_tmdb_in_same_batch(self):
        raw = CountingFakeDrive({
            '/光鸭云盘/in': [
                Entry('/光鸭云盘/in/DramaX', 'd-show', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/in/DramaX': [
                Entry('/光鸭云盘/in/DramaX/DramaX [tmdbid-555] S01E01.mkv', 'f1', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
                Entry('/光鸭云盘/in/DramaX/CHAP-02.mkv', 'f2', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/Media': [],
        })
        self.organizer.import_rules(
            "mr:\n"
            "  - pattern: 'CHAP-(\\d+)'\n"
            "    replace: 'S01E\\1'\n"
            "naming:\n"
            "  - id: standard\n"
            "    name: 标准\n"
            "    movie:\n"
            "      folder: '{{title}} [tmdbid-{{tmdbid}}]'\n"
            "      file: '{{title}}'\n"
            "    tv:\n"
            "      folder: '{{title}} [tmdbid-{{tmdbid}}]/Season {{season}}'\n"
            "      file: '{{title}} S{{season}}E{{episode}}'\n"
        )
        self.organizer.drive = lambda *a, **kw: raw
        self.organizer.save_recognition({'tmdb_token': 'tok'})
        self.organizer.save({
            'enabled': True, 'cd2_url': 'http://127.0.0.1:19798', 'cd2_token': 'cd2tok',
            'source': '/光鸭云盘/in', 'archive': '/光鸭云盘/Media', 'rename': True, 'stable_seconds': 0,
        }, 1)

        calls = []

        async def fake_recognize(self_lookup, ent):
            calls.append(ent.name)
            media = {'id': 555, 'title': 'DramaX', 'original_title': 'DramaX', 'year': 2025}
            if 'S01E01' in ent.name:
                self_lookup.series_cache['/光鸭云盘/in/DramaX'] = {'tmdb': 555, 'names': {'dramax'}}
                return Clues(title='DramaX', year=2025, kind='tv', tmdb=555, season=1, episodes=(1,)), media
            # Second episode only succeeds once series_cache / sibling evidence is populated by Ep1
            if '/光鸭云盘/in/DramaX' in self_lookup.series_cache:
                return Clues(title='DramaX', year=2025, kind='tv', tmdb=555, season=1, episodes=(2,)), media
            raise Review('TMDB 暂无唯一的同名同年匹配')

        with mock.patch('app.organizer_lookup.TMDB.recognize', new=fake_recognize):
            await self.organizer.scan(preview=False, profile_id=1)

        rows = {r['source']: r['state'] for r in self.store.rows('SELECT source, state FROM organizer_files')}
        self.assertEqual(rows['/光鸭云盘/in/DramaX/DramaX [tmdbid-555] S01E01.mkv'], 'done')
        self.assertEqual(rows['/光鸭云盘/in/DramaX/CHAP-02.mkv'], 'done')

    async def test_retest3_targeted_recheck_isolates_timeout_dir_and_processes_healthy_dir(self):
        class PartialTimeoutDrive(CountingFakeDrive):
            async def children(self, path, refresh=False):
                if path == '/光鸭云盘/in/TimeoutDir' and refresh:
                    raise DriveError('CD2 超时')
                return await super().children(path, refresh=refresh)

        raw = PartialTimeoutDrive({
            '/光鸭云盘/in': [
                Entry('/光鸭云盘/in/HealthyDir', 'd1', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
                Entry('/光鸭云盘/in/TimeoutDir', 'd2', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/in/HealthyDir': [
                Entry('/光鸭云盘/in/HealthyDir/Good.2025.mkv', 'f1', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/in/TimeoutDir': [
                Entry('/光鸭云盘/in/TimeoutDir/Slow.2025.mkv', 'f2', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/Media': [],
        })
        self.organizer.import_rules(
            "naming:\n"
            "  - id: standard\n"
            "    name: 标准\n"
            "    movie:\n"
            "      folder: '{{title}} [tmdbid-{{tmdbid}}]'\n"
            "      file: '{{title}}'\n"
            "    tv:\n"
            "      folder: '{{title}} [tmdbid-{{tmdbid}}]/Season {{season}}'\n"
            "      file: '{{title}} S{{season}}E{{episode}}'\n"
        )
        self.organizer.drive = lambda *a, **kw: raw
        self.organizer.save_recognition({'tmdb_token': 'tok'})
        self.organizer.save({
            'enabled': True, 'cd2_url': 'http://127.0.0.1:19798', 'cd2_token': 'cd2tok',
            'source': '/光鸭云盘/in', 'archive': '/光鸭云盘/Media', 'stable_seconds': 0,
        }, 1)

        async def fake_recognize(ent):
            return Clues(title='Good', year=2025, kind='movie', tmdb=101), {'id': 101, 'title': 'Good', 'original_title': 'Good', 'year': 2025}

        run = ScanRun(id=1, profile_id=1)
        only = {'/光鸭云盘/in/HealthyDir/Good.2025.mkv', '/光鸭云盘/in/TimeoutDir/Slow.2025.mkv'}
        with mock.patch('app.organizer_lookup.TMDB.recognize', side_effect=fake_recognize):
            with self.assertRaises(DriveError):
                await self.organizer.scan(preview=False, profile_id=1, run=run, only_paths=only)

        # HealthyDir file must still be archived despite TimeoutDir failing, and HealthyDir was only refreshed once (not twice)
        rows = {r['source']: r['state'] for r in self.store.rows('SELECT source, state FROM organizer_files')}
        self.assertEqual(rows['/光鸭云盘/in/HealthyDir/Good.2025.mkv'], 'done')
        self.assertIn('/光鸭云盘/in/TimeoutDir/Slow.2025.mkv', run.unstable_paths)
        healthy_pre_move_refreshes = [c for c in raw.children_calls if c == ('/光鸭云盘/in/HealthyDir', True)]
        # 1 in walk_targeted (reused by scan loop), 1 before move, 1 after move = 3 (no duplicate scan refresh!)
        self.assertEqual(len(healthy_pre_move_refreshes), 3)

    async def test_retest4_shared_index_root_and_multi_version_media_source_id_routing(self):
        # 1. Shared env STRM_NOVA_SERIES_INDEX=/series-index must NOT be added when Guangya plan sets explicit subdir
        self.organizer.save_recognition({'tmdb_token': 'tmdb-tok'})
        self.organizer.save({
            'cd2_url': 'http://127.0.0.1:19798', 'cd2_token': 'cd2-tok',
            'source': '/光鸭云盘/in', 'archive': '/光鸭云盘/Media',
        }, 1)
        idx_root = (self.data / 'series-index').resolve()
        gy_idx = idx_root / 'guangya-test'
        gy_idx.mkdir(parents=True)
        with mock.patch.dict('os.environ', {'STRM_NOVA_SERIES_INDEX': str(idx_root)}):
            strm = Strm(self.store, self.organizer, self.data / 'strm')
            strm.save(StrmSettings(
                name='Guangya Explicit Subdir',
                profile_id=1,
                source='/光鸭云盘/Media',
                mount='/CloudNAS/光鸭云盘/Media',
                output='gy',
                emby_notify=True,
                notify_target='novaemby',
                emby_url='http://nova:8098',
                emby_token='tok',
                emby_root='/strm/gy',
                nova_series_index=str(gy_idx),
            ))
            svc = NovaPlayRouterService(self.store, strm)
            prefixes = svc.effective_prefixes({'auto_sync_strm_prefixes': True, 'extra_direct_prefixes': []})
            norm_gy = ('/' + gy_idx.as_posix().lstrip('/')).rstrip('/') + '/'
            norm_root = ('/' + idx_root.as_posix().lstrip('/')).rstrip('/') + '/'
            self.assertIn(norm_gy, prefixes)
            self.assertNotIn(norm_root, prefixes)

        # 2. Multi-version item with both Guangya and 115 MediaSources routes & caches per MediaSourceId
        mixed_item = {
            'Path': '/series-index/guangya-test/Show/S01E01.strm',
            'MediaSources': [
                {'Id': 'ms-gy', 'Path': '/series-index/guangya-test/Show/S01E01.strm'},
                {'Id': 'ms-115', 'Path': '/series-index/115/Show/S01E01.strm'},
            ],
        }
        gy_prefixes = ('/series-index/guangya-test/',)
        self.assertTrue(item_matches_prefixes(mixed_item, gy_prefixes, media_source_id='ms-gy'))
        self.assertFalse(item_matches_prefixes(mixed_item, gy_prefixes, media_source_id='ms-115'))

        hit_upstreams = []

        async def mock_upstream(request: httpx.Request):
            if request.url.path == '/emby/Items':
                return httpx.Response(200, json={'Items': [mixed_item]})
            hit_upstreams.append(request.url.host)
            return httpx.Response(200, content=b'ok')

        client = httpx.AsyncClient(transport=httpx.MockTransport(mock_upstream))
        rt = RouterRuntime('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok')
        app = create_app('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok',
                         http_client=client, runtime=rt)
        app.state.client = client
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as api_client:
            await api_client.get('/emby/videos/77/stream.mkv?MediaSourceId=ms-gy')
            await api_client.get('/emby/videos/77/stream.mkv?MediaSourceId=ms-115')
            await api_client.get('/emby/videos/77/stream.mkv?MediaSourceId=ms-gy')
            await api_client.get('/emby/videos/77/stream.mkv?MediaSourceId=ms-115')
        await client.aclose()
        self.assertEqual(hit_upstreams, ['nova-gy', 'rt-115', 'nova-gy', 'rt-115'])
        self.assertIn(('77', 'ms-gy'), rt.cache)
        self.assertIn(('77', 'ms-115'), rt.cache)

    async def test_retest5_virtual_media_source_path_and_inflight_instance_switch_isolation(self):
        # 1. Explicit MediaSourceId with virtual /Videos/.../original path falls back to Item.Path
        gy_virtual_item = {
            'Path': '/sbtg2cloud-strm/电影/Movie.strm',
            'MediaSources': [{'Id': 'ms-virt', 'Path': '/Videos/573264/original'}],
        }
        self.assertTrue(item_matches_prefixes(gy_virtual_item, ('/sbtg2cloud-strm/',), media_source_id='ms-virt'))

        # 2. In-flight lookup against nova-a must NOT route its stream to nova-b after rt.update() switches instance
        rt = RouterRuntime('http://rt:29990', 'http://nova-a:8098', ('/strm/a/',), 'secret-a')
        started = asyncio.Event()
        release = asyncio.Event()
        stream_hosts = []

        async def handler(request: httpx.Request):
            if request.url.path == '/emby/Items':
                started.set()
                await release.wait()
                return httpx.Response(200, json={'Items': [{'Path': '/strm/a/movie.strm'}]})
            stream_hosts.append(request.url.host)
            return httpx.Response(200, content=b'ok')

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        app = create_app('http://rt:29990', 'http://nova-a:8098', ('/strm/a/',), 'secret-a',
                         http_client=client, runtime=rt)
        app.state.client = client
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as api_client:
            req_task = asyncio.create_task(api_client.get('/emby/videos/99/stream.mkv'))
            await asyncio.wait_for(started.wait(), timeout=3.0)
            rt.update('http://rt:29990', 'http://nova-b:8098', ('/strm/b/',), 'secret-b')
            release.set()
            await asyncio.wait_for(req_task, timeout=3.0)
        await client.aclose()
        # Stream was routed to the same instance (nova-a) that classified it, never nova-b
        self.assertEqual(stream_hosts, ['nova-a'])
        self.assertNotIn(('99', ''), rt.cache)

    async def test_retest6_multi_version_both_virtual_paths_for_guangya_and_115_primary(self):
        gy_prefixes = ('/sbtg2cloud-strm/', '/series-index/guangya-test/')
        version_real_paths = {
            'source-a': '/sbtg2cloud-strm/电影/Demo (2025)/Demo.strm',
            'source-b': '/strm-115/电影/Demo (2025)/Demo.strm',
        }

        for primary_path in (version_real_paths['source-a'], version_real_paths['source-b']):
            for reverse_order in (False, True):
                sources = [
                    {'Id': 'source-a', 'Path': '/Videos/42/original?MediaSourceId=source-a'},
                    {'Id': 'source-b', 'Path': '/Videos/42/original?MediaSourceId=source-b'},
                ]
                if reverse_order:
                    sources = list(reversed(sources))

                item_lookups = []
                stream_hits = []

                async def handler(request: httpx.Request):
                    if request.url.path == '/emby/Items':
                        ids = request.url.params.get('Ids', '')
                        item_lookups.append(ids)
                        if ids == '42':
                            return httpx.Response(200, json={'Items': [{
                                'Id': '42',
                                'Path': primary_path,
                                'MediaSources': sources,
                            }]})
                        if ids in version_real_paths:
                            return httpx.Response(200, json={'Items': [{
                                'Id': ids,
                                'Path': version_real_paths[ids],
                            }]})
                        return httpx.Response(200, json={'Items': []})
                    stream_hits.append((request.url.host, request.url.params.get('MediaSourceId')))
                    if request.url.host == 'nova-gy':
                        return httpx.Response(302, headers={'Location': 'https://cdn.guangyacdn.com/demo.mkv'})
                    return httpx.Response(302, headers={'Location': 'https://cdn.115cdn.net/demo.mkv'})

                client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
                rt = RouterRuntime('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok')
                app = create_app('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok',
                                 http_client=client, runtime=rt)
                app.state.client = client
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as api_client:
                    # Cold requests (alternating)
                    r_a1 = await api_client.get('/emby/Videos/42/original?MediaSourceId=source-a', follow_redirects=False)
                    r_b1 = await api_client.get('/emby/Videos/42/original?MediaSourceId=source-b', follow_redirects=False)
                    self.assertEqual(r_a1.status_code, 302)
                    self.assertIn('guangyacdn.com', r_a1.headers['location'])
                    self.assertEqual(r_b1.status_code, 302)
                    self.assertIn('115cdn.net', r_b1.headers['location'])
                    lookups_after_cold = len(item_lookups)

                    # Warm cache requests: zero extra /emby/Items lookups
                    r_a2 = await api_client.get('/emby/Videos/42/original?MediaSourceId=source-a', follow_redirects=False)
                    r_b2 = await api_client.get('/emby/Videos/42/original?MediaSourceId=source-b', follow_redirects=False)
                    self.assertIn('guangyacdn.com', r_a2.headers['location'])
                    self.assertIn('115cdn.net', r_b2.headers['location'])
                    self.assertEqual(len(item_lookups), lookups_after_cold)
                await client.aclose()
                self.assertEqual(
                    stream_hits,
                    [('nova-gy', 'source-a'), ('rt-115', 'source-b'), ('nova-gy', 'source-a'), ('rt-115', 'source-b')],
                )

    async def test_retest6_missing_version_metadata_does_not_borrow_primary_or_poison_cache(self):
        gy_prefixes = ('/sbtg2cloud-strm/',)
        metadata_ready = {'enabled': False}
        stream_hosts = []

        async def handler(request: httpx.Request):
            if request.url.path == '/emby/Items':
                ids = request.url.params.get('Ids', '')
                if ids == '42':
                    return httpx.Response(200, json={'Items': [{
                        'Id': '42',
                        'Path': '/sbtg2cloud-strm/电影/Demo.strm',  # Primary is Guangya
                        'MediaSources': [
                            {'Id': 'source-a', 'Path': '/Videos/42/original?MediaSourceId=source-a'},
                            {'Id': 'source-b', 'Path': '/Videos/42/original?MediaSourceId=source-b'},
                        ],
                    }]})
                if ids == 'source-a' and metadata_ready['enabled']:
                    return httpx.Response(200, json={'Items': [{'Id': 'source-a', 'Path': '/sbtg2cloud-strm/电影/Demo.strm'}]})
                return httpx.Response(200, json={'Items': []})
            stream_hosts.append(request.url.host)
            return httpx.Response(200, content=b'ok')

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        rt = RouterRuntime('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok')
        app = create_app('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok',
                         http_client=client, runtime=rt)
        app.state.client = client
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as api_client:
            # Before version metadata exists: must NOT borrow primary Guangya path, and must NOT cache unknown
            await api_client.get('/emby/Videos/42/original?MediaSourceId=source-a')
            self.assertEqual(stream_hosts, ['rt-115'])
            self.assertNotIn(('42', 'source-a'), rt.cache)

            # Once version metadata becomes available: immediately re-evaluates and routes to nova-gy
            metadata_ready['enabled'] = True
            await api_client.get('/emby/Videos/42/original?MediaSourceId=source-a')
            self.assertEqual(stream_hosts, ['rt-115', 'nova-gy'])
            self.assertIn(('42', 'source-a'), rt.cache)
        await client.aclose()

    async def test_retest7_default_no_mediasourceid_uses_primary_and_does_not_collide_with_explicit_115(self):
        gy_prefixes = ('/sbtg2cloud-strm/',)
        mixed_item = {
            'Id': '332027',
            'Path': '/sbtg2cloud-strm/电影/Spider.strm',
            'MediaSources': [
                {'Id': 'ms-gy', 'ItemId': '332027', 'Path': '/sbtg2cloud-strm/电影/Spider.strm'},
                {'Id': 'ms-115', 'ItemId': '332027', 'Path': '/strm-115/电影/Spider.strm'},
            ],
        }
        hits = []

        async def handler(request: httpx.Request):
            if request.url.path == '/emby/Items':
                return httpx.Response(200, json={'Items': [mixed_item]})
            hits.append((request.url.host, request.url.params.get('MediaSourceId', '')))
            return httpx.Response(200, content=b'ok')

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        rt = RouterRuntime('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok')
        app = create_app('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok',
                         http_client=client, runtime=rt)
        app.state.client = client
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as api_client:
            # Omitting MediaSourceId routes by primary Item.Path (Guangya)
            await api_client.get('/emby/Videos/332027/original')
            # Explicitly picking 115 routes to rt-115 and does not collide with ('332027', '')
            await api_client.get('/emby/Videos/332027/original?MediaSourceId=ms-115')
            await api_client.get('/emby/Videos/332027/original')
        await client.aclose()
        self.assertEqual(hits, [('nova-gy', ''), ('rt-115', 'ms-115'), ('nova-gy', '')])
        self.assertEqual(rt.cache[('332027', '')][0], True)
        self.assertEqual(rt.cache[('332027', 'ms-115')][0], False)

    async def test_retest7_live_novaemby_contract_same_parent_itemid_and_strict_response_identity(self):
        gy_prefixes = ('/sbtg2cloud-strm/',)
        version_paths = {
            'src-1080p': '/sbtg2cloud-strm/电影/Spider-1080p.strm',
            'src-2160p-115': '/strm-115/电影/Spider-2160p.strm',
        }

        # 1. Both versions report identical parent ItemId='332027'; source-level lookup returns parent numeric Id='332027'
        #    with single-element MediaSources matching requested MediaSourceId and real STRM Path.
        for primary_path in (version_paths['src-1080p'], version_paths['src-2160p-115']):
            hits = []

            async def handler(request: httpx.Request):
                if request.url.path == '/emby/Items':
                    ids = request.url.params.get('Ids', '')
                    if ids == '332027':
                        return httpx.Response(200, json={'Items': [{
                            'Id': '332027',
                            'Path': primary_path,
                            'MediaSources': [
                                {'Id': 'src-1080p', 'ItemId': '332027', 'Path': '/Videos/332027/original?MediaSourceId=src-1080p'},
                                {'Id': 'src-2160p-115', 'ItemId': '332027', 'Path': '/Videos/332027/original?MediaSourceId=src-2160p-115'},
                            ],
                        }]})
                    if ids in version_paths:
                        return httpx.Response(200, json={'Items': [{
                            'Id': '332027',
                            'Path': version_paths[ids],
                            'MediaSources': [{'Id': ids, 'ItemId': '332027', 'Path': f'/Videos/332027/original?MediaSourceId={ids}'}],
                        }]})
                    return httpx.Response(200, json={'Items': []})
                hits.append((request.url.host, request.url.params.get('MediaSourceId')))
                return httpx.Response(200, content=b'ok')

            client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
            rt = RouterRuntime('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok')
            app = create_app('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok',
                             http_client=client, runtime=rt)
            app.state.client = client
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as api_client:
                await api_client.get('/emby/Videos/332027/original?MediaSourceId=src-1080p')
                await api_client.get('/emby/Videos/332027/original?MediaSourceId=src-2160p-115')
            await client.aclose()
            self.assertEqual(hits, [('nova-gy', 'src-1080p'), ('rt-115', 'src-2160p-115')])

        # 2. Unrelated HTTP 200 item / mismatched MediaSources[].Id must NOT be trusted or cached
        bad_hits = []

        async def bad_handler(request: httpx.Request):
            if request.url.path == '/emby/Items':
                ids = request.url.params.get('Ids', '')
                if ids == '332027':
                    return httpx.Response(200, json={'Items': [{
                        'Id': '332027',
                        'Path': '/sbtg2cloud-strm/电影/Spider.strm',
                        'MediaSources': [
                            {'Id': 'src-1080p', 'ItemId': '332027', 'Path': '/Videos/332027/original?MediaSourceId=src-1080p'},
                            {'Id': 'src-2160p-115', 'ItemId': '332027', 'Path': '/Videos/332027/original?MediaSourceId=src-2160p-115'},
                        ],
                    }]})
                # Simulate HTTP 200 returning an unrelated Guangya folder/item that does NOT contain src-2160p-115
                return httpx.Response(200, json={'Items': [{
                    'Id': '999999',
                    'Path': '/sbtg2cloud-strm/电影',
                    'MediaSources': [{'Id': 'other-source', 'Path': '/sbtg2cloud-strm/电影/Other.strm'}],
                }]})
            bad_hits.append(request.url.host)
            return httpx.Response(200, content=b'ok')

        client = httpx.AsyncClient(transport=httpx.MockTransport(bad_handler))
        rt = RouterRuntime('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok')
        app = create_app('http://rt-115:29990', 'http://nova-gy:8098', gy_prefixes, 'tok',
                         http_client=client, runtime=rt)
        app.state.client = client
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://test') as api_client:
            await api_client.get('/emby/Videos/332027/original?MediaSourceId=src-2160p-115')
        await client.aclose()
        self.assertEqual(bad_hits, ['rt-115'])
        self.assertNotIn(('332027', 'src-2160p-115'), rt.cache)


if __name__ == '__main__':
    unittest.main()
