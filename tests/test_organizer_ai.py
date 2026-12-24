"""Offline replay of the WMSC incident. No network, credentials or media bytes."""
import asyncio
import json
import time
import unittest
from email.utils import formatdate
from unittest.mock import patch

import httpx

from app.organizer import Organizer, ScanRun, checkpoint_settings, organizer_scope
from app.organizer_ai import (AI_LIMIT_REVIEW, AI_TIMEOUT_REVIEW, AIUnavailable, queue_due_reviews,
                              retry_delay, series_key)
from app.organizer_lookup import TMDB, UnconfirmedTitle
from app.organizer_rules import Rules, parse_name
from scripts.benchmark_organizer_ai import PROVIDERS, add_release
from tests import test_organizer as fixtures
from tests.test_organizer import RULES, SOURCE


SHOW = {'id': 987654321, 'name': '回放样本剧', 'first_air_date': '2025-01-01'}


def reply(data):
    return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps(data)}}]})


class OrganizerAIReplay(unittest.IsolatedAsyncioTestCase):
    tmdb_route = fixtures.OrganizerTests.tmdb_route

    async def asyncSetUp(self):
        await fixtures.OrganizerTests.asyncSetUp(self)
        self.scan.save({'stable_seconds': 0, 'wash': False, 'rename': True,
                        'organizer_strategy': 'local_index', 'full_scan': False})
        self.scan.save_recognition({'ai_timeout': 40, 'ai_providers': PROVIDERS})
        self.requests = []
        self.failure = 'mixed'
        self.episodes = set(range(1, 29))
        self.clock = time.time()
        self.enterContext(patch('time.time', side_effect=lambda: self.clock))
        await self.tmdb.aclose()
        self.tmdb = self.scan.http = httpx.AsyncClient(transport=httpx.MockTransport(self.route))

    def route(self, request):
        if request.method == 'POST':
            body = json.loads(request.content)
            self.requests.append(body)
            if self.failure == 'timeout' or (self.failure == 'mixed' and request.url.host == 'primary.invalid'):
                self.clock += 40
                raise httpx.ReadTimeout('simulated timeout', request=request)
            if self.failure:
                return httpx.Response(429, headers={'Retry-After': '90'})
            # Only the title should be shared. Intentionally suggest episode 1 every time.
            return reply({'media_type': 'tv', 'year': 2025, 'title': SHOW['name'], 'season': 1, 'episodes': [1]})
        if request.url.path == '/3/search/tv':
            return httpx.Response(200, json={'results': [SHOW] if request.url.params['query'] == SHOW['name'] else []})
        if request.url.path == f'/3/tv/{SHOW["id"]}':
            return httpx.Response(200, json=SHOW)
        if request.url.path == f'/3/tv/{SHOW["id"]}/season/1':
            return httpx.Response(200, json={'episodes': [{'episode_number': i} for i in self.episodes]})
        return self.tmdb_route(request)

    def rows(self):
        return self.store.rows("SELECT * FROM organizer_files WHERE source LIKE '%/WMSC.%' ORDER BY source")

    async def execute(self, *, automatic=False):
        if automatic:
            self.assertTrue(self.scan.schedule_due(self.clock))
        else:
            self.scan.start(1)
        queued = self.scan.ready_run()
        await self.scan.execute_run(queued)
        run = self.store.rows('SELECT state,message,trigger FROM organizer_runs WHERE id=?', (queued['id'],))[0]
        self.assertEqual(run['state'], 'done', run)
        if automatic:
            self.assertEqual(run['trigger'], 'maintenance')
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_scan_checkpoints'))

    async def test_three_wmsc_folders_and_unrelated_movie_survive_timeout_and_429(self):
        add_release(self.drive)
        movie = '哥斯拉vs碧奥兰蒂 (1989) 2160p.mkv'
        self.drive.add(SOURCE + '/' + movie, 'separate')
        await self.execute()
        rows = self.rows()
        self.assertEqual(len(rows), 84)
        self.assertEqual(len(self.requests), 2)
        self.assertTrue(all(r['state'] == 'review' and r['retry_at'] > self.clock and not r['plan'] for r in rows))
        self.assertTrue(all(r['source'] in self.drive.entries for r in rows))
        self.assertIn(fixtures.MOVIE + '/哥斯拉vs碧奥兰蒂 (1989).mkv', self.drive.entries)
        self.assertFalse(self.requests[0]['chat_template_kwargs']['enable_thinking'])
        self.assertEqual(self.requests[1]['thinking']['type'], 'disabled')
        self.assertEqual([r['max_tokens'] for r in self.requests], [768, 768])
        self.assertEqual([r['state'] for r in self.store.rows(
            "SELECT state FROM organizer_lookup_calls WHERE provider='ai' ORDER BY id")], ['timeout', 'http_error'])
        self.assertTrue(all(r['retry_at'] == self.clock + 90 and r['message'] == AI_LIMIT_REVIEW for r in rows))
        self.clock += 91
        self.failure = None
        await self.execute(automatic=True)
        self.assertEqual(len(self.requests), 3)
        archived = [r for r in self.rows() if r['state'] == 'done']
        self.assertEqual(len(archived), 28)
        self.assertEqual(len({r['destination'] for r in archived}), 28)
        # No trusted hash and washing disabled. The other two copies are not disposable.
        conflicts = [r for r in self.rows() if r['state'] == 'review']
        self.assertEqual(len(conflicts), 56)
        self.assertTrue(all('已存在同一作品或季集的版本' in r['message'] and r['retry_at'] == 0 and
                            r['source'] in self.drive.entries for r in conflicts))

    async def test_wmsc_auto_recheck_after_restart_reuses_title_and_validates_every_episode(self):
        add_release(self.drive, copies=1)
        self.failure = 'limited'
        await self.execute()
        self.assertEqual(len(self.requests), 2)
        self.assertTrue(all(r['message'] == AI_LIMIT_REVIEW for r in self.rows()))
        self.scan = Organizer(self.store, asyncio.Lock(), drive=lambda *_: self.drive, http=self.tmdb)
        self.addAsyncCleanup(self.scan.close)
        self.failure = None
        self.clock += 89
        self.assertFalse(self.scan.schedule_due(self.clock))
        self.clock += 2
        await self.execute(automatic=True)
        rows = self.rows()
        self.assertEqual(len(self.requests), 3)
        self.assertEqual([r['state'] for r in rows], ['done'] * 28)
        for ep, row in enumerate(rows, 1):
            self.assertIn(f'S01E{ep:02}', row['destination'])
            self.assertEqual(row['retry_at'], 0)
            self.assertEqual(row['retry_count'], 0)
        self.assertFalse(self.scan.schedule_due(self.clock + 3600))

    async def test_timeout_only_pipeline_one_retry_chain_per_window_and_no_invented_episodes(self):
        self.scan.save({'organizer_strategy': 'pipeline'})
        self.failure = 'timeout'
        add_release(self.drive, copies=1)
        await self.execute()
        self.assertEqual(len(self.requests), 2)
        self.assertTrue(all(r['message'] == AI_TIMEOUT_REVIEW for r in self.rows()))
        self.clock += 61
        await self.execute(automatic=True)
        self.assertEqual(len(self.requests), 4)
        self.assertTrue(all(r['retry_count'] == 2 for r in self.rows()))
        self.clock += 119
        self.assertFalse(self.scan.schedule_due(self.clock))
        self.clock += 2
        self.failure = None
        self.episodes.remove(13)
        await self.execute(automatic=True)
        self.assertEqual(len(self.requests), 5)
        self.assertEqual([r['file_id'] for r in self.rows() if r['state'] != 'done'], ['copy-0-13'])
        self.assertEqual(self.rows()[12]['retry_at'], 0)
        self.assertIn('季集', self.rows()[12]['message'])

    async def test_live_scan_rechecks_due_reviews_without_waiting_for_end_of_run(self):
        add_release(self.drive, copies=1, episodes=3)
        original = self.scan.walk
        recovered = asyncio.Event()

        async def walk(*args, **kwargs):
            async for pair in original(*args, **kwargs):
                yield pair
            # Simulate an unrelated, lengthy directory scan while the checker
            # still accepts work. No real timer or extra cloud client.
            async with asyncio.timeout(8):
                while sum(r['state'] == 'review' for r in self.rows()) < 3:
                    await asyncio.sleep(.005)
                self.failure = None
                self.clock += 100
                while sum(r['state'] == 'done' for r in self.rows()) < 3:
                    await asyncio.sleep(.005)
                recovered.set()

        with patch.object(self.scan, 'walk', walk):
            await self.execute()
        self.assertTrue(recovered.is_set())
        self.assertEqual(len(self.requests), 3)
        self.assertEqual(self.store.rows('SELECT count(*) AS n FROM organizer_runs')[0]['n'], 1)

    async def test_legacy_checkpoint_with_twelve_timeouts_and_one_429(self):
        add_release(self.drive, copies=1, episodes=13)
        config = self.scan.config(1)
        scope = organizer_scope(config, self.drive.entries[SOURCE], 1)
        run_id = self.scan.start(1)
        old = ScanRun(run_id, 1, resume_config=checkpoint_settings(config), scanned=13, processed=12)
        for entry in self.drive.entries.values():
            if entry.directory:
                continue
            record = self.scan.discover(scope, entry)
            if entry.id == 'copy-0-13':
                self.scan.update(record['id'], message='AI 文件名识别失败（HTTP 429）')
                old.pending_entries[entry.path] = entry
            else:
                self.scan.update(record['id'], state='review', message=AI_TIMEOUT_REVIEW)
                old.ai_timeouts[record['id']] = entry
                old.results[record['id']] = 'review'
        self.store.execute("UPDATE organizer_runs SET state='failed' WHERE id=?", (run_id,))
        self.store.execute("""INSERT INTO organizer_scan_checkpoints
            (profile_id,run_id,payload,scanned,processed,paused,updated) VALUES (1,?,?,13,12,0,?)""",
            (run_id, old.checkpoint(), self.clock))
        self.failure = None
        await self.execute()
        self.assertEqual(len(self.requests), 1)
        self.assertEqual([r['state'] for r in self.rows()], ['done'] * 13)
        self.assertEqual(self.store.rows('SELECT id FROM organizer_runs'), [{'id': run_id}])

    async def test_retry_only_claims_due_unsent_reviews_in_scope(self):
        add_release(self.drive, copies=1, episodes=9)
        await self.execute()
        scope = self.rows()[0]['scope']
        changes = ({'state': 'uncertain', 'plan': '{"receipt_hold":true}'}, {'cursor': 1}, {'plan': '{}'},
                   {'review_action': 'remove'}, {'message': '手工核对'}, {'scope': 'other'},
                   {'retry_at': self.clock + 1200}, {'depends_on_id': self.rows()[0]['id']})
        for row, change in zip(self.rows(), changes):
            self.scan.update(row['id'], **change)
        self.clock += 100
        before = self.rows()
        claimed = queue_due_reviews(self.store, 1, scope, self.clock)
        self.assertEqual([r['id'] for r in claimed], [before[-1]['id']])
        self.assertEqual(self.rows()[:-1], before[:-1])
        self.assertEqual(queue_due_reviews(self.store, 1, scope, self.clock), [])

    async def test_missing_episode_not_moved_and_disabled_ai_does_not_spin(self):
        add_release(self.drive, copies=1, episodes=4)
        await self.execute()
        missing = self.rows()[1]
        del self.drive.entries[missing['source']]
        self.clock += 91
        self.scan.save_recognition({'ai_providers': [], 'ai_url': '', 'ai_model': ''})
        self.assertFalse(self.scan.schedule_due(self.clock))
        self.scan.save_recognition({'ai_providers': PROVIDERS})
        self.failure = None
        await self.execute(automatic=True)
        self.assertEqual([r['state'] for r in self.rows()], ['done', 'skipped', 'done', 'done'])
        self.assertFalse(any(missing['source'] in write for write in self.drive.writes))
        self.assertEqual(len(self.requests), 3)

    async def test_real_ambiguous_title_timeout_uses_same_defer_path(self):
        add_release(self.drive, copies=1, episodes=4)
        options = [dict(SHOW, id=i, name='WMSC') for i in (101, 102)]

        def ambiguous(request):
            if request.url.path == '/3/search/tv':
                return httpx.Response(200, json={'results': options})
            for item in options:
                if request.url.path == f'/3/tv/{item["id"]}':
                    return httpx.Response(200, json=item)
            return self.route(request)

        self.failure = 'timeout'
        async with httpx.AsyncClient(transport=httpx.MockTransport(ambiguous)) as client:
            with patch.object(self.scan, 'http', client):
                await self.execute()
        self.assertEqual([body['max_tokens'] for body in self.requests], [128, 128])
        self.assertTrue(all(r['message'] == AI_TIMEOUT_REVIEW and r['retry_at'] > self.clock for r in self.rows()))


class AIBackoffTests(unittest.IsolatedAsyncioTestCase):
    def test_retry_after_and_group_boundaries(self):
        with patch('time.time', return_value=100000):
            self.assertEqual(retry_delay(formatdate(100180, usegmt=True)), 180)
            for header in ('bad', '-3', None, '0'):
                self.assertEqual(retry_delay(header), 60)
        ctx = {'relative_path': 'bundle/show/a.mkv'}
        key = series_key('WMSC.2025.EP01.mkv', ctx)
        self.assertIsNotNone(key)
        self.assertEqual(key, series_key('WMSC.2025.EP28.mkv', ctx))
        self.assertNotEqual(key, series_key('WMSC.2026.EP02.mkv', ctx))
        self.assertNotEqual(key, series_key('ABCD.2025.EP02.mkv', ctx))
        self.assertNotEqual(key, series_key('WMSC.2025.EP02.mkv', {'relative_path': 'other/show/a.mkv'}))
        self.assertIsNone(series_key('WMSC.2025.mkv', ctx))

    async def test_disambiguation_limit_does_not_fall_through_to_restoration(self):
        requests = []

        def handler(request):
            requests.append(json.loads(request.content))
            return httpx.Response(429)

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            lookup = TMDB(http, {'ai_providers': PROVIDERS}, Rules([RULES], '', ''))
            with self.assertRaises(AIUnavailable):
                await lookup.ai_disambiguate('WMSC.mkv', parse_name('WMSC'), [('tv', SHOW['id'], SHOW)])
            self.assertEqual([r['max_tokens'] for r in requests], [128, 128])
            with self.assertRaises(AIUnavailable):
                await lookup.ai('other.mkv', '', '')
            self.assertEqual(len(requests), 2)

    async def test_primary_429_skipped_on_next_call_and_healthy_abstention_final(self):
        hosts = []

        def handler(request):
            hosts.append(request.url.host)
            if request.url.host == 'primary.invalid':
                return httpx.Response(429)
            return reply({'media_type': 'movie', 'title': ''})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            lookup = TMDB(http, {'ai_providers': PROVIDERS}, Rules([RULES], '', ''))
            for name in ('a.mkv', 'b.mkv'):
                with self.assertRaises(UnconfirmedTitle):
                    await lookup.ai(name, '', '')
        self.assertEqual(hosts, ['primary.invalid', 'backup.invalid', 'backup.invalid'])

    async def test_gateway_option_compatibility_and_no_repeat_after_named_abstention(self):
        requests = []

        def handler(request):
            body = json.loads(request.content)
            requests.append(body)
            if 'chat_template_kwargs' in body:
                return httpx.Response(422, text='unsupported chat_template_kwargs')
            return reply({'media_type': 'tv', 'title': ''})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            lookup = TMDB(http, {'ai_providers': PROVIDERS}, Rules([RULES], '', ''))
            for title in ('WMSC.2025.EP01', 'WMSC.2025.EP02', 'ABCD.2025.EP01'):
                name = title + '.mkv'
                with self.assertRaises(UnconfirmedTitle):
                    await lookup.ai(name, '', '', context={'relative_path': 'bundle/' + name})
        self.assertEqual(['chat_template_kwargs' in b for b in requests], [True, False, False])
        self.assertEqual([b['max_tokens'] for b in requests], [768, 768, 768])

    async def test_truncated_reply_is_never_accepted(self):
        def handler(request):
            if request.url.host == 'primary.invalid':
                return httpx.Response(200, json={'choices': [{'finish_reason': 'length', 'message': {
                    'content': '{"title":"截断结果","media_type":"movie"}'}}]})
            return reply({'media_type': 'movie', 'title': '备用结果'})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as http:
            lookup = TMDB(http, {'ai_providers': PROVIDERS}, Rules([RULES], '', ''))
            self.assertEqual((await lookup.ai('movie.mkv', '', '')).title, '备用结果')
