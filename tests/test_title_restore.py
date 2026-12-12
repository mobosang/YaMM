import asyncio
import json
import tempfile
import unittest

import httpx

from app.cd2 import Entry
from app.organizer_lookup import TMDB
from app.organizer_rules import Review, Rules
from app.store import Store


ROOT = '/光鸭云盘/待整理'
SHOW = '【W】止戈丨云力龺乞土申-1202'
RESOURCE = '武动乾坤 第七季 (2026) 更至05集 [国漫/动画]'


class TitleRestoreTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.store = Store(directory.name)
        self.addCleanup(self.store.db.close)
        self.ai, self.rpc = [], []
        self.first = {'title': '武动乾坤', 'media_type': 'tv', 'year': 2019, 'confidence': 0.98}
        self.pick = {'media_type': 'tv', 'id': 87007}
        self.show = {'name': '武动乾坤', 'id': 87007, 'first_air_date': '2019-01-27', 'genre_ids': [16]}
        self.returned_season = None
        self.results = {'武动乾坤': [self.show]}
        self.http = httpx.AsyncClient(transport=httpx.MockTransport(self.respond))
        self.addAsyncCleanup(self.http.aclose)
        self.lookup = TMDB(self.http, {'source': ROOT, 'tmdb_token': 'test', 'ai_url': 'http://ai.local',
                                      'ai_model': 'test'}, Rules([], '', ''), store=self.store)

    def transfer(self, name=SHOW, title=RESOURCE):
        self.store.execute("""INSERT INTO jobs(id,share_id,url,target_id,target_name,status,resource_name,created,updated)
                           VALUES (1,'share','url','0','/待整理','success',?,0,0)""", (title,))
        self.store.execute('INSERT INTO organizer_transfer_sources(profile_id,path,job_id) VALUES (1,?,1)',
                           (ROOT + '/' + name,))

    async def respond(self, request):
        await asyncio.sleep(0)
        if request.url.host == 'ai.local':
            payload = json.loads(json.loads(request.content)['messages'][1]['content'])
            self.ai.append(payload)
            answer = self.pick if 'candidates' in payload else self.first
            return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps(answer)}}]})
        path = request.url.path.removeprefix('/3')
        query = request.url.params.get('query')
        self.rpc.append((path, query))
        if path == '/search/tv':
            return httpx.Response(200, json={'results': self.results.get(query, [])})
        if path == '/tv/87007':
            return httpx.Response(200, json=self.show)
        if path.startswith('/tv/87007/season/'):
            season = int(path.rsplit('/', 1)[1])
            return httpx.Response(200, json={'season_number': self.returned_season or season, 'episodes': [
                {'episode_number': ep} for ep in range(1, 13)]})
        return httpx.Response(404)

    async def identify(self, path):
        return await self.lookup.recognize(Entry(ROOT + '/' + path, path))

    async def test_nested_seasons_share_one_title_but_verify_each_episode(self):
        self.transfer()
        paths = [SHOW + '/1-6季/S01 4K/S01E12.4K.mp4', SHOW + '/1-6季/S06 4K/S06E02.4K.mp4',
                 SHOW + '/01 [4K][HEVC.AAC][2026.11.29].mp4']
        matches = await asyncio.gather(*(self.identify(p) for p in paths))
        self.assertEqual([(c.tmdb, c.season, c.episodes) for c, _ in matches],
                         [(87007, 1, (12,)), (87007, 6, (2,)), (87007, 7, (1,))])
        self.assertEqual(len(self.ai), 1)
        self.assertEqual(self.ai[0]['relative_path'], paths[0])
        self.assertEqual(self.ai[0]['resource_title'], RESOURCE)
        self.assertNotIn('/search/movie', [path for path, _ in self.rpc])
        self.assertNotIn('1-6季', [query for _, query in self.rpc])
        with self.assertRaisesRegex(Review, '季集'):
            await self.identify(SHOW + '/1-6季/S06 4K/S06E13.4K.mp4')
        self.assertEqual(len(self.ai), 1)

    async def test_uncertain_restore_combines_candidates_once_with_original_context(self):
        self.transfer()
        self.first.update(title='武动乾坤传', confidence=0.53, candidates=[
            {'title': '武动乾坤传'}, {'title': '武动乾坤'}, {'title': '武动 乾坤'}, '武动乾坤之英雄出少年', '第四名'])
        self.results['武动乾坤传'] = [{'name': '武动乾坤传', 'id': 8, 'first_air_date': '2019'}, self.show]
        p = SHOW + '/1-6季/S02 4K/S02E06.mp4'
        clues, _ = await self.identify(p)
        self.assertEqual((clues.tmdb, clues.season, clues.episodes), (87007, 2, (6,)))
        self.assertEqual(len(self.ai), 2)
        self.assertEqual(self.ai[1]['relative_path'], p)
        self.assertEqual(self.ai[1]['resource_title'], RESOURCE)
        self.assertCountEqual([x['id'] for x in self.ai[1]['candidates']], [87007, 8])
        self.assertIn(16, next(x for x in self.ai[1]['candidates'] if x['id'] == 87007)['genre_ids'])
        self.assertNotIn('第四名', [q for _, q in self.rpc])
        await self.identify(SHOW + '/1-6季/S03 4K/S03E05.mp4')
        self.assertEqual(len(self.ai), 2)

    async def test_same_name_adaptations_receive_season_counts_and_reuse_detail(self):
        self.transfer(title=RESOURCE + ' 提取码：abcd https://example.org/secret')
        self.show.update(number_of_seasons=7, seasons=[{'season_number': 3, 'episode_count': 12}])
        self.results['武动乾坤'].append({'name': '武动乾坤', 'id': 9, 'first_air_date': '2018-08-07'})
        p = SHOW + '/1-6季/S03 4K/S03E01.mkv'
        self.lookup.observe_filename(Entry(ROOT + '/' + p.replace('E01', 'E02'), '2'))
        await self.identify(p)
        self.assertEqual(len(self.ai), 2)
        for payload in self.ai:
            self.assertEqual(payload['resource_title'], RESOURCE)
            self.assertEqual(payload['relative_path'], p)
            self.assertEqual(payload['sibling_files'], ['S03E02.mkv'])
        candidate = next(x for x in self.ai[1]['candidates'] if x['id'] == 87007)
        self.assertEqual(candidate['season']['episode_count'], 12)
        self.assertEqual(candidate['number_of_seasons'], 7)
        self.assertEqual(self.rpc.count(('/tv/87007', None)), 1)

    async def test_wrong_returned_season_or_unrelated_transfer_does_not_authorize_wash(self):
        self.transfer(title='另一部节目 第七季')
        with self.assertRaisesRegex(Review, '转存标题'):
            await self.identify(SHOW + '/01~[4K].mp4')
        self.returned_season = 4
        with self.assertRaisesRegex(Review, '季集'):
            await self.identify(SHOW + '/S02E01.mp4')
        self.assertFalse(self.lookup.series_cache)

    async def test_missing_episode_is_not_a_reason_to_repeat_restoration(self):
        with self.assertRaisesRegex(Review, '季集尚未识别'):
            await self.identify(SHOW + '/内容未知.mp4')
        self.assertEqual(len(self.ai), 1)

    async def test_empty_title_abstains_without_switching_providers(self):
        self.first.update(title='', candidates=[], confidence=0.1)
        self.lookup.config['ai_providers'] = [
            {'url': 'http://ai.local', 'model': 'mock', 'name': name} for name in ('one', 'two')]
        with self.assertRaisesRegex(Review, '片名'):
            await self.identify(SHOW + '/S01E02.mp4')
        self.assertEqual(len(self.ai), 1)

    async def test_high_confidence_ignores_spurious_alternatives(self):
        self.first.update(candidates=['另一部剧'])
        await self.identify(SHOW + '/S01E01.mp4')
        self.assertEqual(len(self.ai), 1)
        self.assertNotIn('另一部剧', [q for _, q in self.rpc])

    async def test_uncertain_even_single_result_needs_confirmation_and_cannot_invent_id(self):
        self.first.update(confidence=0.2, candidates=['另一个写法'])
        self.pick['id'] = 99999
        with self.assertRaises(Review):
            await self.identify(SHOW + '/S01E02.mkv')
        self.assertEqual(len(self.ai), 2)
        self.assertFalse(self.lookup.series_cache)
        self.assertNotIn('/tv/99999', [p for p, _ in self.rpc])

    async def test_variety_extras_and_split_parts_never_enter_wash_or_inherit_regular_episode(self):
        folder = '【X】禧 亻竒 女少 亱 第 3季-1205'
        self.transfer(folder, '喜人奇妙夜 第3季(2026) 更至12.12期 [综艺/喜剧/竞演]')
        self.first.update(title='喜人奇妙夜', season=3, episodes=[1], year=2026)
        self.show.update(name='喜人奇妙夜', first_air_date='2024-06-28')
        self.results = {'喜人奇妙夜': [self.show]}
        for suffix in ['直.播.回.放：演员', '先导片', '花絮特辑1', '花絮特辑2', '第1期上', '第1期下', '第1期陪看']:
            with self.assertRaisesRegex(Review, '喜人奇妙夜.*待确认'):
                await self.identify(folder + '/2026.12.12-' + suffix + '.mp4')
        self.assertEqual(len(self.ai), 1)
        self.assertFalse(any('/season/' in p for p, _ in self.rpc))
        c, _ = await self.identify(folder + '/S03E05.mp4')
        self.assertEqual((c.season, c.episodes), (3, (5,)))
        self.assertEqual(len(self.ai), 1)
