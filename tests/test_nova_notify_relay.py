import hashlib
import json
import tempfile
import unittest
from pathlib import Path

import httpx

from unittest.mock import patch
from scripts.nova_notify_relay import create_app, resolve_updates


class NovaNotifyRelayTests(unittest.IsolatedAsyncioTestCase):
    def test_bonus_folders_and_failed_alias(self):
        show = self.media / '1/电视剧/Show'
        show.mkdir(parents=True)
        (show / 'tvshow.nfo').touch()
        for name in ('Extras', 'SP', 'OVA'):
            (show / name).mkdir()
            (show / name / 'bonus.strm').touch()
            updates = [{'Path': f'/media/1/电视剧/Show/{name}/bonus.strm'}]
            with patch('scripts.nova_notify_relay.Strm.nova_alias', side_effect=OSError) as alias:
                self.assertEqual(resolve_updates(updates, self.media, self.index, self.managed, {'main-1'}),
                                 ([], 0, 1))
                self.assertFalse(list(self.managed.iterdir()))
                self.assertEqual(alias.call_args.args[-1], '/media/1/电视剧/Show')

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        base = Path(self.temp.name)
        self.media = base / 'media'
        self.index = base / 'series-index'
        self.managed = base / 'managed'
        self.media.mkdir()
        self.managed.mkdir()
        for name in ('main', 'main-1', 'main-2'):
            (self.index / name).mkdir(parents=True)
        self.notices = []
        self.calls = []
        self.notice_headers = []
        self.authorized = True

    def upstream(self, request):
        self.calls.append((request.method, request.url.path))
        if request.url.path == '/api/v1/admin/libraries':
            if not self.authorized or request.headers.get('x-emby-token') != 'test-token':
                return httpx.Response(401)
            return httpx.Response(200, json={'items': [
                {'type': 'tvshows', 'paths': ['/series-index/main-1', '/series-index/main-2']},
            ]})
        self.notices.append(json.loads(request.content))
        self.notice_headers.append(request.headers)
        return httpx.Response(204)

    def link(self, group, name, target):
        try:
            (self.index / group / name).symlink_to(target, target_is_directory=True)
        except OSError as error:
            if getattr(error, 'winerror', None) != 1314:
                raise
            self.skipTest('This Windows account cannot create symbolic links')

    async def notify(self, updates, *, query='', headers=None):
        app = create_app('http://nova.test', self.media, self.index, self.managed,
                         transport=httpx.MockTransport(self.upstream))
        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url='http://relay.test') as client:
                return await client.post('/emby/Library/Media/Updated' + query,
                                         json={'Updates': updates, 'DelaySeconds': 10},
                                         headers=headers if headers is not None else {'X-Emby-Token': 'test-token'})

    async def test_existing_show_matches_full_path_and_keeps_season_and_movie_paths(self):
        first = '/media/1/电视剧/其他/同名'
        second = '/media/2/电视剧/动漫/同名'
        movie = '/media/2/电影/同名'
        self.link('main-1', '同名', first)
        self.link('main-2', '现有别名', second)

        response = await self.notify([
            {'Path': first + '/Season 01/a.strm', 'UpdateType': 'Created'},
            {'Path': second, 'UpdateType': 'Modified'},
            {'Path': movie, 'UpdateType': 'Created'},
        ], headers={'X-Emby-Token': 'test-token', 'X-Library-Notify-Delay': '10'})

        self.assertEqual(response.status_code, 204)
        self.assertEqual(self.notices, [{
            'Updates': [
                {'Path': '/series-index/main-1/同名/Season 01/a.strm', 'UpdateType': 'Created'},
                {'Path': '/series-index/main-2/现有别名', 'UpdateType': 'Modified'},
                {'Path': movie, 'UpdateType': 'Created'},
            ],
            'DelaySeconds': 10,
        }])
        self.assertEqual(self.notice_headers[0]['x-library-notify-delay'], '10')
        self.assertEqual(list(self.managed.iterdir()), [])

    async def test_new_series_from_season_creates_one_alias_even_with_name_collision(self):
        target = '/media/2/电视剧/国产/新剧'
        self.link('main-2', '新剧', '/media/2/电视剧/动漫/新剧')
        season = self.media / '2/电视剧/国产/新剧/Season 01'
        season.mkdir(parents=True)
        (season / 'episode.strm').write_text('example', encoding='utf-8')
        updates = [{'path': target + '/Season 01', 'updateType': 'Created'}]
        digest = hashlib.sha256(target.encode()).hexdigest()

        for _ in range(2):
            response = await self.notify(updates, query='?api_key=test-token', headers={})
            self.assertEqual(response.status_code, 204)

        alias = self.index / 'main-2' / ('series-' + digest)
        self.assertEqual(alias.readlink().as_posix(), target)
        self.assertEqual([p.name for p in self.managed.iterdir()], [digest])
        self.assertEqual([n['Updates'] for n in self.notices], [[{
            'path': f'/series-index/main-2/{alias.name}/Season 01', 'updateType': 'Created',
        }]] * 2)

    async def test_deletion_uses_existing_alias_but_cannot_create_one(self):
        target = '/media/1/电视剧/剧集/已删除'
        self.link('main-1', '已删除', target)
        response = await self.notify([
            {'Path': target + '/Season 01', 'UpdateType': 'Deleted'},
            {'Path': '/media/1/电视剧/剧集/未索引', 'UpdateType': 'Deleted'},
        ])
        self.assertEqual(response.status_code, 422)
        self.assertEqual(self.notices[0]['Updates'], [
            {'Path': '/series-index/main-1/已删除/Season 01', 'UpdateType': 'Deleted'},
        ])
        self.assertEqual(list(self.managed.iterdir()), [])

    async def test_unauthorized_or_unsafe_paths_never_write_an_index(self):
        self.authorized = False
        response = await self.notify([{'Path': '/media/2/电视剧/新剧'}])
        self.assertEqual(response.status_code, 401)
        self.authorized = True
        response = await self.notify([{'Path': '/media/2/电视剧/../../其他/新剧'}])
        self.assertEqual(response.status_code, 422)
        self.assertEqual(list((self.index / 'main-2').iterdir()), [])
        self.assertEqual(self.notices, [])

    async def test_movie_refresh_goes_straight_to_nova(self):
        path = '/media/2/电影/某影片'
        response = await self.notify([{'Path': path, 'UpdateType': 'Modified'}])
        self.assertEqual(response.status_code, 204)
        self.assertEqual(self.calls, [('POST', '/emby/Library/Media/Updated')])
        self.assertEqual(self.notices[0]['Updates'][0]['Path'], path)


if __name__ == '__main__':
    unittest.main()
