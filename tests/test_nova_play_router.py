import unittest

import httpx
from fastapi.testclient import TestClient

from app.nova_play_router import create_app, item_matches_prefixes, match_video_item_id, normalize_prefixes


class NovaPlayRouterTests(unittest.TestCase):
    def test_lookup_cache_is_scoped_to_viewer_when_no_catalog_key(self):
        lookups = []

        def handler(req):
            if req.url.path == '/emby/Items':
                who = req.headers.get('x-emby-token')
                lookups.append(who)
                path = '/gy/a.strm' if who == 'a' else '/115/a.strm'
                return httpx.Response(200, json={'Items': [{'Id': '42', 'Path': path}]})
            return httpx.Response(200, headers={'x-host': req.url.host})

        app = create_app('http://rt.local', 'http://nova.local', ('/gy/',),
                         http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
        with TestClient(app) as tc:
            for who, host in [('a', 'nova.local'), ('b', 'rt.local'), ('a', 'nova.local')]:
                res = tc.get('/emby/videos/42/original.mkv', headers={'x-emby-token': who})
                self.assertEqual(res.headers['x-host'], host)
            self.assertEqual(lookups, ['a', 'b'])

    def test_video_stream_path_matching(self):
        self.assertEqual(match_video_item_id('/emby/videos/573264/original.mkv'), '573264')
        self.assertEqual(match_video_item_id('/videos/573264/stream.mp4'), '573264')
        self.assertEqual(match_video_item_id('/emby/Videos/245201/master.m3u8'), '245201')
        self.assertIsNone(match_video_item_id('/emby/Items/573264/PlaybackInfo'))
        self.assertIsNone(match_video_item_id('/emby/Videos/573264/Subtitles/0/Stream.srt'))

    def test_prefix_matching_distinguishes_guangya_and_115(self):
        prefixes = normalize_prefixes(['/sbtg2cloud-strm', '/series-index/guangya-test/', '/CloudNAS/CloudDrive/光鸭云盘'])
        guangya_movie = {
            'Path': '/sbtg2cloud-strm/电影/碟中谍 (1996)/碟中谍.strm',
            'MediaSources': [{'Path': '/Videos/573264/original'}],
        }
        guangya_tv = {
            'Path': '/series-index/guangya-test/兄妹 (2026)/Season 01/S01E01.strm',
            'MediaSources': [{'Path': '/Videos/600001/original'}],
        }
        pan115_tv = {
            'Path': '/series-index/main-2/鬼怪 (2016)/Season 01/S01E08.strm',
            'MediaSources': [{'Path': '/CloudNAS/CloudDrive/115open(22886600)/media/鬼怪.mkv'}],
        }
        self.assertTrue(item_matches_prefixes(guangya_movie, prefixes))
        self.assertTrue(item_matches_prefixes(guangya_tv, prefixes))
        self.assertFalse(item_matches_prefixes(pan115_tv, prefixes))

    def test_playback_info_preserves_body_and_routes_selected_source(self):
        def handler(req):
            if req.url.path == '/emby/Items':
                return httpx.Response(200, json={'Items': [{'Id': '42', 'Path': '/gy/movie.strm',
                    'MediaSources': [{'Id': 'a', 'Path': '/gy/movie.strm'},
                                     {'Id': 'b', 'Path': '/115/movie.strm'}]}]})
            return httpx.Response(200, content=req.content, headers={'x-host': req.url.host})

        app = create_app('http://rt.local', 'http://nova.local', ('/gy/',), nova_api_key='test-key',
                         http_client=httpx.AsyncClient(transport=httpx.MockTransport(handler)))
        with TestClient(app) as tc:
            body = b'{ "MediaSourceId": "b", "DeviceProfile": {} }'
            for suffix, host in [('', 'rt.local'), ('?MediaSourceId=a', 'nova.local')]:
                res = tc.post('/emby/Items/42/PlaybackInfo' + suffix, content=body)
                self.assertEqual(res.headers['x-host'], host)
                self.assertEqual(res.content, body)

    def test_routes_guangya_streams_direct_and_everything_else_to_resourcetool(self):
        seen = []

        def handler(request: httpx.Request):
            seen.append((request.method, str(request.url)))
            if request.url.host == 'nova.local' and request.url.path == '/emby/Items':
                iid = request.url.params.get('Ids')
                if iid == '573264':
                    return httpx.Response(200, json={'Items': [{
                        'Id': '573264',
                        'Path': '/sbtg2cloud-strm/电影/碟中谍.strm',
                        'MediaSources': [{'Path': '/Videos/573264/original'}],
                    }]})
                if iid == '245201':
                    return httpx.Response(200, json={'Items': [{
                        'Id': '245201',
                        'Path': '/series-index/main-2/鬼怪.strm',
                        'MediaSources': [{'Path': '/CloudNAS/CloudDrive/115open/鬼怪.mkv'}],
                    }]})
            if request.url.host == 'nova.local' and request.url.path == '/emby/videos/573264/original.mkv':
                return httpx.Response(302, headers={'Location': 'https://cdn.guangyacdn.com/movie.mkv'})
            if request.url.host == 'rt.local' and request.url.path == '/emby/videos/245201/original.mkv':
                return httpx.Response(302, headers={'Location': 'https://cdn.115cdn.net/episode.mkv'})
            if request.url.host == 'nova.local' and request.url.path == '/emby/Items/573264/PlaybackInfo':
                return httpx.Response(200, json={'MediaSources': [{'Id': 'ms1'}]})
            return httpx.Response(404)

        client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
        app = create_app(
            'http://rt.local:29990',
            'http://nova.local:8098',
            ('/sbtg2cloud-strm/', '/series-index/guangya-test/'),
            nova_api_key='test-key',
            http_client=client,
        )
        with TestClient(app) as tc:
            # PlaybackInfo follows the same provider as the video.
            r1 = tc.post('/emby/Items/573264/PlaybackInfo')
            self.assertEqual(r1.status_code, 200)
            self.assertEqual(seen[-1][1], 'http://nova.local:8098/emby/Items/573264/PlaybackInfo')

            # 2. Guangya video stream routes directly to NovaEmby (returns 302 Guangya CDN)
            r2 = tc.get('/emby/videos/573264/original.mkv?MediaSourceId=ms1', follow_redirects=False)
            self.assertEqual(r2.status_code, 302)
            self.assertEqual(r2.headers['location'], 'https://cdn.guangyacdn.com/movie.mkv')

            # 3. Second Guangya request hits cache (no second /emby/Items lookup)
            before = len(seen)
            r3 = tc.get('/emby/videos/573264/original.mkv?MediaSourceId=ms1', follow_redirects=False)
            self.assertEqual(r3.status_code, 302)
            self.assertEqual(len(seen) - before, 1)

            # 4. 115 video stream routes to resource-tool (self_pan / shared 302)
            r4 = tc.get('/emby/videos/245201/original.mkv?MediaSourceId=ms2', follow_redirects=False)
            self.assertEqual(r4.status_code, 302)
            self.assertEqual(r4.headers['location'], 'https://cdn.115cdn.net/episode.mkv')
