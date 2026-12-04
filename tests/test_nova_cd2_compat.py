from concurrent.futures import ThreadPoolExecutor
from http.server import ThreadingHTTPServer
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Thread
import time
import unittest

import httpx

from app import cd2_pb2 as wire
from app.cd2_link_cache import CD2LinkCache, LINK_CACHE_SECONDS
from scripts.nova_cd2_compat import CompatHandler, FRAME, RPC, archive_path, is_sample_probe, without_advisory_agent


TRAILER_TEXT = b'grpc-status: 0\r\n'
TRAILER = FRAME.pack(0x80, len(TRAILER_TEXT)) + TRAILER_TEXT


def framed(message, trailer=b''):
    data = message.SerializeToString()
    return FRAME.pack(0, len(data)) + data + trailer


class NovaCd2CompatibilityTests(unittest.TestCase):
    def test_only_a_single_byte_probe_at_a_relative_signed_path_is_redirected(self):
        self.assertTrue(is_sample_probe('/media/asset?signature=example', 'bytes=0-0'))
        self.assertFalse(is_sample_probe('/media/asset?signature=example', 'bytes=0-'))
        self.assertFalse(is_sample_probe('/media/asset', 'bytes=0-0'))
        self.assertFalse(is_sample_probe('//other.example/media?signature=example', 'bytes=0-0'))

    def test_only_direct_downloads_in_configured_guangya_archives_match(self):
        req = wire.GetDownloadUrlPathRequest(get_direct_url=True)
        for path in ('/光鸭云盘/Media/影片.mkv', '/光鸭云盘/test-end/影片.mkv'):
            req.path = path
            self.assertEqual(archive_path(framed(req)), path)
        for path in ('/光鸭云盘/Media-old/影片.mkv', '/光鸭云盘/Media/../test-end/影片.mkv',
                     '/光鸭云盘/test-end-old/影片.mkv', '/其他网盘/Media/影片.mkv'):
            req.path = path
            self.assertIsNone(archive_path(framed(req)))
        req.path = '/光鸭云盘/test-end/影片.mkv'
        req.preview = True
        self.assertIsNone(archive_path(framed(req)))

    def test_advisory_agent_is_removed_without_changing_signed_url_or_trailer(self):
        url = 'https://example.guangyacdn.com/movie?sig=example'
        reply = wire.DownloadUrlPathInfo(directUrl=url, userAgent='BrowserExample/1')
        result, host = without_advisory_agent(framed(reply, TRAILER))
        self.assertEqual(host, 'example.guangyacdn.com')
        self.assertEqual(result, framed(wire.DownloadUrlPathInfo(directUrl=url), TRAILER))

    def test_concurrent_playback_reuses_one_download_url_within_the_same_token(self):
        url = 'https://example.guangyacdn.com/movie?sig=example'
        request = wire.GetDownloadUrlPathRequest(path='/光鸭云盘/Media/影片.mkv', get_direct_url=True)
        reply = wire.DownloadUrlPathInfo(directUrl=url, userAgent='BrowserExample/1')
        requests = []

        def upstream(req):
            self.assertEqual(req.headers['Grpc-Accept-Encoding'], 'identity')
            self.assertEqual(req.content, framed(request))
            requests.append(req)
            return httpx.Response(200, headers={'Content-Type': 'application/grpc-web+proto'},
                                  content=framed(reply, TRAILER))

        with TemporaryDirectory() as data, httpx.Client(transport=httpx.MockTransport(upstream)) as cd2:
            cache = CD2LinkCache(Path(data) / 'links.sqlite3')
            with ThreadingHTTPServer(('127.0.0.1', 0), CompatHandler) as server:
                server.upstream = 'http://cd2.test'
                server.client = cd2
                server.link_cache = cache
                worker = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.01})
                worker.start()
                try:
                    def download(token):
                        return httpx.post(f'http://127.0.0.1:{server.server_port}{RPC}GetDownloadUrlPath',
                                          headers={'Authorization': f'Bearer {token}', 'Grpc-Accept-Encoding': 'gzip',
                                                   'Content-Type': 'application/grpc-web+proto'},
                                          content=framed(request), trust_env=False, timeout=5)

                    with ThreadPoolExecutor(max_workers=4) as pool:
                        replies = list(pool.map(download, ('test',) * 4))
                    self.assertEqual(len(requests), 1)
                    self.assertEqual(cache.page(1)['items'][0]['hits'], 3)
                    server.link_cache = CD2LinkCache(cache.path)
                    replies.append(download('test'))
                    self.assertEqual(len(requests), 1)
                    replies.append(download('other'))
                    self.assertEqual(len(requests), 2)
                finally:
                    server.shutdown()
                    worker.join()
            self.assertEqual(cache.page(1)['total'], 2)
        for response in replies:
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.content, framed(wire.DownloadUrlPathInfo(directUrl=url), TRAILER))

    def test_cache_expires_and_clear_invalidates_in_flight_fetches(self):
        with TemporaryDirectory() as data:
            cache = CD2LinkCache(Path(data) / 'links.sqlite3')
            now = time.time()
            _, generation = cache.lookup('authorized-request', now)
            cache.save('authorized-request', '/光鸭云盘/Media/影片.mkv', b'private-signed-url', generation, now)
            entry = cache.page(1)['items'][0]
            self.assertNotIn('private-signed-url', str(entry))
            self.assertNotIn('authorized-request', str(entry))
            self.assertEqual(entry['expires_at'], now + LINK_CACHE_SECONDS)
            self.assertEqual(cache.lookup('authorized-request', now + LINK_CACHE_SECONDS - 1)[0], b'private-signed-url')
            self.assertIsNone(cache.lookup('authorized-request', now + LINK_CACHE_SECONDS)[0])
            self.assertEqual(cache.clear(), 1)
            cache.save('authorized-request', '/光鸭云盘/Media/影片.mkv', b'already-cleared', generation, now)
            self.assertEqual(cache.page(1)['total'], 0)

    def test_other_origins_and_required_headers_are_preserved(self):
        for url in ('http://cdn.guangyacdn.com/movie', 'https://cdn.guangyacdn.com.attacker.example/movie',
                    'https://user@cdn.guangyacdn.com/movie', 'https://cdn.guangyacdn.com:8123/movie'):
            original = framed(wire.DownloadUrlPathInfo(directUrl=url, userAgent='BrowserExample/1'), TRAILER)
            self.assertEqual(without_advisory_agent(original), (original, None))
        reply = wire.DownloadUrlPathInfo(directUrl='https://example.guangyacdn.com/movie', userAgent='BrowserExample/1')
        reply.additionalHeaders['Referer'] = 'https://example.invalid/'
        original = framed(reply, TRAILER)
        self.assertEqual(without_advisory_agent(original), (original, None))
        self.assertEqual(without_advisory_agent(b'\0\0'), (b'\0\0', None))

    def test_link_cache_records_and_aggregates_audit_events(self):
        import tempfile
        from pathlib import Path
        from app.cd2_link_cache import CD2LinkCache
        with tempfile.TemporaryDirectory() as directory:
            cache = CD2LinkCache(Path(directory) / 'links.sqlite3')
            path = '/光鸭云盘/Media/movie.mkv'
            cache.record_event(path, 1000.0, cached=False, user_agent='NovaEmby\r\n/1.0')
            cache.record_event(path, 1010.0, cached=True, user_agent='SenPlayer/2.0')
            events = cache.events_for_paths([path, '/光鸭云盘/Media/other.mkv'])
            self.assertEqual(set(events), {path})
            self.assertEqual(events[path]['total'], 2)
            self.assertEqual(events[path]['direct'], 1)
            self.assertEqual(events[path]['cached'], 1)
            self.assertEqual(events[path]['last_at'], 1010.0)
            self.assertEqual(events[path]['last_ua'], 'SenPlayer/2.0')
