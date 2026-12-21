import hashlib
import json
from dataclasses import replace
import unittest

import httpx

from app.om_remote import OMRemote
from app.shenyi_identity import resolve, recheck
from app.shenyi_sync import ShenyiSync
import test_om_remote
import test_shenyi_sync as fixtures


class IdentityTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        fixtures.ShenyiTests.setUp(self)
        self.tidy.executescript("""
            CREATE TABLE organize_records(file_key, dest_path, status, media_type, tmdb_id, season, episode, episode_end);
            CREATE INDEX by_key ON organize_records(file_key);
            CREATE TABLE tmdb_cache(media_type,tmdb_id,detail_json);
        """)

    def prepare(self, kind):
        tv = kind == 'tv'
        self.rel = ('1/电视剧/剧 [tmdbid-42]/Season 01/剧 - S01E03 - 2160p H.265.strm' if tv else
                    '1/电影/电影 {tmdb-42}/电影.strm')
        self.ptr = self.source.root / self.rel
        self.ptr.parent.mkdir(parents=True)
        self.ptr.write_text(fixtures.PARENT + '/剧.mkv', encoding='utf8')
        self.ptr.with_name(self.ptr.stem + '-mediainfo.json').write_bytes(fixtures.encoded(fixtures.sample()))
        with self.tidy:
            self.tidy.execute('INSERT INTO tmdb_cache VALUES(?,42,?)',
                              (kind, json.dumps(dict(id=42, title='Movie', name='A & B',
                                                     poster_path='/private', backdrop_path='https://secret'))))
            self.tidy.execute("""INSERT INTO organize_records VALUES(
                'cloud:1:4:0:/media/电视剧/剧.mkv','/other/media/电视剧/剧.mkv','done',?,42,?,?,0)""",
                              (kind, int(tv), 3 if tv else 0))
        self.pointer_stamp = self.source.candidates([(self.rel, 0)])[0][-1]

    def resolve(self):
        return resolve(self.source, self.rel, self.pointer_stamp)

    def test_movie_history_and_nfo_disagreement(self):
        self.prepare('movie')
        self.assertEqual(self.resolve()['identity']['tmdb_id'], 42)
        nfo = self.ptr.with_suffix('.nfo')
        nfo.write_text('<movie><tmdbid>43</tmdbid></movie>')
        with self.assertRaises(ValueError):
            self.resolve()
        nfo.write_text('<movie><tmdbid>42</tmdbid><thumb>https://secret</thumb></movie>')
        with self.tidy:
            self.tidy.execute("UPDATE organize_records SET tmdb_id=100")
        with self.assertRaises(ValueError):
            self.resolve()
        with self.tidy:
            self.tidy.execute("UPDATE organize_records SET status='superseded'")
        self.assertNotIn('secret', str(self.resolve()))
        nfo.unlink()
        self.assertIsNone(self.resolve())

    def test_episode_needs_corroboration(self):
        self.prepare('tv')
        with self.tidy:
            self.tidy.execute('DELETE FROM organize_records')
        self.assertIsNone(self.resolve())
        (self.ptr.parent.parent / 'tvshow.nfo').write_text('<tvshow><uniqueid type="tmdb">42</uniqueid></tvshow>')
        ep = self.ptr.with_suffix('.nfo')
        ep.write_text('<episodedetails><season>1</season><episode>3</episode></episodedetails>')
        self.assertEqual(self.resolve()['identity']['episodes'], [3])
        ep.write_text('<episodedetails><season>1</season><episode>2</episode></episodedetails>')
        with self.assertRaises(ValueError):
            self.resolve()
        ep.write_text('<!DOCTYPE a><episodedetails/>')
        with self.assertRaises(ValueError):
            self.resolve()

    def test_flat_episode_checks_show_in_own_directory(self):
        self.prepare('tv')
        with self.tidy:
            self.tidy.execute('DELETE FROM organize_records')
        self.rel = self.rel.replace('Season 01/', '')
        self.ptr = self.ptr.rename(self.source.root / self.rel)
        (self.ptr.parent / 'tvshow.nfo').write_text('<tvshow><tmdbid>42</tmdbid></tvshow>')
        self.ptr.with_suffix('.nfo').write_text('<episodedetails><season>1</season><episode>3</episode></episodedetails>')
        self.assertEqual(self.resolve()['identity']['episodes'], [3])

    def test_control_title_rejected(self):
        self.prepare('movie')
        for title in ('A\x7fB', 'A\x85B'):
            with self.tidy:
                self.tidy.execute("UPDATE tmdb_cache SET detail_json=?", (json.dumps(dict(id=42, title=title)),))
            self.assertIsNone(self.resolve())

    async def test_http_400_identity_not_retried(self):
        self.prepare('movie')
        fp, data, *_ = self.source.candidate(self.rel)
        self.reply.update(media_digest=hashlib.sha256(data).hexdigest(), identity_hint=None)
        self.assertEqual(await self.peer.sync_identity(fp, data, self.resolve(), lambda: None), 'conflict')
        self.assertEqual([r.method for r in self.calls], ['GET', 'PUT'])

    async def test_old_server_never_receives_identity(self):
        self.prepare('movie')
        fp, data, *_ = self.source.candidate(self.rel)
        self.reply['media_digest'] = hashlib.sha256(data).hexdigest()
        self.assertEqual(await self.peer.sync_identity(fp, data, self.resolve(), lambda: None), 'retry')
        self.assertEqual([r.method for r in self.calls], ['GET'])

    def handle(self, request):
        if request.method == 'PUT' and request.url.path == '/api/om-cache/identity':
            self.calls.append(request)
            return httpx.Response(400)
        return fixtures.ShenyiTests.handle(self, request)

    async def test_changed_fingerprint_after_grant_is_never_sent(self):
        self.prepare('movie')
        candidate = self.source.candidates([(self.rel, 0)])[0]
        fp, data = candidate[:2]
        hint = self.resolve()
        self.reply.update(media_digest=hashlib.sha256(data).hexdigest(), identity_hint=None)
        with self.cd2:
            self.cd2.execute('UPDATE files SET file_hash=?', (json.dumps({'Sha1': 'b'*40}),))
        result = await self.peer.sync_identity(fp, data, hint,
            lambda: recheck(self.source, self.rel, candidate, hint))
        self.assertEqual(result, 'retry')
        self.assertEqual([r.method for r in self.calls], ['GET'])

    def test_range_is_not_a_single_episode(self):
        self.prepare('tv')
        old = self.ptr
        self.rel = self.rel.replace('S01E03', 'S01E03-04')
        old.rename(self.source.root / self.rel)
        self.assertIsNone(self.resolve())

    @unittest.skipUnless(test_om_remote.BIN, 'requires yamm-om')
    async def test_historical_identity_roundtrip_after_restart(self):
        self.prepare('tv')
        url = await test_om_remote.OMRemoteTests.start_service(self, self.source.root.parent / 'service', admin='x'*32)
        remote = OMRemote(self.cache, url, test_om_remote.READ)
        self.addAsyncCleanup(remote.close)
        source = replace(self.source, backfill=True)
        sync = ShenyiSync(self.cache, source)
        await sync.step()
        def state():
            return tuple(self.cache.db.execute('SELECT status,attempts,hint_status FROM shenyi_jobs').fetchone())
        self.assertEqual(state(), ('uploaded', 1, 'pending'))
        await ShenyiSync(self.cache, self.source).step()
        self.assertEqual(state(), ('uploaded', 1, 'pending'))
        await ShenyiSync(self.cache, source).step()
        self.assertEqual(state(), ('uploaded', 1, 'uploaded'))
        params = dict(hash_type=2, sha1=fixtures.FP[1], size=9000)
        _, raw = await remote.request('GET', 'lookup', params=params, identity_hint=True)
        reply = json.loads(raw)
        self.assertIsNone(reply['resource'])
        self.assertEqual(reply['identity_hint']['identity'], self.resolve()['identity'])
        self.assertIn('<tvshow><title>A &amp; B</title>', reply['identity_nfo'])
        for forbidden in ('poster', 'secret', 'private', 'thumb', '115open', 'episodedetails'):
            self.assertNotIn(forbidden, str(reply))
        _, legacy = await remote.request('GET', 'lookup', params=params)
        self.assertNotIn(b'identity_hint', legacy)
