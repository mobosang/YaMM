import hashlib
import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient
from app.om_cache import OMCache


MOVIE = '["movie",969681,null,[]]'
OTHER = '["movie",333,null,[]]'
NFO = '<movie><title>蜘蛛侠：崭新之日</title><originaltitle>Spider-Man</originaltitle></movie>'.encode()
MEDIA = b'[{"MediaSourceInfo":{}}]'


class OMSearchTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)

    def open_cache(self):
        cache = OMCache(self.root)
        self.addCleanup(cache.close)
        return cache

    def test_combined_queries_return_distinct_file_versions(self):
        cache = self.open_cache()
        first = (3, 'a' * 40, 12, MOVIE)
        second = (3, 'b' * 40, 23, MOVIE)
        self.assertTrue(cache.put(first, 'Spider.Man.1080p.strm', {'nfo': NFO}))
        self.assertTrue(cache.put(second, '蜘蛛侠.2160p.strm', {'nfo': NFO, 'mediainfo': MEDIA}))
        self.assertTrue(cache.put((3, 'c' * 40, 17, OTHER), '100%_绿.strm', {'nfo': b'<movie><title>Other</title></movie>'}))
        cache.hit(second)
        by_tmdb = cache.page(1, tmdb_id=969681)
        self.assertEqual(by_tmdb['total'], 2)
        self.assertEqual({row['sha1'] for row in by_tmdb['items']}, {first[1], second[1]})
        by_hash = cache.page(1, sha1='  ' + second[1].upper(), tmdb_id=969681)
        self.assertEqual(by_hash['items'][0]['media_name'], '蜘蛛侠：崭新之日')
        self.assertEqual(by_hash['hits'], 1)
        self.assertEqual(cache.page(1, name='ＳＰＩＤＥＲ')['total'], 2)
        self.assertEqual(cache.page(1, tmdb_id=969681, name='2160P')['items'][0]['sha1'], second[1])
        self.assertEqual(cache.page(1, tmdb_id=333, name='蜘蛛侠')['total'], 0)
        self.assertEqual(cache.page(1, name='%_')['total'], 1)
        with self.assertRaisesRegex(ValueError, '40'):
            cache.page(1, sha1='短哈希')

    def test_has_sha1_normalizes_digest_like_media_lookup(self):
        cache = self.open_cache()
        digest = 'a1' * 20
        self.assertTrue(cache.put((2, digest, 2048, MOVIE), 'movie.strm', {'nfo': NFO, 'mediainfo': MEDIA}))
        for value in (digest, digest.upper(), '  ' + digest.upper() + '\n'):
            with self.subTest(value=value):
                self.assertTrue(cache.has_sha1(value))
                self.assertEqual(cache.lookup_mediainfo(2, value, 2048), MEDIA)
        for value in (None, 'bad', digest[:-1], 'f' * 40):
            self.assertFalse(cache.has_sha1(value))

    def test_one_record_per_digest_even_after_catalog_correction(self):
        cache = self.open_cache()
        first = (3, 'a' * 40, 2048, MOVIE)
        self.assertTrue(cache.put(first, 'original.strm', {'nfo': NFO, 'mediainfo': MEDIA}))
        cache.hit(first)
        corrected = (3, 'A' * 40, 2048, OTHER)
        self.assertTrue(cache.put(corrected, 'corrected.strm', {'nfo': b'<movie><title>Corrected</title></movie>'}))
        self.assertFalse(cache.put((3, 'a' * 40, 1024, MOVIE), 'conflict.strm', {'nfo': NFO}))
        row, = cache.page(1, sha1='a' * 40)['items']
        self.assertEqual((row['sha1'], row['tmdb_id'], row['hits']), ('a' * 40, 333, 1))
        self.assertIsNone(cache.lookup(first))
        self.assertEqual(cache.read(cache.lookup(corrected))['mediainfo'], MEDIA)
        with self.assertRaises(sqlite3.IntegrityError), cache.db:
            cache.db.execute('''INSERT INTO om_entries
                (sha1,hash_type,size,identity,tmdb_id,media_name,search_name,strm_name,assets,created,last_used,hits)
                SELECT upper(sha1),hash_type,size,identity,tmdb_id,media_name,search_name,strm_name,assets,created,last_used,hits
                FROM om_entries''')

    def test_incomplete_media_is_scoped_to_file_and_digest_across_catalog_changes(self):
        cache = self.open_cache()
        first = (3, 'a' * 40, 2048, MOVIE)
        second = (3, 'b' * 40, 2048, MOVIE)
        assets = {'nfo': NFO, 'mediainfo': MEDIA}
        self.assertTrue(cache.put(first, 'a.strm', assets, incomplete=True))
        self.assertTrue(cache.put(second, 'b.strm', assets, incomplete=False))
        self.assertEqual(cache.media_with_state(*first[:3]), (MEDIA, True))
        self.assertEqual(cache.media_with_state(*second[:3]), (MEDIA, False))
        self.assertEqual(cache.media_with_state(2, first[1], 2048), (None, False))
        self.assertEqual(cache.media_with_state(3, first[1], 4096), (None, False))
        corrected = (*first[:3], OTHER)
        self.assertTrue(cache.record_archive(corrected, 'fixed.strm', {'id': 333}))
        self.assertTrue(cache.put(corrected, 'fixed.strm', {'nfo': NFO}))
        self.assertTrue(cache.manifest(corrected).incomplete)
        self.assertTrue(cache.put(corrected, 'fixed.strm', {**assets, 'mediainfo': MEDIA + b' '}))
        self.assertFalse(cache.manifest(corrected).incomplete)

    def test_mkv_layout_follows_file_across_identity_changes_and_reopen(self):
        cache = self.open_cache()
        key = (3, 'b'*40, 90_000_000, MOVIE)
        layout = dict(attachmentOffset=6896, attachmentBytes=57_561_512, attachmentEnd=57_568_416,
                      clusterOffset=57_568_416)
        self.assertTrue(cache.put(key, 'first.strm', {'nfo': NFO, 'mediainfo': MEDIA}, layout=layout))
        self.assertTrue(cache.put((*key[:3], OTHER), 'renamed.strm', {'nfo': NFO}))
        changed_size = (3, key[1], key[2]+1, OTHER)
        self.assertFalse(cache.put(changed_size, 'different.strm', {'nfo': NFO}, layout={'clusterOffset': 500}))
        reopened = self.open_cache()
        self.assertEqual(reopened.page(1)['items'][0]['mkv_layout'], layout)
        self.assertEqual(reopened.lookup_mediainfo(*key[:3]), MEDIA)

    def test_legacy_migration_keeps_complete_payload_and_combines_access_history(self):
        db = sqlite3.connect(self.root / 'index.sqlite3')
        db.executescript('''
        CREATE TABLE om_entries (
          hash_type INTEGER NOT NULL, sha1 TEXT NOT NULL, size INTEGER NOT NULL, identity TEXT NOT NULL,
          strm_name TEXT NOT NULL, assets TEXT NOT NULL, created REAL NOT NULL, last_used REAL,
          hits INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(hash_type,sha1,size,identity)
        ) WITHOUT ROWID;
        CREATE INDEX om_entries_recent ON om_entries(created DESC);
        ''')
        assets = {}
        for role, data in {'nfo': NFO, 'mediainfo': MEDIA}.items():
            digest = hashlib.sha256(data).hexdigest()
            path = self.root / 'assets' / digest[:2] / digest
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(data)
            assets[role] = digest
        db.executemany('INSERT INTO om_entries VALUES (?,?,?,?,?,?,?,?,?)', [
            (3, 'a' * 40, 2048, MOVIE, 'old-complete.strm', json.dumps(assets), 1, 3, 2),
            (3, 'A' * 40, 2048, OTHER, 'new-partial.strm', json.dumps({'nfo': assets['nfo']}), 2, 5, 4),
            (3, 'b' * 40, 3072, MOVIE, 'other-version.strm', json.dumps(assets), 3, None, 0),
        ])
        db.commit()
        db.close()
        cache = self.open_cache()
        found = cache.page(1, tmdb_id=969681)
        self.assertEqual((found['total'], found['hits']), (2, 6))
        merged, = cache.page(1, sha1='A' * 40)['items']
        self.assertEqual((merged['strm_name'], merged['last_used']), ('old-complete.strm', 5))
        self.assertEqual(cache.read(cache.lookup((3, 'a' * 40, 2048, MOVIE)))['mediainfo'], MEDIA)
        reopened = self.open_cache()
        self.assertEqual(reopened.page(1)['hits'], 6)

    def test_lookup_mediainfo_and_shared_artwork_decoupled_from_identity(self):
        cache = self.open_cache()
        first = (3, 'a' * 40, 2048, MOVIE)
        poster = b'\xff\xd8\xffposter'
        self.assertTrue(cache.put(first, 'v1.strm', {'nfo': NFO, 'mediainfo': MEDIA, 'poster': poster}))
        self.assertEqual(cache.lookup_mediainfo(3, 'A' * 40, 2048), MEDIA)
        self.assertIsNone(cache.lookup_mediainfo(3, 'a' * 40, 1024))
        shared = cache.lookup_shared('movie', 969681)
        self.assertEqual(shared, {'poster': poster})
        self.assertEqual(cache.lookup_shared('movie', 999999), {})
        self.assertEqual(cache.lookup_shared('tv', 969681), {})
        tv = (3, 'b' * 40, 2048, '["tv",969681,1,[1]]')
        self.assertTrue(cache.put(tv, 'episode.strm', {'nfo': b'<episodedetails/>', 'poster': b'tv'}))
        self.assertEqual(cache.lookup_shared('tv', 969681), {'poster': b'tv'})
        self.assertEqual(cache.lookup_shared('movie', 969681), {'poster': poster})

    def test_archive_lookup_enriches_legacy_assets_and_shares_work_metadata(self):
        cache = self.open_cache()
        key = (3, 'a' * 40, 2048, MOVIE)
        self.assertTrue(cache.put(key, 'legacy.strm', {'nfo': NFO, 'mediainfo': MEDIA, 'poster': b'poster'}))
        legacy = cache.lookup_resource(3, key[1].upper(), key[2])
        self.assertEqual(legacy['archive_metadata'], {})
        self.assertEqual(legacy['identity'], {'media_type': 'movie', 'tmdb_id': 969681, 'season': None, 'episodes': []})
        self.assertIsNone(cache.lookup_resource(2, key[1], key[2]))
        self.assertIsNone(cache.lookup_resource(3, key[1], key[2] + 1))

        cache.record_archive(key, 'archive.strm', {'id': 969681, 'title': '蜘蛛侠', 'keywords': None})
        cache.record_archive(key, 'archive.strm', {'credits': {'cast': []}})
        enriched = cache.lookup_resource(*key[:3])
        self.assertEqual(enriched['assets'], legacy['assets'])
        self.assertEqual(enriched['archive_metadata'], {
            'id': 969681, 'title': '蜘蛛侠', 'keywords': None, 'credits': {'cast': []},
        })

        other_version = (3, 'b' * 40, 4096, MOVIE)
        cache.record_archive(other_version, 'new.strm', {'id': 969681})
        self.assertEqual(cache.lookup_resource(*other_version[:3])['archive_metadata'], enriched['archive_metadata'])
        self.assertEqual(cache.lookup_resource(*other_version[:3])['assets'], {})
        self.assertEqual(cache.lookup_shared('movie', 969681), {'poster': b'poster'})

    def test_recording_corrected_archive_identity_keeps_file_only_media_data(self):
        cache = self.open_cache()
        prior = (3, 'a' * 40, 2048, MOVIE)
        cache.put(prior, 'legacy.strm', {'nfo': NFO, 'mediainfo': MEDIA, 'poster': b'poster'})
        self.assertFalse(cache.record_archive((2, *prior[1:]), 'mismatch.strm', {'id': 969681}))
        self.assertIsNotNone(cache.lookup(prior))
        corrected = (*prior[:3], OTHER)
        self.assertTrue(cache.record_archive(corrected, 'corrected.strm', {'id': 333}))
        self.assertIsNone(cache.lookup(prior))
        row = cache.lookup_resource(*corrected[:3])
        self.assertEqual(row['identity']['tmdb_id'], 333)
        self.assertEqual(set(row['assets']), {'mediainfo'})
        self.assertEqual(cache.lookup_mediainfo(*corrected[:3]), MEDIA)

    def test_fingerprint_lookup_api_exposes_resource_without_paths(self):
        from app import main

        key = (3, 'c' * 40, 2048, MOVIE)
        with closing(OMCache(self.root / 'om-cache')) as cache:
            cache.record_archive(key, 'movie.strm', {'id': 969681, 'title': '蜘蛛侠'})
            expected = cache.lookup_resource(*key[:3])
        with patch.object(main, 'DATA', self.root), TestClient(main.app) as client:
            headers = {'X-Sbtg-Client': 'web'}
            query = {'hash_type': 3, 'sha1': key[1].upper(), 'size': key[2]}
            response = client.get('/api/om-cache/lookup', headers=headers, params=query)
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json(), {'resource': expected})
            self.assertEqual(client.get('/api/om-cache/lookup', headers=headers,
                                        params={**query, 'size': 9}).json(), {'resource': None})

    def test_gc_blobs_and_prune_evict_orphans_and_cold_entries(self):
        cache = self.open_cache()
        old_nfo = b'<movie><title>Old</title></movie>'
        new_nfo = b'<movie><title>New</title></movie>'
        first = (3, 'a' * 40, 100, MOVIE)
        second = (3, 'b' * 40, 200, OTHER)
        self.assertTrue(cache.put(first, 'a.strm', {'nfo': old_nfo, 'mediainfo': MEDIA}))
        self.assertTrue(cache.put(first, 'a.strm', {'nfo': new_nfo}))
        # old_nfo blob is now unreferenced
        self.assertEqual(cache.gc_blobs(), 1)
        self.assertEqual(cache.gc_blobs(), 0)
        self.assertEqual(cache.lookup_mediainfo(3, 'a' * 40, 100), MEDIA)
        self.assertTrue(cache.put(second, 'b.strm', {'nfo': b'<movie><title>B</title></movie>'}))
        cache.hit(second)
        stats = cache.prune(max_entries=1)
        self.assertEqual(stats['evicted'], 1)
        self.assertGreaterEqual(stats['blobs_removed'], 1)
        self.assertEqual(cache.page(1)['total'], 1)
        self.assertEqual(cache.page(1)['items'][0]['sha1'], 'b' * 40)
