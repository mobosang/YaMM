import asyncio
from contextlib import closing
import hashlib
import io
import json
import mmap
import tempfile
from types import SimpleNamespace
import unittest
from pathlib import Path
from unittest.mock import patch

from app.attachment_layout import HEAD, inspect_layout, MIB
from app.mkv_p2 import Analysis, analyze_file, verify, fingerprints
from app.om_cache import OMCache
from app.playback_ranges import PlaybackRanges, SPAN_LIMIT
from app.strm_metadata import Probe, complete_probe


def el(tag, data=b''):
    return bytes.fromhex(tag) + (0x10000000 + len(data)).to_bytes(4) + data


def head():
    return el('1a45dfa3', el('4282', b'matroska')) + bytes.fromhex('1853806701ffffffffffffff')


def attachment(name, payload, uid=1):
    return el('61a7', el('466e', name.encode()) + el('4660', b'font/ttf') +
              el('46ae', bytes([uid])) + el('465c', payload))


def font():
    from fontTools.fontBuilder import FontBuilder
    from fontTools.pens.ttGlyphPen import TTGlyphPen
    out = io.BytesIO()
    f = FontBuilder(1024, isTTF=True)
    glyphs = ['.notdef', 'A']
    f.setupGlyphOrder(glyphs)
    f.setupCharacterMap({65: 'A'})
    f.setupGlyf({g: TTGlyphPen(None).glyph() for g in glyphs})
    f.setupHorizontalMetrics({g: (500, 0) for g in glyphs})
    f.setupHorizontalHeader(ascent=800, descent=-200)
    f.setupNameTable({'familyName': 'Used', 'styleName': 'Regular'})
    f.setupOS2()
    f.setupPost()
    f.setupMaxp()
    f.save(out)
    return out.getvalue()


def movie(line=b'A', extra=b'', padding=8*MIB, first=None):
    def track(n, kind, codec):
        return el('d7', bytes([n])) + el('83', bytes([kind])) + el('86', codec)
    private = b'[V4+ Styles]\nFormat: Name, Fontname, Fontsize\nStyle: Main,Used,32\n[Events]\n'
    tracks = el('1654ae6b', el('ae', track(1, 1, b'V_VP9')) +
                el('ae', track(2, 17, b'S_TEXT/ASS') + el('63a2', private)))
    other = font().replace(b'\x00U\x00s\x00e\x00d', b'\x00F\x00r\x00e\x00e').replace(b'Used', b'Free')
    fonts = attachment('Used.ttf', first or font()) + attachment('Free.ttf', other + bytes(padding), 2)
    blocks = el('a3', b'\x81\0\0\x80video') + el('a3', b'\x82\0\0\x000,0,Main,,0,0,0,,' + line)
    return head() + tracks + el('1941a469', fonts) + el('1f43b675', blocks) + extra


class AttachmentTests(unittest.TestCase):
    def test_analysis_without_bytes_shares_only_independent_observations(self):
        for field in ('prefix', 'cluster', 'cues'):
            with self.subTest(field=field):
                self.assertIsNone(Analysis({'state': 'ready'}, **{field: b'raw'}).without_bytes())
        original = Analysis({'format': 'MKV', 'state': 'original', 'reason': 'fingerprint'})
        copy = original.without_bytes()
        self.assertEqual(copy, original)
        self.assertIsNot(copy.info, original.info)

    def test_complete_fallback_supersedes_partial_analysis_on_om_page(self):
        # Both font entries are visible in the header, but only the full
        # subtitle scan can decide whether skipping the second font pays off.
        used = font()
        overhead = len(attachment('Used.ttf', used)) + len(attachment('Free.ttf', used, 2))
        for reason, data in (('low_gain', movie(padding=2*MIB-overhead)),
                             ('large_prefix', movie(first=used + bytes(2*MIB), padding=3*MIB))):
            with self.subTest(reason=reason), tempfile.TemporaryDirectory() as root:
                cache = PlaybackRanges(Path(root)/'cache.db')
                library = OMCache(Path(root)/'om')
                key = (2, hashlib.sha1(data).hexdigest())
                head_range = [(0, data[:HEAD], '"v1"')]
                with closing(library.db):
                    library.put((*key, len(data), '["movie",1]'), 'movie.strm', {'nfo': b'<movie />'})
                    self.assertEqual(cache.put(key, len(data), head_range), 'stored')
                    partial = cache.page(library, 1)['items'][0]['analysis']
                    self.assertEqual(partial['state'], 'unverified')
                    proof, spans = complete_probe(data, key, '"v1"', None)
                    self.assertEqual(proof.info['reason'], reason)
                    if reason == 'low_gain':
                        self.assertEqual(len(partial['attachments']), len(proof.info['attachments']))
                    self.assertEqual(cache.put(key, len(data), spans, observation=proof.info), 'stored')
                    self.assertEqual(cache.page(library, 1)['items'][0]['analysis'], proof.info)
                    # A subsequent ordinary header read must not undo verification.
                    cache.put(key, len(data), head_range)
                    self.assertEqual(cache.page(library, 1)['items'][0]['analysis'], proof.info)

    def test_capacity_fallback_updates_partial_but_never_replaces_live_plan(self):
        data = movie()
        proof, size = verify(data), len(data)
        key = (2, hashlib.sha1(data).hexdigest())
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root)/'cache.db')
            library = OMCache(Path(root)/'om')
            with closing(library.db):
                library.put((*key, size, '["movie",1]'), 'movie.strm', {'nfo': b'<movie />'})
                cache.put(key, size, [(0, data[:HEAD], '')])
                with patch('app.playback_ranges.LIMIT', HEAD):
                    self.assertEqual(cache.record_analysis(key, size, proof)['reason'], 'capacity')
                saved = cache.page(library, 1)['items'][0]['analysis']
                self.assertEqual(saved['reason'], 'capacity')
                self.assertEqual(saved['requiredFonts'], ['Used.ttf'])
                cache.record_analysis(key, size, proof)
                with patch('app.playback_ranges.LIMIT', HEAD):
                    cache.record_analysis(key, size, proof)
                self.assertEqual(cache.page(library, 1)['items'][0]['analysis'], proof.info)

    def test_duplicate_or_missing_attachment_fields_never_enable_p2(self):
        data = movie(padding=3*MIB)
        # Change tags in-place, keeping lengths and file offsets intact.
        for tag in ('46ae', '467e'):
            with self.subTest(tag=tag):
                proof = verify(data.replace(bytes.fromhex('4660'), bytes.fromhex(tag), 1))
                self.assertIsNone(proof.prefix)
                self.assertEqual(proof.info['reason'], 'dependencies')

    def test_p2_attachment_offset_at_header_limit(self):
        data = movie(padding=3*MIB)
        off = data.index(bytes.fromhex('1941a469'))
        for start in (HEAD-8, HEAD-7, HEAD-1, HEAD, HEAD+1):
            with self.subTest(offset=start):
                padded = data[:off] + el('ec', bytes(start-off-5)) + data[off:]
                proof = verify(padded)
                self.assertEqual(proof.prefix is not None, start <= HEAD)
                if proof.prefix:
                    self.assertEqual(proof.info['attachmentOffset'], start)

    def test_p2_live_admission_evicts_oldest_without_dropping_shared_pack(self):
        data = movie(padding=3*MIB)
        proof = verify(data)
        size, offset = len(data), proof.info['attachmentOffset']
        old, other, new = [(2, c*40) for c in 'abc']
        sig = hashlib.sha256(b'new').hexdigest()
        with tempfile.TemporaryDirectory() as root, patch('app.playback_ranges.LIMIT', len(proof.prefix)+offset):
            cache = PlaybackRanges(Path(root)/'cache.db')
            cache.record_analysis(old, size, proof)
            cache.put(other, size, [(0, b'a' * offset, '')])
            self.assertEqual(cache.record_analysis(new, size, proof)['state'], 'ready')
            cache.bind('new', new, size, native=True)
            self.assertEqual(cache.p2(sig)[0], proof.prefix)
            self.assertIn((other[1], 2, size), cache.catalog())
            self.assertEqual(cache.summary()['bytes'], len(proof.prefix)+offset)
            cache.bind('old', old, size, native=True)
            self.assertIsNone(cache.p2(hashlib.sha256(b'old').hexdigest()))

    def test_p2_eviction_includes_pair_and_protects_current_file(self):
        tail = el('1c53bb6b', bytes(4096))
        data = movie(extra=el('ec', bytes(MIB)) + tail)
        proof, size = verify(data), len(data)
        key, old = (2, 'c'*40), (2, 'd'*40)
        limit = len(proof.prefix) + MIB + len(tail) + 64
        with tempfile.TemporaryDirectory() as root, patch('app.playback_ranges.LIMIT', limit):
            cache = PlaybackRanges(Path(root)/'cache.db')
            cache.put(key, size, [(0, data[:64], '"v1"')])
            cache.put(old, size, [(0, bytes(4096), '')])
            cache.record_analysis(key, size, proof)
            self.assertEqual(cache.summary()['bytes'], limit)
            self.assertEqual(cache.summary()['files'], 1)
            cache.bind('new', key, size, native=True)
            sig = hashlib.sha256(b'new').hexdigest()
            self.assertEqual(cache.read(sig, 0, 64, '"v1"')[0], data[:64])
            self.assertEqual(cache.read(sig, size-len(tail), len(tail))[0], tail)
            self.assertEqual(cache.read(sig, proof.info['clusterOffset'], MIB)[0], proof.cluster)

    def test_p2_oversize_does_not_evict_or_overwrite_live_data(self):
        data = movie()
        proof = verify(data)
        key = (2, 'a'*40)
        with tempfile.TemporaryDirectory() as root, patch('app.playback_ranges.LIMIT', len(proof.prefix)):
            cache = PlaybackRanges(Path(root)/'cache.db')
            cache.put((2, 'b'*40), len(data), [(0, b'old', '')])
            with patch('app.playback_ranges.LIMIT', len(proof.prefix)-1):
                self.assertEqual(cache.record_analysis(key, len(data), proof)['reason'], 'capacity')
                self.assertEqual(cache.summary()['bytes'], 3)
            cache.clear()
            cache.record_analysis(key, len(data), proof)
            self.assertEqual(cache.put(key, len(data), [(0, b'x', '')], fill_only=True), 'exists')
            self.assertEqual(cache.put(key, len(data), [(0, b'x', '')]), 'full')
            self.assertEqual(cache.summary()['bytes'], len(proof.prefix))

    def test_om_catalog_reports_prefix_only_then_mixed_bytes_and_access(self):
        data = movie()
        size, proof = len(data), verify(data)
        key = (2, hashlib.sha1(data).hexdigest())
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root)/'cache.db')
            library = OMCache(Path(root)/'om')
            with closing(library.db):
                library.put((*key, size, '["movie",1]'), 'movie.strm', {'nfo': b'<movie />'})
                cache.record_analysis(key, size, proof)

                def startup():
                    row, = cache.page(library, 1, startup_only=True)['items']
                    self.assertIsNotNone(row['startup'])
                    self.assertEqual(row['startup'], cache.catalog()[key[1], key[0], size])
                    return row['startup']

                entry = startup()
                self.assertEqual(entry['p2_bytes'], len(proof.prefix))
                self.assertEqual((entry['segments'], entry['stored_bytes']), (1, len(proof.prefix)))
                self.assertEqual((entry['head_bytes'], entry['cluster_bytes'], entry['tail_bytes']), (0, 0, 0))
                self.assertIsNone(entry['last_used'])
                cache.bind('movie', key, size, native=True)
                with patch('app.playback_ranges.time.time', return_value=1765497600):
                    self.assertEqual(cache.p2(hashlib.sha256(b'movie').hexdigest()).prefix, proof.prefix)
                self.assertEqual(startup()['last_used'], 1765497600)
                cache.put(key, size, [(0, data[:64], '"v1"'), (size-32, data[-32:], '"v1"')])
                entry = startup()
                self.assertEqual((entry['segments'], entry['stored_bytes']), (3, len(proof.prefix)+96))
                self.assertEqual((entry['head_bytes'], entry['p2_bytes']), (64, len(proof.prefix)))
                self.assertEqual(entry['cluster_bytes'] + entry['tail_bytes'], 32)
                self.assertEqual(entry['last_used'], 1765497600)
                cache.clear('layouts')
                entry = startup()
                self.assertEqual((entry['p2_bytes'], entry['stored_bytes'], entry['segments']), (0, 96, 2))

    def test_legacy_p2_creation_is_not_a_play_but_later_access_survives(self):
        data = movie()
        proof = verify(data)
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root) / 'cache.db')
            for sha in ('a', 'b'):
                cache.record_analysis((2, sha * 40), len(data), proof)
            with closing(cache.connect()) as db, db:
                db.execute('UPDATE p2_plans SET created=100')
                db.execute('INSERT OR REPLACE INTO startup_access SELECT key,created FROM p2_plans')
                db.execute("UPDATE startup_access SET last_used=101 WHERE key LIKE '%bbbbb%'")
            catalog = PlaybackRanges(cache.path).catalog()
            self.assertIsNone(catalog['a'*40, 2, len(data)]['last_used'])
            self.assertEqual(catalog['b'*40, 2, len(data)]['last_used'], 101)

    def test_p2_read_restores_access_after_put_or_legacy_missing_row(self):
        data = movie()
        key = (2, 'a'*40)
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root)/'cache.db')
            cache.record_analysis(key, len(data), verify(data))
            cache.bind('movie', key, len(data), native=True)
            sig = hashlib.sha256(b'movie').hexdigest()
            cache.p2(sig)
            cache.put(key, len(data), [(0, data[:32], '')])
            lookup = (key[1], 2, len(data))
            self.assertIsNotNone(cache.catalog()[lookup]['last_used'])
            with closing(cache.connect()) as db, db:
                db.execute('DELETE FROM startup_access')
            self.assertIsNotNone(cache.p2(sig))
            self.assertIsNotNone(cache.catalog()[lookup]['last_used'])

    def test_verified_p2_fills_only_missing_cluster_and_cues_bytes(self):
        tail = el('1c53bb6b', bytes(4096)) + el('ec', b'end')
        data = movie(extra=el('ec', bytes(MIB)) + tail)
        key = (2, hashlib.sha1(data).hexdigest())
        proof = verify(data)
        start = proof.info['clusterOffset']
        sig = hashlib.sha256(b'link').hexdigest()
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root)/'cache.db')
            cache.put(key, len(data), [(0, data[:64], '"tag"'), (start, data[start:start+HEAD], '"tag"')],
                      layout=proof.info)
            for _ in range(2):
                cache.record_analysis(key, len(data), proof)
                cache.bind('link', key, len(data), native=True)
                self.assertEqual(cache.read(sig, start, MIB)[0], data[start:start+MIB])
                self.assertEqual(cache.read(sig, len(data)-len(tail), len(tail))[0], tail)
                self.assertEqual(cache.read(sig, 0, 64, '"tag"')[0], data[:64])
                self.assertEqual(cache.summary()['bytes'], len(proof.prefix) + MIB + len(tail) + 64)
            cache.bind('link', key, len(data), native=False)
            self.assertIsNone(cache.read(sig, start, HEAD))
            self.assertIsNone(cache.read(sig, start, MIB, '"tag"'))
            cache.clear('spans')
            self.assertEqual(cache.summary()['bytes'], 0)

    def test_reverify_reclaims_only_unrelated_legacy_tail_for_verified_windows(self):
        tail = el('1c53bb6b', bytes(4096))
        data = movie(extra=el('ec', bytes(MIB)) + tail)
        proof = verify(data)
        key = (2, hashlib.sha1(data).hexdigest())
        sig = hashlib.sha256(b'link').hexdigest()
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root)/'cache.db')
            cache.put(key, len(data), [(0, data[:HEAD], '"old"'), (HEAD, data[HEAD:SPAN_LIMIT], '"old"')])
            self.assertEqual(cache.summary()['bytes'], SPAN_LIMIT)
            cache.record_analysis(key, len(data), proof)
            cache.bind('link', key, len(data), native=True)
            self.assertEqual(cache.read(sig, 0, HEAD, '"old"')[0], data[:HEAD])
            self.assertEqual(cache.read(sig, proof.info['clusterOffset'], MIB)[0], proof.cluster)
            self.assertEqual(cache.read(sig, len(data)-len(tail), len(tail))[0], tail)
            self.assertEqual(cache.summary()['bytes'], len(proof.prefix)+HEAD+MIB+len(tail))
            entry = cache.catalog()[key[1], key[0], len(data)]
            self.assertEqual((entry['head_bytes'], entry['cluster_bytes'], entry['tail_bytes']),
                             (HEAD, MIB, len(tail)))

    def test_prefix_only_reclaims_legacy_tail_but_keeps_existing_media_and_index(self):
        for cues in (b'', el('1c53bb6b', bytes(4096))):
            with self.subTest(cues=bool(cues)), tempfile.TemporaryDirectory() as root:
                data = movie(extra=el('ec', bytes(MIB)) + cues)
                size, key = len(data), (2, hashlib.sha1(data).hexdigest())
                proof = verify(data)
                self.assertEqual(bool(proof.playback_windows(size)), bool(cues))
                first = proof.info['clusterOffset']
                cache = PlaybackRanges(Path(root)/'cache.db')
                cache.configure(1)
                # Only the old, unrelated tail read can make room. The first
                # media block and index are too large to install as a pair.
                keep = [(0, data[:HEAD], '"old"'), (first, data[first:first+64], '"old"')]
                if cues:
                    keep.append((size-len(cues), cues, '"old"'))
                legacy = (HEAD, data[HEAD:MIB-64-len(cues)], '"old"')
                self.assertEqual(cache.put(key, size, sorted([*keep, legacy])), 'stored')
                self.assertEqual(cache.summary()['bytes'], MIB)
                self.assertEqual(cache.record_analysis(key, size, proof)['state'], 'ready')
                cache.bind('link', key, size, native=True)
                sig = hashlib.sha256(b'link').hexdigest()
                self.assertEqual(cache.p2(sig).prefix, proof.prefix)
                for start, block, tag in keep:
                    self.assertEqual(cache.read(sig, start, len(block), tag)[0], block)
                self.assertIsNone(cache.read(sig, HEAD, 1))
                self.assertEqual(cache.summary()['bytes'], HEAD+64+len(cues)+len(proof.prefix))

    def test_prefix_admission_does_not_prune_if_still_too_large(self):
        cues = el('1c53bb6b', bytes(4096))
        data = movie(extra=el('ec', bytes(MIB)) + cues)
        proof, key = verify(data), (2, hashlib.sha1(data).hexdigest())
        # Either overlapping span would free enough on its own, but only the
        # unrelated 32 bytes are eligible. A failed admission must keep all four.
        first = proof.info['clusterOffset']
        spans = [(0, data[:HEAD], ''), (HEAD, data[HEAD:HEAD+32], ''),
                 (first-4, data[first-4:first+4092], ''), (len(data)-len(cues), cues, '')]
        limit = sum(len(block) for _, block, _ in spans)
        with tempfile.TemporaryDirectory() as root, patch('app.playback_ranges.LIMIT', limit):
            cache = PlaybackRanges(Path(root)/'cache.db')
            self.assertEqual(cache.put(key, len(data), spans), 'stored')
            self.assertEqual(cache.record_analysis(key, len(data), proof)['reason'], 'capacity')
            cache.bind('link', key, len(data), native=True)
            sig = hashlib.sha256(b'link').hexdigest()
            for start, block, _ in spans:
                self.assertEqual(cache.read(sig, start, len(block))[0], block)
            self.assertIsNone(cache.p2(sig))

    def test_p2_extra_windows_respect_capacity_and_require_real_cues(self):
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root)/'cache.db')
            cache.configure(1)
            for i, tail in enumerate((el('ec', b'\x1c\x53\xbb\x6b'), el('1c53bb6b', bytes(MIB)),
                                      el('1c53bb6b', bytes(2*MIB)))):
                data = movie(extra=el('ec', bytes(MIB)) + tail)
                proof = verify(data)
                key = (2, hashlib.sha1(data).hexdigest())
                cache.record_analysis(key, len(data), proof)
                self.assertEqual(cache.summary()['bytes'], len(proof.prefix), i)
                cache.clear('spans')

    def test_later_partial_probe_preserves_verified_first_block_and_index(self):
        tail = el('1c53bb6b', bytes(4096))
        data = movie(extra=el('ec', bytes(MIB)) + tail)
        proof = verify(data)
        key = (2, hashlib.sha1(data).hexdigest())
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root)/'cache.db')
            cache.put(key, len(data), [(0, data[:HEAD], '"old"')])
            cache.record_analysis(key, len(data), proof)
            cache.put(key, len(data), [(0, data[:1024], '"new"')])
            cache.bind('movie', key, len(data), native=True)
            sig = hashlib.sha256(b'movie').hexdigest()
            self.assertEqual(cache.read(sig, proof.info['clusterOffset'], MIB)[0], proof.cluster)
            self.assertEqual(cache.read(sig, len(data)-len(tail), len(tail))[0], tail)

    def test_verified_60_and_over_100_mib_keep_real_font_and_original_offsets(self):
        # Sparse padding after each unused font's tables. The retained font
        # must be identical, even when the aggregate exceeds 100 MiB.
        template = movie(padding=0)
        off = template.index(bytes.fromhex('1941a469'))
        end = template.index(bytes.fromhex('1f43b675'))
        used = template[off+8:template.index(bytes.fromhex('61a7'), off+10)]
        for n in (2, 4):
            with tempfile.TemporaryFile() as fp:
                fp.write(template[:off])
                fp.seek(8, 1)
                fp.write(used)
                for i in range(n):
                    family = f'New{i}'
                    content = font().replace('Used'.encode('utf-16be'), family.encode('utf-16be'))
                    content = content.replace(b'Used', family.encode())
                    entry = attachment(family+'.ttf', content, i+2)
                    size = (30*MIB) + i
                    fp.write(entry[:2]+(0x10000000+len(entry)-6+size).to_bytes(4))
                    fp.write(entry[6:-len(content)-4]+(0x10000000+len(content)+size).to_bytes(4))
                    fp.write(content)
                    fp.seek(size, 1)
                first = fp.tell()
                fp.write(template[end:])
                fp.seek(off)
                fp.write(bytes.fromhex('1941a469')+(0x10000000+first-off-8).to_bytes(4))
                fp.flush()
                with mmap.mmap(fp.fileno(), 0, access=mmap.ACCESS_READ) as full:
                    proof = verify(full)
                self.assertEqual(proof.info['state'], 'ready', proof.info)
                self.assertIn(used, proof.prefix)
                self.assertEqual(proof.info['requiredFonts'], ['Used.ttf'])
                self.assertEqual(first, len(proof.prefix) + proof.info['savedBytes'])
                self.assertGreater(proof.info['savedBytes'], n*30*MIB)

    def test_om_page_filter_shared_pack_lru_and_clear(self):
        data = movie()
        proof = verify(data)
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root)/'startup.sqlite3')
            library = OMCache(Path(root)/'om')
            with closing(library.db):
                for digest in ('a'*40, 'b'*40):
                    library.put((2,digest,len(data),'["movie",1]'), digest+'.strm', {'nfo': b'<movie />'})
                    cache.record_analysis((2,digest),len(data),proof)
                page = cache.page(library, 1, startup_only=True)
                self.assertEqual(page['total'], 2)
                self.assertTrue(all(row['analysis']['state']=='ready' for row in page['items']))
                self.assertEqual([item['startup']['stored_bytes'] for item in page['items']],
                                 [len(proof.prefix)] * 2)
                self.assertEqual(page['local_startup']['files'], 2)
                self.assertEqual(page['local_startup']['bytes'], len(proof.prefix)+proof.info['attachmentOffset'])
                self.assertNotIn('analysis', library.page(1)['items'][0])
                cache.put((2,'a'*40),len(data),[(0, data[:4096], '')])
                self.assertEqual(cache.page(library,1,sha1='a'*40)['items'][0]['analysis']['state'],'ready')
                with closing(cache.connect()) as db, db:
                    self.assertEqual(cache._evict(db,1),1)
                    self.assertEqual(db.execute('SELECT count(*) FROM p2_packs').fetchone()[0],1)
                cache.clear('spans')
                self.assertEqual(cache.summary()['bytes'],0)
                self.assertEqual(cache.page(library,1,startup_only=True)['total'],0)
                self.assertEqual(cache.page(library,1)['items'][0]['analysis']['reason'],'evicted')
                cache.clear('layouts')
                self.assertEqual(cache.summary()['layouts'],0)

    def test_header_only_60_100_and_128_mib(self):
        for n in (60*MIB, 100*MIB, 100*MIB+1, 128*MIB, 256*MIB+1):
            h = head() + bytes.fromhex('1941a469') + (n+(1<<35)).to_bytes(5)
            a = inspect_layout(h, n+2*MIB)
            self.assertEqual((a['attachmentBytes'], a['attachmentEnd']), (n, n+len(h)))
            self.assertEqual(a['state'], 'unverified')
            self.assertNotIn('clusterOffset', a)
            self.assertNotEqual(inspect_layout(h, n)['state'], 'ready')

    def test_no_false_positive_from_embedded_data(self):
        for data in (b'\0\0\0\x20ftypisom', b'\x47' * 2048, head()+el('1f43b675', el('1941a469')),
                     head()+el('1654ae6b',el('1941a469')), head()+el('1941a469', b'abc')):
            self.assertNotEqual(inspect_layout(data, len(data))['state'], 'ready')
        self.assertEqual(inspect_layout(b'\0\0\0\x20ftypisom', 200)['format'], 'ISO BMFF')
        webm = el('1a45dfa3', el('4282', b'webm')) + head()[-12:]
        self.assertEqual(inspect_layout(webm, len(webm))['format'], 'WebM')

    def test_unknown_or_late_style_switch_never_optimized(self):
        late = el('1f43b675',el('a3',b'\x82\0\0\x001,0,Main,,0,0,0,,{\\fnOther}A'))
        for data in (movie(extra=late),movie(b'B'),movie(b'{\\t(\\fnOther)}A'),movie(first=b'bad'),
                     movie(extra=el('bf', b'1234')),movie(extra=el('1941a469')),movie()[:-2]):
            with self.subTest(size=len(data)):
                self.assertIsNone(verify(data).prefix)

    def test_strict_fingerprint_and_verified_roundtrip(self):
        with tempfile.TemporaryDirectory() as root:
            path = Path(root)/'movie.mkv'
            d = movie()
            path.write_bytes(d)
            key = (2,hashlib.sha1(d).hexdigest())
            self.assertEqual(fingerprints(d)[2],key[1])
            piece_hash = hashlib.sha1(b''.join(hashlib.sha1(d[i:i+2*MIB]).digest()
                                               for i in range(0, len(d), 2*MIB))).hexdigest()
            self.assertEqual(fingerprints(d, 3), {3: piece_hash})
            self.assertEqual(fingerprints(d, 2), {2: key[1]})
            cache = PlaybackRanges(Path(root)/'cache.db')
            with self.assertRaises(ValueError):
                analyze_file(path,cache,(2,'c'*40))
            result = analyze_file(path,cache,key)
            self.assertEqual(result['state'],'ready',result)
            self.assertEqual(result['requiredFonts'],['Used.ttf'])
            self.assertEqual(len(result['attachments']),2)
            self.assertGreater(result['savedBytes'],7*MIB)
            sig = hashlib.sha256(b'url').hexdigest()
            for native,size in [(False,len(d)),(True,len(d)+1)]:
                cache.bind('url',key,size,native=native)
                self.assertIsNone(cache.p2(sig))
            cache.bind('url',key,len(d),native=True)
            prefix,end,total,digest = cache.p2(sig)
            self.assertEqual((total,end),(len(d),d.index(bytes.fromhex('1f43b675'))))
            self.assertNotIn(b'Free.ttf',prefix)
            self.assertIn(b'Used.ttf',prefix)
            self.assertEqual(digest,hashlib.sha256(prefix).hexdigest())
            cache.clear('spans')
            cache.bind('url',key,len(d),native=True)
            self.assertIsNone(cache.p2(sig))


class ProbeProofTests(unittest.IsolatedAsyncioTestCase):
    async def test_seeds_cannot_raise_complete_packet_limit_above_128_mib(self):
        size = 128 * MIB + 1
        reader = asyncio.StreamReader()
        reader.feed_data(json.dumps({'packet': 'complete', 'length': size}).encode() + b'\n')
        reader.feed_eof()
        payload = dict(AnalyzeLayout=True, ExportRanges=True, Size=size, Budget=size - 1)
        with self.assertRaises(ValueError):
            await Probe._receive(SimpleNamespace(stdout=reader), payload, seeded=1)

    def test_probe_reuses_original_p2_windows_without_forging_etags(self):
        cues = el('1c53bb6b', bytes(4096))
        data = movie(padding=3*MIB, extra=el('ec', bytes(MIB)) + cues)
        key, size = (2, hashlib.sha1(data).hexdigest()), len(data)
        tag = '"cdn-v1"'
        proof, head_ranges = complete_probe(data, key, tag, None)
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root)/'cache.db')
            cache.store_probe(key, size, proof, head_ranges, None)
            cache.bind('link', key, size, native=True)
            signature = hashlib.sha256(b'link').hexdigest()
            for live in ([], [(0, data[:4096], tag)]):
                spans = cache.probe_spans(key, size, live)
                self.assertTrue(spans)
                self.assertEqual(spans[0], (0, data[:HEAD], tag))
                self.assertEqual(spans[-1], (size-len(cues), cues, ''))
                for start, block, _ in spans:
                    self.assertEqual(block, data[start:start+len(block)])
                self.assertEqual(json.loads(Probe._encode({}, spans))['SeedTag'], tag)
            # No promotion of P2 bytes to a CDN-validated response.
            self.assertIsNone(cache.read(signature, size-len(cues), len(cues), tag))
            other = [(0, data[:4096], '"cdn-v2"')]
            self.assertEqual(cache.probe_spans(key, size, other), other)

    async def test_complete_probe_counts_partial_retry_without_relaxing_budget_or_coverage(self):
        data = movie(padding=3*MIB)
        key, size = (2, hashlib.sha1(data).hexdigest()), len(data)
        payload = dict(AnalyzeLayout=True, ExportRanges=True, Size=size, Budget=size+4096)

        async def receive(downloaded, seeded):
            reader = asyncio.StreamReader()
            reader.feed_data(json.dumps({'packet':'complete', 'length':size}).encode()+b'\n')
            reader.feed_data(data)
            reader.feed_data(json.dumps({'state':'ok', 'bytes':downloaded}).encode()+b'\n')
            reader.feed_eof()
            return await Probe._receive(SimpleNamespace(stdout=reader), payload, key, seeded=seeded)

        for seeded in (0, HEAD):
            with self.subTest(seeded=seeded):
                downloaded = size-seeded+4096
                result = await receive(downloaded, seeded)
                self.assertEqual(result.metadata['bytes'], downloaded)
                self.assertIsNotNone(result.analysis.prefix)
                with self.assertRaises(ValueError):
                    await receive(size-seeded-1, seeded)
                with self.assertRaises(ValueError):
                    await receive(payload['Budget']+1, seeded)

        payload['Budget'] = size - HEAD
        result = await receive(payload['Budget'], HEAD)
        self.assertIsNotNone(result.analysis.prefix)
        self.assertEqual(result.metadata['bytes'], size - HEAD)
        with self.assertRaises(ValueError):
            await receive(payload['Budget'], HEAD - 1)
        with self.assertRaises(ValueError):
            await receive(payload['Budget'] - 1, HEAD)
        with self.assertRaises(ValueError):
            await receive(payload['Budget'] + 1, HEAD)

    def test_complete_fallback_keeps_eof_and_cues_across_budget_boundary(self):
        cues = el('1c53bb6b', b'index') + el('ec', b'end')
        prefix = head() + el('1f43b675')
        for size in (SPAN_LIMIT - 1, SPAN_LIMIT, SPAN_LIMIT + 1, 60*MIB):
            with self.subTest(size=size), tempfile.TemporaryDirectory() as root:
                data = bytearray(size)
                data[:len(prefix)] = prefix
                data[-len(cues):] = cues
                key = (2, hashlib.sha1(data).hexdigest())
                proof, spans = complete_probe(data, key, '"v1"', None)
                self.assertEqual(proof.info['reason'], 'no_front')
                self.assertEqual([(start, len(block)) for start, block, _ in spans],
                                 [(0, HEAD), (max(HEAD, size-2*MIB), min(size-HEAD, 2*MIB))])
                cache = PlaybackRanges(Path(root)/'cache.db')
                self.assertEqual(cache.put(key, size, spans), 'stored')
                cache.bind('link', key, size, native=False)
                sig = hashlib.sha256(b'link').hexdigest()
                self.assertEqual(cache.read(sig, size-len(cues), len(cues), '"v1"')[0], cues)
                self.assertIsNone(cache.read(sig, size-len(cues), len(cues), '"stale"'))

    def test_complete_fallback_keeps_known_index_before_optional_cluster(self):
        # Missing glyph B prevents P2, even though Cluster and Cues are known.
        for length in (4096, 2*MIB):
            with self.subTest(length=length), tempfile.TemporaryDirectory() as root:
                cues = el('1c53bb6b', bytes(length-8))
                data = movie(line=b'B', extra=el('ec', bytes(17*MIB)) + cues)
                size = len(data)
                key = (2, hashlib.sha1(data).hexdigest())
                proof, spans = complete_probe(data, key, '"v1"', None)
                self.assertIsNone(proof.prefix)
                self.assertEqual(proof.info['reason'], 'dependencies')
                self.assertEqual(proof.info['cuesOffset'], size-length)
                self.assertEqual(sum(len(block) for _, block, _ in spans), SPAN_LIMIT)
                if length == 4096:
                    self.assertEqual((spans[1][0], len(spans[1][1])), (proof.info['clusterOffset'], HEAD))
                self.assertEqual(spans[-1][0] + len(spans[-1][1]), size)
                cache = PlaybackRanges(Path(root)/'cache.db')
                self.assertEqual(cache.put(key, size, spans, layout=proof.info), 'stored')
                cache.bind('link', key, size, native=True)
                sig = hashlib.sha256(b'link').hexdigest()
                self.assertEqual(cache.read(sig, size-length, length)[0], cues)

    def test_complete_probe_capacity_boundaries_and_existing_head(self):
        cues = el('1c53bb6b', bytes(4096))
        data = movie(padding=3*MIB, extra=el('ec', bytes(MIB)) + cues)
        size, key = len(data), (2, hashlib.sha1(data).hexdigest())
        proof, ranges = complete_probe(data, key, '"v2"', None)
        prefix = len(proof.prefix)
        pair = MIB + len(cues)
        sig = hashlib.sha256(b'link').hexdigest()
        for room, raw, both in ((-1, False, False), (0, False, False), (HEAD-1, False, False),
                                (HEAD, True, False), (pair-1, True, False), (pair, False, True),
                                (pair+HEAD-1, False, True), (pair+HEAD, True, True)):
            with self.subTest(room=room), tempfile.TemporaryDirectory() as root, \
                    patch('app.playback_ranges.LIMIT', prefix+room):
                cache = PlaybackRanges(Path(root)/'cache.db')
                cache.store_probe(key, size, proof, ranges, None)
                cache.bind('link', key, size, native=True)
                self.assertEqual(cache.p2(sig) is not None, room >= 0)
                self.assertEqual(cache.read(sig, 0, HEAD, '"v2"') is not None, raw)
                self.assertEqual(cache.read(sig, proof.info['clusterOffset'], MIB) is not None, both)
                self.assertEqual(cache.read(sig, size-len(cues), len(cues)) is not None, both)
                expected = (prefix if room >= 0 else 0) + (HEAD if raw else 0) + (pair if both else 0)
                self.assertEqual(cache.summary()['bytes'], expected)

        # A head stored before the proof retains its original ETag and protection.
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root)/'cache.db')
            cache.put(key, size, [(0, data[:HEAD], '"v1"')])
            cache.bind('link', key, size, native=True)
            for room in (HEAD-1, HEAD, HEAD+pair):
                with patch('app.playback_ranges.LIMIT', prefix+room):
                    cache.store_probe(key, size, proof, ranges, None)
                self.assertEqual(cache.p2(sig) is not None, room >= HEAD)
                self.assertEqual(cache.read(sig, 0, HEAD, '"v1"')[0], data[:HEAD])
                self.assertIsNone(cache.read(sig, 0, HEAD, '"v2"'))

    async def test_complete_proof_reserves_pair_before_generic_tail(self):
        tail = el('1c53bb6b', bytes(4096))
        data = movie(padding=3*MIB, extra=el('ec', bytes(MIB)) + tail)
        key = (2, hashlib.sha1(data).hexdigest())
        payload = dict(AnalyzeLayout=True, ExportRanges=True, Size=len(data), Budget=len(data))
        # For files under 16 MiB the old probe starts its tail just after HEAD.
        legacy = [({'packet':'range','start':start,'length':end-start}, data[start:end])
                  for start, end in ((0, HEAD), (HEAD, SPAN_LIMIT))]
        for ranges in (legacy, []):
            with self.subTest(legacy=bool(ranges)), tempfile.TemporaryDirectory() as root:
                reader = asyncio.StreamReader()
                for msg, block in [({'packet':'complete','length':len(data)}, data), *ranges,
                                   ({'state':'ok','bytes':len(data)}, b'')]:
                    reader.feed_data(json.dumps(msg).encode()+b'\n'+block)
                reader.feed_eof()
                result = await Probe._receive(SimpleNamespace(stdout=reader), payload, key)
                cache = PlaybackRanges(Path(root)/'cache.db')
                proof = result.analysis
                cache.store_probe(key, len(data), proof, result.spans, result.metadata.get('mkvLayout'))
                cache.bind('link', key, len(data), native=True)
                sig = hashlib.sha256(b'link').hexdigest()
                self.assertIsNotNone(cache.read(sig, proof.info['clusterOffset'], MIB))
                self.assertEqual(cache.read(sig, len(data)-len(tail), len(tail))[0], tail)
                self.assertEqual(cache.summary()['bytes'], len(proof.prefix) + HEAD + MIB + len(tail))

    async def test_complete_packet_needs_matching_fingerprint(self):
        data = movie(padding=3*MIB)
        payload = dict(AnalyzeLayout=True, ExportRanges=True, Size=len(data), Budget=len(data))
        packets = [({'packet':'complete','length':len(data)}, data),
                   ({'packet':'range','start':0,'length':16384}, data[:16384]),
                   ({'state':'ok','bytes':len(data),'tracks':[{'type':'video'}]}, b'')]
        for key, expected in [((2,'f'*40),False), ((2,hashlib.sha1(data).hexdigest()),True)]:
            reader = asyncio.StreamReader()
            for msg, block in packets:
                reader.feed_data(json.dumps(msg).encode()+b'\n'+block)
            reader.feed_eof()
            out = await Probe._receive(SimpleNamespace(stdout=reader),payload,key)
            self.assertEqual(out.analysis.prefix is not None,expected)
            self.assertEqual(bool(out.spans),expected)
            self.assertEqual(out.metadata['bytes'],len(data))
            self.assertEqual(out.metadata['state'], 'ok' if expected else 'failed')
            if expected:
                self.assertEqual(out.metadata['tracks'], [{'type':'video'}])
            else:
                self.assertEqual(out.metadata['errorKind'], 'changed')
                self.assertNotIn('tracks', out.metadata)
