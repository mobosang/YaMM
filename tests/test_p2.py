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

from app.attachment_layout import HEAD, inspect_layout, MIB
from app.mkv_p2 import analyze_file, verify, fingerprints
from app.om_cache import OMCache
from app.playback_ranges import PlaybackRanges
from app.strm_metadata import Probe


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
    async def test_complete_packet_needs_matching_fingerprint(self):
        data = movie(padding=3*MIB)
        payload = dict(AnalyzeLayout=True, ExportRanges=True, Size=len(data), Budget=len(data))
        packets = [({'packet':'complete','length':len(data)}, data),
                   ({'packet':'range','start':0,'length':16384}, data[:16384]),
                   ({'state':'ok','bytes':len(data)}, b'')]
        for key, expected in [((2,'f'*40),False), ((2,hashlib.sha1(data).hexdigest()),True)]:
            reader = asyncio.StreamReader()
            for msg, block in packets:
                reader.feed_data(json.dumps(msg).encode()+b'\n'+block)
            reader.feed_eof()
            out = await Probe._receive(SimpleNamespace(stdout=reader),payload,key)
            self.assertEqual(out['_analysis'].prefix is not None,expected)
            self.assertEqual('_startup' in out,expected)
            self.assertEqual(out['bytes'],len(data))
