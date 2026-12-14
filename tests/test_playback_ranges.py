import asyncio
from contextlib import closing
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
from types import SimpleNamespace
import sqlite3
import struct
import tempfile
import threading
import time
import unittest
from unittest.mock import AsyncMock, patch

from app.playback_ranges import ByteSpan, PlaybackRanges
from app.strm_metadata import Probe, complete_probe


SHA = (3, 'c' * 40)
URL = 'https://example.guangyacdn.com/object?signature=abcd'
SIG = hashlib.sha256(URL.encode()).hexdigest()
SIZE = 83886080
TAG = '"object-1"'


class PlaybackRangeTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.cache = PlaybackRanges(Path(tmp.name)/'test.sqlite3')

    def test_layout_requires_fresh_native_binding_survives_restart_and_clear(self):
        c = self.cache
        hint = f'{SIZE}:57568416:57561512:{SIZE-95000}'
        self.assertFalse(c.remember_layout(SIG, hint, TAG))
        c.bind(URL, SHA, SIZE, native=True)
        self.assertTrue(c.remember_layout(SIG, hint, TAG))
        self.assertEqual(c.catalog(), {})
        c = PlaybackRanges(c.path)
        self.assertIsNone(c.layout(SIG))
        for kind, size, native in [(SHA, SIZE, False), ((2, SHA[1]), SIZE, True),
                                    (SHA, SIZE+1, True), ((3,'a'*40), SIZE, True)]:
            c.bind(URL, kind, size, native=native)
            self.assertIsNone(c.layout(SIG))
            if not native:
                self.assertFalse(c.remember_layout(SIG, hint, TAG))
        c.bind(URL+'2', SHA, SIZE, native=True)
        sig2 = hashlib.sha256((URL+'2').encode()).hexdigest()
        self.assertEqual(c.layout(sig2), (hint, TAG))
        self.assertIsNone(c.read(sig2,0,20))
        with patch('app.playback_ranges.time.time', return_value=time.time()+365*86400):
            self.assertEqual(c.layout(sig2), (hint, TAG))
        c.clear()
        c.bind(URL, SHA, SIZE, native=True)
        self.assertIsNone(c.layout(SIG))

    def test_layout_bounds_expiry_and_generation(self):
        c = self.cache
        c.bind(URL, SHA, SIZE, native=True)
        good = f'{SIZE}:57568416:57561512:0'
        for layout in [good+'1:0', 'bad', f'{SIZE}:10:1:0', f'{SIZE}:57568416:57561512:1',
                       f'{SIZE+1}:57568416:57561512:0',f'{SIZE}:57568416:57561512:{SIZE}',
                       f'{SIZE}:58568416:57561512:0', f'{SIZE}:57568416:57561512:{SIZE-2097153}']:
            self.assertFalse(c.remember_layout(SIG, layout, TAG))
        self.assertFalse(c.remember_layout(SIG, good, 'W/"weak"'))
        with patch('app.playback_ranges.time.monotonic', return_value=time.monotonic()+301):
            self.assertFalse(c.remember_layout(SIG, good, TAG))
        self.assertTrue(c.remember_layout(SIG, good, ''))
        self.assertEqual(c.layout(SIG), (good, ''))
        self.assertIsNone(c.read(SIG,0,10))
        c.invalidate()
        self.assertIsNone(c.layout(SIG))

    def test_layout_is_independent_of_media_capacity(self):
        c = self.cache
        c.put(SHA,SIZE,[(0,b'abc',TAG)])
        with patch('app.playback_ranges.LIMIT', 1):
            for size in [SIZE, SIZE+1]:
                c.bind(URL,SHA,size,native=True)
                self.assertTrue(c.remember_layout(SIG, f'{size}:57568416:57561512:0',TAG))
        self.assertIsNotNone(c.layout(SIG))
        c.bind(URL,SHA,SIZE,native=True)
        self.assertEqual(c.layout(SIG), (f'{SIZE}:57568416:57561512:0', TAG))
        self.assertEqual(c.read(SIG,0,3),(b'abc',SIZE,TAG))

    def test_exact_signature_hash_size_and_holes(self):
        c = self.cache
        c.put(SHA, SIZE, [(0, b'abc', TAG), (3, b'def', TAG), (10, b'xx', TAG)])
        self.assertIsNone(c.read(SIG, 0, 5))
        for digest, size in [((2,SHA[1]), SIZE), (SHA,SIZE+1), ((3,'e'*40),SIZE)]:
            c.bind(URL, digest, size, native=True)
            self.assertIsNone(c.read(SIG, 0, 5))
        c.bind(URL, SHA, SIZE, native=True)
        self.assertIsNone(c.read('0'*64, 0, 5))
        self.assertEqual(c.read(SIG, 1, 4), (b'bcde', SIZE, TAG))
        self.assertEqual(c.read(SIG, 2, 7), (b'cdef', SIZE, TAG))
        self.assertIsNone(c.read(SIG, 6, 6))
        self.assertIsNone(c.read(SIG, 0, 5, '"stale"'))
        c.invalidate()
        self.assertIsNone(c.read(SIG, 0, 5))
        c.bind(URL, SHA, SIZE, native=False)
        self.assertIsNone(c.read(SIG, 0, 5))
        self.assertEqual(c.read(SIG, 0, 5, TAG)[0], b'abcde')
        c.clear()
        c.bind(URL, SHA, SIZE, native=True)
        self.assertIsNone(c.read(SIG, 0, 5))

    def test_only_checked_original_ranges_are_probe_seeds(self):
        c = self.cache
        spans = [(0, b'head', TAG), (SIZE-4, b'tail', TAG)]
        c.put(SHA, SIZE, spans)
        self.assertEqual(c.probe_spans(SHA, SIZE), spans)
        tail = c.probe_spans(SHA, SIZE)[1]
        self.assertIsInstance(tail, ByteSpan)
        self.assertEqual((tail.offset, tail.data, tail.etag), spans[1])
        live = [(0, b'header', TAG)]
        self.assertEqual(c.probe_spans(SHA, SIZE, live), [*live, spans[1]])
        for other in ([(0, b'head', '"different"')], [(0, b'edit', TAG)]):
            self.assertEqual(c.probe_spans(SHA, SIZE, other), other)
        self.assertEqual(c.probe_spans(SHA, SIZE+1), [])
        with closing(c.connect()) as db, db:
            db.execute("UPDATE spans SET data=? WHERE start=0", (b'fake',))
        self.assertEqual(c.probe_spans(SHA, SIZE), [])
        self.assertEqual(c.probe_spans(SHA, SIZE, live), live)

    def test_probe_spans_detects_overflow_instead_of_returning_a_truncated_set(self):
        spans = [ByteSpan(i, b'x', TAG) for i in range(128)]
        self.assertEqual(self.cache.put(SHA, SIZE, spans), 'stored')
        self.assertEqual(self.cache.probe_spans(SHA, SIZE), spans)
        with closing(self.cache.connect()) as db, db:
            db.execute('''INSERT INTO spans SELECT key,128,data,checksum,etag,created
                          FROM spans WHERE start=0''')
        self.assertEqual(self.cache.probe_spans(SHA, SIZE), [])
        live = [ByteSpan(0, b'live', TAG)]
        self.assertEqual(self.cache.probe_spans(SHA, SIZE, live), live)

    def test_mixed_validators_only_allowed_for_local_probe_seeds(self):
        untagged = (0, b'head', '')
        spans = [untagged, (SIZE-4, b'tail', TAG)]
        self.assertIsNone(self.cache.put(SHA, SIZE, spans))
        self.assertIsNone(self.cache.validated_spans(SIZE, spans))
        self.assertEqual(json.loads(Probe._encode({}, spans))['SeedTag'], TAG)
        conflicting = [(0, b'head', '"other"'), (SIZE-8, b'abcd', ''), spans[-1]]
        self.assertIsNone(self.cache.validated_spans(SIZE, conflicting, for_probe=True))
        with self.assertRaises(ValueError):
            Probe._encode({}, conflicting)
        self.cache.put(SHA, SIZE, [untagged])
        live = [(0, b'he', TAG)]
        self.assertEqual(self.cache.probe_spans(SHA, SIZE, live), [*live, (2, b'ad', '')])

    def test_corruption_stale_eviction_and_no_invalid_ranges(self):
        c = self.cache
        c.bind(URL, SHA, SIZE, native=True)
        for spans in ([(0,b'data', TAG),(2,b'other',TAG)], [(0,b'x','"tag"\r\nbad')],
                      [(SIZE,b'data',TAG)], [(1<<20,b'data',TAG)]):
            c.put(SHA,SIZE,spans)
        self.assertIsNone(c.read(SIG,0,1))
        with patch('app.playback_ranges.LIMIT', 5):
            c.put(SHA,SIZE,[(0,b'good',TAG)])
            c.put((3,'a'*40),SIZE,[(0,b'data',TAG)])
            self.assertIsNone(c.read(SIG,0,1))
        c.put(SHA,SIZE,[(0,b'good',TAG)])
        with closing(sqlite3.connect(c.path)) as db, db:
            db.execute('UPDATE spans SET data=?',(b'bad!',))
        self.assertIsNone(c.read(SIG,0,4))
        c.put(SHA,SIZE,[(0,b'data',TAG)])
        with patch('app.playback_ranges.time.time', return_value=time.time()+365*86400):
            self.assertEqual(c.read(SIG,0,4), (b'data', SIZE, TAG))

    def test_upgrade_keeps_legacy_spans_and_separates_layout_clear(self):
        c = self.cache
        c.put(SHA, SIZE, [(0,b'head',TAG),(SIZE-4,b'tail',TAG)])
        c.bind(URL, SHA, SIZE, native=True)
        hint = f'{SIZE}:57568416:57561512:0'
        self.assertTrue(c.remember_layout(SIG,hint,TAG))
        with closing(c.connect()) as db, db:
            db.execute('UPDATE spans SET created=1')
            db.execute('UPDATE mkv_layouts SET created=1')
            db.execute('CREATE VIEW IF NOT EXISTS om_startup_v2 AS SELECT 0 AS expires_at')
        c = PlaybackRanges(c.path)
        c.bind(URL,SHA,SIZE,native=True)
        self.assertEqual(c.read(SIG,0,4)[0], b'head')
        self.assertEqual(c.layout(SIG), (hint, TAG))
        self.assertEqual(c.summary()['bytes'],8)
        c.clear('spans')
        c.bind(URL,SHA,SIZE,native=True)
        self.assertIsNone(c.read(SIG,0,4))
        self.assertEqual(c.layout(SIG), (hint,TAG))
        c.put(SHA,SIZE,[(0,b'new',TAG)])
        c.clear('layouts')
        c.bind(URL,SHA,SIZE,native=True)
        self.assertIsNone(c.layout(SIG))
        self.assertEqual(c.read(SIG,0,3)[0], b'new')

    def test_lru_on_verified_reads_and_whole_file_eviction(self):
        c = self.cache
        b, d = (3,'b'*40), (3,'d'*40)
        with patch('app.playback_ranges.LIMIT', 8):
            c.put(SHA,SIZE,[(0,b'ab',TAG),(SIZE-2,b'cd',TAG)])
            c.put(b,SIZE,[(0,b'BBBB',TAG)])
            c.bind(URL,SHA,SIZE,native=True)
            self.assertEqual(c.read(SIG,0,2)[0], b'ab')
            c.bind(URL,b,SIZE,native=True)
            self.assertIsNone(c.read(SIG,0,2,'"invalid"'))
            c = PlaybackRanges(c.path)
            c.put(d,SIZE,[(0,b'DDDD',TAG)])
            self.assertEqual({key[0] for key in c.catalog()}, {SHA[1],d[1]})
            self.assertEqual(c.summary()['bytes'],8)
            self.assertEqual(c.put(SHA,SIZE,[(0,b'oversized',TAG)]), 'full')
            self.assertEqual(c.summary()['bytes'],8)
            c.bind(URL,SHA,SIZE,native=True)
            self.assertEqual(c.read(SIG,SIZE-2,2)[0],b'cd')

    def test_resize_unlimited_persisted_and_confirm_before_eviction(self):
        c = self.cache
        c.configure(0)
        c = PlaybackRanges(c.path)
        self.assertEqual(c.summary()['capacity'],0)
        with patch('app.playback_ranges.LIMIT', 1):
            for i in (0,1):
                self.assertEqual(c.put(SHA,SIZE+i,[(0,bytes(256*1024),TAG),
                                  (SIZE+i-524288,bytes(524288),TAG)],fill_only=True), 'stored')
        with self.assertRaises(ValueError):
            c.configure(1)
        self.assertEqual(c.summary()['files'],2)
        self.assertEqual(c.summary()['capacity'],0)
        c.configure(1, confirm=True)
        self.assertEqual(c.summary()['files'],1)
        self.assertEqual(next(iter(c.catalog()))[2],SIZE+1)
        self.assertEqual(PlaybackRanges(c.path).summary()['capacity'],1<<20)


    def test_cluster_window_requires_known_layout_and_matching_bytes(self):
        start = 57_568_416
        layout = dict(attachmentOffset=6896, attachmentBytes=57_561_512, attachmentEnd=start, clusterOffset=start)
        cluster = b'\x1f\x43\xb6\x75' + bytes(512)
        spans = [(0, b'head', TAG), (start, cluster, TAG), (SIZE-8, bytes(8), TAG)]
        c = self.cache
        c.bind(URL, SHA, SIZE, native=True)
        for bad in (None, {**layout, 'clusterOffset': start+1}, {**layout, 'attachmentBytes': 11},
                    {**layout, 'clusterOffset': True}, {**layout, 'attachmentOffset': -1}):
            c.put(SHA, SIZE, spans, layout=bad)
            self.assertIsNone(c.read(SIG, start, 4))
        c.put(SHA, SIZE, [(start, b'not a cluster', TAG)], layout=layout)
        self.assertIsNone(c.read(SIG, start, 4))
        c.put(SHA, SIZE, spans, layout=layout)
        self.assertEqual(c.read(SIG, start, 4), (cluster[:4], SIZE, TAG))
        self.assertIsNone(c.read(SIG, start-1, 10))
        row = c.catalog()[SHA[1], SHA[0], SIZE]
        self.assertEqual((row['head_bytes'], row['cluster_bytes'], row['tail_bytes']), (4, len(cluster), 8))


def tiny_mp4():
    # One audio sample with a tail moov, built locally for an offline HTTP Range test.
    def atom(kind, data):
        return struct.pack('>I4s', len(data)+8, kind.encode()) + data

    def words(*items):
        return struct.pack('>'+'I'*len(items), *items)

    ftyp = atom('ftyp', b'isom'+words(512)+b'isomiso2mp41')
    mdat = atom('mdat', b'\0'*(512*1024))
    matrix = words(65536,0,0,0,65536,0,0,0,1<<30)
    mvhd = atom('mvhd',words(0,0,0,1000,1000,65536,1<<24,0,0)+matrix+bytes(24)+words(2))
    tkhd = atom('tkhd',words(3,0,0,1,0,1000,0,0,0,1<<24)+matrix+words(0,0))
    mdhd = atom('mdhd',words(0,0,0,48000,48000,0x55c40000))
    hdlr = atom('hdlr',words(0,0)+b'soun'+bytes(12)+b'Audio\0')
    sample = atom('sowt',words(0,1,0,0,0x20010,0,48000<<16))
    stbl = atom('stbl',atom('stsd',words(0,1)+sample)+atom('stts',words(0,1,1,48000))+
                atom('stsc',words(0,1,1,1,1))+atom('stsz',words(0,4,1))+atom('stco',words(0,1,len(ftyp)+8)))
    dinf = atom('dinf',atom('dref',words(0,1)+atom('url ',words(1))))
    minf = atom('minf',atom('smhd',words(0,0))+dinf+stbl)
    trak = atom('trak',tkhd+atom('mdia',mdhd+hdlr+minf))
    return ftyp+mdat+atom('moov',mvhd+trak)


class SparseMKV:
    """Serve MKV headers without allocating the attachment body."""
    def __init__(self, attachment_bytes=57_561_512):
        def el(tag, payload):
            return bytes.fromhex(tag) + struct.pack('>I', 0x10000000 | len(payload)) + payload
        ebml = el('1a45dfa3', el('4282', b'matroska') + el('4287', b'\x04') + el('4285', b'\x02'))
        info = el('1549a966', el('2ad7b1', bytes.fromhex('0f4240')) + el('4489', struct.pack('>d', 90000)))
        track = el('d7', b'\x01') + el('73c5', b'\x01') + el('83', b'\x01') + el('86', b'V_VP9')
        video = el('b0', bytes.fromhex('0780')) + el('ba', bytes.fromhex('0438'))
        tracks = el('1654ae6b', el('ae', track + el('e0', video)))
        head = ebml + bytes.fromhex('1853806701ffffffffffffff') + el('114d9b74', b'') + info + tracks
        attachment = bytes.fromhex('1941a469') + struct.pack('>I', 0x10000000 | attachment_bytes)
        cluster = bytes.fromhex('1f43b67501ffffffffffffff') + el('e7', b'\0')
        self.offset = len(head)
        self.first = len(head) + len(attachment) + attachment_bytes
        self.chunks = [(0, head + attachment), (self.first, cluster)]

    def __len__(self):
        return max(SIZE, self.first + (24 << 20))

    def __getitem__(self, span):
        data = bytearray(span.stop - span.start)
        for pos, chunk in self.chunks:
            lo, hi = max(span.start, pos), min(span.stop, pos+len(chunk))
            if lo < hi:
                data[lo-span.start:hi-span.start] = chunk[lo-pos:hi-pos]
        return data


class ProbePacketTests(unittest.IsolatedAsyncioTestCase):
    async def receive(self, count, **extra):
        stream = asyncio.StreamReader()
        for i in range(count):
            packet = {'packet': 'range', 'start': i, 'length': 1}
            stream.feed_data(json.dumps(packet).encode() + b'\nx')
        stream.feed_data(json.dumps(dict(state='ok', bytes=count, **extra)).encode() + b'\n')
        stream.feed_eof()
        return await Probe._receive(SimpleNamespace(stdout=stream),
                                    dict(Size=SIZE, Budget=256, ExportRanges=True, AnalyzeLayout=True))

    async def test_span_count_boundary_and_local_payload_separation(self):
        result = await self.receive(128)
        self.assertIsNotNone(result.analysis)
        self.assertEqual(json.loads(json.dumps(result.metadata)), {'state': 'ok', 'bytes': 128})
        self.assertEqual(len(result.spans), 128)
        self.assertEqual(PlaybackRanges.validated_spans(SIZE, result.spans),
                         [ByteSpan(i, b'x', '') for i in range(128)])
        self.assertIsNone(PlaybackRanges.validated_spans(SIZE, (*result.spans, ByteSpan(128, b'x', ''))))
        with self.assertRaises(ValueError):
            await self.receive(129)

    async def test_metadata_cannot_supply_private_fields(self):
        for name in ('_startup', '_analysis'):
            with self.subTest(name=name), self.assertRaises(ValueError):
                await self.receive(0, **{name: 'local'})


@unittest.skipUnless(Probe.available(), 'packaged OneMedia worker required')
class ProbeProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def probe_server(self, data, suffix, *, etag_for=None):
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                start,end = map(int,self.headers['Range'][6:].split('-'))
                requests.append((start,end))
                if len(requests) == 1:
                    self.send_error(503)
                    return
                self.send_response(206)
                self.send_header('Content-Range',f'bytes {start}-{end}/{len(data)}')
                self.send_header('Content-Length', str(end-start+1))
                self.send_header('ETag', etag_for(start) if etag_for else TAG)
                self.end_headers()
                self.wfile.write(data[start:end+1])

        server = ThreadingHTTPServer(('127.0.0.1',0),Handler)
        threading.Thread(target=server.serve_forever,daemon=True).start()
        self.addCleanup(server.server_close)
        self.addAsyncCleanup(asyncio.to_thread,server.shutdown)
        probe = Probe()
        self.addAsyncCleanup(probe.close)
        process = await probe._ensure_worker()
        payload = {'Url':f'http://127.0.0.1:{server.server_port}/fixture.{suffix}','Size':len(data),'Budget':len(data),
                   'Headers':{}, 'Pace':True, 'ExportRanges':True}
        return requests, process, payload

    @staticmethod
    def chapter_sample(*, padding_before=False):
        from tests.test_p2 import el
        sample = SparseMKV()
        padding = bytes(2 << 20)
        chapter = el('b6', el('73c4', b'\x01') + el('91', b'\0') +
                     el('80', el('85', b'Intro') + el('437c', b'eng')))
        lead = el('1941a469', padding) if padding_before else b''
        chapters = el('1043a770', el('45b9', chapter) + (b'' if padding_before else el('ec', padding)))
        return sample.chunks[0][1][:sample.offset] + lead + chapters + sample.chunks[1][1]

    async def test_untagged_seed_rejects_changed_strong_etag_across_downloads(self):
        data = self.chapter_sample(padding_before=True)
        requests, process, link = await self.probe_server(
            data, 'mkv', etag_for=lambda start: TAG if start < 1 << 20 else '"object-2"')
        payload = dict(link, Url=None, AnalyzeLayout=True)
        seed = data[:16384]
        with patch('app.strm_metadata.wait_guangya_send') as gate:
            process.stdin.write(Probe._encode(payload, [(0, seed, '')]))
            await process.stdin.drain()
            result = await asyncio.wait_for(Probe._receive(
                process, payload, resolve=AsyncMock(return_value=link), seeded=len(seed)), 10)
        self.assertEqual(gate.await_count, len(requests))
        self.assertGreater(requests[-1][0], 1 << 20)
        self.assertEqual(result.metadata['state'], 'failed')
        self.assertEqual(result.metadata['errorKind'], 'changed')
        self.assertEqual(result.metadata['bytes'], 16384)
        self.assertNotIn('chapters', result.metadata)
        self.assertFalse(result.spans)

    async def test_local_chapters_are_independent_of_download_budget(self):
        data = self.chapter_sample()
        key = (2, hashlib.sha1(data).hexdigest())
        requests, process, link = await self.probe_server(data, 'mkv')
        for budget in (1, 5):
            payload = dict(link, Url=None, AnalyzeLayout=True, Budget=budget << 20)
            process.stdin.write(Probe._encode(payload, [(0, data, TAG)]))
            await process.stdin.drain()
            result = await asyncio.wait_for(Probe._receive(process, payload, key, seeded=len(data)), 10)
            self.assertEqual(result.metadata['bytes'], 0)
            self.assertEqual(result.metadata['chapters'], [{'startTicks': 0, 'title': 'Intro'}])
            self.assertFalse(result.metadata['metadataIncomplete'])
        self.assertEqual(requests, [])

    async def test_complete_worker_sends_one_copy_and_preserves_fallback_ranges(self):
        # A large Chapters element makes the real demuxer cover the entire
        # object under its normal budget. No fonts means no P2 rewrite.
        sample = SparseMKV()
        chapter = bytes.fromhex('1043a77010200000') + bytes(2 << 20)
        data = sample.chunks[0][1][:sample.offset] + chapter + sample.chunks[1][1]
        reads, process, payload = await self.probe_server(data, 'mkv')
        key = (2, hashlib.sha1(data).hexdigest())
        original = process.stdout.readline
        packets = []

        async def record_packet():
            line = await original()
            packet = json.loads(line).get('packet')
            if packet in ('complete', 'range'):
                packets.append(packet)
            return line

        runs = []
        for analyze in (False, True):
            reads.clear()
            packets.clear()
            payload['AnalyzeLayout'] = analyze
            with patch('app.strm_metadata.wait_guangya_send') as gate, patch.object(process.stdout, 'readline', record_packet):
                process.stdin.write((json.dumps(payload)+'\n').encode())
                await process.stdin.drain()
                result = await asyncio.wait_for(Probe._receive(process, payload, key), 10)
            self.assertEqual(result.metadata['state'], 'ok')
            self.assertEqual(gate.await_count, len(reads))
            self.assertEqual(result.metadata['bytes'], len(data))
            self.assertTrue(all(tag == TAG for _, _, tag in result.spans))
            self.assertEqual(b''.join(block for _, block, _ in result.spans), data)
            runs.append(reads.copy())
        self.assertEqual(runs[0], runs[1])
        self.assertEqual(packets, ['complete'])
        self.assertIsNone(result.analysis.prefix)

    async def test_worker_verifies_complete_mkv_when_seeds_cover_bytes_beyond_budget(self):
        from tests.test_p2 import movie

        # One referenced font and a large unreferenced font. The whole MKV fits
        # in the local seed allowance, but exceeds each download budget below.
        data = movie(padding=(2 << 20) + 8192)
        reads, process, link = await self.probe_server(data, 'mkv')
        key = (2, hashlib.sha1(data).hexdigest())
        for gap, budget in ((16 << 10, 16 << 10), (16 << 10, 1 << 20), (0, 1 << 20)):
            with self.subTest(gap=gap, budget=budget):
                reads.clear()
                payload = dict(link, Url=None, Budget=budget, AnalyzeLayout=True)
                resolve = AsyncMock(return_value=link)
                with patch('app.strm_metadata.wait_guangya_send') as gate:
                    process.stdin.write(Probe._encode(payload, [(gap, data[gap:], TAG)]))
                    await process.stdin.drain()
                    result = await asyncio.wait_for(Probe._receive(
                        process, payload, key, resolve=resolve, seeded=len(data) - gap), 10)
                self.assertEqual(result.metadata['state'], 'ok')
                self.assertEqual(result.metadata['bytes'], gap)
                # The loopback fixture deliberately returns a 503 on the first request.
                self.assertEqual(reads, [(0, gap - 1)] * 2 if gap else [])
                self.assertEqual(gate.await_count, len(reads))
                self.assertEqual(resolve.await_count, int(gap > 0))
                self.assertEqual(result.analysis.info['reason'], 'verified')
                self.assertTrue(result.analysis.prefix)

    async def test_worker_prefers_actual_end_when_export_exceeds_budget(self):
        sample = SparseMKV()
        # A skipped Void creates a hole before Chapters in the sparse variant.
        chapter = bytes.fromhex('1043a77010300000') + bytes(3 << 20)
        end = sample.chunks[1][1] + bytes.fromhex('1c53bb6b10000004') + b'demo'
        for gap in (b'', bytes.fromhex('ec10100000') + bytes(1 << 20)):
            with self.subTest(sparse=bool(gap)):
                data = sample.chunks[0][1][:sample.offset] + gap + chapter + end
                key = (2, hashlib.sha1(data).hexdigest())
                reads, process, payload = await self.probe_server(data, 'mkv')
                runs = []
                for analyze in (False, True):
                    reads.clear()
                    payload['AnalyzeLayout'] = analyze
                    with patch('app.strm_metadata.wait_guangya_send') as gate:
                        process.stdin.write((json.dumps(payload)+'\n').encode())
                        await process.stdin.drain()
                        result = await asyncio.wait_for(Probe._receive(process, payload, key), 10)
                    self.assertEqual(result.metadata['state'], 'ok')
                    self.assertEqual(gate.await_count, len(reads))
                    self.assertEqual(result.metadata['bytes'] < len(data), bool(gap))
                    spans = result.spans
                    self.assertEqual(sum(len(block) for _, block, _ in spans), 2304 << 10)
                    self.assertEqual(spans[-1][0]+len(spans[-1][1]), len(data))
                    self.assertTrue(b''.join(block for _, block, _ in spans).endswith(end))
                    last = 0
                    for start, block, tag in spans:
                        self.assertGreaterEqual(start, last)
                        last = start + len(block)
                        self.assertEqual((block, tag), (data[start:last], TAG))
                    runs.append((reads.copy(), b''.join(block for _, block, _ in spans)))
                self.assertEqual(runs[0], runs[1])

    async def test_real_mkv_probe_skips_attachment_and_exports_first_cluster(self):
        data = SparseMKV()
        reads, process, payload = await self.probe_server(data, 'mkv')
        payload['Budget'] = 256*1024
        with patch('app.strm_metadata.wait_guangya_send') as gate:
            process.stdin.write((json.dumps(payload)+'\n').encode())
            await process.stdin.drain()
            result = await asyncio.wait_for(Probe._receive(process, payload), 10)
        self.assertEqual(result.metadata['state'], 'ok', result.metadata.get('errorKind'))
        self.assertEqual(gate.await_count, len(reads))
        self.assertEqual(result.metadata['mkvLayout'], dict(attachmentOffset=data.offset, attachmentEnd=data.first,
                                                  attachmentBytes=57_561_512, clusterOffset=data.first))
        self.assertTrue(all(end < 256*1024 or start >= data.first for start, end in reads))
        self.assertTrue(any(start == data.first and segment.startswith(data.chunks[1][1])
                            for start, segment, _ in result.spans))

    async def test_large_mkv_layout_reuses_identical_onemedia_requests(self):
        for size in (60 << 20, 100 << 20, (100 << 20)+1, 128 << 20):
            data = SparseMKV(size)
            reads, process, payload = await self.probe_server(data, 'mkv')
            payload['Budget'] = 256 * 1024
            runs = []
            for analyze in (False, True):
                reads.clear()
                payload['AnalyzeLayout'] = analyze
                with patch('app.strm_metadata.wait_guangya_send') as gate:
                    process.stdin.write((json.dumps(payload)+'\n').encode())
                    await process.stdin.drain()
                    result = await asyncio.wait_for(Probe._receive(process, payload), 10)
                self.assertEqual(result.metadata['state'], 'ok')
                self.assertEqual(gate.await_count, len(reads))
                self.assertTrue(all(end < 256*1024 or start >= data.first for start,end in reads))
                runs.append((list(reads), result.metadata['bytes']))
            self.assertEqual(runs[0], runs[1])
            analysis = result.analysis
            self.assertEqual(analysis.info['attachmentBytes'], size)
            self.assertEqual(analysis.info['clusterOffset'], data.first)
            self.assertEqual(analysis.info['state'], 'unverified')
            self.assertIsNone(analysis.prefix)

    async def test_non_mkv_layout_without_startup_export(self):
        reads, process, payload = await self.probe_server(tiny_mp4(), 'mp4')
        payload.update(ExportRanges=False, AnalyzeLayout=True)
        with patch('app.strm_metadata.wait_guangya_send') as gate:
            process.stdin.write((json.dumps(payload)+'\n').encode())
            await process.stdin.drain()
            result = await asyncio.wait_for(Probe._receive(process, payload), 10)
        self.assertEqual(gate.await_count, len(reads))
        self.assertEqual(result.analysis.info['format'], 'ISO BMFF')
        self.assertIsNone(result.analysis.prefix)
        self.assertFalse(result.spans)

    async def test_real_probe_two_jobs_raw_bytes_and_shared_slots(self):
        data = tiny_mp4()
        requests, process, payload = await self.probe_server(data, 'mp4')
        with patch('app.strm_metadata.wait_guangya_send') as gate:
            for _ in range(2):
                process.stdin.write((json.dumps(payload)+'\n').encode())
                await process.stdin.drain()
                out = await asyncio.wait_for(Probe._receive(process,payload),10)
                self.assertEqual(out.metadata['state'],'ok',out.metadata.get('errorKind'))
                self.assertTrue(out.metadata['tracks'])
                self.assertTrue(out.spans)
                self.assertEqual(out.metadata['bytes'],sum(len(d) for _,d,_ in out.spans))
                for start,chunk,etag in out.spans:
                    self.assertEqual(chunk,data[start:start+len(chunk)])
                    self.assertEqual(etag,TAG)
            self.assertEqual(gate.await_count,len(requests))
            self.assertGreater(len(requests),2)

    async def test_local_cluster_outside_tail_avoids_signing_and_download(self):
        data = SparseMKV()
        layout = dict(attachmentOffset=data.offset, attachmentEnd=data.first,
                      attachmentBytes=57_561_512, clusterOffset=data.first)
        parts = [ByteSpan(0, bytes(data[0:262144]), TAG),
                 ByteSpan(data.first, bytes(data[data.first:data.first+32768]), TAG)]
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root) / 'cache.db')
            self.assertEqual(cache.put(SHA, len(data), parts, layout=layout), 'stored')
            spans = cache.probe_spans(SHA, len(data), parts[:1])
            self.assertEqual(spans, parts)
            cache.clear('layouts')
            self.assertEqual(cache.probe_spans(SHA, len(data)), parts[:1])
        requests, process, link = await self.probe_server(data, 'mkv')
        probe = Probe()
        probe._ensure_worker = AsyncMock(return_value=process)
        drive = SimpleNamespace(uses_guangya=lambda path: True, download_link=AsyncMock())
        entry = SimpleNamespace(path='/test.mkv', size=len(data), optical_hash=SHA)
        with patch('app.strm_metadata.wait_guangya_send') as gate, patch.object(probe, 'request', return_value=link):
            result = await probe.read(drive, entry, 1, spans=spans, export_ranges=True)
        self.assertEqual((result.metadata['state'], result.metadata['bytes'], requests), ('ok', 0, []))
        drive.download_link.assert_not_awaited()
        gate.assert_not_awaited()

    async def test_real_probe_reuses_p2_windows_without_downloading_or_signing(self):
        from tests.test_p2 import el, movie

        # The original Cluster is outside the normal 16 MiB tail window.
        data = movie(padding=3 << 20, extra=el('ec', bytes(18 << 20)) + el('1c53bb6b', bytes(4096)))
        key = (2, hashlib.sha1(data).hexdigest())
        proof, head = complete_probe(data, key, TAG, None)
        with tempfile.TemporaryDirectory() as root:
            cache = PlaybackRanges(Path(root) / 'cache.db')
            cache.store_probe(key, len(data), proof, head, None)
            spans = cache.probe_spans(key, len(data))
        self.assertEqual({tag for _, _, tag in spans}, {TAG, ''})
        requests, process, link = await self.probe_server(data, 'mkv')
        probe = Probe()
        probe._ensure_worker = AsyncMock(return_value=process)
        drive = SimpleNamespace(uses_guangya=lambda path: True, download_link=AsyncMock())
        entry = SimpleNamespace(path='/test.mkv', size=len(data), optical_hash=key)
        with patch('app.strm_metadata.wait_guangya_send') as gate, patch.object(probe, 'request', return_value=link):
            cold = await probe.read(drive, entry, 5, export_ranges=True)
            self.assertEqual(cold.metadata['state'], 'ok')
            self.assertGreater(cold.metadata['bytes'], 0)
            self.assertTrue(requests)
            requests.clear()
            drive.download_link.reset_mock()
            gate.reset_mock()
            warm = await probe.read(drive, entry, 5, spans=spans, export_ranges=True)
            self.assertEqual((warm.metadata['state'], requests, warm.metadata['bytes']), ('ok', [], 0))
            drive.download_link.assert_not_awaited()
            gate.assert_not_awaited()
        self.assertTrue(warm.metadata['tracks'])
        for field in ('container', 'ticks', 'tracks', 'chapters'):
            self.assertEqual(warm.metadata.get(field), cold.metadata.get(field), field)

    async def test_real_probe_preserves_untagged_seed_on_export(self):
        data = tiny_mp4()
        requests, process, _ = await self.probe_server(data, 'mp4')
        probe = Probe()
        probe._ensure_worker = AsyncMock(return_value=process)
        drive = SimpleNamespace(uses_guangya=lambda path: True, download_link=AsyncMock())
        entry = SimpleNamespace(path='/test.mp4', size=len(data), optical_hash=SHA)
        spans = [(0, data[:256 << 10], TAG), (len(data)-16384, data[-16384:], '')]
        result = await probe.read(drive, entry, 5, spans=spans, export_ranges=True)
        self.assertEqual((requests, result.metadata['bytes']), ([], 0))
        drive.download_link.assert_not_awaited()
        self.assertEqual([tag for _, _, tag in result.spans], [TAG, ''])

    async def test_real_probe_local_then_lazy_gap_with_paced_retries(self):
        data = tiny_mp4()
        requests, process, link = await self.probe_server(data, 'mp4')
        payload = dict(link, Url=None, AnalyzeLayout=True)
        head = (0, data[:256 << 10], TAG)
        tail = (len(data)-16384, data[-16384:], TAG)
        resolve = AsyncMock(return_value=link)
        results = []
        with patch('app.strm_metadata.wait_guangya_send') as gate:
            for spans in ((head, tail), (head,)):
                process.stdin.write(Probe._encode(payload, spans))
                await process.stdin.drain()
                result = await asyncio.wait_for(Probe._receive(
                    process, payload, resolve=resolve, background=True, seeded=sum(len(x[1]) for x in spans)), 10)
                self.assertEqual(result.metadata['state'], 'ok')
                results.append(result)
                if len(spans) == 2:
                    self.assertEqual((requests, result.metadata['bytes'], gate.await_count, resolve.await_count), ([], 0, 0, 0))
            self.assertEqual(results[0].metadata['tracks'], results[1].metadata['tracks'])
            self.assertGreaterEqual(len(requests), 2)
            self.assertTrue(all(start >= len(head[1]) for start, _ in requests))
            self.assertEqual(gate.await_count, len(requests))
            self.assertTrue(all(c.args == ('prefetch',) for c in gate.await_args_list))
            resolve.assert_awaited_once()
