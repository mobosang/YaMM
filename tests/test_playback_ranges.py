import asyncio
from contextlib import closing
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import sqlite3
import struct
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

from app.playback_ranges import PlaybackRanges
from app.strm_metadata import Probe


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


@unittest.skipUnless(Probe.available(), 'packaged OneMedia worker required')
class ProbeProtocolTests(unittest.IsolatedAsyncioTestCase):
    async def probe_server(self, data, suffix):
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
                self.send_header('ETag',TAG)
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

    async def test_real_mkv_probe_skips_attachment_and_exports_first_cluster(self):
        data = SparseMKV()
        reads, process, payload = await self.probe_server(data, 'mkv')
        payload['Budget'] = 256*1024
        with patch('app.strm_metadata.wait_guangya_send') as gate:
            process.stdin.write((json.dumps(payload)+'\n').encode())
            await process.stdin.drain()
            result = await asyncio.wait_for(Probe._receive(process, payload), 10)
        self.assertEqual(result['state'], 'ok', result.get('errorKind'))
        self.assertEqual(gate.await_count, len(reads))
        self.assertEqual(result['mkvLayout'], dict(attachmentOffset=data.offset, attachmentEnd=data.first,
                                                  attachmentBytes=57_561_512, clusterOffset=data.first))
        self.assertTrue(all(end < 256*1024 or start >= data.first for start, end in reads))
        self.assertTrue(any(start == data.first and segment.startswith(data.chunks[1][1])
                            for start, segment, _ in result['_startup']))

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
                self.assertEqual(result['state'], 'ok')
                self.assertEqual(gate.await_count, len(reads))
                self.assertTrue(all(end < 256*1024 or start >= data.first for start,end in reads))
                runs.append((list(reads), result['bytes']))
            self.assertEqual(runs[0], runs[1])
            analysis = result['_analysis']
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
        self.assertEqual(result['_analysis'].info['format'], 'ISO BMFF')
        self.assertIsNone(result['_analysis'].prefix)
        self.assertNotIn('_startup', result)

    async def test_real_probe_two_jobs_raw_bytes_and_shared_slots(self):
        data = tiny_mp4()
        requests, process, payload = await self.probe_server(data, 'mp4')
        with patch('app.strm_metadata.wait_guangya_send') as gate:
            for _ in range(2):
                process.stdin.write((json.dumps(payload)+'\n').encode())
                await process.stdin.drain()
                out = await asyncio.wait_for(Probe._receive(process,payload),10)
                self.assertEqual(out['state'],'ok',out.get('errorKind'))
                self.assertTrue(out['tracks'])
                self.assertTrue(out['_startup'])
                self.assertEqual(out['bytes'],sum(len(d) for _,d,_ in out['_startup']))
                for start,chunk,etag in out['_startup']:
                    self.assertEqual(chunk,data[start:start+len(chunk)])
                    self.assertEqual(etag,TAG)
            self.assertEqual(gate.await_count,len(requests))
            self.assertGreater(len(requests),2)
