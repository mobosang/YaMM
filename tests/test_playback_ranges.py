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
        with patch('app.playback_ranges.time.time', return_value=time.time()+8*86400):
            self.assertIsNone(c.read(SIG,0,4))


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


class ProbeProtocolTests(unittest.IsolatedAsyncioTestCase):
    @unittest.skipUnless(Probe.available(), 'packaged OneMedia worker required')
    async def test_real_probe_two_jobs_raw_bytes_and_shared_slots(self):
        data = tiny_mp4()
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
        payload = {'Url':f'http://127.0.0.1:{server.server_port}/fixture.mp4','Size':len(data),'Budget':len(data),
                   'Headers':{}, 'Pace':True, 'ExportRanges':True}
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
