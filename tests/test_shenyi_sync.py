import asyncio
from dataclasses import replace
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import patch

import httpx

from app.om_cache import OMCache
from app.om_center import OMCenter
from app.om_remote import OMRemote
from app.shenyi_source import Source, Unmatched
from app.shenyi_sync import ShenyiSync
from app.shenyi_admin import retry, ShenyiAction
from test_om_media import sample, encoded, FP, KEY
import test_om_remote

REL = '1/电视剧/第1集.strm'
PARENT = '/115open(123)/media/电视剧'


class ShenyiTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = Path(tmp.name).resolve()
        self.cache = OMCache(base / 'om')
        self.addCleanup(self.cache.close)
        self.source = Source(base / 'strm', base / 'cd2.db', base / 'tidy.db')
        self.ptr = self.source.root / REL
        self.ptr.parent.mkdir(parents=True)
        self.json = self.ptr.with_name(self.ptr.stem + '-mediainfo.json')
        self.tidy = sqlite3.connect(self.source.tidy)
        self.addCleanup(self.tidy.close)
        self.tidy.execute('CREATE TABLE strm_assistant_organize_pool_items(id INTEGER PRIMARY KEY,dest_path,status)')
        self.cd2 = sqlite3.connect(self.source.cd2)
        self.addCleanup(self.cd2.close)
        self.cd2.executescript("""PRAGMA journal_mode=WAL;
            CREATE TABLE cached_item(id INTEGER PRIMARY KEY,path TEXT UNIQUE);
            CREATE TABLE files(parent_id,name,api_name,file_type,size,file_hash)""")
        with self.cd2:
            self.cd2.execute('INSERT INTO cached_item VALUES (1,?)', (PARENT,))
            self.cd2.execute("INSERT INTO files VALUES(1,'剧.mkv','115open',4,9000,?)",
                             (json.dumps({'Sha1': FP[1].upper()}),))
        self.calls = []
        self.reply = dict(resource=None, media_digest=None)
        self.code = 204
        self.peer = OMRemote(self.cache, 'http://om.local', 'x' * 32, transport=httpx.MockTransport(self.handle))
        self.addAsyncCleanup(self.peer.close)
        self.sync = ShenyiSync(self.cache, self.source)

    def handle(self, req):
        self.calls.append(req)
        self.assertEqual(req.url.host, 'om.local')
        self.assertEqual(dict(req.url.params), {'hash_type': '2', 'size': '9000', 'sha1': FP[1]})
        if req.method == 'GET':
            self.assertEqual(req.url.path, '/api/om-cache/lookup')
            self.assertEqual(req.headers['X-OM-Media'], '1')
            return httpx.Response(200, json=self.reply)
        self.assertEqual((req.method, req.url.path), ('PUT', '/api/om-cache/media'))
        self.assertNotIn(b'private', req.content)
        self.assertNotIn(b'secret', req.content)
        self.assertNotIn(b'115open', req.content)
        return httpx.Response(self.code, headers={'Retry-After': '60'})

    def emit(self, status='done'):
        self.ptr.write_text('/CloudNAS/CloudDrive' + PARENT + '/剧.mkv\n', encoding='utf8')
        self.json.write_bytes(encoded(sample()))
        with self.tidy:
            self.tidy.execute('INSERT INTO strm_assistant_organize_pool_items(dest_path,status) VALUES(?,?)',
                              ('/app/strm/' + REL, status))
        self.sync.poll_at = 0

    def job(self):
        return self.cache.db.execute('SELECT status,attempts,due FROM shenyi_jobs').fetchone()

    async def test_scan_failure_does_not_block_live_jobs(self):
        await self.sync.step()
        self.emit()
        self.sync.scan_at = 0
        with patch('app.shenyi_source.os.walk', side_effect=PermissionError) as walk:
            await self.sync.step()
            await self.sync.step()
            walk.assert_called_once()
        self.assertEqual(self.job()[0], 'uploaded')
        self.assertIsNone(self.sync.scan)
        self.assertGreater(self.sync.scan_at, time.time() + 290)
        self.assertTrue(self.sync.status()['issue'])

    async def test_partial_scan_preserves_readable_files(self):
        self.emit()
        def partial_walk(root, onerror, followlinks):
            onerror(PermissionError())
            yield self.json.parent, [], [self.json.name]

        with patch('app.shenyi_source.os.walk', partial_walk):
            pages = self.source.pages(0)
            self.assertEqual(next(pages)[0][0], REL)
            with self.assertRaises(OSError):
                next(pages)

    async def test_export_root_alias_still_rejects_nested_links(self):
        self.emit()
        alias = self.source.root.with_name('alias')
        try:
            alias.symlink_to(self.source.root, target_is_directory=True)
        except OSError as error:
            if getattr(error, 'winerror', None) == 1314:
                self.skipTest('symlink privilege required')
            raise
        source = replace(self.source, root=alias)
        self.assertEqual(source.candidate(REL)[0], FP)
        other = self.json.with_suffix('.other')
        self.json.rename(other)
        self.json.symlink_to(other)
        with self.assertRaises(ValueError):
            source.candidate(REL)

    async def test_manual_retry_after_event_cleanup(self):
        await self.sync.step()
        self.emit('running')
        await self.sync.step()
        self.assertFalse(self.calls)
        with self.tidy:
            self.tidy.execute('DELETE FROM strm_assistant_organize_pool_items')
        retry(self.sync, ShenyiAction(action='retry_all', revision='a'*32))
        await self.sync.step()
        self.assertEqual(self.job()[0], 'uploaded')

    async def make_batch(self, duplicate=False):
        self.sync.source = replace(self.source, backfill=True)
        await self.sync.step()
        jobs = []
        for i in range(5):
            name = f'{i}.mkv'
            digest = 'a' * 40 if duplicate else str(i+1)*40
            with self.cd2:
                self.cd2.execute("INSERT INTO files VALUES(1,?,'115open',4,9000,?)",
                                 (name, json.dumps({'Sha1': digest})))
            (self.source.root / f'{i}.strm').write_text(PARENT+'/'+name, encoding='utf8')
            (self.source.root / f'{i}-mediainfo.json').write_bytes(encoded(sample()))
            jobs.append((f'{i}.strm', '', int(i == 4), 0))
        with self.cache.db:
            self.sync.enqueue(jobs)

    async def test_identity_turn_at_low_rate_and_after_throttle(self):
        await self.make_batch()
        with self.cache.db:
            self.cache.db.execute("UPDATE shenyi_jobs SET status='uploaded' WHERE live=1")
        for rate in (1, 2, 3):
            self.sync.effective_rate = rate
            self.sync.media_batches = 3
            self.sync.last_start = 0
            with patch.object(self.sync, '_identity') as hint, patch.object(self.sync, '_process') as media:
                await self.sync.step()
                hint.assert_awaited_once()
                media.assert_not_awaited()
                self.assertEqual(self.sync.media_batches, 0)

    async def test_missing_tidy_preserves_hint_until_remount(self):
        await self.make_batch()
        with self.cache.db:
            self.cache.db.execute("UPDATE shenyi_jobs SET status='uploaded'")
        mounted = self.sync.source
        self.sync.source = replace(mounted, tidy=mounted.tidy.with_name('absent.db'))
        with patch.object(Source, 'candidates', side_effect=AssertionError('unexpected read')):
            await self.sync.step()
        self.assertEqual(self.cache.db.execute("SELECT sum(hint_attempts) FROM shenyi_jobs").fetchone()[0], 0)
        self.sync.source = mounted
        with patch.object(self.sync, '_identity') as hint:
            await self.sync.step()
            self.assertGreater(hint.await_count, 0)

    async def test_bounded_priority_and_pacing(self):
        await self.make_batch()
        starts = []
        ready = asyncio.Event()
        async def upload(fp, data):
            starts.append((fp[1][0], time.monotonic()))
            if len(starts) == 4:
                ready.set()
            await asyncio.wait_for(ready.wait(), 4)
            return 'uploaded'
        with patch.object(self.peer, 'sync_shenyi', upload):
            await asyncio.gather(self.sync.step(), self.sync.step())
        self.assertEqual([k for k, _ in starts], list('51234'))
        self.assertGreaterEqual(starts[-1][1] - starts[0][1], .47)
        self.assertGreater(self.sync.throughput(), 0)

    async def test_batch_dedup_and_cancellation_resume(self):
        await self.make_batch(duplicate=True)
        entered = asyncio.Event()
        async def blocked(*args):
            entered.set()
            await asyncio.sleep(60)
        with patch.object(self.peer, 'sync_shenyi', blocked):
            task = asyncio.create_task(self.sync.step())
            await asyncio.wait_for(entered.wait(), 3)
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.sync.refresh()
        self.assertEqual(self.sync.counts, {'pending': 5})
        restarted = ShenyiSync(self.cache, self.sync.source)
        for _ in range(5):
            await restarted.step()
        restarted.refresh()
        self.assertEqual(restarted.counts, {'uploaded': 1, 'duplicate': 4})
        self.assertEqual(len(self.calls), 2)

    async def test_batch_retry_after_blocks_remaining_starts(self):
        await self.make_batch()
        async def throttle(*args):
            self.peer._throttle('upload', 60)
            return 'retry'
        with patch.object(self.peer, 'sync_shenyi', throttle):
            await self.sync.step()
        self.assertEqual(self.cache.db.execute('SELECT sum(attempts) FROM shenyi_jobs').fetchone()[0], 1)
        self.assertEqual(self.sync.effective_rate, 4)
        self.peer.limited_until.clear()
        self.sync.recover_at = time.monotonic() - 1
        self.sync.adapt(self.peer)
        self.assertEqual(self.sync.effective_rate, 5)

    async def test_live_done_and_restart(self):
        await self.sync.step()
        self.emit()
        await self.sync.step()
        self.assertEqual(self.job()[0], 'uploaded')
        self.assertEqual(len(self.calls), 2)
        self.assertEqual(self.cache.lookup_mediainfo(*FP), self.calls[-1].content)
        self.assertIsNone(self.cache.lookup_resource(*FP))
        await ShenyiSync(self.cache, self.source).step()
        self.assertEqual(len(self.calls), 2)

    async def test_pending_incomplete_then_finished(self):
        await self.sync.step()
        self.emit('running')
        await self.sync.step()
        self.assertEqual(self.job()[0], 'pending')
        self.assertFalse(self.calls)
        with self.tidy:
            self.tidy.execute("UPDATE strm_assistant_organize_pool_items SET status='done'")
        self.json.write_bytes(b'[{')
        self.cache.db.execute('UPDATE shenyi_jobs SET due=0')
        await self.sync.step()
        self.assertFalse(self.calls)
        self.json.write_bytes(encoded(sample()))
        self.cache.db.execute('UPDATE shenyi_jobs SET due=0')
        await self.sync.step()
        self.assertEqual(self.job()[0], 'uploaded')

    async def test_history_opt_in_and_cloud_hit(self):
        self.emit()
        await self.sync.step()
        self.assertIsNone(self.job())
        self.reply['media_digest'] = 'b' * 64
        backfill = ShenyiSync(self.cache, replace(self.source, backfill=True))
        await backfill.step()
        self.assertEqual(self.job()[0], 'existing')
        self.assertEqual([req.method for req in self.calls], ['GET'])
        await ShenyiSync(self.cache, backfill.source).step()
        self.assertEqual(len(self.calls), 1)

    async def test_local_primary_untouched(self):
        await self.sync.step()
        self.emit()
        self.cache.put(KEY, 'movie.strm', dict(nfo=b'<movie/>', mediainfo=b'original'), incomplete=False)
        await self.sync.step()
        self.assertFalse(self.calls)
        self.assertEqual(self.cache.lookup_mediainfo(*FP), b'original')
        self.assertEqual(self.job()[0], 'protected')

    async def test_duplicate_file_and_primary_arriving_during_lookup(self):
        await self.sync.step()
        self.emit()
        await self.sync.step()
        self.emit()
        await self.sync.step()
        self.assertEqual(self.job()[0], 'duplicate')
        self.assertEqual(len(self.calls), 2)

        def primary_appeared(req):
            self.cache.put(KEY, 'movie.strm', dict(nfo=b'<movie/>', mediainfo=b'original'), incomplete=False)
            self.assertEqual(req.method, 'GET')
            return httpx.Response(200, json=self.reply)

        peer = OMRemote(self.cache, 'http://om.local', 'x' * 32, transport=httpx.MockTransport(primary_appeared))
        self.addAsyncCleanup(peer.close)
        self.emit()
        await ShenyiSync(self.cache, self.source).step()
        self.assertEqual(self.job()[0], 'protected')
        self.assertEqual(self.cache.lookup_mediainfo(*FP), b'original')

    async def test_legacy_server_never_receives_put(self):
        await self.sync.step()
        self.emit()
        self.reply = dict(resource=None)
        await self.sync.step()
        self.assertIsNone(self.cache.lookup_mediainfo(*FP))
        self.assertEqual(self.job()[0], 'pending')
        self.assertEqual([req.method for req in self.calls], ['GET'])

    async def test_no_replay_to_replacement_account(self):
        await self.sync.step()
        self.emit()
        self.code = 429
        await self.sync.step()
        self.assertEqual(self.job()[0], 'pending')
        self.cache.db.execute('UPDATE shenyi_jobs SET due=0')
        other = OMRemote(self.cache, 'http://om.local', 'b' * 32, transport=httpx.MockTransport(self.handle))
        self.addAsyncCleanup(other.close)
        await self.sync.step()
        self.assertEqual(len(self.calls), 2)

    async def test_rate_limit_persists_then_retry(self):
        await self.sync.step()
        self.emit()
        self.code = 429
        await self.sync.step()
        self.assertIsNone(self.cache.lookup_mediainfo(*FP))
        self.assertEqual(self.job()[0], 'pending')
        self.assertGreater(self.job()[2], time.time() + 50)
        restarted = ShenyiSync(self.cache, self.source)
        await restarted.step()
        self.assertEqual(len(self.calls), 2)
        self.code = 204
        self.peer.limited_until.clear()
        self.cache.db.execute('UPDATE shenyi_jobs SET due=0')
        await restarted.step()
        self.assertEqual(self.job()[0], 'uploaded')

    async def test_missing_hash_ambiguous_and_size_mismatch(self):
        self.emit()
        with self.cd2:
            self.cd2.execute('UPDATE files SET size=8000')
        with self.assertRaises(Unmatched):
            self.source.candidate(REL)
        with self.cd2:
            self.cd2.execute('UPDATE files SET size=9000')
            self.cd2.execute('INSERT INTO files SELECT * FROM files')
        with self.assertRaises(Unmatched):
            self.source.candidate(REL)
        with self.cd2:
            self.cd2.execute('DELETE FROM files WHERE rowid=2')
            self.cd2.execute("UPDATE files SET file_hash='{}'")
        with self.assertRaises(Unmatched):
            self.source.candidate(REL)
        self.assertFalse(self.calls)

    async def test_bad_paths_and_stale_pair(self):
        self.emit()
        for rel in ['../x.strm', '/a.strm', '1/../../b.strm', 'a.mkv']:
            with self.assertRaises(ValueError):
                self.source.candidate(rel)
        for path in ['/光鸭云盘/media/剧.mkv', 'https://cdn/file', '/115open/../x', '/115open/a\n/115open/b']:
            self.ptr.write_text(path, encoding='utf8')
            self.json.write_bytes(encoded(sample()))
            with self.assertRaises(ValueError):
                self.source.candidate(REL)
        self.emit()
        os.utime(self.json, (10, 10))
        with self.assertRaises(Unmatched):
            self.source.candidate(REL)

    async def test_defaults_and_readonly(self):
        with patch.dict(os.environ, {'YAMM_SHENYI_SYNC': ''}):
            self.assertIsNone(Source.environment())
        self.peer.writable = False
        await self.sync.step()
        self.assertIsNone(self.sync.scope)
        self.assertFalse(self.calls)

    async def test_sidecar_arrives_without_event(self):
        await self.sync.step()
        self.emit()
        self.sync.poll_at = time.time() + 300
        self.sync.scan_at = 0
        await self.sync.step()
        self.assertEqual(self.job()[0], 'uploaded')

    @unittest.skipUnless(test_om_remote.BIN, 'requires yamm-om')
    async def test_real_listener_to_isolated_go_om(self):
        base = self.source.root.parent
        url = await test_om_remote.OMRemoteTests.start_service(self, base / 'service', admin='x' * 32)
        config = dict(url=url, token=test_om_remote.READ, writable=True)
        center = OMCenter({'om_connection': config}, self.cache)
        with patch.object(Source, 'environment', return_value=self.source):
            center.start()
        try:
            async with asyncio.timeout(10):
                while getattr(center.shenyi, 'cursor', None) is None:
                    await asyncio.sleep(.05)
                self.emit()
                center.shenyi.poll_at = 0
                while not self.job() or self.job()[0] != 'uploaded':
                    await asyncio.sleep(.05)
            reader = OMCache(base / 'reader')
            self.addCleanup(reader.close)
            remote = OMRemote(reader, url, test_om_remote.READ, writable=False)
            self.addAsyncCleanup(remote.close)
            self.assertTrue(await remote.fill(KEY, 'x.strm', need_media=True))
            self.assertEqual(reader.lookup_mediainfo(*FP), self.cache.lookup_mediainfo(*FP))
            self.assertIsNone(reader.lookup_resource(*FP))
        finally:
            await center.close()
        self.assertIsNone(center.listener)
