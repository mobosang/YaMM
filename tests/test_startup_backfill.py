import asyncio
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import datetime, timezone
import json
from pathlib import Path
import tempfile
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import httpx

from app import cd2
from app.cd2 import Entry
from app.om_cache import OMCache
from app.playback_ranges import HEAD, PlaybackRanges
from app.startup_backfill import QUEUE_BATCH, StartupBackfill, YieldWork, range_read
from app.startup_candidates import WINDOW, candidates, ranked, collect_history
from app.store import Store

ROOT = '/光鸭云盘/test'
PLAN = dict(profile_id=1, probe=True, source=ROOT, emby_root='/lib', nova_series_index='/shows')
TAG = '"file-version"'
SIZE = 600000


class Content(httpx.AsyncByteStream):
    def __init__(self, data):
        self.data = data

    async def __aiter__(self):
        yield self.data


class BackfillTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.store = Store(self.root)
        self.addCleanup(self.store.db.close)
        self.store.execute("INSERT INTO strm_plans(id,settings) VALUES(1,?)", (json.dumps(PLAN),))
        self.om = OMCache(self.root/'om-cache')
        self.addCleanup(self.om.close)
        self.cache = PlaybackRanges(self.root/'startup.sqlite3')
        self.now = time.time()
        self.busy_session = False
        self.requests = []
        self.entry = self.add(1)
        self.stat_calls = 0
        self.changed = False
        self.block = None
        self.router = SimpleNamespace(config=lambda: dict(enabled=True), is_dataplane_ready=lambda *args: True,
                                      effective_direct_upstream=lambda cfg: 'http://nova',
                                      effective_api_key=lambda cfg: 'nova-test')
        cloud = SimpleNamespace(busy=lambda: False, operation_lock=asyncio.Lock())
        self.play = SimpleNamespace(ranges=self.cache, closed=False, pending={}, cache=None, last_activity=0,
                                    service=self.router, cloud=cloud)
        self.strm = SimpleNamespace(store=self.store, om=self.om, plans=lambda: {1: PLAN}, nova_index=None,
                                    organizer=SimpleNamespace(lock=asyncio.Lock(),active_run=None),
                                    running=None, preview_progress={}, drive=self.drive,
                                    dataplane=SimpleNamespace(post=lambda *args: {'offset': SIZE-100}))
        self.job = StartupBackfill(self.root, self.strm, self.play, self.router)
        self.addAsyncCleanup(self.job.close)
        self.job.quiet_after = 0
        self.job.until = self.now
        self.job.save('running')
        await self.job.client.aclose()
        self.job.client = httpx.AsyncClient(transport=httpx.MockTransport(self.http))

    def add(self, n, *, age=100, duplicate=None, status='done', same_file=True):
        path = f'{ROOT}/剧集/示例/Season 01/示例 - S01E{n:02} - 1080p.mkv'
        entry = Entry(path, str(n), size=SIZE, modified='2026', optical_hash=(3,f'{duplicate or n:040x}'))
        t = self.now-age
        self.store.execute("""INSERT INTO organizer_files(scope,source,profile_id,file_id,size,modified,
            state,destination,created,updated) VALUES('s',?,1,?,?,'',?,?,?,?)""",
            ('/in/'+str(n), entry.id if same_file else 'other', SIZE, status, path, t, t))
        self.store.execute("""INSERT INTO strm_items(plan_id,source,state,fingerprint,om_hash,notice_path,updated)
            VALUES(1,?,'done',?,?,'剧集/示例',?)""",
            (path, json.dumps(entry.fingerprint), json.dumps(entry.optical_hash), self.now))
        with self.om.db:
            self.om.db.execute("""INSERT OR IGNORE INTO om_entries(sha1,hash_type,size,identity,media_name,search_name,
                strm_name,assets,created) VALUES(?,3,?,'x','n','n','n','{}',?)""", (entry.optical_hash[1],SIZE,t))
        return entry

    def list_local(self):
        return candidates(self.root/'state.sqlite3', self.om.blobs.parent/'index.sqlite3',
                          {1:PLAN}, '/光鸭云盘',None,self.now)

    @asynccontextmanager
    async def drive(self, plan):
        yield self

    async def stat(self, path):
        async with cd2.CD2.request_slot('status',True):
            self.requests.append('stat')
            self.stat_calls += 1
            if self.block:
                self.block.set()
                await asyncio.sleep(10)
            return replace(self.entry, id='new') if self.changed and self.stat_calls > 1 else self.entry

    async def download_link(self, path):
        async with cd2.CD2.request_slot('status',True):
            self.requests.append('link')
            return SimpleNamespace(directUrl='https://example.guangyacdn.com/direct?opaque=1',
                                   additionalHeaders={}, userAgent='')

    def http(self, req):
        if req.url.host == 'nova':
            if req.url.path.endswith('/Sessions'):
                return httpx.Response(200,json=[{'NowPlayingItem':{'Id':'1'}}] if self.busy_session else [])
            return httpx.Response(200,json=[])
        self.assertNotIn('X-Emby-Token',req.headers)
        start,end = map(int,req.headers['range'][6:].split('-'))
        self.requests.append((start,end))
        if start:
            self.assertEqual(req.headers['if-match'],TAG)
        return httpx.Response(206,headers={'Content-Range':f'bytes {start}-{end}/{SIZE}','ETag':TAG},
                              stream=Content(b'x'*(end-start+1)))

    async def test_selected_scope_uses_completed_moves_and_keeps_end_fixed(self):
        day = 86400
        for i, age in enumerate((day, day+1, 7*day, 7*day+1, 30*day, 30*day+1, 400*day, -1), 2):
            self.add(i, age=age)
        self.add(10, age=390*day, status='review')
        self.add(11, age=380*day, same_file=False)
        self.add(12, age=370*day, duplicate=1)
        self.job.action('stop')
        for scope, days, count in [('1d', 1, 2), ('7d', 7, 4), ('30d', 30, 6), ('all', None, 8)]:
            with self.subTest(scope=scope):
                with patch('app.startup_backfill.time.time', return_value=self.now):
                    status = self.job.action('start', scope=scope)
                self.job.task.cancel()
                await asyncio.gather(self.job.task, return_exceptions=True)
                self.assertEqual(status['scope'], scope)
                self.assertEqual(status['since'], self.now-days*day if days else None)
                await self.job.prepare()
                self.assertEqual(self.job.status()['total'], count)
                self.job.action('stop')
        self.assertFalse(self.requests)

    async def test_full_library_pause_between_batches_rebuilds_exactly_once(self):
        sample = self.list_local()[0]
        items = [replace(sample, optical=json.dumps([3, f'{i:040x}']), path=f'{ROOT}/{i}.mkv')
                 for i in range(1, 2*QUEUE_BATCH+2)]
        job = self.job
        job.action('stop')

        async def wait_until(check):
            async with asyncio.timeout(3):
                while not check():
                    await asyncio.sleep(0)

        with patch('app.startup_backfill.candidates', return_value=items), \
                patch.object(job, 'fill', side_effect=YieldWork('hold')) as fill:
            initial = job.action('start', scope='all')
            await wait_until(lambda: job.status()['total'] > 0)
            paused = job.action('pause')
            await asyncio.gather(job.task, return_exceptions=True)
            self.assertLess(paused['total'], len(items))
            self.assertFalse(job.planned)
            fill.assert_not_awaited()
            resumed = job.action('resume')
            self.assertEqual((resumed['scope'], resumed['until']), ('all', initial['until']))
            await wait_until(lambda: job.planned)
            self.assertEqual(job.action('stop')['total'], len(items))
            self.assertEqual(job.db.execute('SELECT count(DISTINCT payload) FROM queue').fetchone()[0], len(items))
        self.assertFalse(self.requests)

    async def test_legacy_job_keeps_original_48_hour_window(self):
        db = self.job.db
        with db:
            db.execute("DROP TABLE job")
            db.execute("CREATE TABLE job (state TEXT, until REAL, planned INTEGER, message TEXT)")
            db.execute("INSERT INTO job VALUES ('paused', ?, 0, '')", (self.now,))
        restored = StartupBackfill(self.root, self.strm, self.play, self.router)
        self.addAsyncCleanup(restored.close)
        self.assertEqual(restored.status()['since'], self.now-WINDOW)
        self.assertEqual(restored.status()['scope'], '48h')
        self.assertEqual(restored.action('resume')['until'], self.now)
        restored.action('stop')

    async def test_exact_recent_window_not_subtitle_updates_or_replacements(self):
        self.add(2,age=WINDOW+1)
        self.add(3,status='review')
        self.add(4,same_file=False)
        self.add(5,age=-20)
        self.add(6,age=WINDOW,duplicate=1)
        self.add(7,age=30)
        self.om.db.execute('DELETE FROM om_entries WHERE sha1=?',(f'{7:040x}',))
        self.om.db.commit()
        items = self.list_local()
        self.assertEqual(len(items),2)
        self.assertEqual([i.path for i,_ in ranked(items,{},set(),{})],[self.entry.path])
        self.cache.put(self.entry.optical_hash,SIZE,[(0,b'current',TAG)])
        await self.job.step()
        self.assertEqual(self.job.state,'done')
        self.assertEqual(self.requests,[])

    async def test_priorities_real_play_next_up_show_then_link(self):
        self.add(2)
        self.add(3)
        self.add(4)
        self.add(5)
        items = sorted(self.list_local(),key=lambda x:x.path)
        items[3] = replace(items[3],show='',aliases=())
        items[4] = replace(items[4],show='',aliases=())
        play,up = {},set()
        self.assertTrue(items[2].aliases[1].startswith('/shows/示例/Season 01/'))
        stamp = datetime.fromtimestamp(self.now-60,timezone.utc).isoformat()
        collect_history([{'Path':items[2].aliases[1],'UserData':{'LastPlayedDate':stamp}}],play,up,self.now)
        collect_history([{'Path':items[1].aliases[0]}],play,up,self.now,upcoming=True)
        result = list(ranked(items,play,up,{items[4].path:self.now}))
        self.assertEqual([p for _,p in result],[0,1,2,3,4])
        self.assertEqual([i for i,_ in result],[items[k] for k in (2,1,0,4,3)])

    async def test_busy_or_unavailable_sessions_never_read(self):
        self.strm.organizer.active_run = True
        with self.assertRaises(YieldWork):
            await self.job.step()
        self.strm.organizer.active_run = None
        self.job.quiet_after = 0
        self.busy_session = True
        with self.assertRaises(YieldWork):
            await self.job.step()
        self.job.quiet_after = self.job.session_until = 0
        self.router.effective_api_key = lambda cfg: ''
        with self.assertRaises(YieldWork):
            await self.job.step()
        self.assertEqual(self.requests,[])

    async def test_interrupt_mid_read_no_write_no_retry_penalty(self):
        self.block = asyncio.Event()
        task = asyncio.create_task(self.job.step())
        await asyncio.wait_for(self.block.wait(),3)
        self.play.last_activity = time.monotonic()
        with self.assertRaises(YieldWork):
            await asyncio.wait_for(task,1)
        self.assertFalse(self.cache.catalog())
        self.assertEqual(self.job.db.execute('SELECT attempts FROM queue').fetchone()[0],0)
        self.assertEqual(self.requests,['stat'])
        self.assertFalse(any(cd2.guangya_request_queue().active.values()))

    @patch('app.startup_backfill.REQUEST_GAP', 0)
    async def test_clear_joins_inflight_cache_write_even_after_stop(self):
        from app.main import app, clear_startup, StartupClear

        entered, release = asyncio.Event(), threading.Event()
        loop = asyncio.get_running_loop()
        original = self.cache.put

        def blocked(*args, **kwargs):
            loop.call_soon_threadsafe(entered.set)
            if not release.wait(5):
                raise TimeoutError('test writer was never released')
            return original(*args, **kwargs)

        state = SimpleNamespace(startup_control=asyncio.Lock(), startup_backfill=self.job,
                                strm=SimpleNamespace(playback_ranges=self.cache),
                                nova_cd2=SimpleNamespace(playback=self.play),
                                nova_router=SimpleNamespace(aclear_cache=AsyncMock()))
        with patch.object(app, 'state', state), patch.object(self.cache, 'put', blocked):
            self.job.task = asyncio.create_task(self.job.run())
            try:
                await asyncio.wait_for(entered.wait(), 4)
                self.job.action('stop')
                clearing = asyncio.create_task(clear_startup(StartupClear(target='spans')))
                done, _ = await asyncio.wait([clearing], timeout=.1)
            finally:
                release.set()
            await asyncio.wait_for(clearing, 3)
            self.assertFalse(done, 'clear returned while a write was still running')
            self.assertEqual(self.job.state, 'stopped')
            self.assertFalse(self.cache.catalog())

    async def test_pause_resume_and_restart_persist_fixed_queue(self):
        await self.job.prepare()
        self.job.action('pause')
        with self.assertRaises(ValueError):
            self.job.action('start')
        j = StartupBackfill(self.root,self.strm,self.play,self.router)
        try:
            self.assertEqual(j.status()['state'],'paused')
            self.assertEqual(j.status()['total'],1)
            self.assertEqual(j.until,self.now)
            j.action('resume')
            self.assertEqual(j.status()['state'],'running')
            j.action('stop')
            self.assertEqual(j.status()['state'],'stopped')
        finally:
            await j.close()

    @patch('app.startup_backfill.REQUEST_GAP',0)
    async def test_bounded_reads_and_checks_share_foreground_clock(self):
        stamps = []
        real = cd2._guangya_send_clock.record
        def stamp(t):
            stamps.append(t)
            real(t)
        with patch.object(cd2._guangya_send_clock, 'record', stamp):
            await cd2.wait_guangya_send('api')
            await self.job.step()
        self.assertEqual(self.requests,['stat','link',(0,HEAD-1),(SIZE-100,SIZE-1),'stat'])
        starts = stamps[::2]
        self.assertEqual(len(starts),6)
        self.assertGreaterEqual(starts[-1]-starts[0],cd2.SECOND_NS)
        self.assertEqual(self.job.status()['stored'],1)
        page = self.om.page(1,startup=self.cache.catalog(),startup_only=True)
        self.assertEqual(page['items'][0]['startup']['stored_bytes'],HEAD+100)
        self.assertEqual(self.store.rows("SELECT state FROM strm_items")[0]['state'],'done')
        await self.job.step()
        self.assertEqual(self.job.state,'done')

    @patch('app.startup_backfill.REQUEST_GAP',0)
    async def test_changed_file_not_stored(self):
        self.changed = True
        await self.job.step()
        self.assertEqual(self.job.status()['skipped'],1)
        self.assertEqual(self.cache.catalog(),{})

    def test_fill_only_cannot_evict_or_overwrite(self):
        self.cache.put(self.entry.optical_hash,SIZE,[(0,b'123',TAG)])
        with patch('app.playback_ranges.LIMIT',4):
            self.assertEqual(self.cache.put(self.entry.optical_hash,SIZE,[(0,b'12',TAG)],fill_only=True),'exists')
            self.assertEqual(self.cache.put((3,'a'*40),SIZE,[(0,b'12',TAG)],fill_only=True),'full')
        self.assertEqual(next(iter(self.cache.catalog().values()))['stored_bytes'],3)

    async def test_permanent_entry_excluded_before_queue_and_full_before_drive(self):
        self.cache.configure(1)
        with patch('app.playback_ranges.time.time',return_value=1):
            self.cache.put(self.entry.optical_hash,SIZE,[(0,b'old',TAG)])
        await self.job.prepare()
        self.assertEqual(self.job.status()['total'],0)
        self.add(2)
        await self.job.prepare()
        self.assertEqual(self.job.status()['total'],1)
        self.assertEqual(self.cache.put((3,'b'*40),1<<20,[(3,bytes((1<<20)-3),TAG)]),'stored')
        await self.job.step()
        self.assertEqual(self.job.state,'full')
        self.assertEqual(self.requests,[])
        self.cache.configure(0)
        self.assertEqual(self.cache.backfill_space('new'),-1)

    async def test_entry_added_after_planning_skips_before_drive(self):
        await self.job.prepare()
        self.assertEqual(self.job.status()['total'],1)
        self.cache.put(self.entry.optical_hash,SIZE,[(0,b'current',TAG)])
        await self.job.step()
        self.assertEqual(self.job.status()['skipped'],1)
        self.assertEqual(self.requests,[])

    async def test_bad_range_or_cdn_redirect_rejected(self):
        req = dict(Headers={},Url='https://example.guangyacdn.com/1',Size=SIZE)
        for status in (200,206,302):
            async with httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(status,
                    headers={'Content-Range':'bytes 0-99/111','Location':'https://other.invalid'},
                    stream=Content(b'bad')))) as client:
                with self.assertRaises((ValueError,httpx.HTTPError)):
                    await range_read(client,req,0,100)

    async def test_cdn_rate_limit_suspends_only_this_job(self):
        r = httpx.Response(429, request=httpx.Request("GET", "https://example.guangyacdn.com/"))
        with patch.object(self.job, 'fill', side_effect=httpx.HTTPStatusError('busy', request=r.request, response=r)):
            with self.assertRaises(YieldWork):
                await self.job.step()
        self.assertGreater(self.job.next_request, time.monotonic()+55)
        row = self.job.db.execute('SELECT attempts,due FROM queue').fetchone()
        self.assertEqual(row['attempts'],1)
        self.assertGreater(row['due'],time.time()+55)
        self.assertFalse(any(cd2.guangya_request_queue().pending.values()))
        self.assertEqual(self.requests,[])

    async def test_paused_organizer_can_rest_but_queued_or_active_work_has_priority(self):
        self.store.execute("INSERT INTO strm_push_pending VALUES(1,'path',1,1)")
        with self.assertRaises(YieldWork):
            await self.job.step()
        self.store.execute("DELETE FROM strm_push_pending")
        self.strm.preview_progress['p'] = 'running'
        with self.assertRaises(YieldWork):
            await self.job.step()
        self.assertEqual(self.requests,[])
