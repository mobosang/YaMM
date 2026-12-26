"""A user-triggered, restartable pass over a fixed selection of local OM entries."""
import asyncio
import base64
import json
import logging
from pathlib import Path
import sqlite3
import time
from typing import Literal
from urllib.parse import urlsplit

import httpx

from .cd2 import DriveError, cd2_read_lane, guangya_request_queue, wait_guangya_send
from .organizer_metrics import detail_work
from .playback_ranges import ByteSpan, ETAG, HEAD, content_key, startup_enabled
from .startup_candidates import (Candidate, PRIORITIES, WINDOWS, candidates, collect_history,
                                 ranked, recent_links, window_start)
from .strm_metadata import Probe

log = logging.getLogger(__name__)
MAX_INDEX = 2 << 20
IDLE_SECONDS = 30
REQUEST_GAP = 1.0
RETRY = (60, 300)
QUEUE_BATCH = 256
BackfillScope = Literal['1d', '7d', '30d', 'all']


class YieldWork(Exception):
    """An interruption never consumes an attempt."""


class Changed(Exception):
    """The source no longer matches the original archive."""


async def range_read(client, request, start, length, tag=''):
    headers = {**request['Headers'], 'Range': f'bytes={start}-{start+length-1}', 'Accept-Encoding': 'identity'}
    if tag:
        headers['If-Match'] = tag
    async with client.stream('GET', request['Url'], headers=headers, follow_redirects=False) as res:
        res.raise_for_status()
        h = res.headers
        etag = h.get('etag', '')
        if (res.status_code != 206 or h.get('content-range') != f'bytes {start}-{start+length-1}/{request["Size"]}'
                or h.get('content-encoding', 'identity') != 'identity'
                or h.get('content-length', str(length)) != str(length) or (tag and tag != etag)):
            raise ValueError('分段响应与请求不符')
        data = bytearray()
        async for chunk in res.aiter_raw():
            if len(data) + len(chunk) > length:
                raise ValueError('分段超出范围')
            data.extend(chunk)
        if len(data) != length:
            raise ValueError('分段不完整')
        return bytes(data), etag if ETAG.fullmatch(etag) else ''


class StartupBackfill:
    def __init__(self, data, strm, playback, router):
        self.data, self.strm, self.play, self.router = Path(data), strm, playback, router
        self.cache = playback.ranges
        self.db = sqlite3.connect(self.cache.path.with_name('startup-jobs.sqlite3'), timeout=.1)
        self.db.row_factory = sqlite3.Row
        self.db.executescript("""
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            CREATE TABLE IF NOT EXISTS job (state TEXT, until REAL, planned INTEGER, message TEXT,
                scope TEXT NOT NULL DEFAULT '48h');
            CREATE TABLE IF NOT EXISTS queue (
                id INTEGER PRIMARY KEY, payload TEXT NOT NULL, priority INTEGER NOT NULL,
                attempts INTEGER DEFAULT 0, due REAL DEFAULT 0, result TEXT DEFAULT '', bytes INTEGER DEFAULT 0);
            CREATE INDEX IF NOT EXISTS next_job ON queue(result,id);
            CREATE INDEX IF NOT EXISTS progress ON queue(result,priority,bytes);
        """)
        if 'scope' not in {r['name'] for r in self.db.execute('PRAGMA table_info(job)')}:
            self.db.execute("ALTER TABLE job ADD COLUMN scope TEXT NOT NULL DEFAULT '48h'")
        row = self.db.execute('SELECT * FROM job').fetchone()
        self.state = row['state'] if row else 'idle'
        self.scope = row['scope'] if row else '48h'
        self.until = row['until'] if row else 0
        self.planned = bool(row and row['planned'])
        self.message = row['message'] if row else ''
        self.task = None
        self.next_request = self.session_until = 0
        self.quiet_after = time.monotonic() + IDLE_SECONDS
        self.session_reason = ''
        self.fails = 0
        self.client = httpx.AsyncClient(trust_env=False, timeout=5, follow_redirects=False)
        if self.state == 'running':
            self.task = asyncio.create_task(self.run())

    def status(self):
        row = self.db.execute("""SELECT count(*) total, coalesce(sum(result='stored'),0) stored,
            coalesce(sum(result='skipped'),0) skipped, coalesce(sum(result='failed'),0) failed,
            coalesce(sum(bytes),0) bytes, coalesce(sum(priority<3),0) preferred FROM queue""").fetchone()
        return dict(row, state=self.state, message=self.message, scope=self.scope,
                    until=self.until, since=window_start(self.until, self.scope))

    def save(self, state, message=''):
        self.state, self.message = state, message
        self.db.execute('DELETE FROM job')
        self.db.execute('INSERT INTO job(state,until,planned,message,scope) VALUES (?,?,?,?,?)',
                        (state, self.until, self.planned, message, self.scope))
        self.db.commit()

    async def close(self):
        if self.task:
            if not self.task.cancelling():
                self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
        await self.client.aclose()
        self.db.close()

    # The HTTP API exposes BackfillScope only. Keep the legacy window internal.
    def action(self, action, *, scope: BackfillScope | Literal['48h'] | None = None):
        if scope is not None and (action != 'start' or scope not in WINDOWS):
            raise ValueError('仅新建补缓存任务时可以选择入库范围')
        if action in ('pause', 'stop'):
            if self.state != 'running' and not (action == 'stop' and self.state == 'paused'):
                raise ValueError('没有可暂停或停止的补缓存任务')
            self.save('paused' if action == 'pause' else 'stopped')
            if self.task and not self.task.cancelling():
                self.task.cancel()
        elif action in ('start', 'resume'):
            if self.state == 'running' or self.task and not self.task.done():
                raise ValueError('任务正在运行或停止中')
            if (action == 'resume') != (self.state == 'paused'):
                raise ValueError('任务状态已变化，请刷新')
            if action == 'start':
                self.db.execute('DELETE FROM queue')
                self.scope = scope or '48h'
                self.until, self.planned = time.time(), False
            self.fails = self.session_until = 0
            self.save('running', '正在检查空闲状态')
            self.task = asyncio.create_task(self.run())
        else:
            raise ValueError('无效的补缓存操作')
        return self.status()

    def busy(self):
        s = self.strm
        if s.organizer.active_run or s.organizer.lock.locked():
            return '等待自动整理结束'
        if (s.running and not s.running.done()) or s.preview_progress:
            return '等待 STRM 任务结束'
        if self.play.pending or time.monotonic() < self.play.last_activity + IDLE_SECONDS:
            return '等待播放空闲'
        if self.play.cloud.busy() or self.play.cloud.operation_lock.locked():
            return '等待光鸭任务结束'
        return ''

    def guard(self):
        reason = self.busy()
        if reason:
            now = time.monotonic()
            if self.play.last_activity + IDLE_SECONDS <= now:
                self.quiet_after = now + IDLE_SECONDS
            raise YieldWork(reason)
        cfg = self.router.config()
        service = self.play.service
        if (self.play.closed or not startup_enabled(cfg)
                or not service.config()['enabled'] or not service.is_dataplane_ready()
                or not self.router.is_dataplane_ready(cfg)):
            raise YieldWork('等待光鸭起播加速服务可用')
        if time.monotonic() < self.quiet_after:
            raise YieldWork('等待连续空闲 30 秒')
        store = self.strm.store
        if (store.rows("SELECT 1 FROM organizer_runs WHERE state='queued' LIMIT 1")
                or store.rows('SELECT 1 FROM strm_push_pending WHERE due<=? LIMIT 1', (time.time(),))):
            raise YieldWork('等待整理和 STRM 队列处理完毕')
        return cfg

    async def nova(self, path, **params):
        cfg = self.guard()
        base = self.router.effective_direct_upstream(cfg).rstrip('/')
        key = self.router.effective_api_key(cfg)
        if not base or not key:
            raise YieldWork('未配置 NovaEmby，无法确认播放空闲')
        r = await self.client.get(base+'/emby/'+path, headers={'X-Emby-Token': key}, params=params, timeout=3)
        r.raise_for_status()
        return r.json()

    async def idle(self):
        self.guard()
        if time.monotonic() >= self.session_until:
            self.session_reason = '无法确认播放空闲，稍后重试'
            try:
                sessions = await self.nova('Sessions')
                if isinstance(sessions, list) and all(isinstance(s, dict) for s in sessions):
                    playing = any(s.get('NowPlayingItem') and not (s.get('PlayState') or {}).get('IsPaused')
                                  for s in sessions)
                    self.session_reason = '等待播放结束' if playing else ''
            except (httpx.HTTPError, ValueError, AttributeError):
                pass
            self.session_until = time.monotonic() + (10 if self.session_reason else 5)
        if self.session_reason:
            self.quiet_after = time.monotonic() + IDLE_SECONDS
            raise YieldWork(self.session_reason)
        self.guard()

    async def history(self):
        played, upcoming = {}, set()
        try:
            users = await self.nova('Users')
            for user in users:
                uid = str(user.get('Id', ''))
                if not uid.replace('-', '').isalnum() or (user.get('Policy') or {}).get('IsDisabled'):
                    continue
                await self.idle()
                for url, args in (
                        ('Users/'+uid+'/Items', dict(Recursive='true', SortBy='DatePlayed', SortOrder='Descending',
                                                    IncludeItemTypes='Episode,Movie')),
                        ('Shows/NextUp', dict(UserId=uid))):
                    try:
                        payload = await self.nova(url, Limit=80, Fields='Path', **args)
                        collect_history(payload['Items'], played, upcoming, time.time(), upcoming='UserId' in args)
                    except (httpx.HTTPError, ValueError, KeyError, TypeError, AttributeError):
                        continue
        except (httpx.HTTPError, ValueError, TypeError, AttributeError):
            pass  # A disabled history API doesn't invalidate a separate, successful Sessions check.
        return played, upcoming

    async def prepare(self):
        self.message = '核对所选范围的入库记录和本机缓存'
        s = self.strm
        items = await asyncio.to_thread(candidates, self.data/'state.sqlite3', s.om.blobs.parent/'index.sqlite3',
                                        s.plans(), s.store.guangya_mount(), s.nova_index, self.until, self.scope)
        present = await asyncio.to_thread(self.cache.catalog)
        if present is None:
            raise YieldWork('等待本机缓存库可用')
        self.message = '按 NovaEmby 最近播放和追剧顺序排队'
        played, upcoming = await self.history() if items else ({}, set())
        links = await asyncio.to_thread(recent_links, self.play.cache, time.time())
        def build():
            known = {content_key((kind, digest), size) for digest, kind, size in present}
            # Keep only the local identity to recheck. Never persist viewing history or links.
            return [(json.dumps([i.plan, i.profile, i.path, i.fingerprint, i.optical], ensure_ascii=False), rank)
                    for i, rank in ranked(items, played, upcoming, links) if i.key not in known]
        queue = await asyncio.to_thread(build)
        self.guard()
        # Yield between batches on large libraries. A partial queue is never
        # consumed: until planned is committed, resume rebuilds the same window.
        with self.db:
            self.db.execute('DELETE FROM queue')
        for offset in range(0, len(queue), QUEUE_BATCH):
            if offset:
                await asyncio.sleep(0)
            with self.db:
                self.db.executemany('INSERT INTO queue(payload,priority) VALUES (?,?)', queue[offset:offset+QUEUE_BATCH])
        with self.db:
            self.db.execute('UPDATE job SET planned=1')
        self.planned = True

    def current(self, item):
        s = self.strm
        rows = s.store.rows("""SELECT p.settings FROM strm_items i JOIN strm_plans p ON p.id=i.plan_id
            WHERE i.plan_id=? AND i.source=? AND i.state='done' AND i.fingerprint=? AND i.om_hash=?""",
            (item.plan, item.path, item.fingerprint, item.optical))
        if not rows:
            raise Changed()
        plan = json.loads(rows[0]['settings'])
        kind, digest = json.loads(item.optical)
        size = json.loads(item.fingerprint)[1]
        if (plan.get('profile_id') != item.profile or not plan.get('probe')
                or not item.path.startswith(plan['source'].rstrip('/') + '/')
                or not item.path.startswith(s.store.guangya_mount().rstrip('/') + '/')
                or not s.om.db.execute('SELECT 1 FROM om_entries WHERE sha1=? AND hash_type=? AND size=?',
                                        (digest, kind, size)).fetchone()):
            raise Changed()
        return plan

    async def turn(self, action, call, *, cdn=False):
        await asyncio.sleep(max(0, self.next_request-time.monotonic()))
        await self.idle()
        queue = guangya_request_queue()
        if any(queue.pending.values()) or any(queue.active.values()):
            raise YieldWork('等待光鸭请求队列空闲')
        self.message = self.label + ' · ' + action
        # CD2 unary() already takes a slot. Only direct CDN GETs need an
        # explicit one. Never compete with a playback request for a slot.
        async def execute():
            async with asyncio.timeout(8):
                with cd2_read_lane('prefetch'):
                    if cdn:
                        await wait_guangya_send('prefetch')
                        self.guard()
                    return await call()

        request = asyncio.create_task(execute())
        try:
            while not request.done():
                await asyncio.wait((request,), timeout=.15)
                if reason := self.busy():
                    raise YieldWork(reason)
            return request.result()
        finally:
            if not request.done():
                request.cancel()
            await asyncio.gather(request, return_exceptions=True)
            self.next_request = time.monotonic() + REQUEST_GAP

    @detail_work('startup')
    async def fill(self, item):
        plan = self.current(item)
        fingerprint = json.loads(item.fingerprint)
        size = fingerprint[1]
        optical = tuple(json.loads(item.optical))
        space = await asyncio.to_thread(self.cache.backfill_space, item.key)
        if space is None:
            return 'skipped', 0
        if 0 <= space < HEAD:
            return 'full', 0

        async with self.strm.drive(plan) as drive:
            async def verify():
                entry = await self.turn('核对文件', lambda: drive.stat(item.path))
                if (not entry or entry.directory or entry.optical_hash != optical
                        or list(entry.fingerprint) != fingerprint or self.current(item) != plan):
                    raise Changed()
                return entry
            from .guangya_reader import NativeArchiveReader
            entry = await verify()
            link = await self.turn('获取直链', lambda: drive.download_entry(entry)
                                   if isinstance(drive, NativeArchiveReader) else drive.download_link(item.path))
            req = Probe.request(link, size, HEAD+MAX_INDEX)
            host = urlsplit(req['Url']).hostname or ''
            if not any(host == d or host.endswith('.'+d) for d in ('guangyacdn.com', 'guangyapan.com')):
                raise Changed()
            head, tag = await self.turn('补文件头', lambda: range_read(self.client, req, 0, HEAD), cdn=True)
            spans = [ByteSpan(0, head, tag)]
            layout = await asyncio.to_thread(self.strm.dataplane.post, '/control/startup/index',
                                            {'head': base64.b64encode(head).decode('ascii'), 'size': size})
            offset = layout['offset']
            if offset:
                if not HEAD <= offset < size or size-offset > MAX_INDEX:
                    raise ValueError('索引范围无效')
                if 0 <= space < HEAD + size-offset:
                    return 'full', 0
                tail, tail_tag = await self.turn('补片尾索引',
                    lambda: range_read(self.client, req, offset, size-offset, tag), cdn=True)
                if tag != tail_tag:
                    raise Changed()
                spans.append(ByteSpan(offset, tail, tag))
            await verify()
        self.guard()
        # A cancelled coroutine cannot stop an SQLite write in a worker thread.
        # Keep this job joinable until that write finishes, including on stop.
        write = asyncio.create_task(asyncio.to_thread(self.cache.put, optical, size, spans, fill_only=True))
        try:
            result = await asyncio.shield(write)
        except asyncio.CancelledError:
            await asyncio.gather(write, return_exceptions=True)
            raise
        if result == 'exists':
            return 'skipped', 0
        if result == 'full':
            return 'full', 0
        if result != 'stored':
            raise YieldWork('等待本机缓存库写入')
        return 'stored', sum(len(data) for _, data, _ in spans)

    async def step(self):
        await self.idle()
        if not self.planned:
            await self.prepare()
        row = self.db.execute("SELECT * FROM queue WHERE result='' AND due<=? ORDER BY id LIMIT 1",
                              (time.time(),)).fetchone()
        if row is None:
            if self.db.execute("SELECT 1 FROM queue WHERE result='' LIMIT 1").fetchone():
                raise YieldWork('等待失败项退避')
            self.save('done')
            return
        self.label = PRIORITIES[row['priority']]
        try:
            result, size = await self.fill(Candidate(*json.loads(row['payload'])))
        except Changed:
            result, size = 'skipped', 0
        except (OSError, DriveError, TimeoutError, httpx.HTTPError, ValueError) as exc:
            self.fails += 1
            log.warning('Startup backfill read deferred (%s)', type(exc).__name__)
            if isinstance(exc, httpx.HTTPStatusError) and exc.response.status_code == 429:
                self.next_request = time.monotonic() + 60
            if self.fails >= 5:
                self.save('paused', '连续 5 次读取失败，已暂停，请检查 CD2 或光鸭连接')
                return
            if row['attempts'] < len(RETRY):
                with self.db:
                    self.db.execute('UPDATE queue SET attempts=attempts+1,due=? WHERE id=?',
                                    (time.time()+RETRY[row['attempts']], row['id']))
                raise YieldWork('单项读取失败，已延后重试') from exc
            result, size = 'failed', 0
        else:
            self.fails = 0
        if result == 'full':
            self.save('full', '本机片段空间不足，已结束补读')
            return
        with self.db:
            self.db.execute('UPDATE queue SET result=?,bytes=? WHERE id=?', (result, size, row['id']))

    async def run(self):
        while self.state == 'running':
            try:
                await self.step()
                await asyncio.sleep(0)
            except YieldWork as wait:
                self.message = str(wait)
                await asyncio.sleep(3)
            except Exception as error:
                log.warning('Startup backfill paused (%s)', type(error).__name__)
                self.save('paused', '补读异常，已暂停，请检查本地服务')
