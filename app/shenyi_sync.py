"""Low-priority MediaTidy export listener. Queue contains local paths, never media bytes."""
import asyncio
from collections import deque
import hashlib
import logging
import sqlite3
import time
from functools import partial

from . import shenyi_identity
from .shenyi_source import Source, Unmatched

log = logging.getLogger(__name__)
DEFAULT_RATE = 8
MAX_CONCURRENT = 4


class ShenyiSync:
    def __init__(self, cache, source: Source):
        self.cache, self.source = cache, source
        self.scope = None
        self.scan = None
        self.poll_at = self.scan_at = 0
        self.issue = ''
        self.scan_issue = ''
        self.counts = {}
        self.seen = set()
        self.last_poll = self.last_scan = None
        self.scanned = 0
        self.rate = self.effective_rate = DEFAULT_RATE
        self.last_start = self.recover_at = 0
        self.throttle_epoch = 0
        self.completed = deque(maxlen=1024)
        self.started = time.monotonic()
        self.dispatch = asyncio.Lock()
        self.media_batches = 0

    def set_rate(self, rate):
        self.rate = rate
        self.effective_rate = min(rate, self.effective_rate) if self.recover_at else rate

    def throughput(self):
        now = time.monotonic()
        while self.completed and self.completed[0] <= now - 60:
            self.completed.popleft()
        return round(len(self.completed) / min(60, max(1, now - self.started)), 2)

    def adapt(self, peer):
        now = time.monotonic()
        if peer.throttle_epoch != self.throttle_epoch:
            self.throttle_epoch = peer.throttle_epoch
            self.effective_rate = max(1, self.effective_rate // 2)
            self.recover_at = now + peer.limited_for('lookup', 'upload') + 30
        elif self.recover_at and now >= self.recover_at:
            self.effective_rate = min(self.rate, self.effective_rate + 1)
            self.recover_at = now + 30 if self.effective_rate < self.rate else 0

    def account(self, peer):
        return hashlib.sha256((peer.limit_key + str(self.source.root)).encode()).hexdigest()

    def attach(self, scope):
        # A change of credentials must not replay pending work to the new key.
        db = self.cache.db
        with db:
            db.execute('''CREATE TABLE IF NOT EXISTS shenyi_cursor (
                scope TEXT PRIMARY KEY, since INTEGER NOT NULL, last_id INTEGER)''')
            db.execute('''CREATE TABLE IF NOT EXISTS shenyi_jobs (
                scope TEXT NOT NULL, path TEXT NOT NULL, stamp TEXT NOT NULL,
                live INTEGER NOT NULL, event_id INTEGER NOT NULL, status TEXT NOT NULL, attempts INTEGER NOT NULL, due REAL NOT NULL,
                PRIMARY KEY(scope,path)) WITHOUT ROWID''')
            db.execute('''CREATE INDEX IF NOT EXISTS shenyi_due ON shenyi_jobs(scope,live DESC,due,path)
                WHERE status='pending' ''')
            db.execute('CREATE INDEX IF NOT EXISTS shenyi_counts ON shenyi_jobs(scope,status)')
            columns = {r[1] for r in db.execute('PRAGMA table_info(shenyi_jobs)')}
            for name, spec in [('hint_status', "TEXT NOT NULL DEFAULT 'pending'"),
                               ('hint_due', 'REAL NOT NULL DEFAULT 0'),
                               ('hint_attempts', 'INTEGER NOT NULL DEFAULT 0')]:
                if name not in columns:
                    db.execute(f'ALTER TABLE shenyi_jobs ADD COLUMN {name} {spec}')
            db.execute("""CREATE INDEX IF NOT EXISTS shenyi_hint_due ON shenyi_jobs(scope,live DESC,hint_due,path)
                WHERE hint_status='pending' AND status IN ('uploaded','existing','duplicate')""")
            if 'detail' not in columns:
                db.execute("ALTER TABLE shenyi_jobs ADD COLUMN detail TEXT NOT NULL DEFAULT ''")
            if 'ticket' not in columns:
                db.execute("ALTER TABLE shenyi_jobs ADD COLUMN ticket TEXT")
                db.execute("""UPDATE shenyi_jobs SET ticket=lower(hex(randomblob(16)))
                    WHERE status IN ('invalid','unmatched') OR (status='pending' AND attempts>0)""")
            db.execute('CREATE INDEX IF NOT EXISTS shenyi_summary ON shenyi_jobs(scope,live,status,detail)')
            db.execute('CREATE INDEX IF NOT EXISTS shenyi_tickets ON shenyi_jobs(scope,ticket) WHERE ticket IS NOT NULL')
            db.execute('INSERT OR IGNORE INTO shenyi_cursor VALUES(?,?,NULL)', (scope, time.time_ns()))
        self.scope = scope
        self.seen.clear()
        self.since, self.cursor = db.execute('SELECT since,last_id FROM shenyi_cursor WHERE scope=?',
                                             (self.scope,)).fetchone()
        self.scan = None
        self.poll_at = self.scan_at = 0
        self.refresh()

    def refresh(self):
        self.counts = dict(self.cache.db.execute(
            'SELECT status,count(*) FROM shenyi_jobs WHERE scope=? GROUP BY status', (self.scope,)))

    def enqueue(self, entries):
        self.cache.db.executemany("""INSERT INTO shenyi_jobs(scope,path,stamp,live,event_id,status,attempts,due)
            VALUES(?,?,?,?,?,'pending',0,0)
            ON CONFLICT(scope,path) DO UPDATE SET stamp=excluded.stamp,
                hint_status='pending',hint_due=0,hint_attempts=0,
                live=excluded.live,event_id=excluded.event_id,status='pending',attempts=0,due=0,detail='',ticket=NULL
            WHERE excluded.stamp='' OR shenyi_jobs.status='historical' OR
                (excluded.stamp!=shenyi_jobs.stamp AND
                (shenyi_jobs.stamp!='' OR shenyi_jobs.status!='pending'))""",
                                  ((self.scope, *entry) for entry in entries))

    @property
    def warning(self):
        return '；'.join(filter(None, (self.issue, self.scan_issue)))

    async def discover(self, now):
        db = self.cache.db
        if now >= self.poll_at:
            try:
                cursor, paths = await asyncio.to_thread(self.source.events, self.cursor)
            except (OSError, sqlite3.Error):
                self.issue = 'MediaTidy 任务库不可读，使用侧车文件巡检'
            else:
                if cursor != self.cursor:
                    with db:
                        self.enqueue((path, '', 1, event_id) for path, event_id in paths)
                        db.execute('UPDATE shenyi_cursor SET last_id=? WHERE scope=?', (cursor, self.scope))
                    self.cursor = cursor
                self.issue = ''
                self.last_poll = now
            self.poll_at = now + 10
            self.refresh()
        if self.scan is not None or now >= self.scan_at:
            try:
                if self.scan is None:
                    self.scanned = 0
                    self.scan = self.source.pages(0 if self.source.backfill else self.since)
                page = await asyncio.to_thread(next, self.scan, None)
            except OSError:
                self.scan = None
                self.scan_issue = '目录巡检未完成，5 分钟后重试'
                self.scan_at = time.time() + 300
                return
            if page is None:
                self.scan_issue = ''
                self.scan = None
                self.last_scan = now
                self.scan_at = now + 1800
                self.refresh()
            elif page:
                self.scanned += len(page)
                with db:
                    self.enqueue((path, version, int(mtime >= self.since), 0) for path, version, mtime in page)

    async def step(self):
        async with self.dispatch:
            return await self._batch()

    async def _batch(self):
        peer = self.cache.remote
        if not peer or not peer.writable:
            self.issue = '需要可写的远程 OM 连接'
            return
        scope = self.account(peer)
        if self.scope != scope:
            self.attach(scope)
        now = time.time()
        await self.discover(now)
        self.adapt(peer)
        if (peer is not self.cache.remote or peer.retry_at > time.monotonic()
                or peer.limited_for('lookup', 'upload')):
            return
        db = self.cache.db
        batch_size = min(MAX_CONCURRENT, self.effective_rate)
        rows = db.execute("""SELECT path,stamp,attempts,event_id FROM shenyi_jobs
            WHERE scope=? AND status='pending' AND live>=? AND due<=?
            ORDER BY live DESC,due,path LIMIT ?""",
                          (scope, int(not self.source.backfill), now, batch_size)).fetchall()
        # Share the same dispatch clock and account. Give older successful
        # exports a separate checkpoint without replaying their media upload.
        hints = False
        hint_turn = not rows or (self.media_batches >= 3 and len(rows) == batch_size and not db.execute(
                "SELECT 1 FROM shenyi_jobs WHERE scope=? AND live=1 AND status='pending' AND due<=? LIMIT 1",
                (scope, now)).fetchone())
        if hint_turn and self.source.tidy_available():
            pending = db.execute("""SELECT path,stamp,hint_attempts,event_id FROM shenyi_jobs
                WHERE scope=? AND hint_status='pending' AND status IN ('uploaded','existing','duplicate')
                AND live>=? AND hint_due<=? ORDER BY live DESC,hint_due,path LIMIT ?""",
                (scope, int(not self.source.backfill), now, batch_size)).fetchall()
            if pending:
                hints, rows = True, pending
        if not rows:
            return
        self.media_batches = 0 if hints else self.media_batches + 1
        try:
            candidates = await asyncio.to_thread(self.source.candidates, [(r[0], 0 if hints else r[3]) for r in rows])
        except (OSError, sqlite3.Error) as exc:
            candidates = [exc] * len(rows)
        # Only this dispatcher selects work. No persistent running flag to strand
        # jobs on cancellation. A failed leader leaves duplicates pending.
        claimed = set()
        async with asyncio.TaskGroup() as group:
            for row, candidate in zip(rows, candidates):
                if not isinstance(candidate, Exception):
                    if candidate[0] in claimed:
                        continue
                    claimed.add(candidate[0])
                while True:
                    self.adapt(peer)
                    if (peer is not self.cache.remote or peer.retry_at > time.monotonic()
                            or peer.limited_for('lookup', 'upload')):
                        return
                    delay = self.last_start + 1 / self.effective_rate - time.monotonic()
                    if delay <= 0:
                        break
                    await asyncio.sleep(delay)
                self.last_start = time.monotonic()
                worker = self._identity if hints else self._process
                group.create_task(worker(peer, scope, row, candidate))
        return True

    async def _identity(self, peer, scope, row, candidate):
        path, version, attempts, _ = row
        try:
            if isinstance(candidate, Exception):
                raise candidate
            fp, data, actual, _, pointer = candidate
            if version != actual or self.cache.primary_media(fp):
                status = 'protected'
            else:
                hint = await asyncio.to_thread(shenyi_identity.resolve, self.source, path, pointer)
                check = partial(shenyi_identity.recheck, self.source, path, candidate, hint)
                status = await peer.sync_identity(fp, data, hint, check) if hint else 'unmatched'
        except (Unmatched, FileNotFoundError):
            status = 'unmatched'
        except (ValueError, OverflowError, RecursionError, TypeError):
            status = 'conflict'
        except (OSError, sqlite3.Error):
            status = 'retry'
        if peer is not self.cache.remote:
            return
        due = 0
        if status == 'retry' or (status == 'unmatched' and attempts < 3):
            status = 'pending'
            due = time.time() + max(min(60 * 2 ** min(attempts, 6), 3600), peer.limited_for('lookup', 'upload'))
        with self.cache.db as db:
            db.execute("""UPDATE shenyi_jobs SET hint_status=?,hint_due=?,hint_attempts=hint_attempts+1
                WHERE scope=? AND path=? AND stamp=? AND hint_attempts=? AND event_id=?
                AND hint_status='pending' AND status IN ('uploaded','existing','duplicate')""",
                (status, due, scope, *row))

    async def _process(self, peer, scope, row, candidate):
        db = self.cache.db
        path, version, attempts, event_id = row
        detail = ''
        try:
            if isinstance(candidate, Exception):
                raise candidate
            fp, data, version, mtime, pointer_stamp = candidate
            await asyncio.to_thread(self.source.check_export, path, pointer_stamp, version)
            if mtime < self.since and not self.source.backfill:
                status = 'historical'
            elif peer is not self.cache.remote:
                return
            elif fp in self.seen:
                status = 'duplicate'
            else:
                status = await peer.sync_shenyi(fp, data)
                if status in ('local_primary', 'remote_primary'):
                    detail, status = status, 'protected'
                elif status == 'retry':
                    detail = 'remote'
                if status in ('uploaded', 'existing'):
                    if len(self.seen) >= 32768:
                        self.seen.clear()
                    self.seen.add(fp)
        except (Unmatched, FileNotFoundError):
            detail = 'unmatched'
            status = 'retry' if attempts < 6 else 'unmatched'
        except (ValueError, RecursionError, OverflowError):
            detail = 'invalid'
            status = 'retry' if attempts < 2 else 'invalid'
        except (OSError, sqlite3.Error):
            detail = 'io'
            status = 'retry'
            self.issue = '缓存目录或只读索引暂不可用'
        if peer is not self.cache.remote:
            return
        due = 0
        if status == 'retry':
            due = time.time() + max(min(30 * 2 ** min(attempts, 7), 3600), peer.limited_for('lookup', 'upload'))
            status = 'pending'
        with db:
            changed = db.execute("""UPDATE shenyi_jobs SET status=?,stamp=?,attempts=attempts+1,due=?,detail=?,
                          ticket=CASE WHEN ? IN ('pending','invalid','unmatched') THEN lower(hex(randomblob(16))) END
                          WHERE scope=? AND path=? AND status='pending' AND stamp=? AND attempts=? AND event_id=?""",
                                 (status, version, due, detail, status, scope, *row)).rowcount
        if changed and status != 'pending':
            self.completed.append(time.monotonic())

    async def run(self):
        while True:
            try:
                if not await self.step():
                    await asyncio.sleep(1)
            except Exception as error:
                self.scan = None
                self.issue = '监听暂停，稍后重试'
                log.warning('MediaTidy listener deferred (%s)', type(error).__name__)
                await asyncio.sleep(30)

    def status(self):
        return dict(enabled=True, backfill=self.source.backfill, scanning=self.scan is not None,
                    rate=self.rate, effective_rate=self.effective_rate, throughput=self.throughput(),
                    issue=self.warning, counts=self.counts)
