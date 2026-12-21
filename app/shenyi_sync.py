"""Low-priority MediaTidy export listener. Queue contains local paths, never media bytes."""
import asyncio
import hashlib
import logging
import sqlite3
import time

from .shenyi_source import Source, Unmatched

log = logging.getLogger(__name__)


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
        peer = self.cache.remote
        if not peer or not peer.writable:
            self.issue = '需要可写的远程 OM 连接'
            return
        scope = self.account(peer)
        if self.scope != scope:
            self.attach(scope)
        now = time.time()
        await self.discover(now)
        if (peer is not self.cache.remote or peer.retry_at > time.monotonic()
                or peer.limited_for('lookup', 'upload')):
            return
        db = self.cache.db
        row = db.execute("""SELECT path,stamp,attempts,event_id FROM shenyi_jobs
            WHERE scope=? AND status='pending' AND live>=? AND due<=?
            ORDER BY live DESC,due,path LIMIT 1""",
                         (scope, int(not self.source.backfill), now)).fetchone()
        if not row:
            return
        path, version, attempts, event_id = row
        detail = ''
        try:
            fp, data, version, mtime = await asyncio.to_thread(self.source.candidate, path, event_id)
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
            db.execute("""UPDATE shenyi_jobs SET status=?,stamp=?,attempts=attempts+1,due=?,detail=?,
                          ticket=CASE WHEN ? IN ('pending','invalid','unmatched') THEN lower(hex(randomblob(16))) END
                          WHERE scope=? AND path=?""", (status, version, due, detail, status, scope, path))

    async def run(self):
        while True:
            try:
                await self.step()
            except Exception as error:
                self.scan = None
                self.issue = '监听暂停，稍后重试'
                log.warning('MediaTidy listener deferred (%s)', type(error).__name__)
                await asyncio.sleep(30)
            await asyncio.sleep(1)

    def status(self):
        return dict(enabled=True, backfill=self.source.backfill, scanning=self.scan is not None,
                    issue=self.warning, counts=self.counts)
