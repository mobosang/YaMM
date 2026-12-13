import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path
from threading import Lock


LINK_CACHE_SECONDS = 300
EVENT_RETENTION_DAYS = 30
MAX_LINK_EVENTS = 10_000


def _clean_ua(value):
    if not isinstance(value, str):
        return ''
    cleaned = ''.join(ch for ch in value.strip() if ord(ch) >= 32 and ord(ch) != 127)
    return cleaned[:160]


class CD2LinkCache:
    def __init__(self, path):
        self.path = Path(path)
        self._pool_lock = Lock()
        self._keep_idle = False
        self._idle = None
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        with self.connection() as db:
            db.execute('PRAGMA journal_mode=WAL').fetchone()
            db.executescript('''
                CREATE TABLE IF NOT EXISTS cache_generation (id INTEGER PRIMARY KEY CHECK(id=1), value INTEGER NOT NULL);
                INSERT OR IGNORE INTO cache_generation VALUES (1, 0);
                CREATE TABLE IF NOT EXISTS links (
                    id INTEGER PRIMARY KEY,
                    request_key TEXT NOT NULL UNIQUE,
                    path TEXT NOT NULL,
                    response BLOB NOT NULL,
                    created REAL NOT NULL,
                    expires_at REAL NOT NULL,
                    hits INTEGER NOT NULL DEFAULT 0,
                    last_used REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS links_expiry ON links(expires_at);
                CREATE TABLE IF NOT EXISTS link_events (
                    id INTEGER PRIMARY KEY,
                    path TEXT NOT NULL,
                    created REAL NOT NULL,
                    cached INTEGER NOT NULL DEFAULT 0,
                    user_agent TEXT NOT NULL DEFAULT ''
                );
                CREATE INDEX IF NOT EXISTS link_events_path ON link_events(path, created DESC);
                CREATE INDEX IF NOT EXISTS link_events_created ON link_events(created DESC);
                CREATE TABLE IF NOT EXISTS link_attempts (
                    id INTEGER PRIMARY KEY, path TEXT NOT NULL, created REAL NOT NULL,
                    provider TEXT NOT NULL, prefetch INTEGER NOT NULL, result TEXT NOT NULL,
                    elapsed_ms INTEGER NOT NULL, reason TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS link_attempts_created ON link_attempts(created);
            ''')

    def enable_reuse(self):
        """Retain one idle WAL connection for the managed playback lifetime."""
        with self._pool_lock:
            self._keep_idle = True

    def close(self):
        with self._pool_lock:
            self._keep_idle = False
            idle, self._idle = self._idle, None
        if idle is not None:
            idle.close()

    @contextmanager
    def connection(self):
        # Exclusive checkout, never share a transaction between worker threads.
        # Concurrent requests can open their own connections as before.
        with self._pool_lock:
            db, self._idle = self._idle, None
        if db is None:
            db = sqlite3.connect(self.path, timeout=2, check_same_thread=False)
            db.row_factory = sqlite3.Row
        try:
            with db:
                yield db
            with self._pool_lock:
                if self._keep_idle and self._idle is None:
                    self._idle, db = db, None
        finally:
            if db is not None:
                db.close()

    def lookup(self, key, now):
        with self.connection() as db:
            rows = db.execute('''UPDATE links SET hits=hits+1,last_used=?
                WHERE request_key=? AND expires_at>? RETURNING response''', (now, key, now)).fetchall()
            if rows:
                return rows[0]['response'], None
            generation, = db.execute('SELECT value FROM cache_generation WHERE id=1').fetchone()
            return None, generation

    def peek(self, key, now):
        with self.connection() as db:
            row = db.execute('''SELECT value, response, created, last_used, expires_at FROM cache_generation
                LEFT JOIN links ON request_key=? AND expires_at>? WHERE cache_generation.id=1''', (key, now)).fetchone()
            return dict(row)

    def generation(self):
        with self.connection() as db:
            return db.execute('SELECT value FROM cache_generation WHERE id=1').fetchone()[0]

    def discard(self, key, created):
        with self.connection() as db:
            db.execute('DELETE FROM links WHERE request_key=? AND created=?', (key, created))

    def save(self, key, path, response, generation, now, ttl=LINK_CACHE_SECONDS):
        with self.connection() as db:
            db.execute('DELETE FROM links WHERE expires_at<=?', (now,))
            # A lookup started before clearing the cache must not put its link back.
            db.execute('''INSERT INTO links(request_key,path,response,created,expires_at,last_used)
                SELECT ?,?,?,?,?,? FROM cache_generation WHERE id=1 AND value=?
                ON CONFLICT(request_key) DO UPDATE SET path=excluded.path,response=excluded.response,
                    created=excluded.created,expires_at=excluded.expires_at,last_used=excluded.last_used,hits=0''',
                       (key, path, response, now, now + ttl, now, generation))

    def attempt(self, path, provider, prefetch, result, elapsed_ms, reason, user_agent, *, hit=None):
        """Commit usage, request telemetry and the conditional hit in one transaction."""
        now = time.time()
        with self.connection() as db:
            if hit:
                key, created = hit
                if not db.execute('''UPDATE links SET last_used=?,hits=hits+1
                        WHERE request_key=? AND created=? AND expires_at>?''',
                                  (now, key, created, now)).rowcount:
                    return False  # Cleared, expired or replaced while probing.
            if not prefetch and result in ('fetch', 'hit', 'refresh'):
                self._record_event(db, path, now, result == 'hit', user_agent)
            db.execute('''INSERT INTO link_attempts(path,created,provider,prefetch,result,elapsed_ms,reason)
                VALUES (?,?,?,?,?,?,?)''', (path, now, provider, int(prefetch), result, elapsed_ms, reason))
            db.execute('DELETE FROM link_attempts WHERE id <= last_insert_rowid() - ?', (MAX_LINK_EVENTS,))
            db.execute('DELETE FROM link_attempts WHERE created < ?', (now - EVENT_RETENTION_DAYS * 86400,))
            return True

    def page(self, page, page_size=20):
        now = time.time()
        with self.connection() as db:
            db.execute('BEGIN')
            total, = db.execute('SELECT COUNT(*) FROM links WHERE expires_at>?', (now,)).fetchone()
            pages = max(1, (total + page_size - 1) // page_size)
            page = min(page, pages)
            # The browser only receives file labels and cache metadata.
            rows = db.execute('''SELECT id,path,created,expires_at,hits,last_used,1 AS usable
                FROM links WHERE expires_at>? ORDER BY last_used DESC,id DESC LIMIT ? OFFSET ?''',
                              (now, page_size, (page - 1) * page_size))
            attempts = db.execute('''SELECT id,path,created,provider,prefetch,result,elapsed_ms,reason
                FROM link_attempts ORDER BY id DESC LIMIT 20''')
            return {'total': total, 'valid': total, 'page': page, 'pages': pages, 'page_size': page_size,
                    'items': [dict(row) for row in rows], 'attempts': [dict(row) for row in attempts]}

    def clear(self):
        with self.connection() as db:
            db.execute('UPDATE cache_generation SET value=value+1 WHERE id=1')
            return db.execute('DELETE FROM links').rowcount

    def record_event(self, path, now, *, cached=False, user_agent=''):
        """Record a NovaEmby GetDownloadUrlPath event for per-resource traffic auditing."""
        if not isinstance(path, str) or not path:
            return
        with self.connection() as db:
            self._record_event(db, path, now, cached, user_agent)

    @staticmethod
    def _record_event(db, path, now, cached, user_agent):
        db.execute('INSERT INTO link_events(path, created, cached, user_agent) VALUES (?, ?, ?, ?)',
                   (path, now, int(bool(cached)), _clean_ua(user_agent)))
        db.execute('DELETE FROM link_events WHERE created < ?', (now - EVENT_RETENTION_DAYS * 86400,))
        db.execute('''DELETE FROM link_events WHERE id <= (
            SELECT id FROM link_events ORDER BY id DESC LIMIT 1 OFFSET ?
        )''', (MAX_LINK_EVENTS,))

    def events_for_paths(self, paths):
        """Return aggregated link-fetch audit info keyed by Guangya path."""
        unique = list(dict.fromkeys(p for p in paths if isinstance(p, str) and p))
        if not unique:
            return {}
        placeholders = ','.join('?' for _ in unique)
        result = {}
        with self.connection() as db:
            rows = db.execute(
                f'''SELECT path, created, cached, user_agent FROM link_events
                    WHERE path IN ({placeholders}) ORDER BY created DESC, id DESC''',
                unique,
            ).fetchall()
        for row in rows:
            path = row['path']
            entry = result.setdefault(path, {
                'total': 0,
                'direct': 0,
                'cached': 0,
                'last_at': row['created'],
                'last_ua': row['user_agent'],
                'timestamps': [],
            })
            entry['total'] += 1
            if row['cached']:
                entry['cached'] += 1
            else:
                entry['direct'] += 1
            entry['timestamps'].append(row['created'])
        return result
