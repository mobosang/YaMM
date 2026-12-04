import sqlite3
import time
from contextlib import closing, contextmanager
from pathlib import Path


LINK_CACHE_SECONDS = 300


class CD2LinkCache:
    def __init__(self, path):
        self.path = Path(path)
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
            ''')

    @contextmanager
    def connection(self):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.row_factory = sqlite3.Row
            yield db

    def lookup(self, key, now):
        with self.connection() as db:
            rows = db.execute('''UPDATE links SET hits=hits+1,last_used=?
                WHERE request_key=? AND expires_at>? RETURNING response''', (now, key, now)).fetchall()
            if rows:
                return rows[0]['response'], None
            generation, = db.execute('SELECT value FROM cache_generation WHERE id=1').fetchone()
            return None, generation

    def save(self, key, path, response, generation, now):
        with self.connection() as db:
            db.execute('DELETE FROM links WHERE expires_at<=?', (now,))
            # A lookup started before clearing the cache must not put its link back.
            db.execute('''INSERT INTO links(request_key,path,response,created,expires_at,last_used)
                SELECT ?,?,?,?,?,? FROM cache_generation WHERE id=1 AND value=?
                ON CONFLICT(request_key) DO UPDATE SET path=excluded.path,response=excluded.response,
                    created=excluded.created,expires_at=excluded.expires_at,last_used=excluded.last_used,hits=0''',
                       (key, path, response, now, now + LINK_CACHE_SECONDS, now, generation))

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
            return {'total': total, 'valid': total, 'page': page, 'pages': pages, 'page_size': page_size,
                    'items': [dict(row) for row in rows]}

    def clear(self):
        with self.connection() as db:
            db.execute('UPDATE cache_generation SET value=value+1 WHERE id=1')
            return db.execute('DELETE FROM links').rowcount
