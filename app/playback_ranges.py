"""Local-only OneMedia spans. A content hash alone is never a read capability."""
from contextlib import closing
import hashlib
import logging
from pathlib import Path
import re
import sqlite3
from threading import Lock
import time

from .om_cache import fingerprint_sha1, mkv_layout

log = logging.getLogger(__name__)
HEAD = 256 * 1024
LARGE_ATTACHMENT = 8 * 1024 * 1024
MAX_LAYOUTS = 4096
LAYOUT = re.compile(r'[0-9]{1,19}(?::[0-9]{1,19}){3}')
TAIL = 16 * 1024 * 1024
LIMIT = 2048 * 1024 * 1024
TTL = 7 * 86400
# SQLite substr is 1-based. content_key uses a one-digit kind and a 40-digit SHA-1.
SIZE_FIELD = len('2:' + '0' * 40 + ':') + 1
ETAG = re.compile(r'"[!#-~]{1,240}"')


def content_key(optical_hash, size):
    if not isinstance(optical_hash, (tuple, list)) or len(optical_hash) != 2:
        return None
    kind, digest = optical_hash
    digest = fingerprint_sha1(kind, digest, size)
    return f'{kind}:{digest}:{size}' if digest else None


def valid_layout(layout, size, tag):
    # A hint can only skip the header and preheat a bounded tail on the
    # already authorized object. It is never a capability to serve bytes.
    if (not isinstance(layout, str) or not LAYOUT.fullmatch(layout) or
            not isinstance(tag, str) or (tag and not ETAG.fullmatch(tag))):
        return False
    total, end, amount, index = map(int, layout.split(':'))
    return (total == size and 5 < end-amount <= HEAD and amount >= LARGE_ATTACHMENT
            and end <= total-5 and (not index or end < index < total and total-index <= 2*1024*1024))


class PlaybackRanges:
    def __init__(self, path):
        self.path = Path(path)
        self.lock = Lock()
        self.bindings = {}
        self.path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        with closing(self.connect()) as db:
            db.executescript(f'''
                CREATE TABLE IF NOT EXISTS spans (
                    key TEXT, start INTEGER, data BLOB NOT NULL, checksum BLOB NOT NULL,
                    etag TEXT NOT NULL, created REAL NOT NULL, PRIMARY KEY(key,start));
                CREATE INDEX IF NOT EXISTS oldest ON spans(created);
                CREATE INDEX IF NOT EXISTS span_layout ON spans(key, start, length(data), created);
                CREATE TABLE IF NOT EXISTS mkv_layouts (
                    key TEXT PRIMARY KEY, layout TEXT NOT NULL, etag TEXT NOT NULL, created REAL NOT NULL);
                CREATE INDEX IF NOT EXISTS layout_age ON mkv_layouts(created);
                CREATE VIEW IF NOT EXISTS om_startup_v2 AS
                    SELECT key, count(*) segments, sum(length(data)) stored_bytes,
                        sum(min(max({HEAD}-start,0),length(data))) head_bytes,
                        sum(CASE WHEN start>={HEAD} AND start<cast(substr(key,{SIZE_FIELD}) AS INTEGER)-{TAIL}
                            THEN length(data) ELSE 0 END) cluster_bytes,
                        min(created)+{TTL} expires_at
                    FROM spans INDEXED BY span_layout GROUP BY key;
            ''')

    def connect(self):
        return sqlite3.connect(self.path, timeout=.025)

    def invalidate(self):
        with self.lock:
            self.bindings.clear()

    def clear(self):
        self.invalidate()
        with closing(self.connect()) as db, db:
            db.execute('DELETE FROM spans')
            db.execute('DELETE FROM mkv_layouts')

    def _native_binding(self, signature):
        with self.lock:
            binding = self.bindings.get(signature)
        if binding and binding[2] and binding[3] > time.monotonic():
            return binding[:2]

    def remember_layout(self, signature, layout, tag):
        binding = self._native_binding(signature)
        if not binding or not valid_layout(layout, binding[1], tag):
            return False
        now = time.time()
        try:
            with closing(self.connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                if binding != self._native_binding(signature):
                    return False
                db.execute('DELETE FROM mkv_layouts WHERE created<=?', (now-TTL,))
                db.execute('INSERT OR REPLACE INTO mkv_layouts VALUES(?,?,?,?)', (binding[0], layout, tag, now))
                db.execute('''DELETE FROM mkv_layouts WHERE rowid IN (
                    SELECT rowid FROM mkv_layouts ORDER BY created DESC,rowid DESC LIMIT -1 OFFSET ?)''',
                           (MAX_LAYOUTS,))
            return True
        except sqlite3.Error:
            return False

    def layout(self, signature):
        binding = self._native_binding(signature)
        if not binding:
            return
        try:
            with closing(self.connect()) as db:
                row = db.execute('SELECT layout,etag FROM mkv_layouts WHERE key=? AND created>?',
                                 (binding[0], time.time()-TTL)).fetchone()
            if row and valid_layout(row[0], binding[1], row[1]) and binding == self._native_binding(signature):
                return row
        except sqlite3.Error:
            return

    def catalog(self):
        # Read offsets and lengths from the covering index. No video BLOBs,
        # signatures or storage paths are returned to the library page.
        items = {}
        try:
            with closing(self.connect()) as db:
                db.row_factory = sqlite3.Row
                for row in db.execute('SELECT * FROM om_startup_v2 WHERE expires_at>?', (time.time(),)):
                    entry = dict(row)
                    entry['tail_bytes'] = entry['stored_bytes'] - entry['head_bytes'] - entry['cluster_bytes']
                    kind, digest, size = entry.pop('key').split(':')
                    items[digest, int(kind), int(size)] = entry
            return items
        except (ValueError, sqlite3.Error):
            return None

    def bind(self, location, optical_hash, size, *, native):
        key = content_key(optical_hash, size)
        if not key:
            return
        signature = hashlib.sha256(location.encode()).hexdigest()
        with self.lock:
            if len(self.bindings) >= 1024:
                self.bindings.pop(next(iter(self.bindings)))
            self.bindings[signature] = key, size, native, time.monotonic() + 300

    def put(self, optical_hash, size, spans, *, fill_only=False, layout=None):
        key = content_key(optical_hash, size)
        if not key or not spans or len(spans) > 128:
            return
        now = time.time()
        layout = mkv_layout(layout, size) or {}
        cluster = layout.get('clusterOffset') if layout.get('attachmentBytes', 0) >= LARGE_ATTACHMENT else None
        rows, used, end = [], 0, 0
        tag = spans[0][2] or ''
        if tag and (not isinstance(tag, str) or not ETAG.fullmatch(tag)):
            return
        for start, data, etag in spans:
            used += len(data)
            # Only an observed Cluster can add a third window. A guessed end
            # of Attachments or an arbitrary gap cannot authorize a media read.
            middle = (cluster is not None and cluster <= start and
                      start + len(data) <= min(cluster + HEAD, size - TAIL) and
                      (start == cluster and data.startswith(b'\x1f\x43\xb6\x75') or start > cluster and start == end))
            if (start < end or not data or start + len(data) > size or used > 2304 * 1024
                    or (start + len(data) > HEAD and start < size - TAIL and not middle) or (etag or '') != tag):
                return
            end = start + len(data)
            rows.append((key, start, data, hashlib.sha256(data).digest(), tag, now))
        try:
            with closing(self.connect()) as db, db:
                db.execute('DELETE FROM spans WHERE created < ?', (now-TTL,))
                # Check for concurrent STRM writes under the same write lock.
                # Historical reads must never replace a live entry or evict one.
                if fill_only and db.execute('SELECT 1 FROM spans WHERE key=?', (key,)).fetchone():
                    return 'exists'
                db.execute('DELETE FROM spans WHERE key=?', (key,))
                overflow = used + db.execute('SELECT coalesce(sum(length(data)),0) FROM spans').fetchone()[0] - LIMIT
                if overflow > 0:
                    if fill_only:
                        return 'full'
                    for victim, amount in db.execute('''SELECT key,sum(length(data)) FROM spans
                            GROUP BY key ORDER BY min(created)''').fetchall():
                        db.execute('DELETE FROM spans WHERE key=?', (victim,))
                        overflow -= amount
                        if overflow <= 0:
                            break
                db.executemany('INSERT INTO spans VALUES (?,?,?,?,?,?)', rows)
            return 'stored'
        except sqlite3.Error as error:
            log.warning('Local playback cache write skipped (%s)', type(error).__name__)

    def read(self, signature, start, length, validator=''):
        with self.lock:
            binding = self.bindings.get(signature)
        if not binding or binding[3] <= time.monotonic() or start < 0 or not 0 < length <= 2*1024*1024:
            return
        key, size, native, _ = binding
        # Path-only CD2 links require the current CDN's strong ETag as well.
        if start + length > size or (not native and not validator):
            return
        try:
            with closing(self.connect()) as db:
                rows = db.execute('''SELECT start,data,checksum,etag FROM spans
                    WHERE key=? AND created>=? AND start<? AND start+length(data)>? ORDER BY start''',
                    (key, time.time()-TTL, start+length, start))
                data = bytearray()
                for offset, chunk, checksum, tag in rows:
                    if (offset > start + len(data) or (validator and validator != tag)
                            or (tag and not ETAG.fullmatch(tag)) or hashlib.sha256(chunk).digest() != checksum):
                        return
                    first = start + len(data) - offset
                    data.extend(chunk[first:first+length-len(data)])
                    if len(data) == length:
                        return bytes(data), size, tag
                if data and tag:
                    return bytes(data), size, tag
        except sqlite3.Error:
            return
