"""Local-only OneMedia spans. A content hash alone is never a read capability."""
from contextlib import closing
import hashlib
import json
import logging
from pathlib import Path
import re
import sqlite3
from threading import Lock
import time

from .om_cache import fingerprint_sha1, mkv_layout
from .attachment_layout import inspect_layout, prefix_of

log = logging.getLogger(__name__)
HEAD = 256 * 1024
LARGE_ATTACHMENT = 8 * 1024 * 1024
LAYOUT = re.compile(r'[0-9]{1,19}(?::[0-9]{1,19}){3}')
TAIL = 16 * 1024 * 1024
LIMIT = 2048 * 1024 * 1024
MIB = 1024 * 1024
SPAN_LIMIT = HEAD + 2*MIB
MAX_MIB = (2**63 - 1) // MIB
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
            db.execute('PRAGMA journal_mode=WAL')
            db.executescript(f'''
                CREATE TABLE IF NOT EXISTS spans (
                    key TEXT, start INTEGER, data BLOB NOT NULL, checksum BLOB NOT NULL,
                    etag TEXT NOT NULL, created REAL NOT NULL, PRIMARY KEY(key,start));
                CREATE INDEX IF NOT EXISTS oldest ON spans(created);
                CREATE INDEX IF NOT EXISTS span_layout ON spans(key, start, length(data), created);
                CREATE TABLE IF NOT EXISTS mkv_layouts (
                    key TEXT PRIMARY KEY, layout TEXT NOT NULL, etag TEXT NOT NULL, created REAL NOT NULL);
                CREATE INDEX IF NOT EXISTS layout_age ON mkv_layouts(created);
                CREATE TABLE IF NOT EXISTS media_analysis (
                    key TEXT PRIMARY KEY, document TEXT NOT NULL);
                CREATE TABLE IF NOT EXISTS p2_packs (
                    digest TEXT PRIMARY KEY, data BLOB NOT NULL);
                CREATE TABLE IF NOT EXISTS p2_plans (
                    key TEXT PRIMARY KEY, header BLOB NOT NULL, pack TEXT NOT NULL,
                    cluster INTEGER NOT NULL, checksum TEXT NOT NULL, created REAL NOT NULL);
                CREATE INDEX IF NOT EXISTS p2_by_pack ON p2_plans(pack);
                CREATE TRIGGER IF NOT EXISTS p2_release AFTER DELETE ON p2_plans
                BEGIN
                    DELETE FROM p2_packs WHERE digest=old.pack
                      AND NOT EXISTS (SELECT 1 FROM p2_plans WHERE pack=old.pack);
                END;
                CREATE TABLE IF NOT EXISTS startup_settings (
                    id INTEGER PRIMARY KEY CHECK(id=1), capacity INTEGER NOT NULL CHECK(capacity>=0));
                CREATE TABLE IF NOT EXISTS startup_access (
                    key TEXT PRIMARY KEY, last_used REAL NOT NULL) WITHOUT ROWID;
                DROP VIEW IF EXISTS om_startup_v2;
                CREATE VIEW IF NOT EXISTS om_startup_v3 AS
                    SELECT key, count(*) segments, sum(length(data)) stored_bytes,
                        sum(min(max({HEAD}-start,0),length(data))) head_bytes,
                        sum(CASE WHEN start>={HEAD} AND start<cast(substr(key,{SIZE_FIELD}) AS INTEGER)-{TAIL}
                            THEN length(data) ELSE 0 END) cluster_bytes,
                        min(created) created, min(rowid) first_row
                    FROM spans INDEXED BY span_layout GROUP BY key;
            ''')

    def connect(self, timeout=.025):
        db = sqlite3.connect(self.path, timeout=timeout)
        db.execute('PRAGMA synchronous=NORMAL')
        return db

    @staticmethod
    def _capacity(db):
        row = db.execute('SELECT capacity FROM startup_settings WHERE id=1').fetchone()
        return row[0] if row else LIMIT

    @staticmethod
    def _occupied(db):
        return db.execute('''SELECT
            coalesce((SELECT sum(length(data)) FROM spans INDEXED BY span_layout),0) +
            coalesce((SELECT sum(length(data)) FROM p2_packs),0) +
            coalesce((SELECT sum(length(header)) FROM p2_plans),0)''').fetchone()[0]

    def _summary(self, db):
        files = db.execute('''SELECT (SELECT count(DISTINCT key) FROM spans INDEXED BY span_layout) +
            (SELECT count(*) FROM p2_plans p WHERE NOT EXISTS
                (SELECT 1 FROM spans WHERE key=p.key))''').fetchone()[0]
        layouts = db.execute('''SELECT (SELECT count(*) FROM media_analysis) +
            (SELECT count(*) FROM mkv_layouts m WHERE NOT EXISTS
                (SELECT 1 FROM media_analysis WHERE key=m.key))''').fetchone()[0]
        return dict(capacity=self._capacity(db), files=files, bytes=self._occupied(db), layouts=layouts)

    def summary(self):
        with closing(self.connect(timeout=2)) as db:
            db.execute('BEGIN')
            return self._summary(db)

    def backfill_space(self, key):
        """Return None for existing entries and a negative number for unlimited space."""
        with closing(self.connect()) as db:
            db.execute('BEGIN')
            if db.execute('SELECT 1 FROM spans WHERE key=? UNION ALL SELECT 1 FROM p2_plans WHERE key=?',
                          (key, key)).fetchone():
                return None
            capacity = self._capacity(db)
            return max(0, capacity-self._occupied(db)) if capacity else -1

    @staticmethod
    def _evict(db, overflow):
        # One LRU entry per resource, including every stored range of that file.
        if overflow <= 0:
            return 0
        victims = []
        rows = db.execute('''WITH media AS (
                SELECT key,stored_bytes,created,first_row FROM om_startup_v3 UNION ALL
                SELECT key,length(header),created,rowid FROM p2_plans)
                SELECT key,sum(stored_bytes) FROM media LEFT JOIN startup_access USING(key)
                GROUP BY key ORDER BY coalesce(last_used,min(created)),min(created),min(first_row)''').fetchall()
        for key, amount in rows:
            freed = db.execute('''SELECT length(data) FROM p2_packs WHERE digest =
                (SELECT pack FROM p2_plans WHERE key=?) AND
                (SELECT count(*) FROM p2_plans WHERE pack=digest)=1''', (key,)).fetchone()
            db.execute('DELETE FROM p2_plans WHERE key=?', (key,))
            victims.append((key,))
            overflow -= amount + (freed[0] if freed else 0)
            if overflow <= 0:
                break
        db.executemany('DELETE FROM spans WHERE key=?', victims)
        db.executemany('DELETE FROM startup_access WHERE key=?', victims)
        return len(victims)

    def configure(self, capacity_mib, *, confirm=False):
        if type(capacity_mib) is not int or not 0 <= capacity_mib <= MAX_MIB:
            raise ValueError('容量必须为非负整数，单位 MiB')
        capacity = capacity_mib * MIB
        with closing(self.connect(timeout=5)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            overflow = self._occupied(db)-capacity if capacity else 0
            if overflow > 0 and not confirm:
                raise ValueError('容量低于已用空间，需确认后才能移除最久未使用的片段')
            count = self._evict(db, overflow)
            db.execute('INSERT OR REPLACE INTO startup_settings VALUES (1,?)', (capacity,))
        return count

    def invalidate(self):
        with self.lock:
            self.bindings.clear()

    def clear(self, target='all'):
        if target not in ('spans', 'layouts', 'all'):
            raise ValueError('清理目标无效')
        with closing(self.connect(timeout=5)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            self.invalidate()
            if target in ('spans', 'all'):
                db.execute('DELETE FROM p2_plans')
                db.execute('DELETE FROM spans')
                db.execute('DELETE FROM startup_access')
            if target in ('layouts', 'all'):
                db.execute('DELETE FROM p2_plans')
                db.execute('DELETE FROM media_analysis')
                db.execute('DELETE FROM mkv_layouts')

    def _native_binding(self, signature):
        with self.lock:
            binding = self.bindings.get(signature)
        if binding and binding[2] and binding[3] > time.monotonic():
            return binding[:2]

    @staticmethod
    def _fill_p2_spans(db, key, size, result, remaining, now):
        """Keep the first player read and tail together, without replacing OneMedia spans."""
        cluster = result.info['clusterOffset']
        cues = size - len(result.cues)
        if (len(result.cluster) != MIB or not result.cluster.startswith(b'\x1f\x43\xb6\x75')
                or not result.cues.startswith(b'\x1c\x53\xbb\x6b') or len(result.cues) > 2*MIB
                or cues != result.info.get('cuesOffset') or cues < cluster + MIB):
            return
        existing = db.execute('SELECT start,length(data) FROM spans WHERE key=? ORDER BY start',
                              (key,)).fetchall()
        budget = min(remaining, SPAN_LIMIT - sum(n for _, n in existing))
        missing = []
        for start, data in ((cluster, result.cluster), (cues, result.cues)):
            pos, end = start, start + len(data)
            for offset, length in existing:
                if offset >= end or pos >= end:
                    break
                if offset > pos:
                    missing.append((pos, data[pos-start:offset-start]))
                pos = max(pos, offset + length)
            if pos < end:
                missing.append((pos, data[pos-start:]))
        if len(missing) + len(existing) > 128 or sum(len(v) for _, v in missing) > budget:
            return
        # These bytes are bound to the verified hash, never to a CDN ETag.
        db.executemany('INSERT INTO spans VALUES(?,?,?,?,?,?)',
                       ((key, offset, block, hashlib.sha256(block).digest(), '', now) for offset, block in missing))

    def record_analysis(self, optical_hash, size, result):
        """A partial observation never supersedes a full, local file proof."""
        key = content_key(optical_hash, size)
        if not key:
            return
        info, prefix = result.info, result.prefix
        with closing(self.connect(timeout=1)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            if prefix is None:
                self._observe(db, key, info)
                return info
            off, cluster = info['attachmentOffset'], info['clusterOffset']
            if not (info.get('format') == 'MKV' and info.get('state') == 'ready'
                    and 0 < off <= HEAD and off < len(prefix) <= 2*MIB and len(prefix)+2*MIB <= cluster < size):
                return
            pack = prefix[off:]
            digest = hashlib.sha256(pack).hexdigest()
            checksum = hashlib.sha256(prefix).hexdigest()
            cap = self._capacity(db)
            db.execute('DELETE FROM p2_plans WHERE key=?', (key,))
            shared = db.execute('SELECT 1 FROM p2_packs WHERE digest=?', (digest,)).fetchone()
            remaining = cap - self._occupied(db) - (off if shared else len(prefix)) if cap else SPAN_LIMIT
            if remaining < 0:
                info = dict(info, state='original', reason='capacity')
            else:
                db.execute('INSERT OR IGNORE INTO p2_packs VALUES(?,?)', (digest, pack))
                now = time.time()
                db.execute('INSERT INTO p2_plans VALUES(?,?,?,?,?,?)',
                           (key, prefix[:off], digest, cluster, checksum, now))
                self._fill_p2_spans(db, key, size, result, remaining, now)
                db.execute('INSERT OR REPLACE INTO startup_access VALUES(?,?)', (key, now))
            db.execute('INSERT OR REPLACE INTO media_analysis VALUES(?,?)',
                       (key, json.dumps(info, separators=(',', ':'))))
            return info

    @staticmethod
    def _observe(db, key, info):
        db.execute("""INSERT INTO media_analysis VALUES(?,?) ON CONFLICT(key) DO UPDATE SET
            document=excluded.document WHERE json_extract(document,'$.state')!='ready'
            AND (json_extract(document,'$.attachmentBytes') IS NULL OR
                 json_array_length(excluded.document,'$.attachments') >
                 json_array_length(document,'$.attachments'))""", (key, json.dumps(info)))

    def p2(self, signature):
        binding = self._native_binding(signature)
        if not binding:
            return
        key, size = binding
        try:
            with closing(self.connect()) as db:
                row = db.execute('''SELECT header,data,cluster,checksum FROM p2_plans
                    JOIN p2_packs ON digest=pack WHERE key=? AND length(header)+length(data)<=?''',
                    (key, 2*MIB)).fetchone()
                if not row:
                    return
                header, pack, cluster, checksum = row
                prefix = header+pack
                if (hashlib.sha256(prefix).hexdigest() != checksum or not len(prefix)+2*MIB <= cluster < size
                        or prefix[-5] != 0xec or int.from_bytes(prefix[-4:], 'big') != (1<<28)+cluster-len(prefix)
                        or binding != self._native_binding(signature)):
                    return
                try:
                    db.execute('PRAGMA busy_timeout=0')
                    db.execute('UPDATE startup_access SET last_used=? WHERE key=?', (time.time(), key))
                    db.commit()
                except sqlite3.Error:
                    pass
                return prefix, cluster, size, checksum
        except (sqlite3.Error, ValueError, TypeError, IndexError):
            return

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
                db.execute('INSERT OR REPLACE INTO mkv_layouts VALUES(?,?,?,?)', (binding[0], layout, tag, now))
            return True
        except sqlite3.Error:
            return False

    def layout(self, signature):
        binding = self._native_binding(signature)
        if not binding:
            return
        try:
            with closing(self.connect()) as db:
                row = db.execute('SELECT layout,etag FROM mkv_layouts WHERE key=?', (binding[0],)).fetchone()
            if row and valid_layout(row[0], binding[1], row[1]) and binding == self._native_binding(signature):
                return row
        except sqlite3.Error:
            return

    @staticmethod
    def _catalog(db, keys=None):
        # Read offsets and lengths from the covering index. No video BLOBs,
        # signatures or storage paths are returned to the library page.
        sql = '''SELECT key,segments,stored_bytes,head_bytes,cluster_bytes,
                 last_used, NULL expires_at FROM om_startup_v3 LEFT JOIN startup_access USING(key)'''
        if keys is not None:
            if not keys:
                return {}
            sql += ' WHERE key IN (' + ','.join('?' * len(keys)) + ')'
        items = {}
        for row in db.execute(sql, keys or ()):
            entry = dict(row)
            entry['tail_bytes'] = entry['stored_bytes'] - entry['head_bytes'] - entry['cluster_bytes']
            kind, digest, size = entry.pop('key').split(':')
            items[digest, int(kind), int(size)] = entry
        return items

    def page(self, om, page, **filters):
        # Use a worker-local read connection so a large library never blocks
        # asyncio or builds a JSON array of every file key just to show 25 rows.
        with closing(self.connect(timeout=2)) as db:
            db.row_factory = sqlite3.Row
            db.execute('ATTACH DATABASE ? AS library', (str(om.path),))
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            result = om.page(page, startup_db=db, **filters)
            keys = [(row['sha1'].lower(),row['hash_type'],row['size']) for row in result['items']]
            entries = self._catalog(db, [f'{kind}:{sha}:{size}' for sha,kind,size in keys])
            for row, key in zip(result['items'], keys):
                row['startup'] = entries.get(key)
                token = f'{key[1]}:{key[0]}:{key[2]}'
                saved = db.execute('''SELECT document, p.key FROM media_analysis
                    LEFT JOIN p2_plans p USING(key) WHERE media_analysis.key=?''', (token,)).fetchone()
                if saved:
                    try:
                        observed = json.loads(saved[0])
                    except (ValueError, TypeError):
                        continue
                    if not isinstance(observed, dict):
                        continue
                    if observed.get('state') == 'ready' and not saved[1]:
                        observed.update(state='original', reason='evicted')
                    row['analysis'] = observed
                elif row['startup'] and row['startup']['head_bytes']:
                    # Pre-upgrade entries. Only inspect this page, with no cloud I/O.
                    first = db.execute('SELECT substr(data,1,?) FROM spans WHERE key=? AND start=0',
                                       (HEAD, token)).fetchone()
                    if first:
                        row['analysis'] = inspect_layout(first[0], key[2], row.get('mkv_layout'))
                if 'analysis' not in row:
                    hint = row.get('mkv_layout')
                    if not hint:
                        layout = db.execute('SELECT layout,etag FROM mkv_layouts WHERE key=?', (token,)).fetchone()
                        if layout and valid_layout(layout[0], key[2], layout[1]):
                            _, end, length, _ = map(int, layout[0].split(':'))
                            hint = dict(attachmentBytes=length, attachmentEnd=end)
                    if hint:
                        row['analysis'] = dict(hint, format='MKV', state='unverified',
                                               reason='dependencies' if hint.get('attachmentBytes') else 'partial_header')
            result['local_startup'] = self._summary(db)
            return result

    def catalog(self):
        try:
            with closing(self.connect()) as db:
                db.row_factory = sqlite3.Row
                return self._catalog(db)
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

    def put(self, optical_hash, size, spans, *, fill_only=False, layout=None, observation=None):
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
            if (start < end or not data or start + len(data) > size or used > SPAN_LIMIT
                    or (start + len(data) > HEAD and start < size - TAIL and not middle) or (etag or '') != tag):
                return
            end = start + len(data)
            rows.append((key, start, data, hashlib.sha256(data).digest(), tag, now))
        if observation is None and (head := prefix_of(spans)):
            observation = inspect_layout(head, size, layout)
        try:
            with closing(self.connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                # Check for concurrent STRM writes under the same write lock.
                # Historical reads must never replace a live entry or evict one.
                if fill_only and db.execute('SELECT 1 FROM spans WHERE key=?', (key,)).fetchone():
                    return 'exists'
                capacity = self._capacity(db)
                if capacity and used > capacity:
                    return 'full'
                db.execute('DELETE FROM spans WHERE key=?', (key,))
                if capacity:
                    overflow = used + self._occupied(db) - capacity
                    if overflow > 0 and fill_only:
                        return 'full'
                    self._evict(db, overflow)
                db.execute('DELETE FROM startup_access WHERE key=?', (key,))
                db.executemany('INSERT INTO spans VALUES (?,?,?,?,?,?)', rows)
                if observation:
                    self._observe(db, key, observation)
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
                    WHERE key=? AND start<? AND start+length(data)>? ORDER BY start''',
                    (key, start+length, start))
                data = bytearray()
                for offset, chunk, checksum, tag in rows:
                    if (offset > start + len(data) or (validator and validator != tag)
                            or (tag and not ETAG.fullmatch(tag)) or hashlib.sha256(chunk).digest() != checksum):
                        return
                    first = start + len(data) - offset
                    data.extend(chunk[first:first+length-len(data)])
                    if len(data) == length:
                        break
                rows.close()
                if data and (len(data) == length or tag):
                    with self.lock:
                        if self.bindings.get(signature) != binding or binding[3] <= time.monotonic():
                            return
                    # Recording a validated hit must never wait for a concurrent writer.
                    try:
                        db.execute('PRAGMA busy_timeout=0')
                        db.execute('''INSERT OR REPLACE INTO startup_access
                            SELECT ?,? WHERE EXISTS (SELECT 1 FROM spans WHERE key=?)''',
                                   (key, time.time(), key))
                        db.commit()
                    except sqlite3.Error:
                        pass
                    return bytes(data), size, tag
        except sqlite3.Error:
            return
