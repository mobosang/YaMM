"""Local-only OneMedia spans. A content hash alone is never a read capability."""
from contextlib import closing
import hashlib
import logging
from pathlib import Path
import re
import sqlite3
from threading import Lock
import time
from typing import NamedTuple

from .om_cache import fingerprint_sha1, json_object, mkv_layout
from .attachment_layout import (CLUSTER_ID, HEAD, LARGE_ATTACHMENT, MAX_SPANS, MIB,
                                SPAN_LIMIT, TAIL, inspect_layout, prefix_of)
from . import playback_plans

log = logging.getLogger(__name__)
LAYOUT = re.compile(r'[0-9]{1,19}(?::[0-9]{1,19}){3}')
LIMIT = 2048 * MIB
MAX_MIB = (2**63 - 1) // MIB
# SQLite substr is 1-based. content_key uses a one-digit kind and a 40-digit SHA-1.
SIZE_FIELD = len('2:' + '0' * 40 + ':') + 1
ETAG = re.compile(r'"[!#-~]{1,240}"')


class ByteSpan(NamedTuple):
    """Original bytes and their optional strong validator at a file offset."""
    offset: int
    data: bytes
    etag: str | None = ''


class ProbeSource(NamedTuple):
    """Keep the exact serialized STRM values for later identity checks."""
    plan_id: int
    path: str
    fingerprint: str
    om_hash: str

    @classmethod
    def from_item(cls, item):
        return cls(item['plan_id'], item['source'], item['fingerprint'], item['om_hash'])


class LinkBinding(NamedTuple):
    key: str
    size: int
    native: bool
    expires: float
    source: ProbeSource | None


def startup_enabled(router):
    """Check the router settings. Each caller also guards its own service prerequisites."""
    return bool(router.get('enabled') and router.get('startup_acceleration', True))


def content_key(optical_hash, size):
    if not isinstance(optical_hash, (tuple, list)) or len(optical_hash) != 2:
        return None
    kind, digest = optical_hash
    digest = fingerprint_sha1(kind, digest, size)
    return f'{kind}:{digest}:{size}' if digest else None


def span_etag(spans, *, for_probe=False):
    """Return the common strong validator, '' for untagged bytes, or None for conflicts.

    Only the local probe may mix checksummed untagged bytes with a strong tag.
    """
    tag = None
    for _, _, value in spans:
        value = value or ''
        if for_probe and not value:
            continue
        if value and (not isinstance(value, str) or not ETAG.fullmatch(value)):
            return None
        if tag is not None and value != tag:
            return None
        tag = value
    return tag or ''


def valid_layout(layout, size, tag):
    # A hint can only skip the header and preheat a bounded tail on the
    # already authorized object. It is never a capability to serve bytes.
    if (not isinstance(layout, str) or not LAYOUT.fullmatch(layout) or
            not isinstance(tag, str) or (tag and not ETAG.fullmatch(tag))):
        return False
    total, end, amount, index = map(int, layout.split(':'))
    return (total == size and 5 < end-amount <= HEAD and amount >= LARGE_ATTACHMENT
            and end <= total-5 and (not index or end < index < total and total-index <= 2*1024*1024))


class _PlaybackCatalog:
    """Project one SQLite snapshot into OM library rows, without live playback bindings."""

    def __init__(self, db):
        self.db = db

    def annotate(self, items):
        keys = [content_key((row['hash_type'], row['sha1']), row['size']) for row in items]
        entries = self.entries(keys)
        analyses = playback_plans.analyses(self.db, keys)
        for row, key in zip(items, keys):
            row['startup'] = entries.get((row['sha1'].lower(), row['hash_type'], row['size']))
            analysis = analyses.get(key) or self._legacy_analysis(key, row)
            if analysis:
                row['analysis'] = analysis

    def entries(self, keys=None):
        # Read offsets and lengths from the covering index. No video BLOBs,
        # signatures or storage paths are returned to the library page.
        # On short videos even the first Cluster can be in the last 16 MiB.
        # A verified offset supersedes the normal head/tail heuristic.
        sql = f'''WITH media AS (
                     SELECT key,segments,stored_bytes,head_bytes,cluster_bytes FROM om_startup_v3
                     UNION ALL
                     SELECT key,0,0,0,0 FROM p2_plans plan
                     WHERE NOT EXISTS (SELECT 1 FROM spans WHERE key=plan.key)
                 )
                 SELECT key,segments,stored_bytes,head_bytes,
                 coalesce(length(p.header)+length(pack.data),0) p2_bytes,
                 CASE WHEN p.cluster IS NULL THEN cluster_bytes ELSE (
                     SELECT coalesce(sum(min(s.start+length(s.data),p.cluster+{MIB})
                                         - max(s.start,p.cluster)),0)
                     FROM spans s INDEXED BY span_layout
                     WHERE s.key=p.key AND s.start<p.cluster+{MIB} AND s.start+length(s.data)>p.cluster
                 ) END cluster_bytes, last_used, NULL expires_at
                 FROM media LEFT JOIN startup_access USING(key)
                 LEFT JOIN p2_plans p USING(key) LEFT JOIN p2_packs pack ON pack.digest=p.pack'''
        if keys is not None:
            if not keys:
                return {}
            sql += ' WHERE key IN (' + ','.join('?' * len(keys)) + ')'
        items = {}
        for row in self.db.execute(sql, keys or ()):
            entry = dict(row)
            entry['tail_bytes'] = entry['stored_bytes'] - entry['head_bytes'] - entry['cluster_bytes']
            # Each version can serve its full prefix. Only the physical capacity
            # summary deduplicates the shared font pack across versions.
            if entry['p2_bytes']:
                entry['stored_bytes'] += entry['p2_bytes']
                entry['segments'] += 1
            kind, digest, size = entry.pop('key').split(':')
            items[digest, int(kind), int(size)] = entry
        return items

    def _legacy_analysis(self, key, row):
        """Reconstruct pre-upgrade hints from this page's local data only."""
        hint = row.get('mkv_layout')
        if row['startup'] and row['startup']['head_bytes']:
            first = self.db.execute('SELECT substr(data,1,?) FROM spans WHERE key=? AND start=0',
                                    (HEAD, key)).fetchone()
            if first:
                return inspect_layout(first[0], row['size'], hint)
        if not hint:
            layout = self.db.execute('SELECT layout,etag FROM mkv_layouts WHERE key=?', (key,)).fetchone()
            if layout and valid_layout(layout[0], row['size'], layout[1]):
                _, end, length, _ = map(int, layout[0].split(':'))
                hint = dict(attachmentBytes=length, attachmentEnd=end)
        if hint:
            return dict(hint, format='MKV', state='unverified',
                        reason='dependencies' if hint.get('attachmentBytes') else 'partial_header')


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
                -- Older P2 admissions copied the exact creation timestamp here.
                -- Keep independent access times recorded by playback.
                DELETE FROM startup_access WHERE key IN (
                    SELECT key FROM p2_plans JOIN startup_access USING(key) WHERE last_used=created);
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
    def _evict(db, overflow, *, protect=None):
        # One LRU entry per resource, including every stored range of that file.
        if overflow <= 0:
            return 0
        victims = []
        rows = db.execute('''WITH media AS (
                SELECT key,stored_bytes,created,first_row FROM om_startup_v3 UNION ALL
                SELECT key,length(header),created,rowid FROM p2_plans)
                SELECT key,sum(stored_bytes) FROM media LEFT JOIN startup_access USING(key)
                WHERE key IS NOT ?
                GROUP BY key ORDER BY coalesce(last_used,min(created)),min(created),min(first_row)''',
                          (protect,)).fetchall()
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
                db.execute('DELETE FROM startup_access WHERE NOT EXISTS '
                           '(SELECT 1 FROM spans WHERE key=startup_access.key)')
                db.execute('DELETE FROM media_analysis')
                db.execute('DELETE FROM mkv_layouts')

    def _binding(self, signature):
        with self.lock:
            binding = self.bindings.get(signature)
        if binding and binding.expires > time.monotonic():
            return binding

    def _native_binding(self, signature):
        binding = self._binding(signature)
        if binding and binding.native:
            return binding

    def store_probe(self, optical_hash, size, analysis, spans, layout):
        """Keep a complete P2 proof and its optional raw ranges in one admission."""
        if analysis and analysis.prefix is not None:
            return self.record_analysis(optical_hash, size, analysis, spans=spans)
        if spans:
            stored = self.put(optical_hash, size, spans, layout=layout,
                              observation=analysis.info if analysis else None)
            if stored == 'stored':
                return
        if analysis:
            self.record_analysis(optical_hash, size, analysis)

    def record_analysis(self, optical_hash, size, result, *, spans=()):
        key = content_key(optical_hash, size)
        if not key:
            return
        optional = self.validated_spans(size, spans, result.info) if spans else ()
        with closing(self.connect(timeout=1)) as db, db:
            db.execute('BEGIN IMMEDIATE')
            cap = self._capacity(db)
            info = playback_plans.save(db, key, size, result, cap, optional=optional or ())
            # Install the reference before evicting. Shared packs count once,
            # and only release space when the last reference disappears.
            if cap and info and info.get('state') == 'ready' and result.prefix is not None:
                self._evict(db, self._occupied(db) - cap, protect=key)
            return info

    @staticmethod
    def _touch(db, key, plan_checksum=None):
        # Hits must not wait on a writer or resurrect a concurrently removed entry.
        try:
            db.execute('PRAGMA busy_timeout=0')
            if plan_checksum is not None:
                db.execute('''INSERT OR REPLACE INTO startup_access
                    SELECT key,? FROM p2_plans WHERE key=? AND checksum=?''',
                           (time.time(), key, plan_checksum))
            else:
                db.execute('''INSERT OR REPLACE INTO startup_access
                    SELECT key,? FROM spans WHERE key=? LIMIT 1''', (time.time(), key))
            db.commit()
        except sqlite3.Error:
            pass

    def p2(self, signature):
        binding = self._native_binding(signature)
        if not binding:
            return
        try:
            with closing(self.connect()) as db:
                plan = playback_plans.load(db, binding.key, binding.size)
                if plan and binding == self._native_binding(signature):
                    self._touch(db, binding.key, plan.checksum)
                    return plan
        except (sqlite3.Error, ValueError, TypeError, IndexError):
            return

    def remember_layout(self, signature, layout, tag):
        binding = self._native_binding(signature)
        if not binding or not valid_layout(layout, binding.size, tag):
            return False
        now = time.time()
        try:
            with closing(self.connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                if binding != self._native_binding(signature):
                    return False
                db.execute('INSERT OR REPLACE INTO mkv_layouts VALUES(?,?,?,?)', (binding.key, layout, tag, now))
            return True
        except sqlite3.Error:
            return False

    def layout(self, signature):
        binding = self._native_binding(signature)
        if not binding:
            return
        try:
            with closing(self.connect()) as db:
                row = db.execute('SELECT layout,etag FROM mkv_layouts WHERE key=?', (binding.key,)).fetchone()
            if row and valid_layout(row[0], binding.size, row[1]) and binding == self._native_binding(signature):
                return row
        except sqlite3.Error:
            return

    def page(self, om, page, **filters):
        # Use a worker-local read connection so a large library never blocks
        # asyncio or builds a JSON array of every file key just to show 25 rows.
        with closing(self.connect(timeout=2)) as db:
            db.row_factory = sqlite3.Row
            db.execute('ATTACH DATABASE ? AS library', (str(om.path),))
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            result = om.page(page, startup_db=db, **filters)
            _PlaybackCatalog(db).annotate(result['items'])
            result['local_startup'] = self._summary(db)
            return result

    def catalog(self):
        try:
            with closing(self.connect()) as db:
                db.row_factory = sqlite3.Row
                return _PlaybackCatalog(db).entries()
        except (ValueError, sqlite3.Error):
            return None

    def bind(self, location, optical_hash, size, *, native, source: ProbeSource | None = None):
        key = content_key(optical_hash, size)
        if not key:
            return
        signature = hashlib.sha256(location.encode()).hexdigest()
        with self.lock:
            if len(self.bindings) >= 1024:
                self.bindings.pop(next(iter(self.bindings)))
            self.bindings[signature] = LinkBinding(key, size, native, time.monotonic() + 300, source)

    def probe_binding(self, signature):
        binding = self._binding(signature)
        if binding and binding.source:
            return binding

    def probe_spans(self, optical_hash, size, live=()) -> list[ByteSpan]:
        """Only checksummed original bytes, never a virtual P2 prefix or Void."""
        key = content_key(optical_hash, size)
        if not key:
            return []
        live = self.validated_spans(size, live) or []
        spans = []
        layout = None
        plan_cluster = None
        with closing(self.connect()) as db:
            # Only the original bytes in spans can seed a probe. A P2 plan
            # authorizes an offset, never the contents of its virtual prefix.
            row = db.execute('''SELECT a.document,p.cluster FROM media_analysis a
                                LEFT JOIN p2_plans p USING(key) WHERE a.key=?''', (key,)).fetchone()
            if row:
                layout = mkv_layout(json_object(row[0]), size)
                if layout and row[1] == layout.get('clusterOffset'):
                    plan_cluster = row[1]
            for offset, data, checksum, tag in db.execute(
                    'SELECT start,data,checksum,etag FROM spans WHERE key=? ORDER BY start LIMIT ?',
                    (key, MAX_SPANS + 1)):
                if hashlib.sha256(data).digest() != checksum:
                    return live
                if offset + len(data) <= HEAD or offset >= size - TAIL or layout:
                    spans.append(ByteSpan(offset, data, tag))
        saved = self.validated_spans(size, spans, layout, for_probe=True, plan_cluster=plan_cluster) or []
        if not live or not saved:
            return live or saved
        # A checked P2 window may lack a CDN validator. Never mix two
        # different strong validators, even if only one survives the merge.
        if span_etag(live + saved, for_probe=True) is None:
            return live
        merged = []
        for start, data, tag in sorted(live + saved, key=lambda span: span.offset):
            if merged:
                pos, prior, prior_tag = merged[-1]
                overlap = pos + len(prior) - start
                if overlap >= 0:
                    if prior[start-pos:start-pos+len(data)] != data[:overlap]:
                        return live
                    if prior_tag == tag:
                        merged[-1] = ByteSpan(pos, prior + data[overlap:], tag)
                        continue
                    # Keep tag boundaries intact for partially covered windows.
                    if overlap >= len(data):
                        continue
                    start, data = start + overlap, data[overlap:]
            merged.append(ByteSpan(start, data, tag))
        return self.validated_spans(size, merged, layout, for_probe=True, plan_cluster=plan_cluster) or live

    @staticmethod
    def validated_spans(size, spans, layout=None, *, for_probe=False, plan_cluster=None) -> list[ByteSpan] | None:
        """Writes and live handoffs require a uniform validator. Only a local
        probe may combine verified untagged bytes and one strong validator."""
        if not spans or len(spans) > MAX_SPANS or span_etag(spans, for_probe=for_probe) is None:
            return
        layout = mkv_layout(layout, size) or {}
        cluster = layout.get('clusterOffset')
        verified = for_probe and cluster is not None and cluster == plan_cluster
        if not verified and layout.get('attachmentBytes', 0) < LARGE_ATTACHMENT:
            cluster = None
        if cluster is not None:
            cluster_end = cluster + MIB if verified else min(cluster + HEAD, size - TAIL)
        rows, used, end = [], 0, 0
        for start, data, etag in spans:
            etag = etag or ''
            used += len(data)
            # Only an observed Cluster can add a third window. A guessed end
            # of Attachments or an arbitrary gap cannot authorize a media read.
            middle = (cluster is not None and cluster <= start and
                       start + len(data) <= cluster_end and
                      (start == cluster and data.startswith(CLUSTER_ID) or start > cluster and start == end))
            if (start < end or not data or start + len(data) > size or used > SPAN_LIMIT
                    or (start + len(data) > HEAD and start < size - TAIL and not middle)):
                return
            end = start + len(data)
            rows.append(ByteSpan(start, data, etag))
        return rows

    def put(self, optical_hash, size, spans, *, fill_only=False, layout=None, observation=None):
        key = content_key(optical_hash, size)
        if not key:
            return
        spans = self.validated_spans(size, spans, layout)
        if not spans:
            return
        now = time.time()
        used = sum(len(data) for _, data, _ in spans)
        rows = [(key, start, data, hashlib.sha256(data).digest(), tag, now) for start, data, tag in spans]
        if observation is None and (head := prefix_of(spans)):
            observation = inspect_layout(head, size, layout)
        try:
            with closing(self.connect()) as db, db:
                db.execute('BEGIN IMMEDIATE')
                # Check for concurrent STRM writes under the same write lock.
                # Historical reads must never replace a live entry or evict one.
                plan = db.execute('''SELECT length(header)+length(data),cluster FROM p2_plans
                    JOIN p2_packs ON digest=pack WHERE key=?''', (key,)).fetchone()
                if fill_only and (plan or db.execute('SELECT 1 FROM spans WHERE key=?', (key,)).fetchone()):
                    return 'exists'
                if plan and playback_plans.has_cached_pair(db, key, plan[1], size):
                    return 'exists'
                capacity = self._capacity(db)
                if capacity and used + (plan[0] if plan else 0) > capacity:
                    return 'full'
                db.execute('DELETE FROM spans WHERE key=?', (key,))
                if capacity:
                    overflow = used + self._occupied(db) - capacity
                    if overflow > 0 and fill_only:
                        return 'full'
                    self._evict(db, overflow, protect=key)
                db.executemany('INSERT INTO spans VALUES (?,?,?,?,?,?)', rows)
                if observation:
                    playback_plans.observe(db, key, observation)
            return 'stored'
        except sqlite3.Error as error:
            log.warning('Local playback cache write skipped (%s)', type(error).__name__)

    def read(self, signature, start, length, validator=''):
        binding = self._binding(signature)
        if not binding or start < 0 or not 0 < length <= SPAN_LIMIT - HEAD:
            return
        key, size = binding.key, binding.size
        # Path-only CD2 links require the current CDN's strong ETag as well.
        if start + length > size or (not binding.native and not validator):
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
                    if self._binding(signature) != binding:
                        return
                    self._touch(db, key)
                    return bytes(data), size, tag
        except sqlite3.Error:
            return
