import hashlib
import json
import os
import re
import sqlite3
import stat
import tempfile
import time
import unicodedata
from collections import OrderedDict
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from xml.etree import ElementTree


@dataclass(frozen=True)
class BlobRef:
    """A verified inline asset or a content address for the streaming worker."""
    digest: str
    size: int
    data: bytes | None = None


MAX_ASSET_BYTES = 8 * 1024 * 1024
# Small, fully cached bundles are cheaper to materialize than a worker round trip.
INLINE_BUNDLE_BYTES = 1024 * 1024
ROLES = frozenset(('nfo', 'mediainfo', 'tvshow', 'poster', 'fanart', 'logo', 'still'))
SHARED_ROLES = frozenset(('tvshow', 'poster', 'fanart', 'logo'))
SHARED_FILE_LIMIT = 512
SHA1 = re.compile(r'[0-9a-f]{40}')
ENTRY_SCHEMA = '''
CREATE TABLE om_entries (
  sha1 TEXT PRIMARY KEY COLLATE NOCASE CHECK(length(sha1)=40 AND lower(sha1) NOT GLOB '*[^0-9a-f]*'),
  hash_type INTEGER NOT NULL, size INTEGER NOT NULL, identity TEXT NOT NULL,
  tmdb_id INTEGER, media_name TEXT NOT NULL, search_name TEXT NOT NULL,
  strm_name TEXT NOT NULL, assets TEXT NOT NULL, created REAL NOT NULL, last_used REAL, hits INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID
'''


def normalize_name(value):
    return unicodedata.normalize('NFKC', value).casefold()


def identity_key(kind, tmdb_id, season, episodes):
    return json.dumps([kind, tmdb_id, season, episodes], separators=(',', ':'))


def resource_identity(value):
    try:
        kind, tmdb_id, season, episodes = json.loads(value)
    except (TypeError, ValueError):
        return None
    if type(tmdb_id) is not int or not 0 < tmdb_id <= 2_147_483_647 or not isinstance(episodes, list):
        return None
    if kind == 'movie' and season is None and not episodes:
        return kind, tmdb_id, season, episodes
    if (kind == 'tv' and type(season) is int and season >= 0 and episodes
            and all(type(ep) is int and ep > 0 for ep in episodes)):
        return kind, tmdb_id, season, episodes
    return None


def fingerprint_sha1(hash_type, sha1, size):
    if type(hash_type) is not int or hash_type not in (2, 3) or type(size) is not int or not 0 < size < 2**63 or not isinstance(sha1, str):
        return None
    digest = sha1.lower()
    return digest if SHA1.fullmatch(digest) and digest != '0' * 40 else None


def mkv_layout(value, size):
    """File offsets from a local OneMedia walk. Never consume paths or arbitrary ranges."""
    if not isinstance(value, dict):
        return None
    offset, amount, end, cluster = (value.get(k) for k in (
        'attachmentOffset', 'attachmentBytes', 'attachmentEnd', 'clusterOffset'))
    result = {}
    if any(v is not None for v in (offset, amount, end)):
        if (not all(type(n) is int for n in (offset, amount, end))
                or not 0 < offset < end <= size or amount <= 0 or not 5 <= end-offset-amount <= 12):
            return None
        result.update(attachmentOffset=offset, attachmentBytes=amount, attachmentEnd=end)
    if cluster is not None:
        if type(cluster) is not int or not (end or 1) <= cluster <= size-5:
            return None
        result['clusterOffset'] = cluster
    return result or None


def json_object(value):
    try:
        data = json.loads(value)
    except (TypeError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def merge_metadata(base, preferred):
    """Keep known values, including empty fields for which TMDB already answered."""
    return {**base, **{k: v for k, v in preferred.items() if v is not None or k not in base}}


def entry_labels(identity, strm_name, nfo):
    try:
        tmdb_id = json.loads(identity)[1]
    except (ValueError, TypeError, IndexError, KeyError):
        tmdb_id = None
    if type(tmdb_id) is not int or not 0 < tmdb_id <= 2_147_483_647:
        tmdb_id = None
    title = original = show = ''
    if nfo:
        try:
            root = ElementTree.fromstring(nfo)
            title = root.findtext('title', '').strip()
            original = root.findtext('originaltitle', '').strip()
            show = root.findtext('showtitle', '').strip()
        except ElementTree.ParseError:
            pass
    name = ' · '.join(dict.fromkeys(filter(None, (show, title)))) or PurePosixPath(strm_name).stem
    return tmdb_id, name, normalize_name(' '.join((name, original, strm_name)))


class OMCache:
    """Local archive of path-independent media sidecars and shared artwork."""

    def __init__(self, directory):
        root = Path(directory)
        root.mkdir(parents=True, exist_ok=True)
        self.blobs = root / 'assets'
        self.remote = None
        # Identity lookup counts, distinct from per-file STRM material reuse.
        self.lookups = dict(local=0, remote=0, miss=0)
        # Small, process-local index across push batches. Never retain image bytes.
        self._shared_files = OrderedDict()
        self.path = root / 'index.sqlite3'
        self.db = sqlite3.connect(self.path)
        self.db.row_factory = sqlite3.Row
        try:
            self.db.execute('PRAGMA journal_mode=WAL')
            self.db.execute('PRAGMA synchronous=NORMAL')
            self.db.execute('PRAGMA busy_timeout=5000')
            with self.db:
                self.db.execute('BEGIN IMMEDIATE')
                columns = self.db.execute('PRAGMA table_info(om_entries)').fetchall()
                if not columns:
                    self.db.execute(ENTRY_SCHEMA)
                elif [col['name'] for col in columns if col['pk']] != ['sha1']:
                    self.migrate_sha1_index()
                if not any(r['name'] == 'mkv_layout' for r in self.db.execute('PRAGMA table_info(om_entries)')):
                    self.db.execute('ALTER TABLE om_entries ADD COLUMN mkv_layout TEXT')
                self.db.execute('CREATE INDEX IF NOT EXISTS om_entries_recent ON om_entries(created DESC)')
                self.db.execute('CREATE INDEX IF NOT EXISTS om_entries_tmdb ON om_entries(tmdb_id,created DESC)')
                self.db.execute('''CREATE TABLE IF NOT EXISTS om_archive_metadata (
                    kind TEXT NOT NULL, tmdb_id INTEGER NOT NULL, detail TEXT NOT NULL,
                    PRIMARY KEY(kind,tmdb_id)) WITHOUT ROWID''')
        except Exception:
            self.db.close()
            raise

    def migrate_sha1_index(self):
        self.db.execute('ALTER TABLE om_entries RENAME TO om_entries_legacy')
        self.db.execute(ENTRY_SCHEMA)
        # Prefer a complete entry when older versions indexed one digest under multiple TMDB matches.
        rows = self.db.execute('''SELECT * FROM om_entries_legacy
            ORDER BY (instr(assets, '"mediainfo"') > 0) DESC, COALESCE(last_used,created) DESC, created DESC,
                     sha1, hash_type, size, identity''')
        for row in rows:
            sha1 = row['sha1'].strip().lower()
            if self.db.execute('SELECT 1 FROM om_entries WHERE sha1=?', (sha1,)).fetchone():
                self.db.execute('''UPDATE om_entries SET hits=hits+?,
                    last_used=NULLIF(MAX(COALESCE(last_used,0),COALESCE(?,0)),0)
                    WHERE sha1=? AND hash_type=? AND size=?''',
                                (row['hits'], row['last_used'], sha1, row['hash_type'], row['size']))
                continue
            manifest = json.loads(row['assets'])
            nfo = self.read_blob(manifest.get('nfo')) if isinstance(manifest, dict) else None
            labels = entry_labels(row['identity'], row['strm_name'], nfo)
            self.db.execute('''INSERT INTO om_entries
                (sha1,hash_type,size,identity,tmdb_id,media_name,search_name,strm_name,assets,created,last_used,hits)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?)''',
                            (sha1, row['hash_type'], row['size'], row['identity'], *labels,
                             row['strm_name'], row['assets'], row['created'], row['last_used'], row['hits']))
        self.db.execute('DROP TABLE om_entries_legacy')

    def close(self):
        self.db.close()

    async def resolve(self, hash_type, sha1, size, *, track=True):
        record, _ = await self.resolve_for_archive(hash_type, sha1, size, track=track)
        return record

    async def resolve_for_archive(self, hash_type, sha1, size, *, track=True):
        """Only the organizer carries a confirmed miss through to its archive receipt."""
        local = self.lookup_resource(hash_type, sha1, size)
        peer = self.remote
        result, miss = await peer.resolve(hash_type, sha1, size, local) if peer else (local, None)
        if track:
            self.lookups['local' if local else 'remote' if result else 'miss'] += 1
        return result, miss

    def lookup_resource(self, hash_type, sha1, size):
        """Return the portable resource record for a file fingerprint."""
        sha1 = fingerprint_sha1(hash_type, sha1, size)
        if sha1 is None:
            return None
        row = self.db.execute(
            'SELECT identity,assets FROM om_entries WHERE sha1=? AND hash_type=? AND size=?',
            (sha1, hash_type, size),
        ).fetchone()
        identity = resource_identity(row['identity']) if row else None
        if identity is None:
            return None
        kind, tmdb_id, season, episodes = identity
        metadata = self.db.execute(
            'SELECT detail FROM om_archive_metadata WHERE kind=? AND tmdb_id=?', (kind, tmdb_id)
        ).fetchone()
        return {
            'fingerprint': {'hash_type': hash_type, 'sha1': sha1, 'size': size},
            'identity': {'media_type': kind, 'tmdb_id': tmdb_id, 'season': season, 'episodes': episodes},
            'archive_metadata': json_object(metadata['detail']) if metadata else {},
            'assets': json_object(row['assets']),
        }

    def record_archive(self, key, strm_name, metadata, *, miss=None):
        """Publish a confirmed identity and its classification data after archive."""
        hash_type, sha1, size, identity = key
        sha1 = fingerprint_sha1(hash_type, sha1, size)
        parsed = resource_identity(identity)
        if sha1 is None or parsed is None:
            return False
        kind, tmdb_id, _, _ = parsed
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            current = self.db.execute('SELECT hash_type,size,identity,assets FROM om_entries WHERE sha1=?', (sha1,)).fetchone()
            if current and (current['hash_type'], current['size']) != (hash_type, size):
                return False
            if not current or current['identity'] != identity:
                items = json_object(current['assets']) if current else {}
                # Media streams describe the same bytes even when the assigned title changes.
                assets = {'mediainfo': items['mediainfo']} if items.get('mediainfo') else {}
                labels = entry_labels(identity, strm_name, None)
                self.db.execute('''INSERT INTO om_entries
                    (sha1,hash_type,size,identity,tmdb_id,media_name,search_name,strm_name,assets,created)
                    VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(sha1) DO UPDATE SET
                    identity=excluded.identity,tmdb_id=excluded.tmdb_id,media_name=excluded.media_name,
                    search_name=excluded.search_name,strm_name=excluded.strm_name,assets=excluded.assets,
                    created=excluded.created''',
                                (sha1, hash_type, size, identity, *labels, strm_name, json.dumps(assets), time.time()))
            existing = self.db.execute(
                'SELECT detail FROM om_archive_metadata WHERE kind=? AND tmdb_id=?', (kind, tmdb_id)
            ).fetchone()
            old = json_object(existing['detail']) if existing else {}
            merged = merge_metadata(old, metadata)
            if merged != old:
                self.db.execute('''INSERT INTO om_archive_metadata(kind,tmdb_id,detail) VALUES (?,?,?)
                    ON CONFLICT(kind,tmdb_id) DO UPDATE SET detail=excluded.detail''',
                                (kind, tmdb_id, json.dumps(merged, ensure_ascii=False, separators=(',', ':'))))
            if self.remote and miss and not current:
                self.remote.confirm((hash_type, sha1, size, identity), miss)
        return True

    def lookup(self, key):
        row = self.db.execute('SELECT assets FROM om_entries WHERE hash_type=? AND sha1=? AND size=? AND identity=?', key).fetchone()
        return json.loads(row['assets']) if row else None

    def lookup_mediainfo(self, hash_type, sha1, size):
        """Reuse file-level mediainfo by content hash even if TMDB identity changed."""
        sha1 = (sha1 or '').strip().lower()
        if not SHA1.fullmatch(sha1):
            return None
        row = self.db.execute(
            'SELECT assets FROM om_entries WHERE sha1=? AND hash_type=? AND size=?',
            (sha1, hash_type, size),
        ).fetchone()
        if not row:
            return None
        manifest = json.loads(row['assets'])
        if not isinstance(manifest, dict):
            return None
        return self.read_blob(manifest.get('mediainfo'), verify=True)

    def lookup_shared(self, kind, tmdb_id, *, roles=SHARED_ROLES, references=False):
        """Reuse shared work-level artwork/tvshow.nfo across versions of the same TMDB entry."""
        if kind not in ('movie', 'tv') or type(tmdb_id) is not int or tmdb_id <= 0:
            return {}
        row = self.db.execute(
            """SELECT assets FROM om_entries WHERE tmdb_id=? AND instr(assets, '"nfo"')>0
               AND CASE WHEN json_valid(identity) THEN json_extract(identity, '$[0]') END = ?
               ORDER BY created DESC LIMIT 1""",
            (tmdb_id, kind),
        ).fetchone()
        if not row:
            return {}
        manifest = json.loads(row['assets'])
        if not isinstance(manifest, dict):
            return {}
        shared = {}
        for role in SHARED_ROLES.intersection(roles):
            if role in manifest:
                data = self._asset(manifest[role], references)
                if data is not None:
                    shared[role] = data
        return shared

    def _asset(self, digest, references):
        if references:
            size = self._blob_size(digest)
            return BlobRef(digest, size) if size else None
        return self.read_blob(digest)

    def read(self, manifest, *, existing_shared=(), references=False):
        if not isinstance(manifest, dict):
            return None
        assets = {}
        for role, digest in manifest.items():
            if role not in ROLES:
                return None
            if role in SHARED_ROLES and role in existing_shared:
                # Keep the original cache-miss path if the blob has disappeared.
                if not self._blob_present(digest):
                    return None
                continue
            data = self._asset(digest, references)
            if data is None:
                return None
            assets[role] = data
        if 'nfo' not in assets:
            return None
        if references and sum(ref.size for ref in assets.values()) <= INLINE_BUNDLE_BYTES:
            for role, ref in assets.items():
                data = self.read_blob(ref.digest, verify=True)
                if data is None:
                    return None
                assets[role] = BlobRef(ref.digest, len(data), data)
        return assets

    def read_blob(self, digest, *, verify=False):
        if not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest):
            return None
        path = self.blobs / digest[:2] / digest
        try:
            with path.open('rb') as stream:
                data = stream.read(MAX_ASSET_BYTES + 1)
        except FileNotFoundError:
            return None
        if not data or len(data) > MAX_ASSET_BYTES:
            return None
        if verify and hashlib.sha256(data).hexdigest() != digest:
            return None
        return data

    def _blob_size(self, digest):
        if not isinstance(digest, str) or not re.fullmatch(r'[0-9a-f]{64}', digest):
            return 0
        try:
            info = (self.blobs / digest[:2] / digest).stat(follow_symlinks=False)
        except FileNotFoundError:
            return 0
        return info.st_size if stat.S_ISREG(info.st_mode) and 0 < info.st_size <= MAX_ASSET_BYTES else 0

    def _blob_present(self, digest, size=None):
        actual = self._blob_size(digest)
        return actual > 0 and (size is None or actual == size)

    def _shared_file_digest(self, path):
        """Reuse an exported work-level asset only while the same file and blob exist."""
        try:
            info = path.stat(follow_symlinks=False)
        except FileNotFoundError:
            return None
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_ASSET_BYTES:
            return None
        stamp = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
        previous = self._shared_files.get(path)
        if previous and previous[0] == stamp and self._blob_present(previous[1], info.st_size):
            self._shared_files.move_to_end(path)
            return previous[1]
        with path.open('rb') as stream:
            data = stream.read(MAX_ASSET_BYTES + 1)
            current = os.fstat(stream.fileno())
        if (len(data) != info.st_size or not os.path.samestat(info, current)
                or info.st_mtime_ns != current.st_mtime_ns or info.st_ctime_ns != current.st_ctime_ns):
            return None
        digest = self.put_blob(data)
        self._shared_files[path] = stamp, digest
        self._shared_files.move_to_end(path)
        if len(self._shared_files) > SHARED_FILE_LIMIT:
            self._shared_files.popitem(last=False)
        return digest

    def put(self, key, strm_name, assets, *, shared_paths=None, layout=None):
        hash_type, sha1, size, identity = key
        sha1 = sha1.strip().lower()
        if not SHA1.fullmatch(sha1):
            raise ValueError('SHA‑1 须为 40 位十六进制字符')
        manifest = {}
        for role, data in assets.items():
            if role in ROLES and data and len(data) <= MAX_ASSET_BYTES:
                manifest[role] = self.put_blob(data)
        if 'nfo' not in manifest:
            return False
        for role, path in (shared_paths or {}).items():
            if role in SHARED_ROLES:
                digest = self._shared_file_digest(path)
                if digest:
                    manifest[role] = digest
        labels = entry_labels(identity, strm_name, assets['nfo'])
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            if 'mediainfo' not in manifest:
                previous = self.db.execute('SELECT assets FROM om_entries WHERE sha1=? AND hash_type=? AND size=?',
                                           (sha1, hash_type, size)).fetchone()
                preserved = json.loads(previous['assets']).get('mediainfo') if previous else None
                if self.read_blob(preserved):
                    manifest['mediainfo'] = preserved
            changed = self.db.execute('''INSERT INTO om_entries
                (sha1,hash_type,size,identity,tmdb_id,media_name,search_name,strm_name,assets,created)
                VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(sha1) DO UPDATE SET
                identity=excluded.identity,tmdb_id=excluded.tmdb_id,media_name=excluded.media_name,
                search_name=excluded.search_name,strm_name=excluded.strm_name,assets=excluded.assets
                WHERE om_entries.hash_type=excluded.hash_type AND om_entries.size=excluded.size''',
                                      (sha1, hash_type, size, identity, *labels, strm_name,
                                       json.dumps(manifest, separators=(',', ':')), time.time())).rowcount
            if changed and (verified := mkv_layout(layout, size)):
                self.db.execute('UPDATE om_entries SET mkv_layout=? WHERE sha1=? AND hash_type=? AND size=?',
                                (json.dumps(verified, separators=(',', ':')), sha1, hash_type, size))
            if changed and self.remote:
                self.remote.complete_assets((hash_type, sha1, size, identity))
        return bool(changed)

    def accept_remote(self, key, strm_name, resource, previous):
        """Import only verified, path-independent assets. Never replace a local identity."""
        hash_type, sha1, size, identity = key
        sha1 = fingerprint_sha1(hash_type, sha1, size)
        parsed = resource_identity(identity)
        if not sha1 or not parsed or resource['fingerprint'] != dict(hash_type=hash_type, sha1=sha1, size=size):
            return False
        kind, tmdb_id, season, episodes = parsed
        if resource['identity'] != dict(media_type=kind, tmdb_id=tmdb_id, season=season, episodes=episodes):
            return False
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            row = self.db.execute('SELECT hash_type,size,identity,assets FROM om_entries WHERE sha1=?',
                                  (sha1,)).fetchone()
            if row and (row['hash_type'], row['size'], row['identity']) != (hash_type, size, identity):
                return False
            # Another task may have finished a local export while the download was in flight.
            manifest = dict(resource['assets'])
            if not all(self._blob_present(d) for d in manifest.values()):
                return False
            if row:
                manifest.update({k: v for k, v in json_object(row['assets']).items()
                                 if k in ROLES and previous.get(k) != v and self._blob_present(v)})
            nfo = self.read_blob(manifest.get('nfo'), verify=True)
            if not nfo:
                return False
            labels = entry_labels(identity, strm_name, nfo)
            self.db.execute('''INSERT INTO om_entries
                (sha1,hash_type,size,identity,tmdb_id,media_name,search_name,strm_name,assets,created)
                VALUES (?,?,?,?,?,?,?,?,?,?) ON CONFLICT(sha1) DO UPDATE SET
                media_name=excluded.media_name,search_name=excluded.search_name,
                strm_name=excluded.strm_name,assets=excluded.assets''',
                            (sha1, hash_type, size, identity, *labels, strm_name,
                             json.dumps(manifest, separators=(',', ':')), time.time()))
            if resource['archive_metadata']:
                current = self.db.execute('SELECT detail FROM om_archive_metadata WHERE kind=? AND tmdb_id=?',
                                          (kind, tmdb_id)).fetchone()
                merged = merge_metadata(resource['archive_metadata'], json_object(current['detail']) if current else {})
                self.db.execute('''INSERT INTO om_archive_metadata(kind,tmdb_id,detail) VALUES (?,?,?)
                    ON CONFLICT(kind,tmdb_id) DO UPDATE SET detail=excluded.detail''',
                                (kind, tmdb_id, json.dumps(merged, ensure_ascii=False, separators=(',', ':'))))
        return True

    def put_blob(self, data, *, repair=False):
        digest = hashlib.sha256(data).hexdigest()
        path = self.blobs / digest[:2] / digest
        if not repair and path.is_file() and path.stat().st_size == len(data):
            return digest
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, temp = tempfile.mkstemp(prefix='.om-', dir=path.parent)
        try:
            with os.fdopen(fd, 'wb') as stream:
                stream.write(data)
            os.replace(temp, path)
        finally:
            with suppress(FileNotFoundError):
                os.unlink(temp)
        return digest

    def gc_blobs(self):
        """Remove unreferenced orphan blobs from the content-addressed asset store."""
        if not self.blobs.is_dir():
            return 0
        referenced = set()
        for row in self.db.execute('SELECT assets FROM om_entries'):
            try:
                manifest = json.loads(row['assets'])
            except (ValueError, TypeError):
                continue
            if isinstance(manifest, dict):
                referenced.update(v for v in manifest.values() if isinstance(v, str))
        removed = 0
        cutoff = time.time() - 60
        for bucket in list(self.blobs.iterdir()):
            if not bucket.is_dir():
                continue
            for item in list(bucket.iterdir()):
                if not item.is_file():
                    continue
                if item.name.startswith('.om-'):
                    try:
                        if item.stat().st_mtime > cutoff:
                            continue
                    except OSError:
                        continue
                if item.name not in referenced:
                    with suppress(OSError):
                        item.unlink()
                        removed += 1
            with suppress(OSError):
                bucket.rmdir()
        return removed

    def prune(self, *, max_entries=None, max_age_days=None):
        """Evict stale entries by age or LRU count, then garbage-collect orphan blobs."""
        evicted = 0
        with self.db:
            if max_age_days is not None and max_age_days > 0:
                cutoff = time.time() - max_age_days * 86400
                evicted += self.db.execute(
                    'DELETE FROM om_entries WHERE COALESCE(last_used, created) < ?',
                    (cutoff,),
                ).rowcount
            if max_entries is not None and max_entries >= 0:
                total, = self.db.execute('SELECT COUNT(*) FROM om_entries').fetchone()
                overflow = total - max_entries
                if overflow > 0:
                    evicted += self.db.execute(
                        '''DELETE FROM om_entries WHERE sha1 IN (
                            SELECT sha1 FROM om_entries
                            ORDER BY COALESCE(last_used, created) ASC, created ASC
                            LIMIT ?)''',
                        (overflow,),
                    ).rowcount
        blobs_removed = self.gc_blobs()
        return {'evicted': evicted, 'blobs_removed': blobs_removed}

    def hit(self, key):
        with self.db:
            self.db.execute('''UPDATE om_entries SET hits=hits+1,last_used=?
                WHERE hash_type=? AND sha1=? AND size=? AND identity=?''', (time.time(), *key))

    def page(self, page, *, tmdb_id=None, sha1='', name='', startup=None, startup_only=False, startup_db=None):
        db = self.db if startup_db is None else startup_db
        terms, values = [], []
        if startup_only and startup_db is not None:
            terms.append("""EXISTS (SELECT 1 FROM spans WHERE key =
                om_entries.hash_type || ':' || om_entries.sha1 || ':' || om_entries.size
                UNION ALL SELECT 1 FROM p2_plans WHERE key =
                om_entries.hash_type || ':' || om_entries.sha1 || ':' || om_entries.size)""")
        elif startup_only:
            terms.append("""(sha1,hash_type,size) IN (SELECT json_extract(value,'$[0]'),
                json_extract(value,'$[1]'),json_extract(value,'$[2]') FROM json_each(?))""")
            values.append(json.dumps(list(startup or {})))
        if tmdb_id is not None:
            terms.append('tmdb_id=?')
            values.append(tmdb_id)
        if sha1 := sha1.strip().lower():
            if not SHA1.fullmatch(sha1):
                raise ValueError('SHA‑1 须为 40 位十六进制字符')
            terms.append('sha1=?')
            values.append(sha1)
        if name := normalize_name(name.strip()):
            terms.append('instr(search_name,?)>0')
            values.append(name)
        where = ' WHERE ' + ' AND '.join(terms) if terms else ''
        total, hits = db.execute('SELECT COUNT(*),COALESCE(SUM(hits),0) FROM om_entries' + where, values).fetchone()
        pages = max(1, (total + 24) // 25)
        page = min(page, pages)
        rows = db.execute('''SELECT hash_type,sha1,size,tmdb_id,media_name,strm_name,assets,created,last_used,hits,mkv_layout
            FROM om_entries''' + where + ' ORDER BY created DESC,sha1 LIMIT 25 OFFSET ?', (*values, (page - 1) * 25))
        items = []
        for row in rows:
            item = dict(row)
            if item['mkv_layout'] is not None:
                item['mkv_layout'] = mkv_layout(json_object(item['mkv_layout']), item['size'])
            item['assets'] = sorted(json.loads(item['assets']))
            if startup is not None:
                item['startup'] = startup.get((item['sha1'].lower(), item['hash_type'], item['size']))
            items.append(item)
        return {'total': total, 'hits': hits, 'items': items, 'page': page, 'pages': pages}
