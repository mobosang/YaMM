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

from . import om_media


@dataclass(frozen=True)
class BlobRef:
    """A verified inline asset or a content address for the streaming worker."""
    digest: str
    size: int
    data: bytes | None = None


@dataclass(frozen=True)
class LocalManifest:
    """Asset references and their local probe state from the same SQLite row."""
    assets: dict | None = None
    partial_digest: str | None = None

    @property
    def media(self):
        return self.assets.get('mediainfo') if self.assets else None

    @property
    def incomplete(self):
        return self.partial_digest is not None and self.partial_digest == self.media

    @property
    def complete_assets(self):
        """A partial sidecar is neither a contribution nor a full local hit."""
        if self.incomplete:
            return {role: digest for role, digest in self.assets.items() if role != 'mediainfo'}
        return self.assets or {}

    def local_overrides(self, previous, incoming):
        """Preserve local edits during a download, including completion with unchanged bytes."""
        before = previous.assets or {}
        keep = {role: digest for role, digest in self.assets.items() if before.get(role) != digest}
        if self.media and (self.incomplete != previous.incomplete or
                           (self.incomplete and 'mediainfo' not in incoming)):
            keep['mediainfo'] = self.media
        return keep


MAX_ASSET_BYTES = 8 * 1024 * 1024
# Small, fully cached bundles are cheaper to materialize than a worker round trip.
INLINE_BUNDLE_BYTES = 1024 * 1024
ROLES = frozenset(('nfo', 'mediainfo', 'tvshow', 'poster', 'fanart', 'logo', 'still'))
SHARED_ROLES = frozenset(('tvshow', 'poster', 'fanart', 'logo'))
SHARED_FILE_LIMIT = 512
SHA1 = re.compile(r'[0-9a-f]{40}')
SHA256 = re.compile(r'[0-9a-f]{64}')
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

    def __init__(self, directory, *, legacy_partials=None):
        root = Path(directory)
        root.mkdir(parents=True, exist_ok=True)
        self.blobs = root / 'assets'
        self.remote = None
        # Identity lookup counts, distinct from per-file STRM material reuse.
        self.lookups = dict(local=0, remote=0, miss=0)
        # Process-local recent ingest lookup & remote backfill activity feed.
        self._activity = OrderedDict()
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
                self.db.execute(om_media.SCHEMA)
                columns = self.db.execute('PRAGMA table_info(om_entries)').fetchall()
                if not columns:
                    self.db.execute(ENTRY_SCHEMA)
                elif [col['name'] for col in columns if col['pk']] != ['sha1']:
                    self.migrate_sha1_index()
                fields = {r['name'] for r in self.db.execute('PRAGMA table_info(om_entries)')}
                if 'mkv_layout' not in fields:
                    self.db.execute('ALTER TABLE om_entries ADD COLUMN mkv_layout TEXT')
                if 'head_tail_hash' not in fields:
                    self.db.execute('ALTER TABLE om_entries ADD COLUMN head_tail_hash TEXT')
                if 'partial_mediainfo' not in fields:
                    # Bind incompleteness to this file's exact local sidecar. A
                    # different file can legitimately have identical empty chapters.
                    self.db.execute('ALTER TABLE om_entries ADD COLUMN partial_mediainfo TEXT')
                    if columns and legacy_partials:
                        self.db.executemany('''UPDATE om_entries SET partial_mediainfo=?
                            WHERE hash_type=? AND sha1=? AND size=?
                            AND CASE WHEN json_valid(assets) THEN json_extract(assets,'$.mediainfo') END=?''',
                            ((digest, typ, sha, size, digest) for typ, sha, size, digest in legacy_partials()))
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

    def record_activity(self, sha1, *, hash_type=None, size=None, name=None, title=None,
                        tmdb_id=None, hit=None, upload_status=None, detail=None):
        digest = self._lookup_digest(sha1)
        if not digest:
            return
        entry = self._activity.get(digest)
        if entry is None:
            entry = {
                'sha1': digest,
                'hash_type': hash_type if hash_type in (2, 3) else 0,
                'size': int(size) if isinstance(size, int) and size > 0 else 0,
                'name': '',
                'title': '',
                'tmdb_id': None,
                'hit': hit or 'miss',
                'upload_status': upload_status or 'none',
                'detail': '',
                'time': time.time(),
            }
        else:
            entry = dict(entry)
            entry['time'] = time.time()
        if hash_type in (2, 3):
            entry['hash_type'] = hash_type
        if isinstance(size, int) and size > 0:
            entry['size'] = size
        if name:
            entry['name'] = str(name)
        if title:
            entry['title'] = str(title)
        if isinstance(tmdb_id, int) and tmdb_id > 0:
            entry['tmdb_id'] = tmdb_id
        if hit is not None:
            entry['hit'] = hit
        if upload_status is not None:
            entry['upload_status'] = upload_status
        if detail is not None:
            entry['detail'] = str(detail)
        self._activity[digest] = entry
        self._activity.move_to_end(digest)
        while len(self._activity) > 50:
            self._activity.popitem(last=False)

    def recent_activity(self, limit=30):
        items = list(self._activity.values())
        items.reverse()
        return items[:limit]

    async def resolve(self, hash_type, sha1, size, *, track=True):
        record, _ = await self.resolve_for_archive(hash_type, sha1, size, track=track)
        return record

    async def resolve_for_archive(self, hash_type, sha1, size, *, track=True, name=''):
        """Only the organizer carries a confirmed miss through to its archive receipt."""
        local = self.lookup_resource(hash_type, sha1, size)
        peer = self.remote
        result, miss = await peer.resolve(hash_type, sha1, size, local) if peer else (local, None)
        if track:
            hit_type = 'local' if local else 'remote' if result else 'miss'
            self.lookups[hit_type] += 1
            meta = (result or {}).get('archive_metadata') or {}
            ident = (result or {}).get('identity') or {}
            title = meta.get('title') or meta.get('name') or ''
            tmdb_id = ident.get('tmdb_id')
            if hit_type == 'local':
                upload_status, detail = 'none', '命中本机缓存，无需上传'
            elif hit_type == 'remote':
                upload_status, detail = 'none', '命中远程共享库，无需上传'
            elif miss:
                upload_status, detail = 'awaiting_archive', '未命中，整理入库确认后将自动回填远程'
            elif peer and not peer.writable:
                upload_status, detail = 'readonly', '未命中；当前为远程只读模式，不上传'
            elif not peer:
                upload_status, detail = 'local_only', '未命中；当前为仅本地模式，不上传'
            else:
                upload_status, detail = 'unavailable', '未命中；远程暂不可用或限流中，未入队回填'
            self.record_activity(
                sha1, hash_type=hash_type, size=size, name=name, title=title,
                tmdb_id=tmdb_id, hit=hit_type, upload_status=upload_status, detail=detail,
            )
        return result, miss

    def lookup_resource(self, hash_type, sha1, size, *, for_upload=False):
        """Return the portable resource record for a file fingerprint."""
        sha1 = fingerprint_sha1(hash_type, sha1, size)
        if sha1 is None:
            return None
        row = self.db.execute(
            'SELECT identity,assets,partial_mediainfo FROM om_entries WHERE sha1=? AND hash_type=? AND size=?',
            (sha1, hash_type, size),
        ).fetchone()
        identity = resource_identity(row['identity']) if row else None
        if identity is None:
            return None
        kind, tmdb_id, season, episodes = identity
        metadata = self.db.execute(
            'SELECT detail FROM om_archive_metadata WHERE kind=? AND tmdb_id=?', (kind, tmdb_id)
        ).fetchone()
        assets = json_object(row['assets'])
        if for_upload:
            assets = LocalManifest(assets, row['partial_mediainfo']).complete_assets
        return {
            'fingerprint': {'hash_type': hash_type, 'sha1': sha1, 'size': size},
            'identity': {'media_type': kind, 'tmdb_id': tmdb_id, 'season': season, 'episodes': episodes},
            'archive_metadata': json_object(metadata['detail']) if metadata else {},
            'assets': assets,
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
                title = (metadata or {}).get('title') or (metadata or {}).get('name') or PurePosixPath(strm_name).stem
                self.record_activity(
                    sha1, hash_type=hash_type, size=size, name=strm_name, title=title,
                    tmdb_id=tmdb_id, upload_status='pending', detail='入库完成，已加入远程回填队列',
                )
        return True

    def manifest(self, key) -> LocalManifest:
        row = self.db.execute('''SELECT assets,partial_mediainfo FROM om_entries
            WHERE hash_type=? AND sha1=? AND size=? AND identity=?''', key).fetchone()
        return LocalManifest(json_object(row['assets']), row['partial_mediainfo']) if row else LocalManifest()

    def lookup(self, key):
        return self.manifest(key).assets

    def has_sha1(self, sha1):
        digest = self._lookup_digest(sha1)
        return digest is not None and self.db.execute(
            'SELECT 1 FROM om_entries WHERE sha1=?', (digest,)).fetchone() is not None

    @staticmethod
    def _lookup_digest(sha1):
        digest = sha1.strip().lower() if isinstance(sha1, str) else ''
        return digest if SHA1.fullmatch(digest) else None

    def _content_manifest(self, hash_type, sha1, size) -> LocalManifest:
        sha1 = self._lookup_digest(sha1)
        if sha1 is None:
            return LocalManifest()
        row = self.db.execute(
            'SELECT assets,partial_mediainfo FROM om_entries WHERE sha1=? AND hash_type=? AND size=?',
            (sha1, hash_type, size),
        ).fetchone()
        return LocalManifest(json_object(row['assets']), row['partial_mediainfo']) if row else LocalManifest()

    def primary_media(self, fp):
        return self._content_manifest(*fp).complete_assets.get('mediainfo')

    def import_shenyi(self, hash_type, sha1, size, raw):
        digest = fingerprint_sha1(hash_type, sha1, size)
        if not digest:
            raise ValueError('Invalid media fingerprint')
        fp = hash_type, digest, size
        if self.primary_media(fp):
            return False
        return om_media.insert(self.db, fp, om_media.convert_shenyi(raw, size))

    def is_supplement(self, key, digest):
        return bool(digest and self.db.execute(
            """SELECT 1 FROM om_media_cache WHERE hash_type=? AND sha1=? AND size=?
               AND schema_version=1 AND media_digest=?""",
            (key[0], key[1].lower(), key[2], digest)).fetchone())

    def _preferred_media(self, content, hash_type, sha1, size):
        data = self.read_blob(content.media, verify=True)
        if content.incomplete or not data:
            digest = fingerprint_sha1(hash_type, sha1, size)
            fallback = digest and om_media.read(self.db, (hash_type, digest, size))
            if fallback:
                return fallback, False
        return data, content.incomplete

    def media_with_state(self, hash_type, sha1, size):
        return self._preferred_media(self._content_manifest(hash_type, sha1, size), hash_type, sha1, size)

    def lookup_mediainfo(self, hash_type, sha1, size):
        """Reuse file-level mediainfo by content hash even if TMDB identity changed."""
        return self.media_with_state(hash_type, sha1, size)[0]

    def stored_key(self, hash_type, sha1, size):
        """Resolve the existing identity without creating or correcting a mapping."""
        digest = fingerprint_sha1(hash_type, sha1, size)
        row = self.db.execute("""SELECT identity FROM om_entries
            WHERE hash_type=? AND sha1=? AND size=?""", (hash_type, digest, size)).fetchone()
        if row and resource_identity(row['identity']):
            return hash_type, digest, size, row['identity']

    def playback_media(self, key):
        """Prefer the current identity's reference if the SHA-1 row changed between lookups."""
        candidate = self._content_manifest(*key[:3])
        current = self.manifest(key)
        if current.assets is None:
            return None, None, False
        source = current if current.media else candidate
        return current.assets, *self._preferred_media(source, *key[:3])

    def record_cached_export(self, key, manifest, record_export, *, digest=None):
        """Pin the verified manifest while recording a sidecar in the attached STRM database."""
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            current = self.manifest(key)
            if current.assets is None or current.assets != manifest:
                return False
            if current.incomplete or (digest and digest != current.media):
                if not self.is_supplement(key, digest) or current.complete_assets.get('mediainfo'):
                    return False
            record_export()
        return True

    def complete_media(self, key, data, expected, layout=None, *, record_export=None, incomplete=False,
                       head_tail_hash=None):
        """Roll back the manifest and contribution together if recording the export fails."""
        if not data or len(data) > MAX_ASSET_BYTES:
            return False
        with self.db:
            self.db.execute('BEGIN IMMEDIATE')
            assets = self.lookup(key)
            if assets is None or assets.get('mediainfo') != expected:
                return False
            assets['mediainfo'] = self.put_blob(data, repair=True)
            verified = mkv_layout(layout, key[2])
            self.db.execute('''UPDATE om_entries SET assets=?,partial_mediainfo=?,mkv_layout=COALESCE(?,mkv_layout)
                WHERE hash_type=? AND sha1=? AND size=? AND identity=?''',
                (json.dumps(assets, separators=(',', ':')), assets['mediainfo'] if incomplete else None,
                 json.dumps(verified) if verified else None, *key))
            if head_tail_hash and SHA256.fullmatch(head_tail_hash):
                self.db.execute('UPDATE om_entries SET head_tail_hash=? WHERE hash_type=? AND sha1=? AND size=?',
                                (head_tail_hash, *key[:3]))
            wake = not incomplete and self.remote and self.remote.complete_assets(key)
            if record_export is not None:
                record_export()
        if wake:
            self.remote.wake.set()
        return True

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

    def lookup_poster(self, *, sha1='', tmdb_id=None):
        """Return (bytes, media_type) for a locally cached poster by sha1 or tmdb_id, or None."""
        digest = None
        fallback_tmdb = tmdb_id if isinstance(tmdb_id, int) and tmdb_id > 0 else None
        if isinstance(sha1, str) and re.fullmatch(r'[0-9a-fA-F]{40}', sha1):
            row = self.db.execute(
                """SELECT assets, tmdb_id FROM om_entries WHERE sha1=?
                   ORDER BY (instr(assets, '"poster"') > 0) DESC, COALESCE(last_used, created) DESC LIMIT 1""",
                (sha1.lower(),),
            ).fetchone()
            if row:
                try:
                    manifest = json.loads(row['assets'])
                except (TypeError, ValueError):
                    manifest = None
                if isinstance(manifest, dict) and isinstance(manifest.get('poster'), str):
                    digest = manifest['poster']
                if fallback_tmdb is None and isinstance(row['tmdb_id'], int) and row['tmdb_id'] > 0:
                    fallback_tmdb = row['tmdb_id']
        if not digest and fallback_tmdb is not None:
            row = self.db.execute(
                """SELECT assets FROM om_entries WHERE tmdb_id=? AND instr(assets, '"poster"')>0
                   ORDER BY COALESCE(last_used, created) DESC LIMIT 1""",
                (fallback_tmdb,),
            ).fetchone()
            if row:
                try:
                    manifest = json.loads(row['assets'])
                except (TypeError, ValueError):
                    manifest = None
                if isinstance(manifest, dict) and isinstance(manifest.get('poster'), str):
                    digest = manifest['poster']
        if not digest:
            return None
        data = self.read_blob(digest)
        if not data:
            return None
        media_type = 'image/png' if data.startswith(b'\x89PNG\r\n\x1a\n') else 'image/jpeg'
        return data, media_type

    def random_poster_refs(self, limit: int = 24) -> list[dict]:
        """Return up to `limit` distinct random entries that have a locally cached poster."""
        limit = max(1, min(int(limit or 24), 96))
        rows = self.db.execute(
            """SELECT sha1, tmdb_id, media_name FROM (
                   SELECT sha1, tmdb_id, media_name
                   FROM om_entries
                   WHERE instr(assets, '"poster"') > 0
                   GROUP BY COALESCE(NULLIF(tmdb_id, 0), sha1)
               )
               ORDER BY RANDOM()
               LIMIT ?""",
            (limit,),
        ).fetchall()
        return [
            {
                'sha1': row['sha1'] or '',
                'tmdb_id': row['tmdb_id'] if isinstance(row['tmdb_id'], int) and row['tmdb_id'] > 0 else None,
                'title': row['media_name'] or '',
            }
            for row in rows
        ]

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

    @staticmethod
    def _shared_stamp(info):
        # On Windows stat and fstat can disagree on ctime after an atomic rename.
        # Compare creation times there, and inode change times on POSIX.
        change = getattr(info, 'st_birthtime_ns', info.st_ctime_ns) if os.name == 'nt' else info.st_ctime_ns
        return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, change

    def _shared_file_digest(self, path):
        """Reuse an exported work-level asset only while the same file and blob exist."""
        try:
            info = path.stat(follow_symlinks=False)
        except FileNotFoundError:
            return None
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_ASSET_BYTES:
            return None
        stamp = self._shared_stamp(info)
        previous = self._shared_files.get(path)
        if previous and previous[0] == stamp and self._blob_present(previous[1], info.st_size):
            self._shared_files.move_to_end(path)
            return previous[1]
        with path.open('rb') as stream:
            data = stream.read(MAX_ASSET_BYTES + 1)
            current = os.fstat(stream.fileno())
        if len(data) != info.st_size or stamp != self._shared_stamp(current):
            return None
        digest = self.put_blob(data)
        self._shared_files[path] = stamp, digest
        self._shared_files.move_to_end(path)
        if len(self._shared_files) > SHARED_FILE_LIMIT:
            self._shared_files.popitem(last=False)
        return digest

    def get_head_tail_hash(self, hash_type, sha1, size, *, identity=None):
        sha1 = fingerprint_sha1(hash_type, sha1, size)
        if not sha1:
            return None
        row = self.db.execute(
            'SELECT identity,head_tail_hash FROM om_entries WHERE sha1=? AND hash_type=? AND size=?',
            (sha1, hash_type, size),
        ).fetchone()
        if not row or (identity is not None and row['identity'] != identity):
            return None
        val = (row['head_tail_hash'] or '').strip().lower()
        return val if SHA256.fullmatch(val) else None

    def put(self, key, strm_name, assets, *, shared_paths=None, layout=None, incomplete=None, head_tail_hash=None):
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
            if 'mediainfo' not in manifest or incomplete is None:
                previous = self._content_manifest(hash_type, sha1, size)
                if 'mediainfo' not in manifest and self.read_blob(previous.media):
                    manifest['mediainfo'] = previous.media
                incomplete = previous.incomplete and previous.media == manifest.get('mediainfo')
            partial = manifest.get('mediainfo') if incomplete else None
            changed = self.db.execute('''INSERT INTO om_entries
                (sha1,hash_type,size,identity,tmdb_id,media_name,search_name,strm_name,assets,created,partial_mediainfo)
                VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(sha1) DO UPDATE SET
                identity=excluded.identity,tmdb_id=excluded.tmdb_id,media_name=excluded.media_name,
                search_name=excluded.search_name,strm_name=excluded.strm_name,assets=excluded.assets,
                partial_mediainfo=excluded.partial_mediainfo
                WHERE om_entries.hash_type=excluded.hash_type AND om_entries.size=excluded.size''',
                                      (sha1, hash_type, size, identity, *labels, strm_name,
                                       json.dumps(manifest, separators=(',', ':')), time.time(), partial)).rowcount
            if changed and (verified := mkv_layout(layout, size)):
                self.db.execute('UPDATE om_entries SET mkv_layout=? WHERE sha1=? AND hash_type=? AND size=?',
                                (json.dumps(verified, separators=(',', ':')), sha1, hash_type, size))
            if changed and isinstance(head_tail_hash, str) and SHA256.fullmatch(head_tail_hash.strip().lower()):
                self.db.execute('UPDATE om_entries SET head_tail_hash=? WHERE sha1=? AND hash_type=? AND size=?',
                                (head_tail_hash.strip().lower(), sha1, hash_type, size))
            wake = changed and not partial and self.remote and self.remote.complete_assets((hash_type, sha1, size, identity))
        if wake:
            self.remote.wake.set()
        return bool(changed)

    def accept_remote(self, key, strm_name, resource, previous: LocalManifest):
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
            row = self.db.execute('SELECT hash_type,size,identity,assets,partial_mediainfo FROM om_entries WHERE sha1=?',
                                  (sha1,)).fetchone()
            if row and (row['hash_type'], row['size'], row['identity']) != (hash_type, size, identity):
                return False
            # Another task may have finished a local export while the download was in flight.
            manifest = dict(resource['assets'])
            if not all(self._blob_present(d) for d in manifest.values()):
                return False
            partial = None
            if row:
                local = LocalManifest(json_object(row['assets']), row['partial_mediainfo'])
                retained = {role: digest for role, digest in local.local_overrides(previous, manifest).items()
                            if role in ROLES and self._blob_present(digest)}
                manifest.update(retained)
                if 'mediainfo' in retained and local.incomplete:
                    partial = local.partial_digest
            nfo = self.read_blob(manifest.get('nfo'), verify=True)
            if not nfo:
                return False
            labels = entry_labels(identity, strm_name, nfo)
            self.db.execute('''INSERT INTO om_entries
                (sha1,hash_type,size,identity,tmdb_id,media_name,search_name,strm_name,assets,created,partial_mediainfo)
                VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(sha1) DO UPDATE SET
                media_name=excluded.media_name,search_name=excluded.search_name,
                strm_name=excluded.strm_name,assets=excluded.assets,
                partial_mediainfo=excluded.partial_mediainfo''',
                            (sha1, hash_type, size, identity, *labels, strm_name,
                             json.dumps(manifest, separators=(',', ':')), time.time(), partial))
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

    def page(self, page, *, tmdb_id=None, sha1='', name='', hash_type=None, startup=None, startup_only=False, startup_db=None):
        db = self.db if startup_db is None else startup_db
        terms, values = [], []
        if hash_type in (2, 3):
            terms.append('hash_type=?')
            values.append(hash_type)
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
