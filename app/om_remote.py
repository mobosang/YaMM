"""Optional authenticated OM peer. SQLite remains the local, offline cache."""
import asyncio
from email.utils import parsedate_to_datetime
import hashlib
import math
import json
import logging
import re
import sqlite3
import stat
import time
from collections import OrderedDict
from urllib.parse import urlsplit

import httpx

from .om_cache import MAX_ASSET_BYTES, ROLES, fingerprint_sha1, identity_key, merge_metadata, resource_identity
from .organizer_lookup import ARCHIVE_DETAIL_FIELDS, ARCHIVE_DETAIL_PARTS


log = logging.getLogger(__name__)
MAX_RECORD = 2 * 1024 * 1024
DETAIL = frozenset((*ARCHIVE_DETAIL_FIELDS, *ARCHIVE_DETAIL_PARTS))
REMOTE_ERRORS = (httpx.HTTPError, httpx.InvalidURL, OSError, ValueError, RecursionError, sqlite3.Error)
DIGEST = re.compile('[0-9a-f]{64}')


class RateLimited(Exception):
    """Backpressure from an OM server, independent of network failures."""


def retry_seconds(value):
    """Retry-After is either an integer number of seconds or an HTTP date."""
    value = (value or '').strip()
    try:
        if value.isascii() and value.isdigit():
            return max(1, min(int(value), 2**31 - 1))
        stamp = parsedate_to_datetime(value)
        if stamp.tzinfo is not None:
            return max(1, math.ceil(stamp.timestamp() - time.time()))
    except (ValueError, OverflowError, OSError, TypeError):
        pass
    return 1


class InvalidLocalAsset(ValueError):
    """A missing or corrupt source blob cannot be repaired by a network retry."""


def validate_peer(url, token, write_token=''):
    try:
        parsed = urlsplit(url)
        if (parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username is not None
                or not httpx.URL(url).host or parsed.port == 0 or any(c in url for c in '?#\\')
                or any(c.isspace() or ord(c) < 32 for c in url) or parsed.path.rstrip('/').endswith('/api/om-cache')):
            raise ValueError
    except (ValueError, httpx.InvalidURL):
        raise ValueError('请填写完整的 HTTP 或 HTTPS 服务根地址，不含凭据、参数和 API 路径') from None
    if (len(token) < 24 or (write_token and (len(write_token) < 24 or token == write_token))
            or any(not 33 <= ord(c) <= 126 for c in token + write_token)):
        raise ValueError('读写令牌需分别使用至少 24 个可见 ASCII 字符，且不能相同')


def checked_record(raw, fingerprint):
    if not isinstance(raw, dict):
        raise ValueError('invalid OM response')
    if 'resource' not in raw:
        raise ValueError('missing OM response')
    record = raw['resource']
    if record is None:
        return None
    if not isinstance(record, dict) or record.get('fingerprint') != fingerprint:
        raise ValueError('OM fingerprint mismatch')
    fp = record['fingerprint']
    if not fingerprint_sha1(fp['hash_type'], fp['sha1'], fp['size']):
        raise ValueError('invalid OM fingerprint')
    identity, detail, assets = (record.get(k) for k in ('identity', 'archive_metadata', 'assets'))
    if (not isinstance(identity, dict) or set(identity) != {'media_type', 'tmdb_id', 'season', 'episodes'}
            or not resource_identity(identity_key(identity['media_type'], identity['tmdb_id'],
                                                  identity['season'], identity['episodes']))):
        raise ValueError('invalid OM identity')
    if (not isinstance(detail, dict)
            or ('id' in detail and (type(detail['id']) is not int or detail['id'] != identity['tmdb_id']))
            or not isinstance(assets, dict) or not set(assets) <= ROLES
            or any(not isinstance(d, str) or not DIGEST.fullmatch(d) for d in assets.values())):
        raise ValueError('invalid OM metadata')
    for field in ('title', 'name', 'original_title', 'original_name', 'release_date', 'first_air_date',
                  'original_language', 'status'):
        if detail.get(field) is not None and not isinstance(detail[field], str):
            raise ValueError('invalid OM field')
    for field, required in (('genres', 'id'), ('production_countries', 'iso_3166_1'),
                            ('production_companies', None), ('networks', None)):
        items = detail.get(field) or []
        if not isinstance(items, list) or not all(isinstance(x, dict) and (not required or required in x) for x in items):
            raise ValueError('invalid OM list')
    credits = detail.get('credits') or {}
    if not isinstance(credits, dict) or not isinstance(detail.get('belongs_to_collection') or {}, dict):
        raise ValueError('invalid OM work data')
    for group in ('cast', 'crew'):
        people = credits.get(group) or []
        if not isinstance(people, list) or not all(isinstance(person, dict) for person in people):
            raise ValueError('invalid OM credits')
    words = detail.get('keywords') or []
    if isinstance(words, dict):
        words = words.get('keywords', words.get('results', []))
    if not isinstance(words, list) or not isinstance(detail.get('origin_country') or [], list):
        raise ValueError('invalid OM classification')
    if detail.get('vote_average') is not None and type(detail['vote_average']) not in (int, float):
        raise ValueError('invalid OM rating')
    return dict(fingerprint=fp, identity=identity, archive_metadata={k: detail[k] for k in DETAIL & detail.keys()},
                assets=assets)


class OMRemote:
    def __init__(self, cache, url, token, write_token='', *, transport=None, attach=True):
        validate_peer(url, token, write_token)
        self.cache = cache
        self.url = url.rstrip('/')
        self.peer = hashlib.sha256(url.rstrip('/').encode()).hexdigest()
        self.token, self.write_token = token, write_token
        self.wake = asyncio.Event()
        self.locks = [asyncio.Lock() for _ in range(16)]
        self.recent = OrderedDict()
        self.verified = OrderedDict()
        self.retry_at = 0
        # Keep service-wide and per-operation backoffs separate. A depleted
        # lookup quota must not stop imports or the background publisher.
        self.limited_until = {}
        self.limit_key = hashlib.sha256((self.peer + ':' + token + ':' + write_token).encode()).hexdigest()
        cache.db.execute('''CREATE TABLE IF NOT EXISTS om_remote_limits (
            account TEXT NOT NULL, scope TEXT NOT NULL, due REAL NOT NULL,
            PRIMARY KEY(account,scope)) WITHOUT ROWID''')
        for scope, due in cache.db.execute('SELECT scope,due FROM om_remote_limits WHERE account=? AND due>?',
                                           (self.limit_key, time.time())):
            self.limited_until[scope] = time.monotonic() + max(0, due - time.time())
        if write_token:
            cache.db.execute('''CREATE TABLE IF NOT EXISTS om_publish_queue (
                peer TEXT NOT NULL, sha1 TEXT NOT NULL, version INTEGER NOT NULL,
                due REAL NOT NULL, attempts INTEGER NOT NULL DEFAULT 0, history INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY(peer,sha1)
            ) WITHOUT ROWID''')
            if 'history' not in {r['name'] for r in cache.db.execute('PRAGMA table_info(om_publish_queue)')}:
                cache.db.execute('ALTER TABLE om_publish_queue ADD COLUMN history INTEGER NOT NULL DEFAULT 0')
            cache.db.execute('CREATE INDEX IF NOT EXISTS om_publish_due ON om_publish_queue(peer,due)')
            cache.db.execute('''CREATE TABLE IF NOT EXISTS om_history_runs (
                peer TEXT PRIMARY KEY, started REAL NOT NULL, total INTEGER NOT NULL,
                sent INTEGER NOT NULL DEFAULT 0, conflicts INTEGER NOT NULL DEFAULT 0, skipped INTEGER NOT NULL DEFAULT 0
            ) WITHOUT ROWID''')
        self.client = httpx.AsyncClient(base_url=url.rstrip('/') + '/api/om-cache/', trust_env=False,
                                        follow_redirects=False, timeout=httpx.Timeout(8, connect=1),
                                        transport=transport, headers={'Accept-Encoding': 'identity'})
        if attach:
            cache.remote = self

    async def close(self):
        if self.cache.remote is self:
            self.cache.remote = None
        await self.client.aclose()

    def limited_for(self, *scopes):
        until = max(self.limited_until.get(k, 0) for k in ('global', *scopes))
        return max(0, until - time.monotonic())

    def _throttle(self, scope, seconds):
        deadline = time.monotonic() + seconds
        if deadline <= self.limited_until.get(scope, 0):
            return
        self.limited_until[scope] = deadline
        # Preserve longer waits (including the midnight reset) on restart.
        with self.cache.db as db:
            db.execute('''INSERT INTO om_remote_limits(account,scope,due) VALUES(?,?,?)
                ON CONFLICT(account,scope) DO UPDATE SET due=excluded.due''',
                       (self.limit_key, scope, time.time() + seconds))
        log.info('OM %s limited, retry after %ds', scope, seconds)

    async def request(self, method, path, **kwargs):
        if path.startswith('assets/'):
            scope = 'download' if method == 'GET' else 'upload'
        else:
            scope = 'lookup' if method == 'GET' else 'publish'
        # Retry a short throttle once, at the exact step (including a second
        # manifest PUT after uploading missing blobs). Never sleep until midnight.
        waited = False
        for attempt in range(2):
            delay = self.limited_for(scope)
            if delay:
                if waited or delay > 1:
                    raise RateLimited
                await asyncio.sleep(delay)
                waited = True
                if self.limited_for(scope):
                    raise RateLimited
            try:
                if scope == 'lookup':
                    async with asyncio.timeout(3):
                        return await self._request(scope, method, path, **kwargs)
                return await self._request(scope, method, path, **kwargs)
            except RateLimited:
                if attempt or waited:
                    raise
        raise RateLimited

    async def _request(self, scope, method, path, *, limit=MAX_RECORD, **kwargs):
        if self.client.is_closed:
            raise ValueError('OM connection changed')
        token = self.token if method == 'GET' else self.write_token
        async with self.client.stream(method, path, headers={'Authorization': 'Bearer ' + token}, **kwargs) as response:
            if response.status_code == 429:
                if response.headers.get('X-OM-Limit-Scope') == 'global':
                    scope = 'global'
                self._throttle(scope, retry_seconds(response.headers.get('Retry-After')))
                raise RateLimited
            if method == 'PUT' and response.status_code in (204, 409):
                return response.status_code, None
            if not (method == 'PUT' and response.status_code == 428):
                response.raise_for_status()
            buf = bytearray()
            async for chunk in response.aiter_bytes(65536):
                buf.extend(chunk)
                if len(buf) > limit:
                    raise ValueError('oversized OM reply')
            return response.status_code, bytes(buf)

    async def _lookup(self, typ, sha, size):
        key = typ, sha, size
        async with self.locks[int(sha[0], 16)]:
            saved = self.recent.get(key)
            if saved and saved[0] > time.monotonic():
                return saved[1]
            if time.monotonic() < self.retry_at:
                return None
            fp = dict(hash_type=typ, sha1=sha, size=size)
            try:
                _, data = await self.request('GET', 'lookup', params=fp)
                record = checked_record(json.loads(data), fp)
            except RateLimited:
                return None
            except REMOTE_ERRORS:
                self.retry_at = time.monotonic() + 15
                log.warning('OM peer lookup failed, using local recognition (15s cooldown)')
                return None
            # Reuse discovery metadata for the STRM handoff, never image bytes.
            if len(data) <= 256 * 1024:
                self.recent[key] = (time.monotonic() + (60 if record else 5), record)
                self.recent.move_to_end(key)
                if len(self.recent) > 64:
                    self.recent.popitem(last=False)
            return record

    async def resolve(self, typ, sha, size, local):
        sha = fingerprint_sha1(typ, sha, size)
        if not sha or (local and local['archive_metadata'].get('id') == local['identity']['tmdb_id']
                       and DETAIL <= local['archive_metadata'].keys()):
            return local
        record = await self._lookup(typ, sha, size)
        # An overlapping local archive may have been confirmed during the HTTP call.
        local = self.cache.lookup_resource(typ, sha, size)
        if not record or self.cache.remote is not self:
            return local
        if not local:
            # A local SHA-1 with a different file size/type must not be reinterpreted.
            if self.cache.db.execute('SELECT 1 FROM om_entries WHERE sha1=?', (sha,)).fetchone():
                return None
            return record
        if local['identity'] != record['identity']:
            return local
        merged = merge_metadata(record['archive_metadata'], local['archive_metadata'])
        return {**local, 'archive_metadata': merged,
                'assets': {**record['assets'], **local['assets']}}

    def _stamp(self, digest):
        path = self.cache.blobs / digest[:2] / digest
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None
        if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_ASSET_BYTES:
            return None
        return info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns

    def _install(self, digest, data):
        if not data or hashlib.sha256(data).hexdigest() != digest:
            raise ValueError('corrupt OM asset')
        self.cache.put_blob(data, repair=True)

    async def _asset(self, digest):
        async with self.locks[int(digest[0], 16)]:
            stamp = self._stamp(digest)
            if stamp and self.verified.get(digest) == stamp:
                self.verified.move_to_end(digest)
                return
            if not stamp or not await asyncio.to_thread(self.cache.read_blob, digest, verify=True):
                _, data = await self.request('GET', 'assets/' + digest, limit=MAX_ASSET_BYTES)
                await asyncio.to_thread(self._install, digest, data)
                stamp = self._stamp(digest)
            if not stamp or self._stamp(digest) != stamp:
                raise ValueError('OM asset changed while checking')
            self.verified[digest] = stamp
            if len(self.verified) > 512:
                self.verified.popitem(last=False)

    async def fill(self, key, strm_name, *, need_media=False):
        """Fetch only an exact catalog match, after STRM has resolved the archive path."""
        typ, sha, size, identity = key
        sha = fingerprint_sha1(typ, sha, size)
        if not sha:
            return False
        record = await self._lookup(typ, sha, size)
        if not record or self.cache.remote is not self:
            return False
        rid = record['identity']
        manifest = record['assets']
        if (identity != identity_key(rid['media_type'], rid['tmdb_id'], rid['season'], rid['episodes'])
                or 'nfo' not in manifest or (need_media and 'mediainfo' not in manifest)):
            return False
        try:
            async with asyncio.timeout(20):
                for digest in dict.fromkeys(manifest.values()):
                    await self._asset(digest)
                if self.cache.remote is not self:
                    return False
                return self.cache.accept_remote(key, strm_name, record)
        except RateLimited:
            return False
        except REMOTE_ERRORS:
            self.recent.pop((typ, sha, size), None)
            log.warning('OM peer assets unavailable or invalid, falling back to normal STRM generation')
            return False

    def enqueue(self, sha):
        """Called inside the SQLite transaction that published a confirmed local record."""
        if not self.write_token:
            return
        self.cache.db.execute('''INSERT INTO om_publish_queue(peer,sha1,version,due) VALUES(?,?,1,0)
            ON CONFLICT(peer,sha1) DO UPDATE SET version=version+1,due=0,attempts=0''', (self.peer, sha))
        self.wake.set()

    def start_history(self):
        """Snapshot the current library in the same durable, versioned outbox as new exports."""
        if not self.write_token or self.cache.remote is not self:
            raise ValueError('请先启用远程写入')
        db = self.cache.db
        with db:
            db.execute('BEGIN IMMEDIATE')
            if db.execute('SELECT 1 FROM om_publish_queue WHERE peer=? AND history=1 LIMIT 1',
                          (self.peer,)).fetchone():
                raise ValueError('已有历史同步任务在执行')
            # Give new entries (due=0) precedence. Keep retries and in-flight versions intact.
            total = db.execute('''INSERT INTO om_publish_queue(peer,sha1,version,due,history)
                      SELECT ?,sha1,1,1,1 FROM om_entries WHERE 1
                      ON CONFLICT(peer,sha1) DO UPDATE SET history=1''', (self.peer,)).rowcount
            if not total:
                raise ValueError('本地缓存库暂无记录')
            db.execute('INSERT OR REPLACE INTO om_history_runs(peer,started,total) VALUES(?,?,?)',
                       (self.peer, time.time(), total))
        self.wake.set()
        return total

    def progress(self):
        if not self.write_token:
            return None
        db = self.cache.db
        queue = db.execute('''SELECT COUNT(*) pending,COUNT(*) FILTER(WHERE attempts>0) retrying
                              FROM om_publish_queue WHERE peer=?''', (self.peer,)).fetchone()
        run = db.execute('SELECT started,total,sent,conflicts,skipped FROM om_history_runs WHERE peer=?',
                         (self.peer,)).fetchone()
        return dict(**queue, history=dict(run) if run else None)

    async def _send(self, record):
        path = 'resources/' + record['fingerprint']['sha1']
        status, data = await self.request('PUT', path, json=record)
        if status == 428:
            payload = json.loads(data)
            missing = payload.get('missing') if isinstance(payload, dict) else None
            allowed = set(record['assets'].values())
            if (not isinstance(missing, list) or not 0 < len(missing) <= len(allowed)
                    or not all(isinstance(d, str) and d in allowed for d in missing)):
                raise ValueError('invalid OM upload request')
            for digest in set(missing):
                blob = await asyncio.to_thread(self.cache.read_blob, digest, verify=True)
                if not blob:
                    raise InvalidLocalAsset('missing local OM asset')
                code, _ = await self.request('PUT', 'assets/' + digest, content=blob)
                if code != 204:
                    raise ValueError('OM asset not accepted')
            status, _ = await self.request('PUT', path, json=record)
        if status == 409:
            log.warning('OM peer identity conflict for %.10s, both records preserved', record['fingerprint']['sha1'])
            return 'conflicts'
        elif status != 204:
            raise ValueError('OM publication not confirmed')
        return 'sent'

    def _already_shared(self, key, record):
        # A confirmed archive can be a local copy of the very record we just read.
        # Keep that lookup warm for STRM and avoid echoing it to the publisher.
        saved = self.recent.get(key)
        if not saved or saved[0] <= time.monotonic() or not saved[1]:
            return False
        remote = saved[1]
        return (record['identity'] == remote['identity']
                and record['assets'].items() <= remote['assets'].items()
                and merge_metadata(remote['archive_metadata'], record['archive_metadata']) == remote['archive_metadata'])

    async def publish_next(self):
        if self.limited_for('publish', 'upload'):
            return False
        db = self.cache.db
        row = db.execute('''SELECT q.sha1,q.version,q.attempts,e.hash_type,e.size FROM om_publish_queue q
            LEFT JOIN om_entries e USING(sha1) WHERE peer=? AND due<=? ORDER BY due,sha1 LIMIT 1''',
                         (self.peer, time.time())).fetchone()
        if not row:
            return False
        guard = self.peer, row['sha1'], row['version']
        outcome = 'skipped'
        try:
            key = row['hash_type'], row['sha1'], row['size']
            record = self.cache.lookup_resource(*key)
            if record:
                # Do not export local paths, raw release names, or application settings.
                try:
                    record = checked_record({'resource': record}, record['fingerprint'])
                except ValueError as error:
                    raise InvalidLocalAsset from error
                if self._already_shared(key, record):
                    outcome = 'sent'
                else:
                    async with asyncio.timeout(45):
                        outcome = await self._send(record)
                    self.recent.pop(key, None)
        except RateLimited:
            delay = self.limited_for('publish', 'upload')
            with db:
                db.execute('''UPDATE om_publish_queue SET attempts=attempts+1,due=?
                           WHERE peer=? AND sha1=? AND version=?''', (time.time() + delay, *guard))
            return False
        except InvalidLocalAsset:
            log.warning('OM publication skipped, invalid or incomplete local entry %.10s', row['sha1'])
        except REMOTE_ERRORS:
            delay = min(1800, 15 * 2 ** min(row['attempts'], 7))
            with db:
                db.execute('''UPDATE om_publish_queue SET attempts=attempts+1,due=?
                           WHERE peer=? AND sha1=? AND version=?''', (time.time() + delay, *guard))
            log.warning('OM publication deferred for %ds', delay)
            return False
        with db:
            done = db.execute('DELETE FROM om_publish_queue WHERE peer=? AND sha1=? AND version=? RETURNING history',
                              guard).fetchone()
            if done and done['history']:
                db.execute('''UPDATE om_history_runs SET sent=sent+?,conflicts=conflicts+?,skipped=skipped+?
                              WHERE peer=?''', (outcome == 'sent', outcome == 'conflicts', outcome == 'skipped', self.peer))
        return True

    async def run(self):
        while self.write_token:
            self.wake.clear()
            try:
                if await self.publish_next():
                    await asyncio.sleep(0)
                    continue
            except sqlite3.Error:
                log.warning('OM publication queue temporarily unavailable')
            delay = self.limited_for('publish', 'upload') or 15
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=delay)
            except TimeoutError:
                pass
