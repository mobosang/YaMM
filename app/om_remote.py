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

from . import om_media
from .om_cache import MAX_ASSET_BYTES, ROLES, fingerprint_sha1, identity_key, merge_metadata, resource_identity
from .organizer_lookup import ARCHIVE_DETAIL_FIELDS, ARCHIVE_DETAIL_PARTS


log = logging.getLogger(__name__)
MAX_RECORD = 2 * 1024 * 1024
DETAIL = frozenset((*ARCHIVE_DETAIL_FIELDS, *ARCHIVE_DETAIL_PARTS))
REMOTE_ERRORS = (httpx.HTTPError, httpx.InvalidURL, OSError, ValueError, RecursionError, sqlite3.Error)
DIGEST = re.compile('[0-9a-f]{64}')
CONTRIBUTION_TTL = 24 * 3600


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


def validate_peer(url, token):
    try:
        parsed = urlsplit(url)
        if (parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username is not None
                or not httpx.URL(url).host or parsed.port == 0 or any(c in url for c in '?#\\')
                or any(c.isspace() or ord(c) < 32 for c in url) or parsed.path.rstrip('/').endswith('/api/om-cache')):
            raise ValueError
    except (ValueError, httpx.InvalidURL):
        raise ValueError('请填写完整的 HTTP 或 HTTPS 服务根地址，不含凭据、参数和 API 路径') from None
    if not 24 <= len(token) <= 1024 or any(not 33 <= ord(c) <= 126 for c in token):
        raise ValueError('API Key 需包含 24 至 1024 个可见 ASCII 字符')


def _identity_key(identity):
    return identity_key(identity['media_type'], identity['tmdb_id'], identity['season'], identity['episodes'])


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
            or not resource_identity(_identity_key(identity))):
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
    def __init__(self, cache, url, token, *, writable=True, transport=None, attach=True):
        validate_peer(url, token)
        self.cache = cache
        self.url = url.rstrip('/')
        self.peer = hashlib.sha256(url.rstrip('/').encode()).hexdigest()
        self.token, self.writable = token, writable
        self.wake = asyncio.Event()
        self.locks = [asyncio.Lock() for _ in range(16)]
        self.recent = OrderedDict()
        self.verified = OrderedDict()
        self.retry_at = 0
        # Keep service-wide and per-operation backoffs separate. A depleted
        # lookup quota must not stop imports or the background publisher.
        self.limited_until = {}
        self.throttle_epoch = 0
        self.limit_key = hashlib.sha256((self.peer + ':' + token).encode()).hexdigest()
        cache.db.execute('''CREATE TABLE IF NOT EXISTS om_remote_limits (
            account TEXT NOT NULL, scope TEXT NOT NULL, due REAL NOT NULL,
            PRIMARY KEY(account,scope)) WITHOUT ROWID''')
        for scope, due in cache.db.execute('SELECT scope,due FROM om_remote_limits WHERE account=? AND due>?',
                                           (self.limit_key, time.time())):
            self.limited_until[scope] = time.monotonic() + max(0, due - time.time())
        if writable:
            # The legacy outbox (including history=0) had no proof of an archive
            # following a miss. Never replay or migrate those uploads.
            cache.db.execute('''CREATE TABLE IF NOT EXISTS om_contributions (
                account TEXT NOT NULL, sha1 TEXT NOT NULL, hash_type INTEGER NOT NULL,
                size INTEGER NOT NULL, identity TEXT NOT NULL, expires REAL NOT NULL,
                version INTEGER NOT NULL DEFAULT 1, due REAL, attempts INTEGER NOT NULL DEFAULT 0,
                pending_link TEXT,
                PRIMARY KEY(account,sha1)
            ) WITHOUT ROWID''')
            if not any(r['name'] == 'pending_link' for r in cache.db.execute('PRAGMA table_info(om_contributions)')):
                cache.db.execute('ALTER TABLE om_contributions ADD COLUMN pending_link TEXT')
            cache.db.execute('CREATE INDEX IF NOT EXISTS om_contributions_due ON om_contributions(account,due)')
            cache.db.execute('CREATE INDEX IF NOT EXISTS om_contributions_expiry ON om_contributions(expires)')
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
        if scope in ('global', 'lookup', 'upload'):
            self.throttle_epoch += 1
        # Preserve longer waits (including the midnight reset) on restart.
        with self.cache.db as db:
            db.execute('''INSERT INTO om_remote_limits(account,scope,due) VALUES(?,?,?)
                ON CONFLICT(account,scope) DO UPDATE SET due=excluded.due''',
                       (self.limit_key, scope, time.time() + seconds))
        log.info('OM %s limited, retry after %ds', scope, seconds)

    async def request(self, method, path, **kwargs):
        if path.startswith('assets/') or path in ('media', 'identity'):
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

    async def _request(self, scope, method, path, *, limit=MAX_RECORD, identity_hint=False, **kwargs):
        if self.client.is_closed:
            raise ValueError('OM connection changed')
        if method in ('PUT', 'POST') and not self.writable:
            raise ValueError('read-only OM connection')
        headers = {'Authorization': 'Bearer ' + self.token}
        if path == 'lookup':
            headers['X-OM-Media'] = '1'
            if identity_hint:
                headers['X-OM-Identity'] = '1'
        async with self.client.stream(method, path, headers=headers, **kwargs) as response:
            if response.status_code == 429:
                if response.headers.get('X-OM-Limit-Scope') == 'global':
                    scope = 'global'
                self._throttle(scope, retry_seconds(response.headers.get('Retry-After')))
                raise RateLimited
            if method == 'PUT' and path == 'identity' and response.status_code == 400:
                return 400, None
            if method == 'PUT' and response.status_code in (204, 409, 412):
                return response.status_code, None
            if method == 'POST' and response.status_code in (400, 401, 403, 404, 405, 409, 413, 415, 422):
                return response.status_code, None
            if method == 'PUT' and response.status_code in (400, 401, 403, 413, 415, 422):
                raise InvalidLocalAsset('OM server rejected the record or asset')
            if method == 'GET' and response.status_code != 200:
                raise ValueError('unexpected OM lookup response')
            if not (method == 'PUT' and response.status_code == 428):
                response.raise_for_status()
            buf = bytearray()
            async for chunk in response.aiter_bytes(65536):
                buf.extend(chunk)
                if len(buf) > limit:
                    raise ValueError('oversized OM reply')
            return response.status_code, bytes(buf)

    async def _query(self, typ, sha, size):
        """Distinguish a successful empty response from an unavailable service."""
        key = typ, sha, size
        async with self.locks[int(sha[0], 16)]:
            saved = self.recent.get(key)
            if saved and saved[0] > time.monotonic():
                return saved[1:]
            if time.monotonic() < self.retry_at:
                return None, False, ''
            fp = dict(hash_type=typ, sha1=sha, size=size)
            try:
                _, data = await self.request('GET', 'lookup', params=fp)
                response = json.loads(data)
                if not isinstance(response, dict):
                    raise ValueError('invalid OM response')
                # Absent means unsupported/read-only. Only explicit null authorizes a PUT.
                offer = response.pop('media_digest', '')
                if offer is not None and (not isinstance(offer, str) or (offer and not DIGEST.fullmatch(offer))):
                    raise ValueError('invalid media digest')
                record = checked_record(response, fp)
                missing = record is None and response == {'resource': None}
                if record is None and not missing and not (
                        set(response) == {'resource', 'writable'} and response['writable'] is False):
                    raise ValueError('ambiguous OM miss')
            except RateLimited:
                return None, False, ''
            except REMOTE_ERRORS:
                self.retry_at = time.monotonic() + 15
                log.warning('OM peer lookup failed, using local recognition (15s cooldown)')
                return None, False, ''
            # Reuse discovery metadata for the STRM handoff, never image bytes.
            if len(data) <= 256 * 1024:
                self.recent[key] = (time.monotonic() + (60 if record else 5), record, missing, offer)
                self.recent.move_to_end(key)
                if len(self.recent) > 64:
                    self.recent.popitem(last=False)
            return record, missing, offer

    async def _lookup(self, typ, sha, size):
        record, _, _ = await self._query(typ, sha, size)
        return record

    async def resolve(self, typ, sha, size, local):
        sha = fingerprint_sha1(typ, sha, size)
        if not sha or (local and local['archive_metadata'].get('id') == local['identity']['tmdb_id']
                       and DETAIL <= local['archive_metadata'].keys()):
            return local, None
        if not local and self.cache.db.execute('SELECT 1 FROM om_entries WHERE sha1=?', (sha,)).fetchone():
            return None, None
        record, missing, _ = await self._query(typ, sha, size)
        # An overlapping local archive may have been confirmed during the HTTP call.
        local = self.cache.lookup_resource(typ, sha, size)
        if self.cache.remote is not self:
            return local, None
        if not local:
            if self.cache.db.execute('SELECT 1 FROM om_entries WHERE sha1=?', (sha,)).fetchone():
                return None, None
            if missing and self.writable:
                return None, dict(account=self.limit_key, fingerprint=[typ, sha, size], at=time.time())
            return record, None
        if not record or local['identity'] != record['identity']:
            return local, None
        merged = merge_metadata(record['archive_metadata'], local['archive_metadata'])
        return {**local, 'archive_metadata': merged,
                'assets': {**record['assets'], **local['assets']}}, None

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

    async def _asset(self, digest, *, download=True):
        if not isinstance(digest, str) or not DIGEST.fullmatch(digest):
            return False
        async with self.locks[int(digest[0], 16)]:
            stamp = self._stamp(digest)
            if stamp and self.verified.get(digest) == stamp:
                self.verified.move_to_end(digest)
                return True
            if not stamp or not await asyncio.to_thread(self.cache.read_blob, digest, verify=True):
                if not download:
                    return False
                _, data = await self.request('GET', 'assets/' + digest, limit=MAX_ASSET_BYTES)
                await asyncio.to_thread(self._install, digest, data)
                stamp = self._stamp(digest)
            if not stamp or self._stamp(digest) != stamp:
                raise ValueError('OM asset changed while checking')
            self.verified[digest] = stamp
            if len(self.verified) > 512:
                self.verified.popitem(last=False)
            return True

    async def contribute_shenyi(self, typ, sha, size, raw):
        """Single explicit contribution, independent of the MediaTidy listener."""
        sha = fingerprint_sha1(typ, sha, size)
        if not sha or not self.writable or self.cache.remote is not self:
            return False
        data = om_media.convert_shenyi(raw, size)
        return await self.sync_shenyi((typ, sha, size), data) == 'uploaded'

    async def sync_shenyi(self, fp, data):
        """Only send a validated projection after an explicit, authorized media miss."""
        typ, sha, size = fp
        if not self.writable or self.cache.remote is not self or not fingerprint_sha1(*fp):
            return 'retry'
        try:
            if self.cache.primary_media(fp):
                return 'local_primary'
            record, _, offer = await self._query(*fp)
            if self.cache.remote is not self:
                return 'retry'
            if record and 'mediainfo' in record['assets']:
                return 'remote_primary'
            # Only an explicit null grants a PUT. Missing capability, cooldown
            # and failed lookups must not claim an immutable local slot.
            if offer == '':
                return 'retry'
            clean = om_media.convert_shenyi(data, size)
            if offer and hashlib.sha256(clean).hexdigest() != offer:
                # Don't install a competing secondary version on the sender.
                return 'existing'
            if self.cache.primary_media(fp) or om_media.read(self.cache.db, fp) not in (None, clean):
                return 'protected'
            if offer:
                return 'existing' if om_media.insert(self.cache.db, fp, clean) else 'protected'
            code, _ = await self.request('PUT', 'media', params=dict(hash_type=typ, sha1=sha, size=size), content=clean)
            self.recent.pop(fp, None)
            if code != 204 or self.cache.remote is not self:
                return 'protected' if code == 409 else 'retry'
            if self.cache.primary_media(fp) or not om_media.insert(self.cache.db, fp, clean):
                return 'protected'
            return 'uploaded'
        except (RateLimited, *REMOTE_ERRORS):
            return 'retry'

    async def sync_identity(self, fp, data, hint, recheck):
        """Separate, opt-in miss grant. Never publish an archive or upload an asset."""
        if not self.writable or self.cache.remote is not self or fp[0] != 2 or not fingerprint_sha1(*fp):
            return 'retry'
        if set(hint) != {'title', 'identity'} or set(hint['identity']) != {'media_type', 'tmdb_id', 'season', 'episodes'}:
            return 'conflict'
        params = dict(hash_type=fp[0], sha1=fp[1], size=fp[2])
        payload = dict(hint, media_digest=hashlib.sha256(data).hexdigest())
        try:
            _, raw = await self.request('GET', 'lookup', params=params, identity_hint=True)
            reply = json.loads(raw, object_pairs_hook=om_media.unique_object)
            if not isinstance(reply, dict) or 'resource' not in reply:
                return 'retry'
            if reply['resource'] is not None or self.cache.primary_media(fp):
                return 'protected'
            if reply.get('media_digest') != payload['media_digest']:
                return 'conflict'
            if 'identity_hint' not in reply:
                return 'retry'
            if reply['identity_hint'] is not None:
                return 'existing' if reply['identity_hint'] == payload else 'conflict'
            if set(reply) != {'resource', 'identity_hint', 'media_digest'}:
                return 'retry'
            await asyncio.to_thread(recheck)
            if self.cache.remote is not self or self.cache.primary_media(fp):
                return 'retry'
            code, _ = await self.request('PUT', 'identity', params=params, json=payload)
            return {204: 'uploaded', 400: 'conflict', 409: 'conflict'}.get(code, 'retry')
        except (RateLimited, *REMOTE_ERRORS):
            return 'retry'

    async def _download_media(self, typ, sha, size, digest):
        local, partial = self.cache.media_with_state(typ, sha, size)
        if local and not partial:
            return True
        _, data = await self.request('GET', 'media', params=dict(hash_type=typ, sha1=sha, size=size),
                                     limit=MAX_ASSET_BYTES)
        if hashlib.sha256(data).hexdigest() != digest or self.cache.remote is not self:
            return False
        return self.cache.import_shenyi(typ, sha, size, data)

    async def fill(self, key, strm_name, *, need_media=False):
        """Fetch only an exact catalog match, after STRM has resolved the archive path."""
        typ, sha, size, identity = key
        sha = fingerprint_sha1(typ, sha, size)
        if not sha:
            return False
        previous = self.cache.manifest((typ, sha, size, identity))
        if previous.assets is None and self.cache.has_sha1(sha):
            return False
        local = previous.complete_assets
        required = {'nfo', 'mediainfo'} if need_media else {'nfo'}
        try:
            verified = {role: digest for role, digest in local.items()
                        if role in ROLES and await self._asset(digest, download=False)}
            if required <= verified.keys() and len(verified) == len(local):
                return False
            record, _, offer = await self._query(typ, sha, size)
            received = False
            if (offer and self.cache.remote is self and 'mediainfo' not in verified
                    and not (record and 'mediainfo' in record['assets'])):
                received = await self._download_media(typ, sha, size, offer)
                if received:
                    required.discard('mediainfo')
            if not record or self.cache.remote is not self or identity != _identity_key(record['identity']):
                return received
            # Keep locally generated translations and artwork, even if the server
            # stores different bytes. Only missing or damaged roles need a download.
            manifest = {**record['assets'], **verified}
            if not required <= manifest.keys() or manifest == verified:
                return received
            async with asyncio.timeout(20):
                for digest in dict.fromkeys(v for k, v in manifest.items() if k not in verified):
                    await self._asset(digest)
                if self.cache.remote is not self:
                    return False
                return self.cache.accept_remote(key, strm_name, {**record, 'assets': manifest}, previous)
        except RateLimited:
            return False
        except REMOTE_ERRORS:
            self.recent.pop((typ, sha, size), None)
            log.warning('OM peer assets unavailable or invalid, falling back to normal STRM generation')
            return False

    def confirm(self, key, miss):
        """Only a newly confirmed archive can start a contribution, in the same transaction."""
        typ, sha, size, identity = key
        if (not self.writable or self.cache.remote is not self or not isinstance(miss, dict)
                or miss.get('account') != self.limit_key or miss.get('fingerprint') != [typ, sha, size]
                or type(miss.get('at')) not in (int, float) or not 0 <= time.time() - miss['at'] < CONTRIBUTION_TTL):
            return
        self.cache.db.execute('''INSERT OR REPLACE INTO om_contributions
            (account,sha1,hash_type,size,identity,expires,due) VALUES(?,?,?,?,?,?,0)''',
                              (self.limit_key, sha, typ, size, identity, miss['at'] + CONTRIBUTION_TTL))
        self.wake.set()

    def complete_assets(self, key):
        """Promote an existing archive once. The caller wakes the sender after commit."""
        if not self.writable:
            return False
        typ, sha, size, identity = key
        return self.cache.db.execute('''UPDATE om_contributions SET version=2,due=0,attempts=0,pending_link=NULL
            WHERE account=? AND sha1=? AND hash_type=? AND size=? AND identity=? AND version=1 AND expires>?''',
                                     (self.limit_key, sha, typ, size, identity, time.time())).rowcount > 0

    def progress(self):
        if not self.writable:
            return None
        return dict(self.cache.db.execute('''SELECT COUNT(*) pending,COUNT(*) FILTER(WHERE attempts>0) retrying
            FROM om_contributions WHERE account=? AND due IS NOT NULL AND expires>?''',
                                          (self.limit_key, time.time())).fetchone())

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
        if status == 412:
            return 'expired'
        if status == 409:
            log.warning('OM peer identity conflict for %.10s, both records preserved', record['fingerprint']['sha1'])
            return 'conflicts'
        elif status != 204:
            raise ValueError('OM publication not confirmed')
        return 'sent'

    async def _link_head_tail(self, hash_type, sha1, size, head_tail_hash):
        if not head_tail_hash:
            return
        async with asyncio.timeout(15):
            status, _ = await self.request(
                'POST', 'fingerprints/link',
                json={
                    'fingerprint': {'hash_type': hash_type, 'sha1': sha1, 'size': size},
                    'canonical_sha1': sha1,
                    'head_tail_hash': head_tail_hash,
                    'verified_by': 'head_tail',
                },
            )
        if status not in (200, 404, 405):
            log.warning('OM head_tail_hash link returned HTTP %s for %.10s', status, sha1)

    async def publish_next(self):
        if not self.writable or self.cache.remote is not self or self.limited_for('publish', 'upload'):
            return False
        db = self.cache.db
        now = time.time()
        with db:
            db.execute('DELETE FROM om_contributions WHERE expires<=?', (now,))
        row = db.execute('''SELECT * FROM om_contributions WHERE account=? AND due<=?
            ORDER BY due,sha1 LIMIT 1''', (self.limit_key, now)).fetchone()
        if not row:
            return False
        guard = self.limit_key, row['sha1'], row['version'], row['expires']
        where = ' WHERE account=? AND sha1=? AND version=? AND expires=?'
        outcome = row['pending_link']
        try:
            key = row['hash_type'], row['sha1'], row['size']
            record = None if row['pending_link'] else self.cache.lookup_resource(*key, for_upload=True)
            if record and _identity_key(record['identity']) == row['identity']:
                try:
                    record = checked_record({'resource': record}, record['fingerprint'])
                except ValueError as error:
                    raise InvalidLocalAsset from error
                async with asyncio.timeout(45):
                    outcome = await self._send(record)
                    if outcome == 'expired':
                        # A server restart may have lost the preceding miss. Never
                        # replace an intervening contribution by another user.
                        self.recent.pop(key, None)
                        existing, missing, _ = await self._query(*key)
                        if existing:
                            outcome = 'skipped'
                        elif missing:
                            outcome = await self._send(record)
                        elif self.limited_for('lookup'):
                            raise RateLimited
                        if outcome == 'expired':
                            raise ValueError('OM miss not reconfirmed')
                self.recent.pop(key, None)
            if outcome in ('sent', 'skipped'):
                head_tail = self.cache.get_head_tail_hash(*key, identity=row['identity'])
                if row['pending_link'] and not head_tail:
                    with db:
                        db.execute('DELETE FROM om_contributions' + where, guard)
                    return True
                if head_tail:
                    # A failed link must not replay the already accepted manifest on restart.
                    if not row['pending_link']:
                        with db:
                            db.execute('UPDATE om_contributions SET pending_link=?' + where, (outcome, *guard))
                    await self._link_head_tail(*key, head_tail)
        except RateLimited:
            delay = self.limited_for('publish', 'upload') or self.limited_for('lookup')
            with db:
                db.execute('UPDATE om_contributions SET attempts=attempts+1,due=?' + where,
                           (time.time() + delay, *guard))
            self.cache.record_activity(
                row['sha1'], hash_type=row['hash_type'], size=row['size'],
                upload_status='retrying', detail=f'远程限流，约 {max(1, int(delay))} 秒后重试',
            )
            return False
        except InvalidLocalAsset:
            outcome = 'failed'
            log.warning('OM publication skipped, invalid or incomplete local entry %.10s', row['sha1'])
            self.cache.record_activity(
                row['sha1'], hash_type=row['hash_type'], size=row['size'],
                upload_status='failed', detail='本地记录或素材不完整，已跳过上传',
            )
        except REMOTE_ERRORS:
            delay = min(1800, 15 * 2 ** min(row['attempts'], 7))
            with db:
                db.execute('UPDATE om_contributions SET attempts=attempts+1,due=?' + where,
                           (time.time() + delay, *guard))
            log.warning('OM publication deferred for %ds', delay)
            self.cache.record_activity(
                row['sha1'], hash_type=row['hash_type'], size=row['size'],
                upload_status='retrying', detail=f'网络或服务异常，约 {delay} 秒后重试',
            )
            return False
        with db:
            if row['version'] == 1 and outcome == 'sent':
                # The first STRM export can add sidecars after the archive receipt.
                db.execute('UPDATE om_contributions SET due=NULL,attempts=0,pending_link=NULL' + where, guard)
            else:
                db.execute('DELETE FROM om_contributions' + where, guard)
        if outcome == 'sent':
            self.cache.record_activity(
                row['sha1'], hash_type=row['hash_type'], size=row['size'],
                upload_status='uploaded', detail='已回填上传至远程共享库',
            )
        elif outcome == 'conflicts':
            self.cache.record_activity(
                row['sha1'], hash_type=row['hash_type'], size=row['size'],
                upload_status='conflict', detail='远程已有不同识别记录，双方保留',
            )
        elif outcome in (None, 'skipped'):
            self.cache.record_activity(
                row['sha1'], hash_type=row['hash_type'], size=row['size'],
                upload_status='skipped', detail='远程已存在记录，无需重复上传',
            )
        return True

    async def run(self):
        while self.writable:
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
