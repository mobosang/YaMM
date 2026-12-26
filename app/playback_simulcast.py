"""Optional Guangya simultaneous playback. All state lives on the playback loop.

Only a verified, native YaMM binding can supply the source of a copy. Session
handles and signed links are ephemeral. The journal holds copy receipts and cleanup proofs.
"""
import asyncio
from dataclasses import dataclass, field
import hashlib
import json
import logging
from pathlib import PurePosixPath
import re
import secrets
import time

from .cd2 import CD2, cd2_read_lane
from .cleanup import file_spec
from .cloud import CloudError, TaskFailed
from .guangya_reader import NativeArchiveReader, native_archive
from .organizer_metrics import detail_work
from .playback_ranges import ProbeSource, content_key, startup_enabled

log = logging.getLogger(__name__)
LIST = '/file/get_file_list'
SESSION_SECONDS = 120
RETENTION = 6 * 3600 + 300
MAX_COPIES = 16
MAX_LEASES = 256


class Mismatch(Exception):
    """No authority to use or recycle this object."""


def identifier(value):
    value = str(value)
    if not re.fullmatch('[1-9][0-9]{0,39}', value):
        raise Mismatch
    return value


def verified_media(row, parent, path, size):
    item = file_spec(row)
    gcid = str(row.get('gcid', '')).lower()
    if (type(item['kind']) is not int or item['kind'] != 1 or row.get('isForbidden')
            or str(row.get('parentId')) != parent
            or item['name'] != PurePosixPath(path).name or str(item['size']) != str(size)
            or not re.fullmatch('[a-f0-9]{40}', gcid) or not gcid.strip('0')):
        raise Mismatch
    return identifier(item['id']), gcid


@dataclass
class Lease:
    owner: str
    original: str
    source: ProbeSource
    version: int
    sessions: dict = field(default_factory=dict)
    name: str = ''
    task: asyncio.Task | None = None
    location: str = field(default='', repr=False)
    expires: float = 0
    failed: bool = False
    retain_until: float = 0


class Simulcast:
    def __init__(self, play):
        self.play = play
        self.store = play.store
        self.cloud = play.cloud
        self.leases = {}
        self.jobs = set()
        self.cleaning = set()
        self.last_pending = ''

    def status(self):
        counts = self.store.rows('SELECT state,count(*) AS n FROM simulcast_copies GROUP BY state')
        return {'copies': sum(r['n'] for r in counts),
                'review': sum(r['n'] for r in counts if r['state'] == 'review')}

    def _owner(self):
        cfg = self.play.service.config()
        owner = self.store.get('cloud_cache_owner')
        router = self.store.get('nova_play_router', {})
        if (self.play.closed or not self.play.ranges or not startup_enabled(router)
                or router.get('guangya_simulcast') is not True or not cfg.get('enabled')
                or cfg.get('link_provider') != 'native' or not self.store.get('cloud_token')
                or not owner or cfg.get('_native_owner') != owner):
            return None
        return owner

    def _check(self, lease):
        svc = self.play.service
        path = lease.source.path
        row = self.play.indexed(path)
        if (not lease.sessions or lease.version != svc._config_ver or self._owner() != lease.owner
                or not path.startswith(self.store.guangya_mount() + '/')
                or not path.startswith(tuple(svc.effective_source_roots()))
                or not row or ProbeSource.from_item(row) != lease.source):
            raise Mismatch
        return row

    def _expire(self, now):
        for key, lease in list(self.leases.items()):
            lease.sessions = {k: t for k, t in lease.sessions.items() if t > now}
            if not lease.task and (lease.version != self.play.service._config_ver
                                   or (not lease.sessions and lease.retain_until <= now)):
                del self.leases[key]

    def _report(self, event, owner, client, item, variant, session, now):
        # Missing fields may only resolve a single unambiguous open stream.
        matches = [(lease, k) for (o, _, c), lease in self.leases.items() if (o, c) == (owner, client)
                   for k in lease.sessions if k[0] == item and (not variant or k[1] == variant)
                   and (not session or not k[2] or k[2] == session)]
        if len(matches) != 1:
            return
        lease, key = matches[0]
        if event == 'stopped':
            del lease.sessions[key]
        else:
            lease.sessions[key] = now + SESSION_SECONDS

    async def request(self, event, client, item, variant, session, signature):
        now = time.monotonic()
        self._expire(now)
        owner = self._owner()
        if not owner or not client:
            return
        if event != 'stream':
            self._report(event, owner, client, item, variant, session, now)
            return
        bound = self.play.ranges.probe_binding(signature)
        if not bound or not bound.native or not bound.source or not variant:
            return
        src = bound.source
        original, size, _ = json.loads(src.fingerprint)
        optical = json.loads(src.om_hash)
        if size != bound.size or content_key(optical, size) != bound.key:
            return
        key = owner, identifier(original), client
        lease = self.leases.get(key)
        if lease and lease.source != src:
            return
        if not lease:
            if len(self.leases) >= MAX_LEASES:
                return
            occupied = any(k[:2] == key[:2] and v.sessions and not v.location for k, v in self.leases.items())
            lease = Lease(owner, original, src, self.play.service._config_ver)
            if occupied and len(self.jobs) < 2 and self.status()['copies'] < MAX_COPIES:
                lease.name = 'YaMM-simulcast-' + secrets.token_hex(12)
        sid = (item, variant, session)
        if sid not in lease.sessions and len(lease.sessions) >= 16:
            return
        lease.sessions[sid] = now + SESSION_SECONDS
        try:
            self._check(lease)
            self.leases[key] = lease
            if not lease.name or lease.failed or lease.name in self.cleaning:
                return
            # A seek or a quick stop/reopen can change the session handle.
            # Keep the copy warm without continuing to occupy the original.
            lease.retain_until = now + SESSION_SECONDS
            if not lease.task and now >= lease.expires:
                if len(self.jobs) >= 2:
                    return
                task = asyncio.create_task(self._provision(lease))
                self.jobs.add(task)
                task.add_done_callback(self.jobs.discard)
                lease.task = task
            if lease.task:
                await asyncio.wait_for(asyncio.shield(lease.task), 11.5)
            self._check(lease)
            current = self.play.ranges.probe_binding(signature)
            if (sid in lease.sessions and not lease.failed and lease.expires > time.monotonic()
                    and current and current.native and current.key == bound.key and current.source == src
                    and hashlib.sha256(lease.location.encode()).hexdigest() != signature):
                # Reuse verified bytes, never make a copy another copy source.
                self.play.ranges.bind(lease.location, optical, size, native=True)
                return lease.location
        except (Mismatch, TimeoutError):
            return

    @detail_work('playback')
    async def _native_source(self, lease):
        # A native archive can prove the indexed source using the full listing
        # and file detail. Other plans still require the original CD2 binding.
        row = self._check(lease)
        profile = self.play.service.organizer.config(row['profile_id'])
        path = lease.source.path
        parent = str(PurePosixPath(path).parent)
        if native_archive(profile, path):
            archive = self.play.service.organizer.directory_guard
            reader = NativeArchiveReader(archive, profile, profile['archive'])
        else:
            if not profile.get('cd2_token') or not profile.get('cd2_url'):
                raise Mismatch
            reader = CD2(profile['cd2_url'], profile['cd2_token'], guangya_mount=self.store.guangya_mount())
        async with reader as cd:
            with cd2_read_lane('prefetch'):
                src = await cd.stat(path)
                directory = await cd.stat(parent)
        if (not directory or not directory.directory or directory.path != parent
                or not src or src.directory or src.path != path or src.account != directory.account
                or list(src.fingerprint) != json.loads(lease.source.fingerprint)
                or content_key(src.optical_hash, src.size) != content_key(json.loads(lease.source.om_hash), src.size)):
            raise Mismatch
        self._check(lease)
        folder = identifier(directory.id)
        rows = await self._members(lease.owner, folder)
        found = [r for r in rows if file_spec(r)['id'] == lease.original]
        if len(found) != 1:
            raise Mismatch
        return verified_media(found[0], folder, path, src.size)[1]

    async def _members(self, owner, folder):
        return await self.cloud.pages(LIST, {'parentId': folder}, verify_parent=True, directory_owner=owner)

    def _record(self, name):
        rows = self.store.rows('SELECT * FROM simulcast_copies WHERE name=?', (name,))
        return rows[0] if rows else None

    def _state(self, name, state):
        self.store.execute('UPDATE simulcast_copies SET state=? WHERE name=?', (state, name))

    async def _replica(self, row):
        folder = identifier(row['directory'])
        original, size, _ = json.loads(row['fingerprint'])
        if identifier(original) != row['original'] or folder == original:
            raise Mismatch
        rows = await self._members(row['owner'], folder)
        if not rows and row['state'] == 'copying':
            return None  # The task can finish before the copy becomes visible.
        if len(rows) != 1:
            raise Mismatch
        fid, gcid = verified_media(rows[0], folder, row['source'], size)
        if (fid in (folder, original) or gcid != row['gcid']
                or (row['replica'] and fid != row['replica'])):
            raise Mismatch
        return fid

    async def _create(self, lease, verify):
        gcid = await asyncio.wait_for(self._native_source(lease), 4)
        name, src = lease.name, lease.source

        def reserve():
            verify()
            if self.status()['copies'] >= MAX_COPIES:
                raise Mismatch
            self.store.execute("""INSERT INTO simulcast_copies
                (name,owner,original,source,fingerprint,om_hash,gcid,state,cleanup_at)
                VALUES (?,?,?,?,?,?,?,'creating',?)""",
                (name, lease.owner, lease.original, src.path, src.fingerprint, src.om_hash, gcid, time.time()+RETENTION))

        data = await self.cloud.simulcast_write('create', lease.owner, reserve, name=name)
        folder = identifier(data.get('fileId'))
        if folder == lease.original:
            raise Mismatch
        self.store.execute("UPDATE simulcast_copies SET directory=?,state='copying' WHERE name=?", (folder, name))
        verify()
        result = await self.cloud.simulcast_write('copy', lease.owner, verify, folder=folder, file_id=lease.original)
        task = result.get('taskId')
        if type(task) not in (int, str) or not task or not str(task).strip():
            raise Mismatch
        # Store the receipt before any further wait. A timeout or restart
        # must only repeat reads, never the copy or create POST.
        self.store.execute("UPDATE simulcast_copies SET copy_task=? WHERE name=?", (str(task), name))
        return self._record(name)

    async def _confirm_copy(self, row):
        name = row['name']
        try:
            if not row['copy_task'] or row['cleanup_at'] <= time.time():
                raise Mismatch
            if not await self.cloud.task(row['copy_task'], owner=row['owner']):
                return None
            replica = await self._replica(row)
            if replica is None:
                return None
        except (TaskFailed, Mismatch):
            self._state(name, 'review')
            raise
        self.store.execute("UPDATE simulcast_copies SET replica=?,state='ready',copy_task='' WHERE name=?",
                           (replica, name))
        return replica

    async def _provision(self, lease):
        deadline = time.monotonic() + 11

        def verify():
            if time.monotonic() >= deadline:
                raise TimeoutError
            self._check(lease)

        try:
            row = self._record(lease.name)
            if row is None and not lease.location:
                row = await self._create(lease, verify)
            if (not row or row['owner'] != lease.owner or row['original'] != lease.original
                    or row['source'] != lease.source.path or row['fingerprint'] != lease.source.fingerprint
                    or row['om_hash'] != lease.source.om_hash):
                raise Mismatch
            if row['state'] == 'copying':
                # Bound the foreground wait. The idle worker can finish known
                # receipts without needing any client session or signed URL.
                for attempt in range(2):
                    if attempt:
                        await asyncio.sleep(.5)
                    verify()
                    replica = await self._confirm_copy(row)
                    if replica:
                        break
                else:
                    return
            elif row['state'] == 'ready':
                replica = await self._replica(row)
            else:
                raise Mismatch
            verify()
            url, ttl = await self.play.replica_url(lease.owner, replica, verify)
            verify()
            self.store.execute('UPDATE simulcast_copies SET cleanup_at=? WHERE name=?',
                               (time.time()+RETENTION, lease.name))
            lease.location, lease.expires = url, time.monotonic() + ttl
        except Exception as exc:
            row = self._record(lease.name)
            lease.failed = not row or not (row['state'] == 'ready' or (row['state'] == 'copying' and row['copy_task']))
            log.warning('Simulcast fallback (%s)', type(exc).__name__)
        finally:
            lease.task = None
            self.store.execute("""UPDATE simulcast_copies SET state='review'
                WHERE name=? AND state IN ('creating','copying') AND copy_task=''""", (lease.name,))

    async def _root(self, row):
        root = await self.cloud.folders('', directory_owner=row['owner'])
        matches = [x for x in root if x['name'] == row['name'] or x['id'] == row['directory']]
        if matches != [{'name': row['name'], 'id': row['directory']}]:
            raise Mismatch

    async def _cleanup(self, row):
        name, owner, folder = row['name'], row['owner'], row['directory']

        def verify():
            if (self.play.closed or self.store.get('cloud_cache_owner') != owner
                    or self._record(name) != row or row['cleanup_at'] > time.time()
                    or any(v.name == name and (v.sessions or v.task) for v in self.leases.values())):
                raise Mismatch

        async def recycle(fid):
            # Commit the intent inside the shared send slot. A crash after
            # this point must never issue a second destructive POST.
            def reserve():
                verify()
                self._state(name, 'review')
                row['state'] = 'review'
            result = await self.cloud.simulcast_write('recycle', owner, reserve, file_id=fid)
            if not result.get('taskId') or not await self.cloud.task(str(result['taskId']), owner=owner):
                raise Mismatch
            verify()

        verify()
        if not re.fullmatch('YaMM-simulcast-[0-9a-f]{24}', name) or not row['replica']:
            raise Mismatch
        await self._root(row)
        replica = await self._replica(row)
        await recycle(replica)
        await self._root(row)
        if await self._members(owner, folder):
            raise Mismatch
        await recycle(folder)
        self.store.execute('DELETE FROM simulcast_copies WHERE name=?', (name,))

    async def sweep(self):
        self._expire(time.monotonic())
        owner = self.store.get('cloud_cache_owner')
        if not owner or self.play.closed or self.jobs or self.cleaning:
            return
        rows = self.store.rows("""SELECT * FROM simulcast_copies WHERE owner=? AND state='ready'
            AND cleanup_at<=? ORDER BY cleanup_at""", (owner, time.time()))
        for row in rows:
            name = row['name']
            if any(lease.name == name for lease in self.leases.values()) or self.play.probe_busy(15):
                continue
            self.cleaning.add(name)
            try:
                await self._cleanup(row)
            except Mismatch:
                self._state(name, 'review')
            except CloudError as exc:
                if exc.retryable or exc.login or self.store.get('cloud_cache_owner') != owner:
                    raise
                self._state(name, 'review')
            finally:
                self.cleaning.discard(name)
            return
        if self.play.probe_busy(15):
            return
        # Reconcile at most one known receipt per idle tick, round-robin.
        pending = self.store.rows("""SELECT * FROM simulcast_copies WHERE owner=? AND state='copying'
            AND copy_task<>'' ORDER BY name<=?,name LIMIT 1""", (owner, self.last_pending))
        if pending:
            row = pending[0]
            self.last_pending = row['name']
            self.cleaning.add(row['name'])
            try:
                await self._confirm_copy(row)
            except (TaskFailed, Mismatch):
                pass  # _confirm_copy has already quarantined the record.
            finally:
                self.cleaning.discard(row['name'])

    async def maintenance(self):
        # Only a known copy receipt can be reconciled after restart.
        if not self.jobs:
            self.store.execute("""UPDATE simulcast_copies SET state='review'
                WHERE state IN ('creating','copying') AND copy_task=''""")
        while not self.play.closed:
            await asyncio.sleep(60)
            try:
                await self.sweep()
            except Exception as exc:
                log.warning('Simulcast cleanup deferred (%s)', type(exc).__name__)

    async def close(self):
        for job in self.jobs:
            job.cancel()
        await asyncio.gather(*self.jobs, return_exceptions=True)
        self.leases.clear()
