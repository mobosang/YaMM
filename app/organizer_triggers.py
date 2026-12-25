"""Durable organizer triggers. Events are hints, never authority to move a file."""
import asyncio
import json
import logging
import time
from posixpath import basename, dirname, splitext

from pydantic import BaseModel, Field

from . import cd2_pb2 as wire
from .cd2 import DriveError, cd2_read_lane, drive_path, path_segment
from .organizer_ai import AI_REASONS, AI_REVIEW_SQL
from .organizer_discovery import DirectoryObservation, ScanCursor, conflict_key, isolated_listing_error
from .organizer_local.rechecks import due_directories, retry_delay


logger = logging.getLogger(__name__)
TRIGGER_LABELS = {
    'manual': '手动整理', 'scheduled': '定时全量补扫', 'transfer': 'YaMM 转存成功',
    'push': 'CD2 推送', 'poll': '入口轮询', 'maintenance': '到期复核', 'compensate': '转存补查',
    'directory': '光鸭目录复查',
}


class TriggerSettings(BaseModel):
    transfer_trigger: bool = Field(default=True, strict=True)
    push_trigger: bool = Field(default=True, strict=True)
    poll_trigger: bool = Field(default=False, strict=True)
    poll_seconds: int = Field(default=30, ge=10, le=3600, strict=True)
    merge_seconds: int = Field(default=15, ge=0, le=600, strict=True)
    merge_max_seconds: int = Field(default=60, ge=1, le=3600, strict=True)
    full_scan: bool = Field(default=True, strict=True)
    minutes: int = Field(default=60, ge=1, le=1440, strict=True)


def automatic(config):
    return config['enabled'] and config['mode'] != 'external'


def inside(source, path):
    if not path.startswith(source + '/'):
        return False
    try:
        return drive_path(path) == path and not any(p.startswith('.') for p in path[len(source)+1:].split('/'))
    except ValueError:
        return False


class OrganizerTriggers:
    def __init__(self, organizer, videos, subtitles, subtitle_dirs):
        self.owner = organizer
        self.store = organizer.store
        self.videos, self.subtitles, self.subtitle_dirs = videos, subtitles, subtitle_dirs
        self.health = {}
        self.changed = asyncio.Event()
        self.next_merge = None

    def reset(self, profile_id):
        for table in ('organizer_changes', 'organizer_batches', 'organizer_trigger_state',
                      'organizer_transfer_sources', 'organizer_directory_index', 'organizer_index_generations',
                      'organizer_directory_rechecks'):
            self.store.db.execute(f'DELETE FROM {table} WHERE profile_id=?', (profile_id,))
        self.health.pop(profile_id, None)

    def enqueue(self, profile_id, path, reason, now):
        # Preserve the oldest arrival for the maximum wait. Never acknowledge a
        # duplicate that arrived after the running batch took its snapshot.
        self.store.db.execute("""INSERT INTO organizer_changes
            (profile_id,path,reason,revision,first_at,updated) VALUES (?,?,?,hex(randomblob(16)),?,?)
            ON CONFLICT(profile_id,path) DO UPDATE SET updated=excluded.updated,
            revision=excluded.revision, retry_at=0, attempts=0,
            first_at=coalesce(first_at,excluded.first_at),
            reason=CASE WHEN first_at IS NOT NULL AND (reason='transfer' OR
                (reason='push' AND excluded.reason='poll')) THEN reason ELSE excluded.reason END""",
            (profile_id, path, reason, now, now))
        self.owner.wake.set()

    def transfer(self, job, now):
        """Called in the same SQLite transaction as the confirmed transfer."""
        rows = self.store.rows('SELECT names FROM organizer_transfer_hints WHERE job_id=?', (job['id'],))
        self.store.db.execute('DELETE FROM organizer_transfer_hints WHERE job_id=?', (job['id'],))
        if not job['target_name'].startswith('/'):
            return
        parent = self.owner.guangya_mount() + job['target_name'].rstrip('/')
        names = json.loads(rows[0]['names']) if rows else []
        valid = set()
        for name in names:
            try:
                path_segment(name)
            except ValueError:
                valid.clear()
                break
            valid.add(name)
        for profile in self.store.rows('SELECT id,settings FROM organizer_profiles'):
            config = self.owner.profile_config(profile)
            root = config['source']
            # A manual scan or a delayed push needs the same title as an immediate transfer.
            if root and (parent == root or inside(root, parent)):
                self.store.db.executemany("""INSERT INTO organizer_transfer_sources(profile_id,path,job_id)
                    VALUES (?,?,?) ON CONFLICT(profile_id,path) DO UPDATE SET job_id=excluded.job_id""",
                    ((profile['id'], parent + '/' + name, job['id']) for name in valid if not name.startswith('.')))
            if not automatic(config) or not config['transfer_trigger']:
                continue
            if root.startswith(parent + '/'):
                if root[len(parent)+1:].split('/')[0] in valid:
                    self.enqueue(profile['id'], root, 'compensate', now)
                continue
            if parent != root and not inside(root, parent):
                continue
            if not valid:
                # A pre-upgrade job may have no reliable names.
                self.enqueue(profile['id'], parent, 'compensate', now)
            for name in valid:
                if not name.startswith('.'):
                    self.enqueue(profile['id'], parent + '/' + name, 'transfer', now)

    def push(self, profile_id, source, change):
        if change is None or change.changeType == wire.FileSystemChange.DELETE:
            return
        path = change.newPath if change.changeType == wire.FileSystemChange.RENAME else change.path
        path = path.rstrip('/')
        if not inside(source, path):
            return
        if change.isDirectory:
            # Directory metadata changes include our own moves out of a folder.
            if change.changeType == wire.FileSystemChange.MODIFY:
                return
        elif splitext(path)[1].lower() not in self.videos | self.subtitles:
            return
        with self.store.db:
            self.enqueue(profile_id, path, 'push', time.time())

    def baseline(self, profile_id, source, entries):
        current = {e.path: [e.id, e.directory, e.size, e.modified] for e in entries
                   if dirname(e.path) == source and inside(source, e.path)
                   and (e.directory or splitext(e.name)[1].lower() in self.videos | self.subtitles)}
        row = self.store.db.execute('SELECT baseline FROM organizer_trigger_state WHERE profile_id=?',
                                    (profile_id,)).fetchone()
        previous = json.loads(row[0]) if row and row[0] else None
        if previous == current:
            return
        with self.store.db:
            if previous is not None:
                now = time.time()
                for path, fingerprint in current.items():
                    if previous.get(path) != fingerprint:
                        self.enqueue(profile_id, path, 'poll', now)
            self.store.db.execute("""INSERT INTO organizer_trigger_state(profile_id,baseline) VALUES (?,?)
                ON CONFLICT(profile_id) DO UPDATE SET baseline=excluded.baseline""",
                (profile_id, json.dumps(current, ensure_ascii=False)))

    def summary(self, profile_id, config):
        status = self.health.get(profile_id, {})
        listening = automatic(config) and config['push_trigger']
        polling = automatic(config) and config['poll_trigger']
        return {
            'change_count': self.store.db.execute(
                'SELECT count(*) FROM organizer_changes WHERE profile_id=?', (profile_id,)).fetchone()[0],
            'push_state': status.get('push', 'connecting') if listening else 'off',
            'poll_state': status.get('poll', 'waiting') if polling else 'off',
        }

    def due(self, profile_id, config, now):
        state = self.store.db.execute('SELECT * FROM organizer_trigger_state WHERE profile_id=?',
                                      (profile_id,)).fetchone()
        if state and state['retry_at'] > now:
            return None
        window = self.store.db.execute("""SELECT MIN(coalesce(first_at,updated)),MAX(updated) FROM organizer_changes
            WHERE profile_id=? AND retry_at<=?""", (profile_id, now)).fetchone()
        deadline = None
        if window[0] is not None:
            deadline = min(window[0] + config['merge_max_seconds'], window[1] + config['merge_seconds'])
        if deadline is not None and deadline <= now:
            local = (config.get('organizer_strategy') == 'local_index'
                     and config['source'].startswith(self.owner.guangya_mount() + '/'))
            order = "(reason='transfer' AND attempts=0) DESC,updated DESC,path LIMIT 64" if local else 'path'
            changes = self.store.rows(f"""SELECT path,reason,revision,attempts FROM organizer_changes
                WHERE profile_id=? AND retry_at<=? ORDER BY {order}""", (profile_id, now))
            reasons = {r['reason'] for r in changes}
            if local and changes[0]['reason'] == 'transfer' and not changes[0]['attempts']:
                return 'transfer', [r for r in changes if r['reason'] == 'transfer' and not r['attempts']]
            return next(reason for reason in ('compensate', 'transfer', 'push', 'poll') if reason in reasons), changes
        if deadline is not None and (self.next_merge is None or deadline < self.next_merge):
            self.next_merge = deadline
        retry = None
        if state and config.get('organizer_strategy') == 'local_index' and deadline is None:
            directories = due_directories(self.store.db, profile_id, state['scope'], now)
            if directories:
                retry = 'directory', directories
        if state and state['maintenance_at'] > now:
            return retry
        scope = state['scope'] if state else None
        if self.store.db.execute("""SELECT 1 FROM organizer_files WHERE profile_id=?
                AND (retry_at>0 OR review_action<>'' OR state IN ('moving','planned','uncertain')) AND retry_at<=?
                AND (scope=? OR ? IS NULL OR review_action<>'')
                AND (state='waiting' OR (state IN ('moving','planned') AND (review_action<>'' OR updated<=?))
                     OR (state='uncertain' AND (retry_at>0 OR updated<=?)
                         AND json_valid(plan) AND NOT coalesce(json_extract(plan,'$.receipt_hold'),0)))
                LIMIT 1""", (profile_id, now, scope, scope, now-60, now-900)).fetchone():
            return 'maintenance', []
        if (scope and config['mode'] == 'builtin' and self.store.db.execute(f"""SELECT 1 FROM organizer_files
                WHERE profile_id=? AND scope=? AND retry_at>0 AND retry_at<=? AND {AI_REVIEW_SQL} LIMIT 1""",
                (profile_id, scope, now, *AI_REASONS)).fetchone()
                and self.owner.recognition_config()['ai_providers']):
            return 'maintenance', []
        return retry

    def claim(self, profile_id, run_id, changes):
        db = self.store.db
        db.execute('INSERT INTO organizer_batches VALUES (?,?,?)',
                   (run_id, profile_id, json.dumps(changes, ensure_ascii=False)))
        # The following arrival starts a new merge window, even at the same path.
        db.executemany('UPDATE organizer_changes SET first_at=NULL WHERE profile_id=? AND path=? AND revision=?',
                       ((profile_id, item['path'], item['revision']) for item in changes
                        if item['reason'] != 'directory'))

    def load_batch(self, run_id, profile_id, *, waited_for_transfer=False):
        db = self.store.db
        row = db.execute('SELECT changes FROM organizer_batches WHERE run_id=?', (run_id,)).fetchone()
        if not row:
            return None
        changes = json.loads(row[0])
        if waited_for_transfer and changes and changes[0]['reason'] != 'directory':
            # A push can precede the cloud receipt. Absorb confirmed duplicates
            # before the very first listing, never after processing has started.
            receipts = {r['path']: r for r in self.store.rows("""SELECT path,reason,revision,attempts
                FROM organizer_changes WHERE profile_id=? AND reason='transfer' AND first_at IS NOT NULL""",
                (profile_id,))}
            if any(item['path'] in receipts for item in changes):
                changes = [receipts.get(item['path'], item) for item in changes]
                with db:
                    db.execute('DELETE FROM organizer_batches WHERE run_id=?', (run_id,))
                    self.claim(profile_id, run_id, changes)
        return changes

    def cancel_queued(self, profile_id, now):
        db = self.store.db
        db.execute("""DELETE FROM organizer_batches WHERE profile_id=? AND run_id NOT IN
                   (SELECT run_id FROM organizer_scan_checkpoints)""", (profile_id,))
        db.execute("""INSERT INTO organizer_trigger_state(profile_id,retry_at) VALUES (?,?)
                   ON CONFLICT(profile_id) DO UPDATE SET retry_at=excluded.retry_at""", (profile_id, now + 60))

    def acknowledge(self, run, now):
        """Consume only the exact revisions processed, including an inline transfer slice."""
        db = self.store.db
        consumed = 0
        for item in run.batch:
            if item['reason'] == 'directory':
                continue
            key = (run.profile_id, item['path'], item['revision'])
            if item['path'] in run.missing_hints:
                # CD2 may lag behind a native transfer. Bounded targeted
                # retries, then reconcile the affected parent once.
                db.execute("""UPDATE organizer_changes SET attempts=attempts+1,retry_at=?,first_at=updated,
                    reason=CASE WHEN attempts>=1 THEN 'compensate' ELSE reason END
                    WHERE profile_id=? AND path=? AND revision=?""",
                    (now + (60 if item['attempts'] else 15), *key))
            else:
                consumed += db.execute('DELETE FROM organizer_changes WHERE profile_id=? AND path=? AND revision=?', key).rowcount
        return consumed

    def finish(self, run, state, now):
        db = self.store.db
        if state == 'done':
            self.acknowledge(run, now)
        if state not in ('paused', 'interrupted', 'failed'):
            db.execute('DELETE FROM organizer_batches WHERE run_id=?', (run.id,))
        # A long succession of directory slices must not keep pushing normal
        # receipt and stable-file maintenance into the future.
        slice_only = bool(run.batch and run.batch[0]['reason'] == 'directory')
        db.execute("""INSERT INTO organizer_trigger_state(profile_id,retry_at,maintenance_at)
            VALUES (?,?,?) ON CONFLICT(profile_id) DO UPDATE SET retry_at=excluded.retry_at,
            maintenance_at=CASE WHEN ? THEN maintenance_at ELSE excluded.maintenance_at END""",
            (run.profile_id, now + 60 if state in ('failed', 'stopped') else 0, now + 30, slice_only))

    async def resolve(self, drive, source, run) -> ScanCursor | None:
        """Return a scoped cursor, or None when compensation requires a full scan."""
        rechecks = getattr(drive, 'rechecks', None)
        if run.batch and run.batch[0]['reason'] == 'directory':
            if not rechecks:
                # The account binding may disappear between scheduling and
                # opening the drive. Never fall through to a CD2-only retry.
                with self.store.db:
                    self.store.db.executemany("""UPDATE organizer_directory_rechecks SET retry_at=?
                        WHERE profile_id=? AND scope=? AND path=? AND directory_id=?""",
                        ((time.time() + retry_delay(0), run.profile_id, r['scope'], r['path'], r['directory_id'])
                         for r in run.batch))
                self.owner.note(run, '目录复查等待光鸭账号和挂载确认', 'warning')
                return ScanCursor([], {source.id})
            return rechecks.cursor()
        groups = {}
        for item in run.batch:
            path = item['path']
            if item['reason'] == 'compensate':
                path = dirname(path) if item['attempts'] else path
                if path == source.path:
                    if not (rechecks and item['attempts']):
                        return None
                    # A stale top-level hint needs one root listing, not a full tree walk.
                    path = item['path']
            if not inside(source.path, path):
                continue
            parent = dirname(path)
            if splitext(path)[1].lower() in self.subtitles:
                if basename(parent).casefold() in self.subtitle_dirs and parent != source.path:
                    parent = dirname(parent)
                groups.setdefault(parent, {})[''] = item
            else:
                groups.setdefault(parent, {})[path] = item
        cursor = ScanCursor([], {source.id})
        selected, directories, conflicts = set(), set(), set()
        for parent in sorted(groups, key=lambda p: (p.count('/'), p)):
            ancestor = parent
            while ancestor != source.path and ancestor not in directories:
                ancestor = dirname(ancestor)
            if ancestor in directories:
                continue
            run.check()
            run.progress.current_directory = parent
            try:
                with cd2_read_lane('directory', borrow_idle=True):
                    entries = await run.wait_interruptible(drive.children(parent, refresh=True))
            except DriveError as error:
                if rechecks and parent != source.path and isolated_listing_error(error):
                    rechecks.defer(parent, None, 'incomplete')
                    continue
                if error.grpc_code != 'NOT_FOUND':
                    raise
                entries = []
            wanted = groups[parent]
            # The hint may select just one spelling of a conflicting name.
            ambiguous = DirectoryObservation.conflicts(entries)
            for entry in entries:
                if dirname(entry.path) != parent or not inside(source.path, entry.path):
                    continue
                if entry.path in wanted or ('' in wanted and not entry.directory):
                    selected.add(entry.path)
                    if entry.directory:
                        directories.add(entry.path)
                    cursor.entries.append(entry)
                    if ambiguous and (key := conflict_key(entry)) in ambiguous:
                        conflicts.add(key)
            for path, item in wanted.items():
                # A stale push for a file that has already left must not cause
                # a recursive source scan. Only a transfer confirms a deposit.
                if (path and path not in selected and item['reason'] != 'compensate'
                        and (item['reason'] == 'transfer' or not item['attempts'])):
                    run.missing_hints.add(path)
        cursor.ambiguous = frozenset(conflicts)
        return cursor

    def active(self, key, kind):
        profile_id, source, address, token = key
        rows = self.store.rows('SELECT settings FROM organizer_profiles WHERE id=?', (profile_id,))
        if rows:
            config = self.owner.profile_config(rows[0])
            if (automatic(config) and config[kind + '_trigger'] and
                    (config['source'], config['cd2_url'], config['cd2_token']) == (source, address, token)):
                return config
        return None

    async def listen(self, keys):
        _, _, address, token = keys[0]
        while True:
            try:
                async with self.owner.drive(address, token) as drive:
                    for pid, *_ in keys:
                        self.health.setdefault(pid, {})['push'] = 'listening'
                    async for change in drive.changes():
                        if change is None:
                            continue
                        for key in keys:
                            if self.active(key, 'push'):
                                self.push(key[0], key[1], change)
            except (DriveError, OSError, ValueError, AttributeError) as error:
                logger.warning('Organizer CD2 push disconnected (%s), retrying in 15s', type(error).__name__)
            for pid, *_ in keys:
                self.health.setdefault(pid, {})['push'] = 'retrying'
            await asyncio.sleep(15)

    async def poll(self, key):
        pid, source, *_ = key
        while config := self.active(key, 'poll'):
            try:
                async with self.owner.scan_drive(config, None, request_rate=self.owner.request_rate(pid, config)) as drive:
                    with cd2_read_lane('directory', borrow_idle=True):
                        entries = await drive.children(source, refresh=True)
                if not self.active(key, 'poll'):
                    return
                self.baseline(pid, source, entries)
                self.health.setdefault(pid, {})['poll'] = 'ready'
            except (DriveError, OSError, ValueError):
                self.health.setdefault(pid, {})['poll'] = 'retrying'
            await asyncio.sleep(config['poll_seconds'])

    async def supervise(self):
        """One stream per CD2 connection, independent of the serial scan loop."""
        tasks = {}
        try:
            while True:
                self.changed.clear()
                streams, desired = {}, {}
                for profile in self.store.rows('SELECT id,settings FROM organizer_profiles ORDER BY id'):
                    config = self.owner.profile_config(profile)
                    if not automatic(config):
                        continue
                    key = (profile['id'], config['source'], config['cd2_url'], config['cd2_token'])
                    if config['push_trigger']:
                        streams.setdefault(key[2:], []).append(key)
                    if config['poll_trigger']:
                        desired[('poll', key, config['poll_seconds'])] = self.poll, key
                for keys in streams.values():
                    desired[('push', tuple(keys))] = self.listen, keys
                for key, task in list(tasks.items()):
                    if key not in desired or task.done():
                        task.cancel()
                        result, = await asyncio.gather(task, return_exceptions=True)
                        if isinstance(result, Exception):
                            logger.warning('Organizer %s worker stopped (%s), restarting', key[0], type(result).__name__)
                        del tasks[key]
                for key, (method, arg) in desired.items():
                    if key not in tasks:
                        tasks[key] = asyncio.create_task(method(arg))
                try:
                    await asyncio.wait_for(self.changed.wait(), 15)
                except TimeoutError:
                    pass
        finally:
            for task in tasks.values():
                task.cancel()
            await asyncio.gather(*tasks.values(), return_exceptions=True)
