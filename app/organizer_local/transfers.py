"""Bounded handoff from a Guangya full scan to the ordinary transfer worker."""
import asyncio
import time
from dataclasses import asdict

from ..organizer_discovery import ScanCursor, checkpoint_entry, conflict_key, video
from ..organizer_triggers import inside


SCAN_SLICE_SECONDS = 30
TRANSFER_SLICE_SECONDS = 30
TRANSFER_LIMIT = 16
RECEIPT_TIMEOUT = 120


class TransferPending(Exception):
    """Let ready_run wait for the worker without keeping the scan lock."""


class PendingRecognition:
    """Only confirmed titles from the interrupted full queue, never a write plan."""

    def __init__(self):
        self.context = None
        self.items = {}

    def bind(self, rules, digest, pending):
        if self.context != (rules, digest):
            self.items.clear()
            self.context = rules, digest
        self.items = {path: value for path, value in self.items.items() if path in pending}

    def remember(self, entry, row, identified):
        if (entry.id and entry.modified and entry.optical_hash and not entry.read_only
                and not row['review_action'] and not row.get('depends_on_id')
                and not identified.local_winner and not identified.refresh_identity
                and not identified.duplicate_paths and identified.clues.tmdb and not identified.clues.uncertain):
            self.items[entry.path] = (entry, row['id'], row['updated'], identified)

    def take(self, entry, row):
        hint = self.items.pop(entry.path, None)
        if (hint and hint[:3] == (entry, row['id'], row['updated']) and not row['review_action']
                and not row.get('depends_on_id') and not row['plan']):
            return hint[3]
        return None

    def discard(self, entry):
        self.items.pop(entry.path, None)


class TransferSlice:
    """Bound admission, never cancel a write or acknowledge a partial subtree."""

    def __init__(self, parent_pending=None, cursor=None):
        self.deadline = time.monotonic() + TRANSFER_SLICE_SECONDS
        self.yielded = False
        # The full writer has drained and the parent checkpoint is durable.
        # Its queue is immutable for the lifetime of this priority slice.
        self.parent_pending = dict(parent_pending or {})
        # A large directory can extend far beyond both in-memory queues.
        # These not-yet-admitted entries also have a durable full-scan owner.
        if cursor:
            for i in range(cursor.offset, len(cursor.entries)):
                entry = cursor.entries[i]
                if video(entry) and conflict_key(entry) not in cursor.ambiguous:
                    self.parent_pending.setdefault(entry.path, entry)

    def covered(self, entry):
        return bool(entry.id and entry.modified and entry.account and entry.optical_hash and not entry.read_only
                    and self.parent_pending.get(entry.path) == entry)

    def remaining(self):
        return max(0, self.deadline - time.monotonic())


def revisions(batch):
    return sorted([item['path'], item['revision']] for item in batch)


def save_slice(child):
    """One bounded continuation. The change journal remains the owner of every event."""
    if not child.cursor or child.missing_hints or child.deferred_entries:
        return None
    return dict(revisions=revisions(child.batch), walk=child.cursor.snapshot(),
                pending=[asdict(e) for e in child.pending_entries.values()],
                empty=child.pending_empty_folders, stable=child.stability_due,
                touched=sorted(child.touched_folders),
                ai=[(key, asdict(e)) for key, e in child.ai_timeouts.items()])


def resume_slice(child, saved):
    # A changed revision, missing hint, or newly grouped set of paths needs
    # fresh resolution. Cursor entries are hints, never authority to write.
    if not saved or saved['revisions'] != revisions(child.batch):
        return False
    child.cursor = ScanCursor.restore(saved['walk'])
    for data in saved['pending']:
        entry = checkpoint_entry(data)
        if child.transfer_slice.covered(entry):
            child.index_counts['transfer_shared'] += 1
        else:
            child.pending_entries[entry.path] = entry
    child.pending_empty_folders = dict(saved['empty'])
    child.stability_due = dict(saved['stable'])
    child.touched_folders = set(saved['touched'])
    child.ai_timeouts = {key: checkpoint_entry(e) for key, e in saved['ai']}
    child.index_counts['transfer_resumed'] += 1
    return True


class TransferTurns:
    """Poll local state only. Never admit a cloud write until the full writer has drained."""

    def __init__(self, organizer, run, config):
        self.org, self.run = organizer, run
        self.mount = organizer.guangya_mount()
        self.owner = organizer.store.get('cloud_cache_owner')
        self.source = config['source']
        self.folder = self.source[len(self.mount):].rstrip('/')
        current = organizer.store.db.execute('SELECT retry_at FROM organizer_trigger_state WHERE profile_id=?',
                                             (run.profile_id,)).fetchone()
        self.initial_retry = current[0] if current else None
        self.job = None
        self.permitted = None
        self.requested = False
        self.started = time.time()
        self.next_poll = 0
        self.next_backlog = self.started + SCAN_SLICE_SECONDS
        self.next_job = 0
        self.progress = None

    def same_account(self):
        return (self.owner == self.org.store.get('cloud_cache_owner') and
                self.mount == self.org.guangya_mount())

    def enabled(self):
        config = self.org.profile_config(self.org.profile(self.run.profile_id))
        return (not self.run.stop.is_set() and self.same_account() and config['enabled']
                and config['transfer_trigger'] and config['organizer_strategy'] == 'local_index'
                and config['source'] == self.source)

    def batch(self, now):
        # Only confirmed transfers, never notifications, compensation or stale retries.
        config = self.org.profile_config(self.org.profile(self.run.profile_id))
        rows = self.org.store.rows("""SELECT path,reason,revision,attempts,updated
            FROM organizer_changes WHERE profile_id=? AND reason='transfer' AND attempts=0
            AND retry_at<=? AND first_at IS NOT NULL AND (updated<=? OR first_at<=?)
            ORDER BY updated DESC,path LIMIT ?""",
            (self.run.profile_id, now, now - config['merge_seconds'],
             now - config['merge_max_seconds'], TRANSFER_LIMIT))
        ready = [r for r in rows if inside(self.source, r['path'])]
        fresh = [r for r in ready if r['updated'] >= self.started]
        # Don't put a new arrival behind a large historical subtree. When a job
        # just finished, let its merge timer run alongside the original scan.
        return fresh if fresh or self.job or now < self.next_backlog else ready

    def queued(self, now):
        store = self.org.store
        if not store.get('cloud_token') or store.get('cloud_login_expired'):
            return None
        rows = store.rows("""SELECT id,target_name,target_id FROM jobs WHERE status='queued' AND next_at<=?
            AND coalesce(remote_task,'')='' AND (rtrim(target_name,'/')=? OR instr(target_name,?||'/')=1)
            ORDER BY next_at,id LIMIT 1""", (now, self.folder, self.folder))
        return rows[0] if rows else None

    def due(self):
        if self.requested:
            return True
        now = time.time()
        if now < self.next_poll:
            return False
        self.next_poll = now + 1
        progress = (self.run.scanned, self.run.processed, self.run.index_counts['directories'])
        if progress == self.progress:
            return False
        job = self.queued(now) if now >= self.next_job else None
        if not (job or self.batch(now)) or not self.enabled():
            return False
        self.job = job
        self.requested = True
        return True

    def permits(self, jid, target, target_id):
        return (jid is not None and self.permitted == jid and self.job['target_name'] == target
                and self.job['target_id'] == target_id and self.enabled())

    def pending_versions(self):
        """Do not re-admit a live slice's waiting rows through the backlog sweep."""
        saved = self.run.transfer_resume
        if not saved or not saved['pending'] or not self.enabled():
            return {}
        db = self.org.store.db
        for path, revision in saved['revisions']:
            if not db.execute("""SELECT 1 FROM organizer_changes WHERE profile_id=? AND path=?
                    AND revision=? AND reason='transfer' AND attempts=0""",
                              (self.run.profile_id, path, revision)).fetchone():
                return {}
        return {e['path']: (e['id'], e['size'], e['modified']) for e in saved['pending'] if e['id']}

    def defer(self, child, now):
        # Keep the exact revisions for the next turn. A newer enqueue
        # resets retry_at and must not inherit an earlier slice's delay.
        due = now + SCAN_SLICE_SECONDS * 2
        db = self.org.store.db
        # A confirmed miss already used its first look. It belongs to the
        # normal retry pass, even when another path exhausted this slice.
        db.executemany("""UPDATE organizer_changes SET retry_at=max(retry_at,?),
            attempts=CASE WHEN ? AND attempts=0 THEN 1 ELSE attempts END
            WHERE profile_id=? AND path=? AND revision=? AND reason='transfer'""",
            ((due, r['path'] in child.missing_hints, child.profile_id, r['path'], r['revision']) for r in child.batch))
        # The parent's waiting-file sweep would otherwise immediately re-enter
        # the same slow lookup. Do not change submitted work or manual retries.
        db.executemany("""UPDATE organizer_files SET retry_at=max(retry_at,?)
            WHERE profile_id=? AND scope=? AND source=? AND file_id=? AND size=? AND modified=?
              AND state='waiting' AND review_action='' AND plan='' AND retry_count=0""",
            ((due, child.profile_id, child.scan_identity[0], e.path, *e.fingerprint)
             for e in child.pending_entries.values()))

    async def transfer(self):
        """Permit one job ID. The worker still owns quota, credentials, submission and polling."""
        if not self.job or not self.enabled() or self.org.cloud_busy(self.folder, include_uncertain=True):
            return
        run, org = self.run, self.org
        start = time.monotonic()
        self.permitted = self.job['id']
        try:
            while True:
                run.check()
                rows = org.store.rows('SELECT status,next_at FROM jobs WHERE id=?', (self.permitted,))
                if not rows:
                    break
                row = rows[0]
                if row['status'] == 'queued':
                    if row['next_at'] > time.time() or time.monotonic() - start >= 10:
                        break
                elif row['status'] not in ('preparing', 'submitting', 'submitted'):
                    break
                elif row['status'] == 'submitted' and time.monotonic() - start >= RECEIPT_TIMEOUT:
                    raise TransferPending
                run.set_stage('scanning', '全量整理让行，等待光鸭转存回执')
                await run.wait_interruptible(asyncio.sleep(.5))
        finally:
            self.permitted = None
        # Completion can include recording cleanup ownership under the same lock.
        async with org.operation_lock:
            run.check()

    def resume(self, processed):
        now = time.time()
        self.next_job = self.next_backlog = now + SCAN_SLICE_SECONDS
        self.next_poll = self.next_job if processed else now + 1
        self.job = None
        self.requested = False
        self.progress = (self.run.scanned, self.run.processed, self.run.index_counts['directories'])
