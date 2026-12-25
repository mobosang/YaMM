"""Bounded handoff from a Guangya full scan to the ordinary transfer worker."""
import asyncio
import time

from ..organizer_triggers import inside


SCAN_SLICE_SECONDS = 30
TRANSFER_SLICE_SECONDS = 30
TRANSFER_LIMIT = 16
RECEIPT_TIMEOUT = 120


class TransferPending(Exception):
    """Let ready_run wait for the worker without keeping the scan lock."""


class TransferSlice:
    """Bound admission, never cancel a write or acknowledge a partial subtree."""

    def __init__(self):
        self.deadline = time.monotonic() + TRANSFER_SLICE_SECONDS
        self.yielded = False

    def remaining(self):
        return max(0, self.deadline - time.monotonic())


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

    def defer(self, child, now):
        # Keep the exact revisions for a fresh targeted walk. A newer enqueue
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
