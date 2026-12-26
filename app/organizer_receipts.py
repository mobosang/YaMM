"""Poll existing recycle tasks. Only the organizer writer may run subsequent steps."""
import asyncio
import json
import logging
import time
from posixpath import dirname

from .cd2 import DriveError, cd2_read_lane
from .cloud import TaskFailed
from .organizer_guangya import NativeDrive
from .organizer_metrics import measuring

DELAYS = (10, 30, 60, 120, 300)

DUE = """
WITH pending AS (
    SELECT id,source,file_id,scope,profile_id,plan,cursor,retry_count,updated,state AS file_state,
           CASE WHEN json_valid(plan) AND typeof(cursor)='integer' AND cursor>=0 THEN
                CASE WHEN json_type(plan,'$.steps['||cursor||']')='object'
                     THEN json_extract(plan,'$.steps['||cursor||']') END END AS op
    FROM organizer_files
    WHERE state IN ('moving','uncertain')
)
SELECT f.*,p.clear_id,p.task,p.state,p.next_at
FROM pending f
JOIN organizer_profiles profile ON profile.id=f.profile_id
JOIN directory_clear_claims claim ON claim.file_id=json_extract(f.op,'$.entry.id')
JOIN directory_clear_parts p ON p.clear_id=claim.clear_id AND p.part=0
WHERE p.task<>'' AND (p.state IN ('done','blocked') OR (p.state='submitted' AND p.next_at<=?))
AND CASE WHEN json_valid(f.plan) AND json_valid(p.ids) THEN
    NOT coalesce(json_extract(f.plan,'$.receipt_hold'),0)
    AND json_type(f.plan,'$.steps')='array' AND json_type(f.plan,'$.settings')='object'
    AND json_type(f.plan,'$.message')='text' AND json_type(p.ids)='array'
    AND json_extract(f.op,'$.mode')='recycle' AND json_extract(f.op,'$.owner')=?
    AND json_extract(f.op,'$.clear_id')=p.clear_id
    AND EXISTS (SELECT 1 FROM json_each(p.ids) WHERE value=claim.file_id)
    AND (
        (f.cursor=0 AND f.file_state='uncertain' AND json_array_length(f.plan,'$.steps')=1
         AND (json_extract(f.plan,'$.manual_remove') OR length(json_extract(f.plan,'$.wash_rejection'))>0)
         AND json_extract(f.op,'$.source')=f.source AND claim.file_id=f.file_id)
        OR
        (f.cursor>0 AND json_extract(f.op,'$.retire')=1
         AND (f.file_state='uncertain' OR length(json_extract(f.plan,'$.native_retirement'))>0)
         AND json_extract(f.op,'$.source')=json_extract(f.op,'$.entry.path')
         AND json_extract(f.plan,'$.incoming.id')=f.file_id AND claim.file_id<>f.file_id
         AND NOT EXISTS (SELECT 1 FROM json_each(p.ids) WHERE value=f.file_id)
         AND json_extract(f.plan,'$.incoming.path')=f.source
         AND json_extract(f.plan,'$.replacement') IS NOT NULL
         AND NOT coalesce(json_extract(f.plan,'$.manual_remove'),0)
         AND json_extract(f.plan,'$.wash_rejection') IS NULL)
    )
END
"""


class ReceiptPoller:
    def __init__(self, organizer):
        self.org = organizer

    async def run(self):
        store = self.org.store
        while True:
            worked = False
            try:
                if store.get('cloud_token') and not store.get('cloud_login_expired'):
                    worked = await self.step()
            except Exception:
                logging.exception('光鸭原生回执核对异常')
            # Task status already has its own playback-first endpoint budget.
            await asyncio.sleep(0 if worked else 5)

    async def step(self, *, submitted=None):
        org = self.org
        store = org.store
        owner = store.get('cloud_cache_owner')
        if not owner or not org.directory_clear:
            return False
        # A just-submitted replacement gets one immediate poll after releasing
        # the write gate. All further attempts obey the persisted task deadline.
        if submitted is None:
            due = store.rows(DUE + ' ORDER BY p.next_at,f.id LIMIT 1', (time.time(), owner))
        else:
            due = store.rows(DUE + """ AND f.id=? AND f.cursor>0
                AND (f.retry_count=0 OR p.next_at<=? OR p.state<>'submitted')""",
                             (float('inf'), owner, submitted, time.time()))
        if not due:
            return False
        first = due[0]
        token, task = first['clear_id'], first['task']
        if first['state'] == 'submitted':
            run = org.active_run
            progress = run.progress if run and run.profile_id == first['profile_id'] else None
            started = time.monotonic()
            if progress:
                progress.awaiting_recycle += 1
            try:
                with measuring(progress.metrics if progress else None):
                    await org.directory_clear.file_receipt(token, owner)
            except TaskFailed:
                pass  # Read the persisted result below, including concurrent foreground recovery.
            finally:
                if progress:
                    progress.awaiting_recycle -= 1
                    progress.receipt_seconds += time.monotonic() - started
        async with org.operation_lock:
            if owner != store.get('cloud_cache_owner'):
                return False
            cutoff = time.time() if submitted is None else first['next_at']
            query = DUE + ' AND p.clear_id=? AND p.task=?'
            args = (cutoff, owner, token, task)
            if first['cursor']:
                # A replacement claim can include subtitles, but never unlocks
                # a different video plan. Only single-step removals are grouped.
                query += ' AND f.id=? AND f.cursor=? AND f.file_state=? AND f.plan=? AND f.updated=?'
                args += (first['id'], first['cursor'], first['file_state'], first['plan'], first['updated'])
            else:
                query += ' AND f.cursor=0'
            rows = store.rows(query, args)
            if not rows:
                return False
            state = rows[0]['state']
            now = time.time()
            with store.db as db:
                if state == 'submitted':
                    delay = DELAYS[min(max(r['retry_count'] for r in rows), len(DELAYS)-1)]
                    db.execute('UPDATE directory_clear_parts SET next_at=? WHERE clear_id=? AND part=0 AND task=?',
                               (now + delay, token, task))
                    db.executemany("""UPDATE organizer_files SET state='uncertain',
                        retry_count=retry_count+1,retry_at=? WHERE id=?""",
                                   ((now + delay, r['id']) for r in rows))
                    return True
                done = state == 'done'
                resume = False
                for row in rows:
                    if row['cursor']:
                        resume = self.settle_replacement(db, row, done, now)
                        continue
                    message = json.loads(row['plan'])['message'] if done else '光鸭原生回收失败，请核对原任务'
                    db.execute("""UPDATE organizer_files SET state=?,cursor=?,message=?,updated=?,retry_count=0,
                        retry_at=0 WHERE id=? AND state='uncertain' AND cursor=0 AND plan=?""",
                               ('retired' if done else 'review', int(done), message, now, row['id'], row['plan']))
            run = org.active_run
            for row in rows:
                if run and run.profile_id == row['profile_id'] and row['id'] in run.results:
                    org.log_result(run, row['id'])
                if (resume and run and run.profile_id == row['profile_id']
                        and run.progress.queues and not run.stop.is_set()):
                    moves = run.progress.queues[1]
                    moves.resume_wash(row['id'], row['cursor'] + 1, now)
        if done and not first['cursor']:
            await self.refresh(rows[0])
        return True

    def settle_replacement(self, db, row, done, now):
        # The claim belongs to the OLD file. A successful recycle cannot retire
        # the incoming file, authorize its rename or publish it to STRM.
        plan = json.loads(row['plan'])
        config = self.org.config(row['profile_id'])
        attached = (config['enabled'] and bool(config.get('guangya_native')) == bool(plan.get('native_retirement'))
                    and all(config.get(k) == v for k, v in plan['settings'].items()))
        message = ('旧版回收已确认，等待复核归档' if attached else '原方案回收已确认，配置已变化，请核对剩余步骤')
        changed = db.execute("""UPDATE organizer_files SET state=?,cursor=cursor+?,message=?,updated=?,
            retry_count=0,retry_at=0 WHERE id=? AND state=? AND cursor=? AND plan=? AND updated=?""",
            ('planned' if done and attached else 'review', int(done),
             message if done else '光鸭原生回收失败，请核对原任务',
             now, row['id'], row['file_state'], row['cursor'], row['plan'], row['updated']))
        return done and attached and changed.rowcount == 1

    async def refresh(self, row):
        profile = row['profile_id']
        config = self.org.config(profile)
        plan = json.loads(row['plan'])
        if not config['enabled'] or any(config.get(k) != v for k, v in plan['settings'].items()):
            return
        if config.get('guangya_native'):
            # A native view is scoped to one scan. Reopening both roots just to
            # refresh a throwaway instance cannot update the running scanner.
            run = self.org.active_run
            if (run and run.profile_id == profile and run.scan_identity and run.scan_identity[0] == row['scope']
                    and isinstance(run.drive, NativeDrive) and run.drive.policy['seal'] == plan.get('native_retirement')):
                run.drive.invalidate(dirname(row['source']), row['source'])
            return
        rate = self.org.request_rate(profile, config)
        try:
            async with self.org.scan_drive(config, None, request_rate=rate) as drive:
                with cd2_read_lane('receipt'):
                    await drive.children(dirname(row['source']), refresh=True)
        except DriveError:
            logging.warning('光鸭回收已确认，父目录刷新失败，记录 %s', row['id'])
