"""Reconcile only existing single-step native recycle tasks, independently of discovery."""
import asyncio
import json
import logging
import time
from posixpath import dirname

from .cd2 import DriveError, cd2_read_lane
from .cloud import TaskFailed

DELAYS = (10, 30, 60, 120, 300)

DUE = """
SELECT f.id,f.source,f.profile_id,f.plan,f.retry_count,p.clear_id,p.task,p.state,p.next_at
FROM organizer_files f
JOIN directory_clear_claims claim ON claim.file_id=f.file_id
JOIN directory_clear_parts p ON p.clear_id=claim.clear_id AND p.part=0
WHERE f.state IN ('moving','uncertain') AND f.state='uncertain' AND f.cursor=0
AND p.task<>'' AND (p.state IN ('done','blocked') OR (p.state='submitted' AND p.next_at<=?))
AND CASE WHEN json_valid(f.plan) THEN
    json_array_length(f.plan,'$.steps')=1 AND NOT coalesce(json_extract(f.plan,'$.receipt_hold'),0)
    AND (json_extract(f.plan,'$.manual_remove') OR length(json_extract(f.plan,'$.wash_rejection'))>0)
    AND json_extract(f.plan,'$.steps[0].mode')='recycle'
    AND json_extract(f.plan,'$.steps[0].owner')=?
    AND json_extract(f.plan,'$.steps[0].source')=f.source
    AND json_extract(f.plan,'$.steps[0].entry.id')=f.file_id
    AND json_extract(f.plan,'$.steps[0].clear_id')=p.clear_id
    AND EXISTS (SELECT 1 FROM json_each(p.ids) WHERE value=f.file_id)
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
            await asyncio.sleep(1 if worked else 5)

    async def step(self):
        org = self.org
        store = org.store
        owner = store.get('cloud_cache_owner')
        if not owner or not org.directory_clear:
            return False
        due = store.rows(DUE + ' ORDER BY p.next_at,f.id LIMIT 1', (time.time(), owner))
        if not due:
            return False
        first = due[0]
        token, task = first['clear_id'], first['task']
        if first['state'] == 'submitted':
            try:
                await org.directory_clear.file_receipt(token, owner)
            except TaskFailed:
                pass  # Read the persisted result below, including concurrent foreground recovery.
        async with org.operation_lock:
            if owner != store.get('cloud_cache_owner'):
                return False
            rows = store.rows(DUE + ' AND p.clear_id=? AND p.task=?', (time.time(), owner, token, task))
            if not rows:
                return False
            state = rows[0]['state']
            now = time.time()
            with store.db as db:
                if state == 'submitted':
                    delay = DELAYS[min(max(r['retry_count'] for r in rows), len(DELAYS)-1)]
                    db.execute('UPDATE directory_clear_parts SET next_at=? WHERE clear_id=? AND part=0 AND task=?',
                               (now + delay, token, task))
                    db.executemany('UPDATE organizer_files SET retry_count=retry_count+1,retry_at=? WHERE id=?',
                                   ((now + delay, r['id']) for r in rows))
                    return True
                done = state == 'done'
                for row in rows:
                    message = json.loads(row['plan'])['message'] if done else '光鸭原生回收失败，请核对原任务'
                    db.execute("""UPDATE organizer_files SET state=?,cursor=?,message=?,updated=?,retry_count=0,
                        retry_at=0 WHERE id=? AND state='uncertain' AND cursor=0 AND plan=?""",
                               ('retired' if done else 'review', int(done), message, now, row['id'], row['plan']))
            run = org.active_run
            for row in rows:
                if run and run.profile_id == row['profile_id'] and row['id'] in run.results:
                    org.log_result(run, row['id'])
        if done:
            await self.refresh(rows[0])
        return True

    async def refresh(self, row):
        profile = row['profile_id']
        config = self.org.config(profile)
        if not config['enabled'] or any(config.get(k) != v for k, v in json.loads(row['plan'])['settings'].items()):
            return
        rate = self.org.request_rate(profile, config)
        try:
            async with self.org.scan_drive(config, None, request_rate=rate) as drive:
                with cd2_read_lane('receipt'):
                    await drive.children(dirname(row['source']), refresh=True)
        except DriveError:
            logging.warning('光鸭回收已确认，CD2 父目录刷新失败，记录 %s', row['id'])
