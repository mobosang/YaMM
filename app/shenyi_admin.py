"""Local-only controls for one OM account's MediaTidy queue."""
import math
import time
from typing import Literal

from pydantic import BaseModel, Field, field_validator

from .shenyi_sync import ShenyiSync


class ShenyiAction(BaseModel, extra='forbid'):
    action: Literal['enable', 'disable', 'backfill', 'pause', 'retry', 'retry_all', 'rate']
    rate: int | None = Field(None, strict=True, ge=1, le=15)
    revision: str = Field(pattern='^[a-f0-9]{32}$')
    ticket: str | None = Field(None, pattern='^[a-f0-9]{32}$')

    @field_validator('rate')
    @classmethod
    def allowed_rate(cls, value):
        if value not in (None, 1, 5, 8, 10, 15):
            raise ValueError('unsupported sync rate')
        return value


def retry(sync: ShenyiSync, command: ShenyiAction):
    if command.action == 'retry' and not command.ticket:
        raise ValueError('请选择一条失败记录')
    # Explicit retries revalidate the current files even after MediaTidy prunes its events.
    sql = """UPDATE shenyi_jobs SET status='pending',event_id=0,attempts=0,due=0,detail='',ticket=NULL
             WHERE scope=? AND live>=? AND ticket IS NOT NULL
             AND (status IN ('unmatched','invalid') OR (status='pending' AND due>?))"""
    args = [sync.scope, int(not sync.source.backfill), time.time()]
    if command.action == 'retry':
        sql += ' AND ticket=?'
        args.append(command.ticket)
    with sync.cache.db as db:
        changed = db.execute(sql, args).rowcount
    if not changed:
        raise ValueError('记录已更新或历史补录已暂停，请刷新后重试')
    sync.refresh()
    return changed


def dashboard(sync: ShenyiSync, page: int):
    """Aggregate current file states, not the number of polling or upload attempts."""
    db = sync.cache.db
    counts = {}
    history = total = local = remote = waiting = protected = 0
    for live, status, detail, count in db.execute("""
            SELECT live,status,detail,count(*) FROM shenyi_jobs
            WHERE scope=? AND status!='historical' GROUP BY live,status,detail""", (sync.scope,)):
        counts[status] = counts.get(status, 0) + count
        total += count
        if not live:
            history += count
            if status == 'pending':
                waiting += count
        if detail == 'local_primary':
            local += count
        if detail == 'remote_primary' or status == 'existing':
            remote += count
        elif status == 'protected' and detail != 'local_primary':
            protected += count

    size = 10
    now = time.time()
    failed, retryable = db.execute("""SELECT count(*),count(*) FILTER (
        WHERE live>=? AND (status!='pending' OR due>?))
        FROM shenyi_jobs WHERE scope=? AND ticket IS NOT NULL""",
        (int(not sync.source.backfill), now, sync.scope)).fetchone()
    pages = max(1, math.ceil(failed / size))
    page = min(page, pages)
    failures = [dict(ticket=ticket, name=path.rsplit('/', 1)[-1], reason=detail or status,
                     attempts=attempts, due=due, history=not live, queued=bool(due and due <= now))
                for ticket, path, status, detail, attempts, due, live in db.execute("""
                    SELECT ticket,path,status,detail,attempts,due,live FROM shenyi_jobs
                    WHERE scope=? AND ticket IS NOT NULL ORDER BY due,path LIMIT ? OFFSET ?""",
                    (sync.scope, size, size * (page - 1)))]
    identities = dict(db.execute("""SELECT hint_status,count(*) FROM shenyi_jobs
        WHERE scope=? AND status IN ('uploaded','existing','duplicate') GROUP BY hint_status""", (sync.scope,)))
    return dict(total=total, counts=counts, identity_counts=identities, history=history, history_pending=waiting,
                local_hits=local, remote_hits=remote, protected=protected, retryable=retryable,
                failed=failed, failures=failures,
                page=page, pages=pages, last_poll=sync.last_poll, last_scan=sync.last_scan,
                scanning=sync.scan is not None, scanned=sync.scanned, issue=sync.warning)
