"""Read-only, scope-bound projection of the shared organizer queue."""
import json
import sqlite3
import time
from contextlib import closing
from typing import Literal

from ..organizer import RETIRE_CONFLICT_ERROR, REVIEW_ACTIONABLE_SQL, local_recovery_plan, saved_object


PlanView = Literal['groups', 'files']
PlanStatus = Literal['all', 'attention', 'waiting', 'dependent', 'planned', 'moving', 'review',
                     'receipts', 'deferred', 'done', 'retired', 'skipped', 'invalid']
PlanAction = Literal['all', 'identify', 'elect', 'move', 'rename', 'recycle', 'finalize',
                     'archive', 'retire', 'skip', 'check']
PAGE_SIZE = 25

# Query open work even when the scan that first discovered it has finished. Limit
# completed rows to this run, so historical successes never inflate a new batch.
_OPEN = """state IN ('waiting','planned','moving','review','uncertain','failed')"""
_STATUS = f"""CASE
    WHEN {REVIEW_ACTIONABLE_SQL} THEN 'review'
    WHEN state IN ('moving','planned','uncertain') AND invalid_plan(plan,cursor,state,review_action) THEN 'invalid'
    WHEN state IN ('review','uncertain') THEN 'receipts'
    WHEN state='waiting' AND depends_on_id IS NOT NULL THEN 'dependent'
    WHEN state='waiting' AND retry_at>? THEN 'deferred'
    WHEN state='failed' THEN 'invalid'
    ELSE state END"""
_ACTION = """CASE
    WHEN state='waiting' THEN CASE WHEN depends_on_id IS NULL THEN 'identify' ELSE 'elect' END
    WHEN state IN ('planned','moving','uncertain') AND json_valid(plan) AND typeof(cursor)='integer' AND cursor>=0 THEN
        CASE json_extract(plan,'$.steps['||cursor||'].mode')
          WHEN 'move' THEN 'move' WHEN 'rename' THEN 'rename' WHEN 'recycle' THEN 'recycle'
          ELSE CASE WHEN cursor=json_array_length(plan,'$.steps') AND state='planned'
                    THEN 'finalize' ELSE 'check' END END
    ELSE 'check' END"""


def _selection(profile_id, scope, run, now):
    where = 'profile_id=? AND scope=?'
    params = [RETIRE_CONFLICT_ERROR, now, profile_id, scope]
    cols = 'id,source,updated,retry_at'
    sql = f'SELECT {cols},{_STATUS} AS status,{_ACTION} AS action FROM organizer_files WHERE {where} AND {_OPEN}'
    if run and run['started'] is not None:
        # Separate range lets SQLite use the profile history index instead of
        # visiting every completed record to find this run's few new items.
        sql += f""" UNION ALL SELECT {cols},state AS status,CASE state WHEN 'done' THEN 'archive'
            WHEN 'retired' THEN 'retire' ELSE 'skip' END AS action
            FROM organizer_files WHERE {where} AND state IN ('done','retired','skipped')
            AND updated BETWEEN ? AND ?"""
        params.extend([profile_id, scope, run['started'], run['finished'] or now])
    return sql, params


def _details(db, items, profile_id, scope):
    # Only load messages and compute step metadata for the visible page.
    if not items:
        return
    rows = db.execute("""SELECT id, destination, message, cursor, retry_count, depends_on_id,
          CASE WHEN json_valid(plan) THEN json_array_length(plan,'$.steps') END AS steps,
          CASE WHEN json_valid(plan) THEN json_extract(plan,'$.receipt_hold') IS NOT NULL
             AND json_extract(plan,'$.receipt_hold')<>0 END AS held
        FROM organizer_files WHERE profile_id=? AND scope=? AND id IN (SELECT value FROM json_each(?))""",
        (profile_id, scope, json.dumps([i['id'] for i in items])))
    detail = {r['id']: dict(r) for r in rows}
    for item in items:
        item.update(detail[item['id']])


def _listing(db, profile_id, scope, run, now, *, view, status, action, directory, q, page):
    source, params = _selection(profile_id, scope, run, now)
    where = []
    if query := q.strip().lower():
        where.append("""(instr(lower(source),?) OR EXISTS (SELECT 1 FROM organizer_files f
            WHERE f.id=entries.id AND (instr(lower(f.destination),?) OR instr(lower(f.message),?))))""")
        params.extend([query] * 3)
    if directory:
        where.append('folder(source)=?')
        params.append(directory)
    if status == 'attention':
        where.append("status IN ('review','receipts','deferred','invalid')")
    elif status != 'all':
        where.append('status=?')
        params.append(status)
    if action != 'all':
        where.append('action=?')
        params.append(action)
    selected = 'SELECT * FROM entries' + (' WHERE ' + ' AND '.join(where) if where else '')
    if view == 'groups':
        result = """SELECT folder(source) AS directory,action,status,COUNT(*) AS count,
            MAX(updated) AS updated,MIN(NULLIF(retry_at,0)) AS retry_at
            FROM selected GROUP BY directory,action,status"""
        order = 'directory,action,status'
    else:
        result = 'SELECT * FROM selected'
        order = 'id DESC'
    # Read the (often large) organizer_files rows once. The summary stays
    # unfiltered. Paging is clamped in this snapshot, even after a queue drains.
    sql = f"""WITH entries AS MATERIALIZED ({source}), selected AS ({selected}),
        results AS MATERIALIZED ({result}),
        summary AS (SELECT json_group_object(status,n) AS counts FROM
                    (SELECT status,COUNT(*) AS n FROM entries GROUP BY status)),
        paging AS (SELECT COUNT(*) AS total, min(?,max(1,(COUNT(*)+?-1)/?)) AS page FROM results),
        slice AS (SELECT * FROM results ORDER BY {order} LIMIT ? OFFSET (SELECT (page-1)*? FROM paging))
        SELECT summary.*,paging.*,slice.* FROM summary CROSS JOIN paging LEFT JOIN slice ON 1 ORDER BY {order}"""
    rows = db.execute(sql, (*params, page, PAGE_SIZE, PAGE_SIZE, PAGE_SIZE, PAGE_SIZE)).fetchall()
    items = [{k: r[k] for k in r.keys() if k not in ('counts','page','total')} for r in rows if r['status'] is not None]
    if view == 'files':
        _details(db, items, profile_id, scope)
    return dict(page=rows[0]['page'], page_size=PAGE_SIZE, total=rows[0]['total'],
                counts=json.loads(rows[0]['counts']), items=items)


def _counters(stats):
    """A damaged progress summary must not make the underlying records inaccessible."""
    fields = ('run_id', 'scanned', 'processed', 'archived', 'elapsed', 'per_minute', 'recycle_files', 'recycle_batches')
    index, throughput = stats.get('index'), stats.get('throughput')
    if not isinstance(index, dict) or not isinstance(throughput, dict):
        return None
    values = {k: stats.get(k) for k in fields}
    if not all(type(n) in (float, int) and 0 <= n < 2**63 for n in (*values.values(), *index.values())):
        return None
    if not all(n is None or type(n) in (float, int) and 0 <= n < 2**63 for n in throughput.values()):
        return None
    if any(throughput.get(k) is None for k in ('requests', 'move_files', 'move_batches')):
        return None
    return dict(**values, index=index, throughput=throughput)


def plan_page(path, profile_id, live, **filters):
    """One WAL read transaction per page, on a worker thread with its own connection."""
    with closing(sqlite3.connect(path.as_uri() + '?mode=ro', uri=True, timeout=1)) as db:
        db.row_factory = sqlite3.Row
        db.create_function('folder', 1, lambda path: path.rpartition('/')[0] or '/', deterministic=True)
        db.create_function('invalid_plan', 4, lambda *args: local_recovery_plan(*args) is None, deterministic=True)
        db.execute('PRAGMA query_only=ON')
        db.execute('BEGIN')
        profile = db.execute("""SELECT p.name, json_extract(p.settings,'$.organizer_strategy') AS strategy,
              t.scope,t.local_progress FROM organizer_profiles p
              LEFT JOIN organizer_trigger_state t ON t.profile_id=p.id WHERE p.id=?""", (profile_id,)).fetchone()
        if not profile:
            raise ValueError('整理配置不存在')
        if profile['strategy'] != 'local_index':
            raise ValueError('仅大包本地索引模式提供整理计划')
        scope = profile['scope']
        stats = saved_object(profile['local_progress'])
        run_id = stats.get('run_id')
        if type(run_id) is not int or not 0 < run_id < 2**63:
            run_id = None
        record = db.execute("""SELECT id,state,started,finished,message FROM organizer_runs
            WHERE profile_id=? AND id=?""", (profile_id, run_id)).fetchone()
        run = dict(record) if record else None
        attempt = db.execute("""SELECT id,state,message FROM organizer_runs
            WHERE profile_id=? AND id=(SELECT MAX(id) FROM organizer_runs WHERE profile_id=?)
            AND id>? AND state NOT IN ('done','stopped')""",
            (profile_id, profile_id, run['id'] if run else 0)).fetchone()
        if run and live and live['run_id'] == run['id'] and run['state'] in ('running','stopping'):
            stats = live
        now = time.time()
        directories = {r['status']: r['n'] for r in db.execute("""SELECT status,COUNT(*) AS n
            FROM organizer_index_generations WHERE profile_id=? AND scope=? GROUP BY status""", (profile_id, scope))}
        return dict(profile_name=profile['name'], run=run, attempt=dict(attempt) if attempt else None,
                    progress=_counters(stats) if run else None,
                    directories=directories, as_of=now,
                    **_listing(db, profile_id, scope, run, now, **filters))
