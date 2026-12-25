"""Read-only, scope-bound projection of the shared organizer queue."""
import json
import sqlite3
import time
from contextlib import closing
from typing import Literal

from ..organizer import RETIRE_CONFLICT_ERROR, REVIEW_ACTIONABLE_SQL, local_recovery_plan
from ..organizer_moves import saved_object


PlanView = Literal['groups', 'files']
PlanStatus = Literal['all', 'attention', 'waiting', 'dependent', 'planned', 'moving', 'review',
                     'receipts', 'deferred', 'done', 'retired', 'skipped', 'invalid']
PlanAction = Literal['all', 'identify', 'elect', 'move', 'rename', 'recycle', 'finalize',
                     'archive', 'retire', 'skip', 'check']
PAGE_SIZE = 25


def _operation(raw, cursor, state, review_action):
    """One parse for both status and action. Valid JSON can still describe an unsafe step."""
    plan = local_recovery_plan(raw, cursor, state, review_action)
    if plan is None:
        return 'invalid'
    if not plan:
        return 'check'
    steps = plan['steps']
    return 'finalize' if cursor == len(steps) else steps[cursor]['mode']


def _selection(profile_id, scope, run, now):
    where = 'profile_id=? AND scope=?'
    params = [profile_id, scope, now, profile_id, scope, RETIRE_CONFLICT_ERROR, profile_id, scope]
    cols = 'id,source,updated,retry_at'
    # The common waiting branch is covered by organizer_waiting_scope. Only
    # in-flight operations need structural checks, including those off page.
    sql = f"""WITH operations AS MATERIALIZED (
            SELECT {cols},state,CASE WHEN plan='' OR json_valid(plan)
                THEN plan_action(plan,cursor,state,review_action) ELSE 'invalid' END AS op
            FROM organizer_files WHERE {where} AND state IN ('planned','moving','uncertain'))
        SELECT {cols},CASE WHEN depends_on_id IS NOT NULL THEN 'dependent'
                           WHEN retry_at>? THEN 'deferred' ELSE 'waiting' END AS status,
               CASE WHEN depends_on_id IS NULL THEN 'identify' ELSE 'elect' END AS action
            FROM organizer_files WHERE {where} AND state='waiting'
        UNION ALL SELECT {cols},CASE WHEN state='failed' THEN 'invalid'
                  WHEN {REVIEW_ACTIONABLE_SQL} THEN 'review' ELSE 'receipts' END,'check'
            FROM organizer_files WHERE {where} AND state IN ('review','failed')
        UNION ALL SELECT {cols},CASE WHEN op='invalid' THEN 'invalid'
                  WHEN state='uncertain' THEN 'receipts' ELSE state END,
                  CASE WHEN op='invalid' THEN 'check' ELSE op END FROM operations"""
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
    rows = db.execute("""SELECT id, source, updated, retry_at, destination, message, cursor, retry_count, depends_on_id,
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
    match = []
    if query := q.strip().lower():
        match.append("""(instr(lower(source),?) OR EXISTS (SELECT 1 FROM organizer_files f
            WHERE f.id=entries.id AND (instr(lower(f.destination),?) OR instr(lower(f.message),?))))""")
        params.extend([query] * 3)
    if directory:
        match.append('folder(source)=?')
        params.append(directory)

    # Keep the global counters, even when a search hides most files. Only
    # materialize compact group totals or file IDs, never the full queue twice.
    groups = view == 'groups'
    key = 'folder(source)' if groups else 'id'
    if match:
        key = f"CASE WHEN {' AND '.join(match)} THEN {key} END"
    if groups:
        result = f"""SELECT {key} AS directory,action,status,COUNT(*) AS count,
            MAX(updated) AS updated,MIN(NULLIF(retry_at,0)) AS retry_at
            FROM entries GROUP BY directory,action,status"""
        order, total = 'directory,action,status', 'SUM(count)'
        where = ['directory IS NOT NULL']
    else:
        result = f'SELECT {key} AS id,action,status FROM entries'
        order, total = 'id DESC', 'COUNT(*)'
        where = ['id IS NOT NULL']
    if status == 'attention':
        where.append("status IN ('review','receipts','deferred','invalid')")
    elif status != 'all':
        where.append('status=?')
        params.append(status)
    if action != 'all':
        where.append('action=?')
        params.append(action)
    sql = f"""WITH entries AS NOT MATERIALIZED ({source}),
        results AS MATERIALIZED ({result}),
        selected AS NOT MATERIALIZED (SELECT * FROM results WHERE {' AND '.join(where)}),
        summary AS (SELECT json_group_object(status,n) AS counts FROM
                    (SELECT status,{total} AS n FROM results GROUP BY status)),
        paging AS (SELECT COUNT(*) AS total, min(?,max(1,(COUNT(*)+?-1)/?)) AS page FROM selected),
        slice AS (SELECT * FROM selected ORDER BY {order} LIMIT ? OFFSET (SELECT (page-1)*? FROM paging))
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
        db.create_function('plan_action', 4, _operation, deterministic=True)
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
        for reason, count in db.execute("""SELECT reason,count(*) FROM organizer_directory_rechecks
                WHERE profile_id=? AND scope=? GROUP BY reason""", (profile_id, scope)):
            directories[reason] = count
        if directories.get('identity'):
            directories['identity_videos'] = db.execute("""SELECT COUNT(*)
                FROM organizer_directory_rechecks r
                JOIN organizer_index_ready e ON e.profile_id=r.profile_id AND e.scope=r.scope
                    AND e.subtree=r.path AND e.parent_id=r.directory_id
                WHERE r.profile_id=? AND r.scope=? AND r.reason='identity'
                    AND e.read_only AND e.kind='video'""", (profile_id, scope)).fetchone()[0]
        return dict(profile_name=profile['name'], run=run, attempt=dict(attempt) if attempt else None,
                    progress=_counters(stats) if run else None,
                    directories=directories, as_of=now,
                    **_listing(db, profile_id, scope, run, now, **filters))
