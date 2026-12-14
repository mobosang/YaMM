"""Shared SQLite handoff. Callers own the surrounding transaction."""
import json


PUSH_BATCH_SIZE = 64
INBOX_BATCH_SIZE = 512


def enqueue_paths(db, plan_id, source, paths, due, *, event=False):
    # A CD2 echo must not postpone a ready organizer handoff. A deferred
    # retry, on the other hand, must replace the immediate deadline.
    deadline = 'CASE WHEN due=0 THEN 0 ELSE excluded.due END' if event else 'excluded.due'
    db.executemany(f"""INSERT INTO strm_push_pending VALUES (?,?,?,random())
        ON CONFLICT(plan_id,path) DO UPDATE SET due={deadline},revision=excluded.revision""",
        ((plan_id, path, due) for path in paths))


def ready_paths(db, plan_id, now):
    # The backlog stays on disk. Only a real directory event can widen a scan.
    return [r[0] for r in db.execute("""SELECT path FROM strm_push_pending
        WHERE plan_id=? AND due<=? ORDER BY due,path LIMIT ?""", (plan_id, now, PUSH_BATCH_SIZE))]


def ancestors(path):
    while path and path != '/':
        yield path
        path = path.rpartition('/')[0]


def scan_scopes(paths):
    """Coalesce children only when the batch actually contains their parent."""
    selected = set(paths)
    return [p for p in paths if selected.isdisjoint(ancestors(p.rpartition('/')[0]))]


def pending_for_page(db, plan_id, paths):
    wanted = list({name for p in paths for name in ancestors(p)})
    for start in range(0, len(wanted), 500):
        chunk = wanted[start:start+500]
        marks = ','.join('?' for _ in chunk)
        for row in db.execute(f'SELECT path FROM strm_push_pending WHERE plan_id=? AND path IN ({marks})',
                              (plan_id, *chunk)):
            yield row[0]


def linked_plans(db, profile_id):
    for pid, settings in db.execute('SELECT id,settings FROM strm_plans ORDER BY id'):
        try:
            config = json.loads(settings)
        except ValueError:
            continue
        if (isinstance(config, dict) and config.get('profile_id') == profile_id
                and isinstance(config.get('source'), str) and config['source'].startswith('/')
                and config.get('mode') in ('push', 'manual', 'poll')):
            yield pid, config


def handoff(db, profile_id, destination):
    for pid, config in linked_plans(db, profile_id):
        root = config['source']
        if config['mode'] == 'push' and destination.startswith(root + '/'):
            enqueue_paths(db, pid, root, [destination], 0)


def progress(db, profile_id, items):
    """Batch by plan for the visible page. Never attribute a previous file's notice to a replacement."""
    done = [item for item in items if item['state'] == 'done' and item['destination']]
    if not done:
        return
    for pid, config in linked_plans(db, profile_id):
        root = config['source']
        rows = [item for item in done if item['destination'].startswith(root + '/')]
        if not rows:
            continue
        paths = [r['destination'] for r in rows]
        marks = ','.join('?' for _ in paths)
        pending = set(pending_for_page(db, pid, paths))
        current = {r[0]: r[1:] for r in db.execute(f"""SELECT source,fingerprint,state,om_status,probe_status,
            notice_status,updated FROM strm_items WHERE plan_id=? AND source IN ({marks})""", (pid, *paths))}
        for row in rows:
            path = row['destination']
            step = {'name': config.get('name') or f'方案 #{pid}', 'state': '待同步' if config['mode'] == 'push' else '尚未生成'}
            row.setdefault('strm', []).append(step)
            if not pending.isdisjoint(ancestors(path)):
                step['state'] = '已排队'
            if path not in current:
                continue
            fingerprint, state, om, probe, notice, updated = current[path]
            if updated < row['updated']:
                continue
            if state == 'review':
                step['state'] = '待核对'
            elif state == 'removed':
                step['state'] = '已移除'
            elif state == 'done' and fingerprint:
                try:
                    identity = json.loads(fingerprint)
                except ValueError:
                    continue
                if not isinstance(identity, list) or identity[:2] != [row['file_id'], row['size']]:
                    continue
                step.update(state='已生成' if step['state'] != '已排队' else '已生成，待复查',
                            om=om, probe=probe, notice=notice)
