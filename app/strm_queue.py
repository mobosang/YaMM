"""Shared SQLite handoff. Callers own the surrounding transaction."""
import json
import time


PUSH_BATCH_SIZE = 64
INBOX_BATCH_SIZE = 512
EVENT_RESERVE = 8
GENERATION_RETRY_DELAYS = (60, 300, 1800)


def schedule_retry(db, plan_id, path, due, revision):
    """A retry may replace only the event we claimed, never a newer handoff."""
    db.execute("""INSERT INTO strm_push_pending(plan_id,path,due,revision) VALUES (?,?,?,random())
        ON CONFLICT(plan_id,path) DO UPDATE SET due=excluded.due,revision=excluded.revision
        WHERE revision=?""", (plan_id, path, due, revision))


def enqueue_paths(db, plan_id, source, paths, due, *, event=False):
    # A CD2 echo must not postpone a ready organizer handoff. A deferred
    # retry, on the other hand, must replace the immediate deadline.
    deadline = 'CASE WHEN due=0 THEN 0 ELSE excluded.due END' if event else 'excluded.due'
    db.executemany(f"""INSERT INTO strm_push_pending VALUES (?,?,?,random())
        ON CONFLICT(plan_id,path) DO UPDATE SET due={deadline},revision=excluded.revision""",
        ((plan_id, path, due) for path in paths))


def ready_paths(db, plan_id, now):
    # The backlog stays on disk. Only a real directory event can widen a scan.
    batch = db.execute("""SELECT path,due FROM strm_push_pending
        WHERE plan_id=? AND due<=? ORDER BY due,path LIMIT ?""", (plan_id, now, PUSH_BATCH_SIZE)).fetchall()
    # A continuous stream of immediate organizer handoffs must not starve
    # external changes, subtitle notifications and due retries.
    if len(batch) == PUSH_BATCH_SIZE and batch[-EVENT_RESERVE][1] == 0:
        events = db.execute("""SELECT path,due FROM strm_push_pending
            WHERE plan_id=? AND due>0 AND due<=? ORDER BY due,path LIMIT ?""",
                            (plan_id, now, EVENT_RESERVE)).fetchall()
        if events:
            batch = batch[:PUSH_BATCH_SIZE - len(events)] + events
    return [r[0] for r in batch]


def echo_candidates(db, plan_id, parent):
    """Snapshot event revisions before awaiting a shared, refreshed listing."""
    return {path: revision for path, revision in db.execute("""
        SELECT path,revision FROM strm_push_pending p
        WHERE plan_id=? AND path>=? AND path<? AND due>0 AND due<=?
          AND NOT EXISTS (SELECT 1 FROM strm_items i WHERE i.plan_id=p.plan_id AND i.source=p.path)
        LIMIT ?""", (plan_id, parent + '/', parent + '0', time.time(), PUSH_BATCH_SIZE * 2))
        if path.rpartition('/')[0] == parent}


def rename_source(raw, destination, entry):
    """Find the final name even when retirements follow the rename."""
    try:
        plan = json.loads(raw)
        if plan['destination'] != destination:
            return None
        incoming = plan['incoming']
        if (incoming.get('id', entry.id) != entry.id or incoming.get('size', entry.size) != entry.size
                or (incoming.get('account') and incoming['account'] != entry.account)):
            return None
        fingerprint = incoming.get('optical_hash')
        if fingerprint and list(entry.optical_hash or ()) != fingerprint:
            return None
        for step in reversed(plan['steps']):
            if not step.get('retire'):
                if step['mode'] == 'rename' and step['destination'] == destination and step['source'] != destination:
                    return step['source'] if isinstance(step['source'], str) else None
                break
    except (KeyError, AttributeError, TypeError, ValueError):
        return None


def fold_rename_echoes(db, plan_id, profile_id, candidates, entries):
    """A missing name alone is never proof. Match a committed rename and its live destination."""
    # Bound synchronous receipt lookups even in a directory of 100k videos.
    # Fall back to the existing per-path checks for oversized listings.
    if not candidates or len(entries) > PUSH_BATCH_SIZE * 8:
        return set()
    live = {}
    for entry in entries:
        candidates.pop(entry.path, None)
        live[entry.path] = None if entry.path in live else entry
    if not candidates:
        return set()
    folded = set()
    for path, entry in live.items():
        if not entry or entry.directory or not entry.id or entry.size <= 0:
            continue
        row = db.execute("""SELECT plan FROM organizer_files WHERE state='done'
            AND destination=? AND profile_id=? AND file_id=? AND size=? ORDER BY id DESC LIMIT 1""",
                         (path, profile_id, entry.id, entry.size)).fetchone()
        if not row:
            continue
        old = rename_source(row[0], path, entry)
        if old not in candidates:
            continue
        if db.execute("""DELETE FROM strm_push_pending WHERE plan_id=? AND path=? AND revision=?
                AND NOT EXISTS (SELECT 1 FROM strm_items WHERE plan_id=? AND source=?)
                AND NOT EXISTS (SELECT 1 FROM strm_items WHERE plan_id=? AND source>=? AND source<?)""",
                      (plan_id, old, candidates[old], plan_id, old, plan_id, old + '/', old + '0')).rowcount:
            folded.add(old)
        if len(folded) == len(candidates):
            break
    return folded


def renaming(db, profile_id, entry):
    """Delay a live intermediate name, never assume the rename will succeed."""
    if not entry.id or not entry.size:
        return False
    for plan, destination in db.execute("""SELECT plan,destination FROM organizer_files WHERE profile_id=? AND file_id=?
            AND size=? AND state IN ('moving','planned')""", (profile_id, entry.id, entry.size)):
        if rename_source(plan, destination, entry) == entry.path:
            return True
    return False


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


def queue_counts(db):
    """Do not count directory echoes as new videos or as library notifications."""
    counts = {pid: dict(pending_count=0, next_push=None, handoff_count=0,
                        probe_pending=0, notice_pending=0, retry_count=0, generation_retries=0)
              for pid, in db.execute("SELECT id FROM strm_plans")}
    for pid, n, due, direct in db.execute("""SELECT plan_id,COUNT(*),MIN(due),SUM(due=0)
            FROM strm_push_pending GROUP BY plan_id"""):
        if pid in counts:
            counts[pid].update(pending_count=n, next_push=due, handoff_count=direct)
    for pid, n, retries in db.execute("""SELECT plan_id,COUNT(*),SUM(probe_status='retry')
            FROM strm_items INDEXED BY strm_probe_queue
            WHERE state='done' AND probe_due IS NOT NULL GROUP BY plan_id"""):
        if pid in counts:
            counts[pid].update(probe_pending=n-retries, retry_count=retries)
    for pid, n, retries in db.execute("""SELECT plan_id,COUNT(*),SUM(notice_status LIKE '%稍后重试%')
            FROM strm_items INDEXED BY strm_notice_queue WHERE notice_due IS NOT NULL GROUP BY plan_id"""):
        if pid in counts:
            counts[pid]['notice_pending'] = n-retries
            counts[pid]['retry_count'] += retries
    for pid, n in db.execute("""SELECT i.plan_id,COUNT(*) FROM strm_items i INDEXED BY strm_generation_retries
            JOIN strm_push_pending p ON p.plan_id=i.plan_id AND p.path=i.source AND p.due=i.review_due
            WHERE i.state='review' AND i.review_due IS NOT NULL GROUP BY i.plan_id"""):
        if pid in counts:
            counts[pid]['generation_retries'] = n
            counts[pid]['retry_count'] += n
    return counts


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
