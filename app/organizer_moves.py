"""Directory-local batching of independent TV episodes. A CD2 result is not a receipt."""
import json
import time
from dataclasses import dataclass
from itertools import islice
from posixpath import dirname
from typing import TYPE_CHECKING

from .organizer_discovery import checkpoint_entry

if TYPE_CHECKING:
    from .organizer import ReadyMove

INDEXED_MOVE_LIMIT = 32


def saved_object(raw):
    try:
        plan = json.loads(raw) if raw else {}
    except (TypeError, ValueError, RecursionError):
        return {}
    return plan if isinstance(plan, dict) else {}


@dataclass(frozen=True)
class ArchiveBatch:
    moves: tuple['ReadyMove', ...]
    confirmed: frozenset[int]
    source_entries: tuple | None
    target_entries: tuple | None
    epoch: int
    reservations: dict[int, tuple[str, str]]

    @staticmethod
    def snapshot(snapshots, folder):
        entries = snapshots.get(folder)
        return tuple(entries) if entries is not None else None

    def current(self, store, member, cursor):
        """Bind both continuation stages to the exact plan reserved before the move."""
        record, entry = member.record, member.entry
        destination, payload = self.reservations[record['id']]
        rows = store.rows("""SELECT * FROM organizer_files WHERE id=? AND state='planned'
            AND cursor=? AND destination=? AND plan=? AND scope=? AND profile_id=?
            AND source=? AND file_id=? AND size=? AND modified=?""",
            (record['id'], cursor, destination, payload, record['scope'], record['profile_id'],
             entry.path, *entry.fingerprint))
        return rows[0] if rows else None


class BatchSubtitles:
    """Short-lived inventory scoped to one confirmed directory pair."""

    def __init__(self, batch):
        self.source = batch.source_entries
        self.names = ({e.name.casefold() for e in batch.target_entries}
                      if batch.target_entries is not None else None)
        self.subfolders = {}
        self.epoch = batch.epoch
        self.refresh = False

    def check_epoch(self, epoch):
        if epoch != self.epoch:
            self.invalidate()
            self.epoch = epoch

    def invalidate(self):
        self.source = self.names = None
        self.subfolders.clear()
        self.refresh = True

    async def children(self, drive, path):
        if path not in self.subfolders:
            self.subfolders[path] = tuple(await drive.children(path, refresh=self.refresh))
        return self.subfolders[path]

    def consumed(self, path):
        folder = dirname(path)
        if folder in self.subfolders:
            self.subfolders[folder] = tuple(e for e in self.subfolders[folder] if e.path != path)
        if self.source is not None:
            self.source = tuple(e for e in self.source if e.path != path)


def eligible_sibling(first, move, ids, *, action=''):
    return (move is not None and getattr(move, 'identified', None) is not None and not move.record['cursor'] and move.record['review_action'] == action
            and move.record['source'] == move.entry.path and bool(move.entry.id) and move.entry.id not in ids
            and dirname(move.entry.path) == dirname(first.entry.path))


def batch_prefix(batch):
    """Do not reorder the directory prefix or wait for more work to arrive."""
    first = batch.first
    show = first.identified.clues
    if show.kind != 'tv' or not show.tmdb or show.season is None:
        return
    episodes, ids = set(), set()
    for move in (first, *batch.queue.upcoming()):
        if (not eligible_sibling(first, move, ids)
                or move.write_generation != first.write_generation
                or move.identified.relative != first.identified.relative):
            break
        clues = move.identified.clues
        if (clues.kind != 'tv' or clues.uncertain or clues.tmdb != show.tmdb or clues.season != show.season
                or not clues.episodes or episodes.intersection(clues.episodes)):
            break
        episodes.update(clues.episodes)
        ids.add(move.entry.id)
        yield move


def simple_move(plan, entry, folder):
    """Allow a direct landing and optionally one subsequent per-file rename."""
    steps = plan['steps']
    if (plan.get('retired') or plan.get('wash_rejection') or plan.get('manual_remove')
            or plan.get('fallback_dir_tried') or len(steps) not in (1, 2)
            or any(s['retire'] or s['entry']['id'] != entry.id for s in steps)):
        return False
    landed = folder + '/' + entry.name
    return (steps[0]['mode'] == 'move' and steps[0]['source'] == entry.path
            and steps[0]['destination'] == landed and dirname(plan['destination']) == folder
            and steps[-1]['destination'] == plan['destination']
            and (len(steps) == 1 or (steps[1]['mode'] == 'rename' and steps[1]['source'] == landed)))


def recovery_prefix(first, pending, settings):
    """Only combine a contiguous prefix of compatible simple CD2 operations.

    Already submitted and not-yet-submitted renames can never share a cursor
    transition. Native recycling, review actions and fallback paths stay separate.
    """
    rows, ids, names = [], set(), set()
    pair = dirname(first['source']), dirname(first['destination'])
    submitted = first['state'] in ('moving', 'uncertain')
    cursor = first['cursor']
    if cursor not in (0, 1) or (not submitted and cursor != 1):
        return []
    for row in (first, *islice(pending, INDEXED_MOVE_LIMIT - 1)):
        if (row['cursor'] != cursor or (row['state'] in ('moving', 'uncertain')) != submitted
                or row['review_action'] or row['file_id'] in ids
                or (dirname(row['source']), dirname(row['destination'])) != pair):
            break
        plan = json.loads(row['plan'] or '{}')
        if (not plan.get('batch_move') or plan.get('fallback_name_tried') or plan.get('receipt_hold')
                or plan.get('settings') != settings or plan['destination'] != row['destination']
                or cursor >= len(plan['steps'])):
            break
        entry = checkpoint_entry(plan['incoming'])
        if (not entry.id or entry.path != row['source']
                or entry.fingerprint != (row['file_id'], row['size'], row['modified'])
                or not simple_move(plan, entry, pair[1])
                or any(s['entry'] != plan['incoming'] for s in plan['steps'])):
            break
        occupied = {s['destination'].casefold() for s in plan['steps']}
        if names & occupied:
            break
        rows.append((row, plan, entry))
        ids.add(entry.id)
        names.update(occupied)
    return rows if len(rows) >= 2 else []


class BatchChanged(Exception):
    """Abort the entire pre-send transaction when any member lost its reservation."""


def reserve_members(db, context, group, payloads):
    # The caller owns the transaction covering reservations and cleanup suspension.
    state = context.state
    generation = group[0][0].write_generation
    if generation and not db.execute("""SELECT 1 FROM organizer_index_generations
            WHERE generation=? AND profile_id=? AND scope=? AND status='complete'""",
            (generation, state.profile_id, context.scope)).fetchone():
        raise BatchChanged
    for index, ((move, plan), payload) in enumerate(zip(group, payloads, strict=True)):
        expected = json.dumps(plan, ensure_ascii=False) if not index else ''
        result = db.execute("""UPDATE organizer_files SET state='moving',plan=?,destination=?,
            message='等待 CD2 批量移动回执',retry_at=0,retry_count=0,updated=?
            WHERE id=? AND profile_id=? AND scope=? AND state=? AND plan=? AND cursor=0
            AND review_action='' AND source=? AND file_id=? AND size=? AND modified=?
            AND depends_on_id IS NULL""",
            (payload, plan['destination'], time.time(), move.record['id'], state.profile_id,
             context.scope, 'planned' if not index else 'waiting', expected,
             move.entry.path, *move.entry.fingerprint))
        if result.rowcount != 1:
            raise BatchChanged


def record_receipts(db, group, payloads, confirmed, *, cursor=0, defer_recheck=None):
    """Advance only the exact submitted step. A missed receipt never reopens a write."""
    recorded = set()
    pending = 'CD2 改名结果待核对' if cursor else 'CD2 批量移动结果待核对'
    now = time.time()
    with db:
        for (move, plan), payload in zip(group, payloads, strict=True):
            row = move.record
            jid = row['id']
            ok = jid in confirmed
            expected = row['state'] if defer_recheck else 'moving'
            # The same unresolved step keeps its own exponential backoff.
            retries = row['retry_count'] if not ok and expected == 'uncertain' else 0
            message = '已核对批量改名回执' if cursor else plan['message']
            result = db.execute("""UPDATE organizer_files SET state=?,cursor=?,message=?,updated=?,
                    retry_at=0,retry_count=?
                WHERE id=? AND state=? AND cursor=? AND plan=? AND destination=?
                  AND scope=? AND profile_id=? AND source=? AND file_id=? AND size=? AND modified=?
                  AND (?=0 OR (updated=? AND retry_at=? AND retry_count=?))""",
                ('planned' if ok else 'uncertain', cursor + int(ok), message if ok else pending, now,
                 retries, jid, expected, cursor, payload, plan['destination'], row['scope'], row['profile_id'],
                 move.entry.path, *move.entry.fingerprint, int(defer_recheck is not None),
                 row['updated'], row['retry_at'], row['retry_count']))
            if not result.rowcount:
                continue
            if ok:
                recorded.add(jid)
            elif defer_recheck and expected == 'uncertain':
                defer_recheck(row, 'uncertain', now)
    return recorded
