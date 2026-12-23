"""Directory-local batching of independent TV episodes. A CD2 result is not a receipt."""
import json
import time
from dataclasses import dataclass
from posixpath import dirname
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .organizer import ReadyMove


@dataclass(frozen=True)
class ArchiveBatch:
    moves: tuple['ReadyMove', ...]
    confirmed: frozenset[int]
    source_entries: tuple
    target_entries: tuple
    epoch: int
    reservations: dict[int, tuple[str, str]]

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
        self.names = {e.name.casefold() for e in batch.target_entries}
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


class BatchChanged(Exception):
    """Abort the entire pre-send transaction when any member lost its reservation."""


def reserve_members(db, context, group, payloads):
    # The caller owns the transaction covering reservations and cleanup suspension.
    state = context.state
    for index, ((move, plan), payload) in enumerate(zip(group, payloads, strict=True)):
        expected = json.dumps(plan, ensure_ascii=False) if not index else ''
        result = db.execute("""UPDATE organizer_files SET state='moving',plan=?,destination=?,
            message='等待 CD2 批量移动回执',retry_at=0,retry_count=0,updated=?
            WHERE id=? AND profile_id=? AND scope=? AND state=? AND plan=? AND cursor=0
              AND review_action='' AND source=? AND file_id=? AND size=? AND modified=?""",
            (payload, plan['destination'], time.time(), move.record['id'], state.profile_id,
             context.scope, 'planned' if not index else 'waiting', expected,
             move.entry.path, *move.entry.fingerprint))
        if result.rowcount != 1:
            raise BatchChanged


def record_receipts(db, group, payloads, confirmed):
    recorded = set()
    with db:
        for (move, plan), payload in zip(group, payloads, strict=True):
            jid = move.record['id']
            ok = jid in confirmed
            result = db.execute("""UPDATE organizer_files SET state=?,cursor=?,message=?,updated=?
                WHERE id=? AND state='moving' AND cursor=0 AND plan=?""",
                ('planned' if ok else 'uncertain', int(ok),
                 plan['message'] if ok else 'CD2 批量移动结果待核对', time.time(), jid,
                 payload))
            if ok and result.rowcount == 1:
                recorded.add(jid)
    return recorded
