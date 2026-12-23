"""Waiters are ordinary organizer_files rows. Only the shared writer submits cloud operations."""
import json
from dataclasses import replace

from ..organizer_rules import Review


def verify_generation(db, guard):
    if not db.execute("""SELECT 1 FROM organizer_files w
            JOIN organizer_index_generations g ON g.generation=w.plan_generation
              AND g.profile_id=w.profile_id AND g.scope=w.scope AND g.status='complete'
            WHERE w.id=? AND w.profile_id=? AND w.scope=? AND w.state='done'
              AND w.plan_generation=? AND w.file_id=? AND w.size=? AND w.destination=?""",
            (guard['id'], guard['profile_id'], guard['scope'], guard['generation'],
             guard['file_id'], guard['size'], guard['path'])).fetchone():
        raise Review('本地预选版本或归档回执已变化，保留源文件')


def proof(row):
    incoming = json.loads(row['plan'])['incoming']
    return dict(id=row['id'], profile_id=row['profile_id'], scope=row['scope'],
                generation=row['plan_generation'], file_id=row['file_id'], size=row['size'],
                path=row['destination'], optical_hash=incoming.get('optical_hash'))


class LocalScheduler:
    def __init__(self, context, archive):
        self.state = context.state
        self.archive = archive
        self.db = archive.index.db
        self.key = archive.index.key
        self.duplicates = []

    async def flush_duplicates(self, publish):
        for move in self.duplicates:
            await publish(move)
        self.duplicates = []

    def _bind(self, group):
        """Only untouched waiting rows may acquire dependencies. No await inside the CAS."""
        winner = group.winner.record['id']
        with self.db:
            for move in (group.winner, *group.remaining):
                row = move.record
                dep = None if row['id'] == winner else winner
                changed = self.db.execute("""UPDATE organizer_files SET depends_on_id=?,plan_generation=?
                    WHERE id=? AND profile_id=? AND scope=? AND state='waiting' AND cursor=0
                      AND plan='' AND review_action='' AND depends_on_id IS NULL
                      AND source=? AND file_id=? AND size=? AND modified=? AND updated=?""",
                    (dep, group.generation, row['id'], *self.key, move.entry.path, *move.entry.fingerprint,
                     row['updated']))
                if not changed.rowcount:
                    raise ReservationChanged
        self.state.index_counts['local_deferred'] += len(group.remaining)

    def _winner(self, jid, generation):
        return self.db.execute("""SELECT w.* FROM organizer_files w
            JOIN organizer_index_generations g ON g.generation=w.plan_generation
              AND g.scope=w.scope AND g.profile_id=w.profile_id AND g.status='complete'
            WHERE w.id=? AND w.profile_id=? AND w.scope=? AND w.plan_generation=?""",
            (jid, *self.key, generation)).fetchone()

    def _release(self, row, winner, generation):
        return self.db.execute("""UPDATE organizer_files SET depends_on_id=NULL,plan_generation=NULL
            WHERE id=? AND profile_id=? AND scope=? AND state='waiting' AND cursor=0
              AND depends_on_id=? AND plan_generation=?""",
            (row['id'], *self.key, winner, generation)).rowcount

    async def recover(self, row, recovering):
        """Reconcile a wait left by a pause/crash. Unknown receipts never allow a retirement."""
        winner, generation = row['depends_on_id'], row['plan_generation']
        current = self._winner(winner, generation)
        if current and current['source'] in recovering:
            await self.state.wait_interruptible(recovering[current['source']].wait())
            current = self._winner(winner, generation)
        if current and current['state'] in ('planned', 'moving', 'uncertain'):
            return False, None
        with self.db:
            released = self._release(row, winner, generation)
        guard = proof(current) if current and current['state'] == 'done' else None
        return bool(released), guard

    async def dispatch(self, moves, publish, hold, *, lookahead=False):
        """Launch independent winners together. Wait outside WriteGate and re-elect in bounded waves."""
        while moves:
            self.state.check()
            first, elections = self.archive.plan(moves)
            if elections:
                await self.flush_duplicates(publish)
            bound, blocked = [], set()
            for group in elections:
                try:
                    self._bind(group)
                except ReservationChanged:
                    # Never reuse a group prepared before a manual operation.
                    # Unchanged waiters are rediscovered from organizer_files.
                    blocked.add(group.winner.record['id'])
                    for move in (group.winner, *group.remaining):
                        hold(move)
                else:
                    bound.append(group)
            admitted = [move for move in first if move.record['id'] not in blocked]
            # Previous hints stay in pending_entries until the writer completes
            # them. Recheck the generation and never postpone them a second time.
            ordered, self.duplicates = self.archive.write_order(
                self.duplicates + admitted, lookahead=lookahead and not self.duplicates and not elections)
            lookahead = False
            for move in ordered:
                await publish(move)
            moves = []
            # Keep rejections adjacent so one completed archive batch can feed
            # one native recycle batch. Never wait while holding a write ticket.
            for group in bound:
                if not group.winner.completed.is_set():
                    await self.state.wait_interruptible(group.winner.completed.wait())
            for group in bound:
                self.state.check()
                jid = group.winner.record['id']
                current = self._winner(jid, group.generation)
                if current and current['state'] in ('moving', 'uncertain', 'planned'):
                    for move in group.remaining:
                        hold(move)
                    continue
                with self.db:
                    ready = [m for m in group.remaining if self._release(m.record, jid, group.generation)]
                if current and current['state'] == 'done':
                    guard = proof(current)
                    for move in ready:
                        # Re-run live wash scoring and both identity checks. No
                        # speculative delete step is ever persisted by this layer.
                        await publish(replace(move, identified=replace(move.identified, local_winner=guard)))
                else:
                    self.state.index_counts['local_replanned'] += len(ready)
                    moves.extend(ready)


class ReservationChanged(Exception):
    pass
