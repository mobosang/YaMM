"""Waiters are ordinary organizer_files rows. Only the shared writer submits cloud operations."""
import time
from dataclasses import replace

from ..om_cache import fingerprint_sha1
from ..organizer_moves import saved_object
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
    incoming = saved_object(row['plan']).get('incoming')
    if (not isinstance(incoming, dict) or incoming.get('id') != row['file_id']
            or incoming.get('size') != row['size'] or not row['destination']):
        return None
    fingerprint = incoming.get('optical_hash')
    if not isinstance(fingerprint, list) or len(fingerprint) != 2 or not fingerprint_sha1(*fingerprint, row['size']):
        return None
    return dict(id=row['id'], profile_id=row['profile_id'], scope=row['scope'],
                generation=row['plan_generation'], file_id=row['file_id'], size=row['size'],
                path=row['destination'], optical_hash=fingerprint)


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
        # A new source listing can retire the snapshot while a write is still in flight.
        # Generation validity controls use as proof, never visibility of the write.
        return self.db.execute("""SELECT w.*,g.generation IS NOT NULL AS gen_valid FROM organizer_files w
            LEFT JOIN organizer_index_generations g ON g.generation=w.plan_generation AND g.generation=?
              AND g.scope=w.scope AND g.profile_id=w.profile_id AND g.status='complete'
            WHERE w.id=? AND w.profile_id=? AND w.scope=?""", (generation, jid, *self.key)).fetchone()

    def _resolve(self, current, winner, generation, rows):
        """Return None for unresolved receipts, otherwise the released IDs and optional live guard."""
        if current and current['state'] in ('planned', 'moving', 'uncertain'):
            return None
        confirmed = current and current['state'] == 'done' and current['gen_valid']
        guard = proof(current) if confirmed else None
        ready = set()
        with self.db:
            for row in rows:
                released = self.db.execute("""UPDATE organizer_files SET depends_on_id=NULL,plan_generation=NULL
                    WHERE id=? AND profile_id=? AND scope=? AND state='waiting' AND cursor=0
                      AND depends_on_id=? AND plan_generation IS ?""",
                    (row['id'], *self.key, winner, generation))
                if not released.rowcount:
                    continue
                if confirmed and not guard:
                    self.db.execute("""UPDATE organizer_files SET state='review',message=?,updated=? WHERE id=?""",
                                    ('优胜版归档记录不完整，保留源文件，请人工核对', time.time(), row['id']))
                else:
                    ready.add(row['id'])
        return ready, guard

    async def recover(self, row, recovering):
        """Reconcile a wait left by a pause/crash. Unknown receipts never allow a retirement."""
        winner, generation = row['depends_on_id'], row['plan_generation']
        current = self._winner(winner, generation)
        if current and current['source'] in recovering:
            await self.state.wait_interruptible(recovering[current['source']].wait())
            current = self._winner(winner, generation)
        resolved = self._resolve(current, winner, generation, [row])
        if resolved is None:
            return False, None
        ready, guard = resolved
        return bool(ready), guard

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
                resolved = self._resolve(current, jid, group.generation, (m.record for m in group.remaining))
                if resolved is None:
                    for move in group.remaining:
                        hold(move)
                    continue
                released, guard = resolved
                ready = [m for m in group.remaining if m.record['id'] in released]
                for move in group.remaining:
                    if move.record['id'] not in released:
                        hold(move)
                if guard:
                    for move in ready:
                        # Re-run live wash scoring and both identity checks. No
                        # speculative delete step is ever persisted by this layer.
                        await publish(replace(move, identified=replace(move.identified, local_winner=guard)))
                else:
                    self.state.index_counts['local_replanned'] += len(ready)
                    moves.extend(ready)


class ReservationChanged(Exception):
    pass
