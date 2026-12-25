"""Bound concurrent directory jobs without weakening exclusion against other cloud mutations."""
import asyncio
from contextlib import asynccontextmanager
from dataclasses import dataclass
from enum import IntEnum
from posixpath import dirname

from .organizer_moves import INDEXED_MOVE_LIMIT

MAX_INFLIGHT = 4
MAX_SENDS = 2
MAX_BYPASSES = 8


@dataclass(frozen=True)
class EmptyFolderMove:
    path: str
    folder_id: str


def recycle_hint(move):
    """Only a scheduling hint. A duplicate still needs both identity checks."""
    return (move.identified is None or bool(getattr(move.identified, 'duplicate_paths', ()))
            or bool(getattr(move.identified, 'local_winner', None)))


class Lane(IntEnum):
    FINISH = 0
    ARCHIVE = 1
    RECYCLE = 2


class PlanningTurns:
    """One planner. Allow overlapping verified resumes, with bounded overtaking."""

    def __init__(self):
        self.busy = False
        self.waiting = {}
        self.finishing = 0
        self.bypasses = 0
        self.changed = asyncio.Event()

    def notify(self):
        self.changed.set()
        self.changed = asyncio.Event()

    def selected(self):
        if self.busy or not self.waiting:
            return None
        oldest = next(iter(self.waiting))
        if self.bypasses >= MAX_BYPASSES:
            return oldest
        best = min(self.waiting, key=self.waiting.get)
        # A recycle planner would take the turn, then wait on the finishing
        # owner, blocking its next rename behind the entire directory scan.
        if self.finishing and self.waiting[best] == Lane.RECYCLE:
            return None
        return best

    async def acquire(self, lane):
        key = object()
        self.waiting[key] = lane
        try:
            while self.selected() is not key:
                await self.changed.wait()
            self.busy = True
            self.bypasses = 0 if next(iter(self.waiting)) is key else self.bypasses + 1
            if lane == Lane.FINISH:
                self.finishing += 1
        finally:
            del self.waiting[key]
            if not self.busy:
                self.notify()

    def release(self):
        self.busy = False
        self.notify()


def resource_keys(move):
    keys = {('source', dirname(move.entry.path).casefold()), ('series', move.series.casefold())}
    if move.entry.id:
        keys.add(('file', move.entry.id))
    if move.entry.optical_hash:
        keys.add(('hash', str(move.entry.optical_hash).casefold(), move.entry.size))
    item = move.identified
    if item:
        if getattr(item, 'relative', ''):
            keys.add(('target', item.relative.casefold()))
        if item.clues.tmdb:
            keys.add(('tmdb', str(item.clues.tmdb)))
    return keys


def conflicts(queue, season, owned, move, keys):
    shared = owned & keys
    if not shared:
        return False
    if not season or any(key[0] not in ('series', 'tmdb') for key in shared):
        return True
    other = queue.season_key(move)
    return not other or other[0] != season[0] or other[1] == season[1]


class DirectoryPrefix:
    """A writer can batch only the contiguous prefix it owns in its source directory."""

    def __init__(self, queue, move, active, gate):
        self.gate = gate
        self.queue = queue
        self.parent = dirname(move.entry.path)
        self.batch_limit = INDEXED_MOVE_LIMIT if getattr(move, 'write_generation', None) else queue.batch_limit
        self.active = active
        self.keys = resource_keys(move)
        self.season = queue.season_key(move) if queue.season_key else None

    def conflicts(self, move, keys):
        return conflicts(self.queue, self.season, self.keys, move, keys)

    def upcoming(self, *, recycle=False):
        limit = self.queue.recycle_limit if recycle else self.batch_limit
        result = []
        for move in self.queue.pending():
            if move is None:
                break
            if isinstance(move, EmptyFolderMove):
                continue
            if dirname(move.entry.path) != self.parent:
                continue
            keys = resource_keys(move)
            if any(other is not self and other.conflicts(move, keys) for other in self.active):
                break
            result.append(move)
            if len(result) == limit - 1:
                break
        # Reserve lookahead until this job finishes, even across awaits in verification.
        for move in result:
            self.keys.update(resource_keys(move))
        return tuple(result)

    def submitted_recycle(self):
        # The native operation now touches only the rejected source files.
        self.keys = {key for key in self.keys if key[0] not in ('tmdb', 'target')}
        self.queue.changed.set()

    def take(self, member):
        self.queue.take(member)


class WriteGate:
    """Keep the external operation lock until the last overlapping apply exits.

    Only a verified simple landing can yield the planning turn. It retains both
    directories until receipt and any subsequent file rename have finished.
    """

    def __init__(self, external):
        self.external = external
        self.turn = PlanningTurns()
        self.sending = asyncio.Semaphore(MAX_SENDS)
        self.active = {}
        self.admitted = 0
        self.last_acquisition = getattr(external, 'acquisitions', None)
        self.epoch = 0

    @asynccontextmanager
    async def resume(self, source, target):
        """Rejoin an already reserved batch, checking resolved aliases as well."""
        async with self.enter(finishing=True) as ticket:
            paths = {dirname(source).casefold(), dirname(target).casefold()}
            for done, occupied in ticket.running():
                if paths & occupied:
                    await done.wait()
                    self.epoch += 1
            ticket.share(paths)
            yield ticket

    @asynccontextmanager
    async def enter(self, *, recycle=False, finishing=False):
        await self.turn.acquire(Lane.FINISH if finishing else Lane.RECYCLE if recycle else Lane.ARCHIVE)
        ticket = WriteTicket(self)
        try:
            # Slide while uncontended. Plain third-party locks keep the bounded fallback.
            if self.admitted >= MAX_INFLIGHT and getattr(self.external, 'waiting', True):
                for other in tuple(self.active):
                    await other.done.wait()
            if not self.active:
                await self.external.acquire()
                # Another cloud writer may have invalidated cached receipts between turns.
                if self.last_acquisition is not None:
                    if self.external.acquisitions != self.last_acquisition + 1:
                        self.epoch += 1
                    self.last_acquisition = self.external.acquisitions
                self.admitted = 0
            self.admitted += 1
            self.active[ticket] = None
            yield ticket
        finally:
            if ticket in self.active:
                del self.active[ticket]
                if not self.active:
                    self.external.release()
            if finishing:
                self.turn.finishing -= 1
            if not ticket.released:
                self.turn.release()
            elif finishing:
                self.turn.notify()
            ticket.done.set()


class WriteTicket:
    def __init__(self, gate):
        self.gate = gate
        self.done = asyncio.Event()
        self.released = False

    def running(self):
        return [(t.done, paths) for t, paths in self.gate.active.items() if t is not self]

    def start_landing(self, source, target):
        self.share({dirname(source).casefold(), dirname(target).casefold()})

    def share(self, paths):
        self.gate.active[self] = paths
        self.released = True
        self.gate.turn.release()
