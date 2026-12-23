"""Overlap independent recognition calls while preserving publication order within each series."""
import asyncio
from dataclasses import dataclass, field
from typing import NamedTuple

from .cd2 import Entry
from .organizer_rules import series_directory


class CheckInput(NamedTuple):
    entry: Entry
    fresh: bool
    replayed: bool


@dataclass
class Check:
    filename: str
    series: str
    predecessor: asyncio.Event | None
    published: asyncio.Event = field(default_factory=asyncio.Event)
    action: str = '正在核对文件状态'
    admitted: asyncio.Event = field(default_factory=asyncio.Event)
    episode: tuple | None = None
    group: tuple = ()
    parallel: bool = False

    async def wait_turn(self):
        if self.predecessor is not None and not self.predecessor.is_set():
            self.action = '等待前一项按序提交'
            await self.predecessor.wait()


class OrderedChecks:
    """Bound independent lookups, retaining per-series order."""

    def __init__(self, source, worker, report, *, limit=2, episode_key=None):
        self.source = source
        self.active = []
        self.worker = worker
        self.report = report
        self.limit = limit
        self.tasks = {}
        self.episode_key = episode_key

    async def _execute(self, check, item, previous):
        try:
            if check.series != self.source or check.series.count('/') >= 3:
                if previous:
                    await previous.admitted.wait()
                key = self.episode_key(check.series, item.entry) if self.episode_key else None
                if previous and not previous.published.is_set():
                    if (key and previous.episode and key[:2] == previous.episode[:2]
                            and key[2] not in previous.group and len(previous.group) < 4):
                        check.parallel = True
                        check.group = previous.group
                    else:
                        await check.wait_turn()
                        key = self.episode_key(check.series, item.entry) if self.episode_key else None
                check.episode = key
                if key:
                    check.group += (key[2],)
            check.admitted.set()
            await self.worker(check, *item)
            # Early exits (missing or unstable members) must not break the
            # publication chain between the two episodes on either side.
            await check.wait_turn()
            check.published.set()
        finally:
            self.active.remove(check)
            self.report(tuple(self.active))

    async def submit(self, item: CheckInput):
        # A previous lookup may have failed while waiting for the next listing.
        await self.reap()
        entry = item.entry
        series = series_directory(entry.path, self.source)
        # A previous episode may establish or disprove the identity of this show.
        # It must reach the writer before checking the existing evidence gate.
        previous = next((c for c in reversed(self.active) if c.series == series), None)
        check = Check(entry.name, series, previous.published if previous else None)
        self.active.append(check)
        self.report(tuple(self.active))
        self.tasks[check.published] = asyncio.create_task(self._execute(check, item, previous))
        # The root can mix unlabelled episodes. Keep its original two-slot window.
        limit = min(2, self.limit) if series == self.source else self.limit
        while len(self.tasks) >= limit:
            await asyncio.wait(self.tasks.values(), return_when=asyncio.FIRST_COMPLETED)
            await self.reap()

    async def reap(self):
        for key, task in tuple(self.tasks.items()):
            if task.done():
                del self.tasks[key]
                await task

    async def drain(self):
        while self.tasks:
            await asyncio.wait(self.tasks.values(), return_when=asyncio.FIRST_COMPLETED)
            await self.reap()

    async def close(self):
        for task in self.tasks.values():
            task.cancel()
        await asyncio.gather(*self.tasks.values(), return_exceptions=True)
        self.tasks.clear()
        self.active.clear()
        self.report(())
