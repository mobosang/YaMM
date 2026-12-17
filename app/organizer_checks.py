"""Overlap independent recognition calls without reordering the archive writer."""
import asyncio
from collections import deque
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

    async def wait_turn(self):
        if self.predecessor is not None and not self.predecessor.is_set():
            self.action = '等待前一项按序提交'
            await self.predecessor.wait()


class OrderedChecks:
    """One active check and at most one lookahead, with no extra input queue."""

    def __init__(self, source, worker, report, *, limit=2):
        self.source = source
        self.active = []
        self.worker = worker
        self.report = report
        self.limit = limit
        self.tasks = deque()

    async def _execute(self, check, item):
        try:
            await self.worker(check, *item)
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
        if series != self.source or series.count('/') >= 3:
            if any(slot.series == series for slot in self.active):
                await self.drain()
        previous = self.active[-1] if self.active else None
        check = Check(entry.name, series, previous.published if previous else None)
        self.active.append(check)
        self.report(tuple(self.active))
        self.tasks.append(asyncio.create_task(self._execute(check, item)))
        if len(self.tasks) >= self.limit:
            await self.tasks.popleft()

    async def reap(self):
        while self.tasks and self.tasks[0].done():
            await self.tasks.popleft()

    async def drain(self):
        while self.tasks:
            await self.tasks.popleft()

    async def close(self):
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        self.tasks.clear()
        self.active.clear()
        self.report(())
