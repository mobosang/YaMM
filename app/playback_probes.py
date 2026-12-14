"""Best-effort OneMedia enrichment. No playback response waits on this queue."""
import asyncio
import json
import logging
import sqlite3
import time
from collections import Counter
from contextlib import suppress
from dataclasses import dataclass
from pathlib import PurePosixPath
from typing import Literal

from .cd2 import Entry, cd2_read_lane
from .playback_ranges import ByteSpan, ProbeSource, content_key, startup_enabled
from .strm_metadata import MEDIA_SUFFIXES
from .strm_playback import CommitOutcome, PlaybackTarget, ProbeFailure

log = logging.getLogger(__name__)
QUIET = 3
MAX_PENDING = 8
TTL = 120
ProbeEvent = Literal['progress', 'next', 'detail']
ProbeOutcome = Literal['hit', ProbeFailure, CommitOutcome]


@dataclass(frozen=True)
class ProbePolicy:
    priority: int
    delay: int
    from_router: bool


POLICIES: dict[ProbeEvent, ProbePolicy] = {
    'progress': ProbePolicy(priority=0, delay=2, from_router=True),
    'next': ProbePolicy(priority=1, delay=6, from_router=False),
    'detail': ProbePolicy(priority=2, delay=12, from_router=True),
}
ROUTER_EVENTS = frozenset(event for event, policy in POLICIES.items() if policy.from_router)


@dataclass
class ProbeRequest:
    key: str
    event: ProbeEvent
    source: ProbeSource
    entry: Entry
    spans: list[ByteSpan]
    signature: str
    due: float
    expires: float
    cancelled: bool = False

    @property
    def priority(self):
        return POLICIES[self.event].priority

    def authorized(self, ranges):
        if not self.signature:
            return self.event == 'next' and not self.spans
        bound = ranges.probe_binding(self.signature)
        return (bound is not None and bound.source == self.source and bound.key == self.key
                and (not self.spans or bound.native))

    def merge(self, incoming, ranges):
        """Keep the original wait budget when refreshing a queued playback grant."""
        if not incoming.authorized(ranges):
            return self
        same_grant = self.source == incoming.source and self.signature == incoming.signature
        if self.event == incoming.event == 'progress':
            incoming.due, incoming.expires = self.due, self.expires
        elif self.priority <= incoming.priority:
            if same_grant and not self.spans:
                self.spans = incoming.spans
            return self
        # A local next-episode prefetch may reuse a signed detail request.
        local_prefetch = (incoming.event == 'next' and not incoming.signature
                          and self.source == incoming.source and self.authorized(ranges))
        if not incoming.spans and self.spans and (same_grant or local_prefetch):
            incoming.spans, incoming.signature = self.spans, self.signature
        return incoming

    def matches(self, entry):
        return (entry is not None and not entry.directory and entry.path == self.entry.path
                and entry.fingerprint == self.entry.fingerprint
                and content_key(entry.optical_hash, entry.size) == self.key)


class PlaybackProbes:
    def __init__(self, strm, play, router):
        self.strm, self.play, self.router = strm, play, router
        self.ranges = play.ranges
        self.pending = {}
        self.recent = {}
        self.active = self.task = self.saving = None
        self.changed = asyncio.Event()
        self.closed = False
        self.counts = Counter()

    def _expire(self, now):
        for key in [k for k, req in self.pending.items() if req.expires <= now]:
            del self.pending[key]

    def offer(self, event: ProbeEvent, source, spans=(), signature=''):
        if self.closed or event not in POLICIES or self.play.closed:
            return
        try:
            source = ProbeSource(*source)
            file_id, size, modified = json.loads(source.fingerprint)
            optical = json.loads(source.om_hash)
            key = content_key(optical, size)
            if not key or PurePosixPath(source.path).suffix.lower() not in MEDIA_SUFFIXES:
                return
            # Keep the original serialized value for the STRM row check. OM contributions
            # and CD2 use the canonical lowercase digest even for legacy STRM rows.
            entry = Entry(source.path, file_id, size=size, modified=modified,
                          optical_hash=(optical[0], optical[1].lower()))
            spans = self.ranges.validated_spans(size, spans) or []
        except (TypeError, ValueError):
            return
        now = time.monotonic()
        self._expire(now)
        request = ProbeRequest(key, event, source, entry, spans, signature, now + POLICIES[event].delay, now + TTL)
        # Never mutate the authorization of work already in progress. Keep one
        # replacement until the active probe actually succeeds or hits the cache.
        covered = (self.active and key == self.active.key and event != 'progress'
                   and self.active.priority <= request.priority)
        if now < self.recent.get(key, 0) or covered:
            self.counts['merged'] += 1
            return
        if event == 'detail':
            # Browsing many covers must not build a backlog of speculative reads.
            for old, req in list(self.pending.items()):
                if old != key and req.event == event:
                    del self.pending[old]
        previous = self.pending.get(key)
        if previous:
            self.counts['merged'] += 1
            request = previous.merge(request, self.ranges)
        elif len(self.pending) >= MAX_PENDING:
            victim = max(self.pending.values(), key=lambda req: req.priority)
            if victim.priority <= request.priority:
                return
            del self.pending[victim.key]
        self.pending[key] = request
        self.changed.set()
        if not self.task or self.task.done():
            self.task = asyncio.create_task(self.run())

    def cancel_next(self):
        """Cancel speculative work, preserving requests promoted to real playback."""
        for key, request in list(self.pending.items()):
            if request.event == 'next':
                del self.pending[key]
        if self.active and self.active.event == 'next':
            self.active.cancelled = True
        self.changed.set()

    async def reset(self):
        self.pending.clear()
        if self.task and not self.task.done():
            self.task.cancel()
            await asyncio.gather(self.task, return_exceptions=True)
        # Cancelling to_thread cannot stop an SQLite write already in progress.
        # Finish it before clearing the local cache.
        if self.saving:
            await asyncio.gather(self.saving, return_exceptions=True)
            self.saving = None
        self.recent.clear()

    def status(self):
        return dict(active=self.active is not None, pending=len(self.pending), counts=dict(self.counts))

    async def close(self):
        self.closed = True
        await self.reset()

    def enabled(self, *, require_prefetch=False):
        cfg = self.router.config()
        return (not self.closed and self.play.probe_enabled(require_prefetch=require_prefetch)
                and startup_enabled(cfg) and self.router.is_dataplane_ready(cfg))

    def busy(self):
        return self.play.probe_busy(QUIET) or self.strm.probe_busy()

    async def run(self):
        while self.pending:
            self.changed.clear()
            now = time.monotonic()
            self._expire(now)
            if not self.pending:
                return
            ready = [k for k, r in self.pending.items() if r.due <= now]
            if not ready or self.busy():
                with suppress(TimeoutError):
                    await asyncio.wait_for(self.changed.wait(), 1)
                continue
            key = min(ready, key=lambda k: self.pending[k].priority)
            self.active = self.pending.pop(key)
            try:
                async with asyncio.timeout(50):
                    with cd2_read_lane('prefetch'):
                        outcome = await self.process(self.active)
                # The media transaction has committed. Optional local caching
                # must not turn it into a failed or timed-out probe.
                if self.saving:
                    await self._finish_save()
                self.counts[outcome] += 1
                if outcome in ('completed', 'hit'):
                    if self.pending.pop(key, None):
                        self.counts['merged'] += 1
                    if len(self.recent) >= 512:
                        self.recent.pop(next(iter(self.recent)))
                    self.recent[key] = time.monotonic() + 300
            except Exception as exc:
                self.counts['failed'] += 1
                log.warning('Playback probe skipped (%s)', type(exc).__name__)
            finally:
                self.active = None

    async def _finish_save(self):
        saving = self.saving
        try:
            await asyncio.shield(saving)
        except (sqlite3.Error, OSError) as exc:
            log.warning('Playback range cache write skipped (%s)', type(exc).__name__)
        finally:
            # If cancelled mid-write, reset() still needs to join the worker.
            if saving.done():
                self.saving = None

    def resolve_live_item(self, request: ProbeRequest):
        if (request.cancelled or request.expires <= time.monotonic()
                or not self.enabled(require_prefetch=request.event == 'next')):
            return
        if not request.authorized(self.ranges):
            return
        return self.strm.playback_item(request.source)

    async def process(self, request: ProbeRequest) -> ProbeOutcome:
        row = self.resolve_live_item(request)
        if not row:
            return 'stale'

        def can_read():
            return self.resolve_live_item(request) == row and not self.busy()

        expected = request.entry
        target = PlaybackTarget.for_pending(self.strm, request.source, expected, row)
        if target is None:
            return 'hit'
        if not target.check_sidecar():
            return 'unowned'
        if not await target.prepare() or not can_read():
            return 'stale'
        async with target.drive() as drive:
            entry = await drive.stat(expected.path)
            if not request.matches(entry) or not can_read():
                return 'stale'
            if not target.ensure_manifest():
                return 'stale'
            if target.needs_probe:
                if failure := await target.probe_media(drive, entry, request.spans):
                    return failure
                if not request.matches(await drive.stat(expected.path)):
                    return 'stale'
        if self.resolve_live_item(request) != row:
            return 'stale'
        status = target.commit()
        if status in ('completed', 'incomplete') and target.has_ranges:
            self.saving = asyncio.create_task(asyncio.to_thread(target.store_ranges, self.ranges))
        return status
