"""Coalesce overlapping OneMedia reads within a single STRM service."""
import asyncio
from collections.abc import Awaitable, Callable
from copy import deepcopy
from dataclasses import dataclass, field

from .strm_metadata import ProbeResult


@dataclass
class _MediaRead:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    users: int = 0
    limit: int = 0
    result: ProbeResult | None = None

    def reusable(self, limit):
        return self.result is not None and (not self.result.metadata.get('metadataIncomplete') or self.limit >= limit)

    def reuse(self, *, export_ranges):
        analysis = self.result.analysis
        if analysis is not None:
            analysis = deepcopy(analysis) if export_ranges else analysis.without_bytes()
        return ProbeResult(dict(deepcopy(self.result.metadata), bytes=0),
                           self.result.spans if export_ranges else (), analysis, self.result.head_tail_hash)


class ProbeCoordinator:
    """Keep a successful result only while consumers of the same content overlap."""
    def __init__(self):
        self._active: dict[str, _MediaRead] = {}

    def __len__(self):
        return len(self._active)

    async def run(self, key: str, limit: int, *, export_ranges: bool,
                  read: Callable[[], Awaitable[ProbeResult]]) -> ProbeResult:
        shared = self._active.get(key)
        if shared is None:
            shared = self._active[key] = _MediaRead()
        shared.users += 1
        try:
            async with shared.lock:
                # Recheck under the lock so only one waiter retries an incomplete
                # result with a larger budget. Only actual reads incur traffic.
                if shared.reusable(limit):
                    return shared.reuse(export_ranges=export_ranges)
                result = await read()
                if shared.users > 1 and result.metadata.get('state') == 'ok':
                    shared.limit, shared.result = limit, deepcopy(result)
                return result
        finally:
            shared.users -= 1
            if not shared.users:
                del self._active[key]
