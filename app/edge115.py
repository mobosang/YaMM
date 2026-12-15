"""ResourceTool playback accelerator, started as a private process by Edge115Service."""

import asyncio
import logging
import hashlib
import json
import os
import re
import sys
import time
from collections import OrderedDict, defaultdict, deque
from typing import NamedTuple
from urllib.parse import parse_qs, quote_from_bytes, unquote, urlencode, urlsplit

import httpx
import uvicorn
from starlette.background import BackgroundTask
from starlette.requests import Request
from starlette.responses import Response, StreamingResponse

from app.attachment_layout import inspect_layout
from app.edge115_cache import MIB, SegmentCache, cachekey
from app.edge115_mp4 import index_bytes, mp4, predicted

logger = logging.getLogger(__name__)
mode = "115-F2"
cache: SegmentCache
origin: str
rt: httpx.AsyncClient
cdn: httpx.AsyncClient


def client():
    return httpx.AsyncClient(
        timeout=httpx.Timeout(30, connect=4), trust_env=False, limits=httpx.Limits(max_connections=32)
    )


def ms(t):
    return round(1000 * (time.monotonic() - t), 1)


def log(**kw):
    safe = {
        k: v
        for k, v in kw.items()
        if k
        in (
            "event",
            "item",
            "route",
            "status",
            "sent",
            "read",
            "cost",
            "done",
            "reason",
            "wait",
            "offset",
            "rt",
            "prepare", "code", "etag_ok", "range_ok", "hit", "size", "head", "tail",
            "when", "seconds", "generation", "episodes", "verified_early", "bytes", "head_budget_ms",
        )
    }
    logger.info("%s", json.dumps(dict(arm=mode, at_ms=int(time.time() * 1000), **safe)))


drop = {
    "host",
    "connection",
    "transfer-encoding",
    "keep-alive",
    "upgrade",
    "proxy-connection",
    "proxy-authorization",
    "te",
    "trailer",
    "x-forwarded-for",
    "x-real-ip",
    "forwarded",
}


class WorkerState:
    """One private worker per process. Tests can replace its entire session state."""

    def __init__(self):
        self.seen = OrderedDict()
        self.pending = {}
        self.bound = OrderedDict()
        self.throttle = OrderedDict()
        self.waiting = {}
        self.active = set()
        self.jobs = set()
        self.ram = OrderedDict()
        self.fills = set()
        self.slots = asyncio.Semaphore(1)
        self.disk_tasks = set()
        self.loading = {}
        self.views = OrderedDict()
        self.playing = OrderedDict()
        self.speculative = {}
        self.spent = deque()
        self.series_tasks = set()
        self.series_last = OrderedDict()
        self.following = OrderedDict()
        self.ticks = OrderedDict()
        self.ranges = OrderedDict()
        self.serial = asyncio.Lock()
        self.sessions = OrderedDict()
        self.refresh_due = OrderedDict()
        self.link_state = OrderedDict()
        self.last_stop = OrderedDict()
        self.ledger = defaultdict(deque)
        self.generation = OrderedDict()
        self.pending_stop = {}
        self.anchors = OrderedDict()
        self.plans = OrderedDict()
        self.series_ids = OrderedDict()
        self.positions = OrderedDict()
        self.recent_keys = OrderedDict()
        self.inflight = {}


state = WorkerState()


def bounded(table, k, v, *, limit=96):
    table[k] = v
    table.move_to_end(k)
    if len(table) > limit:
        table.popitem(last=False)


def is_senplayer(ua):
    return "senplayer" in ua.lower()


def signed(loc):
    u = urlsplit(loc)
    return (
        u.scheme == "https"
        and (u.hostname or "").endswith(".115cdn.net")
        and u.port in (None, 443)
        and not u.username
        and not u.password
        and not u.fragment
    )


def mid(s):
    return str(s).lower().removeprefix("mediasource_")


async def disk_call(function, *args):
    task = asyncio.create_task(asyncio.to_thread(function, *args))
    state.disk_tasks.add(task)
    def finished(done):
        state.disk_tasks.discard(done)
        if not done.cancelled():
            done.exception()

    task.add_done_callback(finished)
    return await asyncio.shield(task)


async def lifespan(receive, send):
    global rt, cdn, cache, state
    state = WorkerState()
    await receive()
    cache = SegmentCache(database)
    rt, cdn = client(), client()
    log(event="ready")
    await send({"type": "lifespan.startup.complete"})
    try:
        await receive()
    finally:
        tasks = set(state.jobs).union(state.loading.values(), state.pending.values(), state.speculative.values())
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.gather(*state.disk_tasks, return_exceptions=True)
        await asyncio.gather(rt.aclose(), cdn.aclose())
    await send({"type": "lifespan.shutdown.complete"})


def addjob(coro):
    task = asyncio.create_task(coro)
    state.jobs.add(task)
    task.add_done_callback(lambda f: (state.jobs.discard(f), None if f.cancelled() else f.exception()))
    return task


def remember(k, row):
    state.ram[k] = row
    state.ram.move_to_end(k)
    while len(state.ram) > 3:
        state.ram.popitem(last=False)


async def fetch(loc, ua, tag, size, start, stop):
    headers = {"user-agent": ua, "range": f"bytes={start}-{stop - 1}", "accept-encoding": "identity"}
    async with cdn.stream("GET", loc, headers=headers, timeout=7) as r:
        if (
            r.status_code != 206
            or r.headers.get("etag") != tag
            or r.headers.get("content-range") != f"bytes {start}-{stop - 1}/{size}"
            or r.headers.get("content-encoding", "identity") != "identity"
        ):
            log(
                event="range_rejected",
                code=r.status_code,
                etag_ok=r.headers.get("etag") == tag,
                range_ok=r.headers.get("content-range") == f"bytes {start}-{stop - 1}/{size}",
                offset=start,
            )
            raise ValueError("invalid range")
        buf = bytearray()
        async for part in r.aiter_bytes():
            if len(buf) + len(part) > stop - start:
                raise ValueError("oversize")
            buf.extend(part)
        if len(buf) != stop - start:
            raise ValueError("short")
        return bytes(buf)


async def defer_fill(*args):
    await asyncio.sleep(3)
    await fill(*args)


async def complete_windows(loc, ua, tag, size, first, reserve=None):
    layout = inspect_layout(first[:262144], size)
    cluster = layout.get("clusterOffset") or layout.get("attachmentEnd")
    length = min(size - 3 * MIB, max(3 * MIB, (cluster or 0) + MIB))
    if length > 12 * MIB:
        length = 3 * MIB
    if length > len(first):
        if reserve and not reserve(length - len(first)):
            return None
        first += await fetch(loc, ua, tag, size, len(first), length)
    last = await fetch(loc, ua, tag, size, size - 3 * MIB, size)
    return first, last, cluster


async def fill(loc, ua, size, tag, k):
    try:
        async with state.slots:
            async with asyncio.timeout(28):
                first = await fetch(loc, ua, tag, size, 0, 262144)
                first, last, cluster = await complete_windows(loc, ua, tag, size, first)
                if await disk_call(cache.save, k, first, last, cluster):
                    remember(k, await disk_call(cache.load_cache, k))
                    log(event="store", size=size, head=len(first), tail=len(last))
    except Exception as ex:
        log(event="fill_skip", reason=type(ex).__name__)
    finally:
        state.fills.discard(k)


async def disk_read(k):
    if k in state.loading:
        return await asyncio.shield(state.loading[k])
    if len(state.loading) >= 3:
        return

    async def read():
        try:
            row = await disk_call(cache.load_cache, k)
            if row:
                remember(k, row)
            return row
        finally:
            state.loading.pop(k, None)

    state.loading[k] = asyncio.create_task(read())
    return await asyncio.shield(state.loading[k])


async def resolve(loc, ua, identity, play, margin=0):
    if not signed(loc):
        return
    key = (identity, hashlib.sha256(loc.encode()).digest())

    async def check():
        t = time.monotonic()
        try:
            r = await cdn.head(loc, headers={"user-agent": ua, "accept-encoding": "identity"}, timeout=1.5)
            size = int(r.headers.get("content-length", "0"))
            tag = r.headers.get("etag", "")
            if r.status_code != 200 or size < 6 * MIB or not re.fullmatch(r'"[A-Za-z0-9_.:-]{16,160}"', tag):
                return
            k = cachekey(size, tag)
            if k not in state.ram:
                await disk_read(k)
            bounded(state.seen, key, (time.monotonic() + 45, size, tag, k))
            log(event="etag", cost=ms(t), hit=k in state.ram, size=size)
        except Exception as e:
            log(event="check_skip", reason=type(e).__name__)
        finally:
            state.pending.pop(key, None)

    entry = state.seen.get(key)
    if not entry or entry[0] <= time.monotonic() + margin:
        if key not in state.pending:
            if len(state.pending) >= 4:
                return
            state.seen.pop(key, None)
            state.pending[key] = asyncio.create_task(check())
        await asyncio.shield(state.pending[key])
    entry = state.seen.get(key)
    if not entry or entry[0] <= time.monotonic():
        return
    _, size, tag, k = entry
    if k in state.ram:
        state.ram.move_to_end(k)
        return size, tag, state.ram[k]
    if play and k in state.speculative and k in state.fills:
        await asyncio.wait({state.speculative[k]}, timeout=0.065)
        if k in state.ram:
            return size, tag, state.ram[k]
        return
    if play and k not in state.fills:
        row = await disk_read(k)
        if row:
            return size, tag, row
    if play and k not in state.fills and len(state.fills) < 2:
        state.fills.add(k)
        addjob(defer_fill(loc, ua, size, tag, k))


# Prefetch only after an eligible detail response and a validated CDN HEAD.


def budget(n):
    now = time.monotonic()
    while state.spent and state.spent[0][0] <= now - 60:
        state.spent.popleft()
    if sum(v for _, v in state.spent) + n > 30 * MIB:
        return False
    state.spent.append((now, n))
    return True


def interested(identity, item):
    plan = state.plans.get(identity)
    queued = plan and plan[0] == live_anchor(identity) and item in plan[1]
    return (queued or state.views.get(identity) == item) and state.playing.get((identity, item), 0) <= time.monotonic()


async def preload(loc, ua, identity, item, entry, opened):
    expiry, size, tag, k = entry
    try:
        await asyncio.sleep(max(0, opened + 0.45 - time.monotonic()))
        async with state.slots:
            if time.monotonic() > min(expiry, opened + 8) or not interested(identity, item):
                return
            if k in state.fills or k in state.ram or await disk_read(k):
                return
            if k in state.fills or not interested(identity, item) or not budget(6 * MIB):
                return
            state.fills.add(k)
            t = time.monotonic()
            log(event="detail_begin", item=item, size=size)
            try:
                async with asyncio.timeout(12):
                    first = await fetch(loc, ua, tag, size, 0, 3 * MIB)
                    windows = await complete_windows(loc, ua, tag, size, first, reserve=budget)
                    if not windows:
                        return
                    first, last, cluster = windows
                    if await disk_call(cache.save, k, first, last, cluster):
                        row = await disk_read(k)
                        if row:
                            log(
                                event="detail_ready",
                                item=item,
                                size=size,
                                bytes=len(first) + len(last),
                                cost=ms(t),
                            )
            finally:
                state.fills.discard(k)
    except Exception as exc:
        log(event="detail_skip", item=item, reason=type(exc).__name__)
    finally:
        state.speculative.pop(k, None)


async def validate(loc, ua, identity, item, why, opened, src):
    hit = await resolve(loc, ua, identity, False, 15)
    entry = state.seen.get((identity, hashlib.sha256(loc.encode()).digest()))
    if entry and entry[0] > time.monotonic():
        bounded(state.recent_keys, (identity, item, mid(src)), (time.monotonic() + 1800, entry[3]))
        bounded(state.link_state, (identity, item, mid(src)), (identity, hashlib.sha256(loc.encode()).digest()))
        if hit:
            log(event="already_cached", item=item)
            stamp = state.ticks.get((identity, item, version(src)), 0)
            if not mp4(hit[2]) or not is_senplayer(ua):
                return
            if stamp and why == "stop":
                await prepare_range(loc, ua, (identity, item), hit, stamp, why=why)
            elif stamp and len(state.jobs) < 8 and (identity, item) not in state.pending_stop:
                addjob(prepare_range(loc, ua, (identity, item), hit, stamp, why=why, epoch=state.generation.get((identity, item), 0)))
    if (
        hit
        or why not in ("detail", "series", "next")
        or not is_senplayer(ua)
        or not interested(identity, item)
    ):
        return
    if not entry or len(state.speculative) >= 2:
        return
    k = entry[3]
    if k in state.speculative or k in state.fills or k in state.ram:
        return
    state.speculative[k] = asyncio.create_task(preload(loc, ua, identity, item, entry, opened))


async def warm(item, src, identity, ua, d, headers, q, why):
    t = time.monotonic()
    try:
        safe = warm_headers(headers)
        params = {"MediaSourceId": src, "Static": "true"}
        if q.get("api_key"):
            params["api_key"] = q["api_key"]
        url = origin + "/emby/videos/" + item + f"/original.{d['ext']}?" + urlencode(params)
        r = await rt.send(httpx.Request("HEAD", url, headers=safe), stream=True, follow_redirects=False)
        try:
            log(event="preflight", item=item, clip=d["label"], when=why, status=r.status_code, rt=ms(t))
            if r.status_code == 302 and "set-cookie" not in r.headers:
                await validate(r.headers.get("location", ""), ua, identity, item, why, d["opened"], src)
        finally:
            await r.aclose()
    except Exception:
        log(event="preflight_error", when=why)


def eligible_source(source):
    if not isinstance(source, dict):
        return
    name = unquote(str(source.get("Path") or ""))
    if not re.match(r"^/(?:media(?:-3d)?|(?:CloudNAS/CloudDrive/)?115open(?:\([0-9]{1,20}\))?)/", name):
        return
    if ".." in name.split("/") or not name.lower().endswith((".mkv", ".mp4", ".strm")):
        return
    src = str(source.get("Id") or "")
    if not re.fullmatch("[A-Za-z0-9_-]{1,100}", src):
        return
    return src, "mp4" if name.lower().endswith(".mp4") else "mkv"


def warm_headers(headers):
    return {
        k: v
        for k, v in headers.items()
        if k.lower()
        in (
            "host",
            "user-agent",
            "x-emby-authorization",
            "authorization",
            "x-emby-token",
            "x-mediabrowser-token",
            "x-forwarded-for",
            "x-real-ip",
        )
    }


def version(src):
    return hashlib.sha256(mid(src).encode()).hexdigest()[:20]


# Only a recent, authorized stream can drive progress-based work.


def session_id(s):
    return hashlib.sha256(str(s).encode()).digest()


def link_ready(key, margin=0):
    ref = state.link_state.get(key)
    entry = state.seen.get(ref)
    return bool(entry and entry[0] > time.monotonic() + margin and entry[3] in state.ram)


async def covered(key):
    identity, item, src = key
    stamp = state.ticks.get((identity, item, version(src)), 0)
    if not stamp:
        return True
    entry = state.seen.get(state.link_state.get(key))
    if not entry or entry[3] not in state.ram:
        return False
    ck = entry[3]
    head, tail, *_ = state.ram[ck]
    if not mp4(state.ram[ck]):
        return True
    try:
        pos = await asyncio.to_thread(lambda: predicted(index_bytes(head, tail), stamp))
    except Exception:
        return False
    return pos is not None and (
        pos < len(head) or any(a <= pos < a + len(data) - 262144 for a, data in resume_window((identity, item), ck))
    )


def record_session(identity, item, src, session):
    key = (identity, item)
    stamp = session_id(session)
    old = state.sessions.get(key)
    if not old or old[:2] != (src, stamp):
        bounded(state.refresh_due, key, time.monotonic() + 30)
    bounded(state.sessions, key, (src, stamp, time.monotonic() + 7200))


COOLDOWN = 5.0
WINDOW = 60.0
BLOCK = 4 * MIB
ALLOWANCE = 8 * MIB


clock = time.monotonic


def wait_for_budget(slot, n=BLOCK):
    now = clock()
    if len(state.ledger) > 96:
        for old, charges in list(state.ledger.items()):
            if not charges or charges[-1][0] + WINDOW <= now:
                state.ledger.pop(old, None)
    history = state.ledger[slot]
    while history and history[0][0] + WINDOW <= now:
        history.popleft()
    if not history:
        return 0
    wait = max(0, history[-1][0] + COOLDOWN - now)
    total = sum(count for _, count in history) + n
    for when, count in history:
        if total <= ALLOWANCE:
            break
        wait = max(wait, when + WINDOW - now)
        total -= count
    return wait


def replace_stop(key, stamp, ua, headers, q):
    identity, item, src = key
    slot = (identity, item)
    g = state.generation.get(slot, 0) + 1
    bounded(state.generation, slot, g)
    old = state.pending_stop.pop(slot, None)
    if old:
        old.cancel()
    if len(state.pending_stop) >= 8:
        return
    if not 0 < stamp < 86400 * 10000000:
        state.ticks.pop((identity, item, version(src)), None)
        return
    bounded(state.ticks, (identity, item, version(src)), stamp)
    bounded(state.last_stop, (identity, item, version(src)), time.monotonic() + WINDOW + 15)
    log(event="stop_plan", item=item, seconds=round(stamp / 1e7, 2), generation=g)

    async def latest():
        try:
            await asyncio.sleep(0.2)
            while state.generation.get(slot, 0) == g:
                if (identity, item) in state.sessions:
                    return
                if link_ready(key, 15) and await covered(key):
                    log(event="resume_reuse", item=item, when="stop")
                    return
                delay = wait_for_budget(slot)
                if delay > 0:
                    log(event="resume_delay", item=item, seconds=round(delay, 2), generation=g)
                    await asyncio.sleep(delay)
                    continue
                if state.generation.get(slot, 0) != g:
                    return
                await asyncio.wait_for(
                    warm(
                        item,
                        src,
                        identity,
                        ua,
                        dict(ext="mp4", opened=time.monotonic(), label="115"),
                        headers,
                        q,
                        "stop",
                    ),
                    12,
                )
                return
        except Exception as e:
            log(event="stop_skip", item=item, reason=type(e).__name__)
        finally:
            if state.pending_stop.get(slot) is asyncio.current_task():
                state.pending_stop.pop(slot, None)

    state.pending_stop[slot] = addjob(latest())


def report(identity, item, body, kind, stamp, ua, headers, q):
    if not is_senplayer(ua):
        return
    slot = (identity, item)
    current = state.sessions.get(slot)
    if not current or current[2] <= time.monotonic():
        return
    src, sid, _ = current
    reported = body.get("PlaySessionId") or q.get("playsessionid")
    source = body.get("MediaSourceId") or q.get("mediasourceid")
    if reported and session_id(reported) != sid or source and mid(source) != src:
        return
    if not (reported or source):
        return
    now = time.monotonic()
    key = identity, item, src
    if kind == "stopped":
        state.sessions.pop(slot, None)
        state.playing.pop(slot, None)
        replace_stop(key, stamp, ua, warm_headers(headers), {k: v for k, v in q.items() if k == "api_key"})
    elif kind == "progress" and now >= state.refresh_due.get(slot, 0):
        bounded(state.refresh_due, slot, now + 30)
        a = (now, item, src)
        targets = pick_following(identity, a)
        if not targets:
            return
        bounded(state.anchors, identity, a)
        schedule(identity, a, targets, ua, headers, q)


def rank(eps):
    recent = sorted((e for e in eps if e.source and e.last_played and (e.played or e.ticks)), key=lambda e: e.last_played, reverse=True)
    if not recent:
        partial = [e for e in eps if e.source and e.ticks and not e.played]
        if partial:
            return partial[:2]
        adjacent = [
            b
            for a, b in zip(eps, eps[1:])
            if a.played and not b.played and b.source and a.season == b.season and b.number == a.number + 1
        ]
        return adjacent if len(adjacent) == 1 else []
    a = recent[0]
    targets = [a] if a.ticks else []
    for e in recent:
        if e.ticks and e not in targets:
            targets.append(e)
    for anchor, following_rows in next_rows(eps):
        if anchor == a:
            targets.extend(row for row in following_rows if row not in targets)
            break
    return targets[:2]


async def prepare_range(loc, ua, slot, hit, stamp, why="progress", epoch=None):
    size, tag, row = hit
    _, item = slot
    if not mp4(row) or state.serial.locked() and why != "stop":
        return
    k = cachekey(size, tag)
    try:
        epoch = state.generation.get(slot, 0) if epoch is None else epoch
        pos = await asyncio.to_thread(lambda: predicted(index_bytes(row[0], row[1]), stamp))
        if not pos or pos < len(row[0]) or pos >= size - len(row[1]):
            return
        async with state.serial:
            if state.generation.get(slot, 0) != epoch or (slot in state.pending_stop and why != "stop"):
                return
            if any(a <= pos < a + len(buf) - 262144 for a, buf in resume_window(slot, k)):
                log(event="resume_reuse", item=item, when=why)
                return
            lo = max(len(row[0]), pos - 262144)
            hi = min(lo + BLOCK, size - len(row[1]))
            if hi <= lo:
                return
            wait = wait_for_budget(slot, hi - lo)
            if wait:
                log(event="resume_limited", item=item, seconds=round(wait, 2))
                return
            # Charge even cancelled/failed reads. Swap only after the complete 206 passes validation.
            state.ledger[slot].append((clock(), hi - lo))
            t = time.monotonic()
            blob = await fetch(loc, ua, tag, size, lo, hi)
            if epoch != state.generation.get(slot, 0):
                return
            previous = slot in state.ranges
            # Replace only this client's window, even when the content hash is shared.
            bounded(state.ranges, slot, (k, (lo, blob)), limit=8)
            log(
                event="resume_cached",
                item=item,
                offset=lo,
                read=len(blob),
                cost=ms(t),
                source=why,
                replaced=bool(previous),
                generation=epoch,
            )
    except Exception as exc:
        log(event="resume_skip", item=item, reason=type(exc).__name__)


def resume_window(slot, content):
    entry = state.ranges.get(slot)
    if entry and entry[0] == content:
        return (entry[1],)
    return ()


def resume_response(slot, hit, start, end, ctx):
    size, tag, row = hit
    for lo, blob in resume_window(slot, cachekey(size, tag)):
        if lo <= start < lo + len(blob):
            buf = blob[start - lo : min(len(blob), end + 1 - lo, start - lo + 2 * MIB)]
            if not buf:
                return
            ctx.update(route="115-resume", sent=len(buf))
            return Response(
                buf,
                206,
                headers={
                    "Content-Type": "video/mp4",
                    "Content-Range": f"bytes {start}-{start + len(buf) - 1}/{size}",
                    "Accept-Ranges": "bytes",
                    "Cache-Control": "private, no-store",
                    "ETag": tag,
                },
            )


class Episode(NamedTuple):
    season: int
    number: int
    item: str
    source: tuple[str, str] | None
    played: bool
    ticks: int
    last_played: str


def episode_list(rows, series):
    episodes = []
    for r in rows:
        if not isinstance(r, dict) or r.get("Type") != "Episode" or str(r.get("SeriesId")) != series:
            continue
        item = str(r.get("Id", ""))
        season, num = r.get("ParentIndexNumber"), r.get("IndexNumber")
        if not re.fullmatch("[0-9]{1,20}", item) or not all(type(i) == int and i > 0 for i in (season, num)):
            continue
        sources = r.get("MediaSources") or []
        src = eligible_source(sources[0]) if len(sources) == 1 else None
        u = r.get("UserData") or {}
        if not isinstance(u, dict):
            continue
        episodes.append(
            Episode(
                season,
                num,
                item,
                src,
                bool(u.get("Played")),
                max(0, int(u.get("PlaybackPositionTicks") or 0)),
                str(u.get("LastPlayedDate", "")),
            )
        )
    return sorted(episodes, key=lambda e: e[:2])


async def episode_warm(e, identity, ua, headers, q, why):
    item, pair = e.item, e.source
    if not pair:
        return
    src, ext = pair
    k = identity, item, mid(src)
    now = time.monotonic()
    if link_ready(k, 15) and await covered(k):
        log(event="skip_verified", item=item)
        return
    if why == "next" and not interested(identity, item):
        return
    if k in state.active:
        return
    bounded(state.throttle, k, now + 15)
    if why != "next":
        bounded(state.views, identity, item)
    d = dict(label="115", ext=ext, opened=now)
    bounded(state.bound, k, (d, now + 180))
    state.active.add(k)
    try:
        log(event="episode_pick", when=why, item=item, season=e.season, episode=e.number)
        await asyncio.wait_for(warm(item, src, identity, ua, d, headers, q, why), 3)
    finally:
        state.active.discard(k)


async def series_lookup(series, user, identity, ua, headers, q):
    params = dict(
        UserId=user, Fields="MediaSources,Path,SeriesId,UserData", EnableUserData="true", Limit="100"
    )
    if q.get("api_key"):
        params["api_key"] = q["api_key"]
    try:
        async with asyncio.timeout(3):
            async with rt.stream(
                "GET",
                origin + "/emby/Shows/" + series + "/Episodes",
                params=params,
                headers=warm_headers(headers),
                follow_redirects=False,
            ) as r:
                if r.status_code != 200:
                    log(event="series_skip", status=r.status_code, item=series)
                    return
                data = bytearray()
                async for chunk in r.aiter_bytes():
                    if len(data) + len(chunk) > 4 * MIB:
                        return
                    data.extend(chunk)
        eps = episode_list(json.loads(data).get("Items", []), series)
        log(event="series_list", item=series, count=len(eps), eligible=sum(bool(e.source) for e in eps))
        if not eps:
            return
        targets = register_series(identity, series, eps)
        a = live_anchor(identity)
        if a and targets is not None:
            schedule(identity, a, targets, ua, headers, q)
            return
        if state.views.get(identity) != series or (a and time.monotonic() - a[0] < 5):
            return
        for e in eps:
            if e.source:
                tk = identity, e.item, version(e.source[0])
                if state.last_stop.get(tk, 0) < time.monotonic():
                    bounded(state.ticks, tk, e.ticks)
        picks = rank(eps)
        log(event="rank", episodes=[e.number for e in picks], resume=[bool(e.ticks) for e in picks])
        for e in picks:
            if not e.source:
                continue
            if state.playing.get((identity, e.item), 0) > time.monotonic():
                continue
            await episode_warm(e, identity, ua, headers, q, "series")
    except Exception as exc:
        log(event="series_skip", reason=type(exc).__name__)
    finally:
        state.series_tasks.discard((identity, series))


def on_metadata(payload, item, identity, ua, headers, q, why, path):
    if why != "detail" or payload.get("Type") != "Series" or not is_senplayer(ua):
        observe(payload, item, identity, ua, headers, q, why)
        if payload.get("Type") == "Episode":
            parent = str(payload.get("SeriesId", ""))
            season, num = payload.get("ParentIndexNumber"), payload.get("IndexNumber")
            sources = payload.get("MediaSources") or []
            pair = eligible_source(sources[0]) if len(sources) == 1 else None
            if pair and parent.isdigit() and all(type(x) == int and x > 0 for x in (season, num)):
                bounded(state.positions, (identity, item, mid(pair[0])), (parent, season, num), limit=400)
        return
    m = re.search(r"(?i)/users/([a-z0-9_-]{1,80})/items/", path)
    user = m[1] if m else q.get("userid", "")
    key = (identity, item)
    tmdb = str((payload.get("ProviderIds") or {}).get("Tmdb", ""))
    if re.fullmatch("[1-9][0-9]{0,11}", tmdb):
        bounded(state.series_ids, key, tmdb)
    if not re.fullmatch("[a-zA-Z0-9_-]{1,80}", user) or key in state.series_tasks or len(state.series_tasks) >= 2:
        return
    if state.series_last.get(key, 0) > time.monotonic():
        return
    bounded(state.series_last, key, time.monotonic() + 25)
    bounded(state.views, identity, item)
    state.series_tasks.add(key)
    addjob(series_lookup(item, user, identity, ua, warm_headers(headers), q))


# Keep actual playback separate from page navigation. No URLs or auth in maps.


def live_anchor(identity):
    a = state.anchors.get(identity)
    return a if a and time.monotonic() - a[0] < 30 else None


def next_rows(eps):
    unique = {}
    for e in eps:
        key = e[:2]
        unique[key] = None if key in unique else e
    for a in eps:
        if not a.source or not unique[a[:2]]:
            continue
        targets = []
        for offset in (1, 2):
            b = unique.get((a.season, a.number + offset))
            if not b or not b.source:
                break
            if not b.played:
                targets.append(b)
        yield a, tuple(targets)


def pick_following(identity, a):
    _, item, src = a
    match = state.following.get((identity, item, src))
    if match and match[0] > time.monotonic():
        return match[1]
    return None


async def play_queue(identity, a, targets, ua, headers, q):
    await asyncio.sleep(max(0, a[0] + 1.2 - time.monotonic()))
    for ep in targets:
        if live_anchor(identity) != a:
            return
        if state.playing.get((identity, ep.item), 0) > time.monotonic():
            continue
        try:
            await episode_warm(ep, identity, ua, headers, q, "next")
        except Exception as exc:
            log(event="next_skip", item=ep.item, reason=type(exc).__name__)


def schedule(identity, a, targets, ua, headers, q):
    if not targets or live_anchor(identity) != a:
        return
    if state.plans.get(identity, (None,))[0] == a:
        return
    bounded(state.plans, identity, (a, tuple(e.item for e in targets)))
    log(event="next_plan", item=a[1], episodes=[e.number for e in targets])
    addjob(play_queue(identity, a, targets, ua, warm_headers(headers), q))


def register_series(identity, series, eps):
    a = live_anchor(identity)
    ref = state.positions.get((identity, a[1], a[2])) if a else None
    links = list(next_rows(eps))
    for e, targets in links:
        k = (identity, e.item, mid(e.source[0]))
        bounded(state.following, k, (time.monotonic() + 1800, targets), limit=400)
        bounded(state.positions, k, (series, e.season, e.number), limit=400)
    if not a:
        return None
    # Prefer exact episode + media source. A different parent is only
    # interchangeable with a verified series TMDB id and season/episode.
    for e, targets in links:
        if e.item == a[1] and mid(e.source[0]) == a[2]:
            return targets
    if ref:
        old, season, num = ref
        tmdb = state.series_ids.get((identity, series))
        if tmdb and tmdb == state.series_ids.get((identity, old)):
            for e, targets in links:
                if e[:2] == (season, num):
                    return targets
    return None


def on_start(identity, item, src, ua, headers, q):
    if not src or not is_senplayer(ua):
        return
    a = live_anchor(identity)
    if a and a[1:] == (item, src):
        return
    a = (time.monotonic(), item, src)
    bounded(state.anchors, identity, a)
    targets = pick_following(identity, a)
    if targets is None:
        log(event="await_series", item=item)
    else:
        schedule(identity, a, targets, ua, headers, q)


def observe(payload, item, identity, ua, headers, q, why):
    if why == "detail":
        bounded(state.views, identity, item)
    for source in payload.get("MediaSources") or []:
        pair = eligible_source(source)
        if not pair:
            continue
        src, ext = pair
        d = {"opened": time.monotonic(), "label": "115", "ext": ext}
        key = (identity, item, mid(src))
        bounded(state.bound, key, (d, time.monotonic() + 180))
        stamp = (payload.get("UserData") or {}).get("PlaybackPositionTicks")
        if (
            type(stamp) == int
            and (stamp > 0 or why == "detail" and stamp == 0)
            and state.last_stop.get((identity, item, version(src)), 0) < time.monotonic()
        ):
            bounded(state.ticks, (identity, item, version(src)), stamp)
        log(event="matched", clip=d["label"], item=item, when=why)
        if why == "info" and len(payload["MediaSources"]) == 1 and key in state.waiting:
            state.waiting[key].set()
        if (
            len(payload["MediaSources"]) > 2
            or key in state.active
            or link_ready(key, 10)
            or state.throttle.get(key, 0) > time.monotonic() + 13
            or len(state.jobs) >= 6
        ):
            continue
        bounded(state.throttle, key, time.monotonic() + 15)
        gate = None
        if why == "detail" and len(payload["MediaSources"]) == 2 and state.jobs:
            gate = state.waiting[key] = asyncio.Event()

        async def preflight(src=src, d=d, key=key, gate=gate):
            try:
                # Let an immediate authorized GET take over before dispatching a speculative HEAD.
                await asyncio.sleep(0.055 if len(payload["MediaSources"]) > 1 else 0)
                if gate:
                    try:
                        await asyncio.wait_for(gate.wait(), 0.85)
                    except asyncio.TimeoutError:
                        pass
                    if state.waiting.pop(key, None) is not gate:
                        return
                state.active.add(key)
                await asyncio.wait_for(warm(item, src, identity, ua, d, headers, q, why), 3)
            finally:
                state.active.discard(key)
                state.waiting.pop(key, None)

        addjob(preflight())


async def dispatch(request, can_join, ctx):
    async def send():
        return await rt.send(request, stream=True, follow_redirects=False)

    if not can_join:
        return await send()
    # Exact request including forwarded address, auth, session, Range and all validators.
    key = hashlib.sha256(repr((request.method, str(request.url), request.headers.raw)).encode()).digest()
    existing = state.inflight.get(key)
    if existing is not None:
        location = await asyncio.shield(existing)
        if location:
            ctx["joined"] = True
            return httpx.Response(302, headers={"Location": location}, content=b"")
        return await send()
    if len(state.inflight) >= 32:
        return await send()
    result = state.inflight[key] = asyncio.get_running_loop().create_future()
    loc = None
    try:
        response = await send()
        if response.status_code == 302 and "set-cookie" not in response.headers:
            candidate = response.headers.get("location", "")
            try:
                if signed(candidate) and candidate.isascii():
                    loc = candidate
            except ValueError:
                pass
        return response
    finally:
        state.inflight.pop(key, None)
        result.set_result(loc)


async def serve(loc, ua, start, stop, t, ctx, identity, session, mime):
    if not signed(loc):
        return
    now = time.monotonic()
    if start == 0 and len(state.jobs) < 8:
        task = addjob(resolve(loc, ua, identity, True))
        known = (identity, hashlib.sha256(loc.encode()).digest())
        ready = state.seen.get(known)
        ctx["verified_early"] = bool(ready and ready[0] > now)
        # Bound total wait, including RT time. Join one HEAD for the exact same redirect.
        recent = state.recent_keys.get((identity, ctx.get("item"), ctx.get("src")))
        expected = recent and recent[0] > now and recent[1] in state.ram
        deadline = 0.185 if (ctx.get("preparing") or expected or known in state.pending) else 0.080
        timeout = 0.020 if ctx["verified_early"] else max(0.003, deadline - (now - t))
        ctx["head_budget_ms"] = round(timeout * 1000)
        result = await asyncio.wait_for(asyncio.shield(task), timeout)
    else:
        if (identity, hashlib.sha256(loc.encode()).digest()) not in state.seen:
            return
        result = await asyncio.wait_for(resolve(loc, ua, identity, False), 0.06)
    if not result:
        return
    size, tag, row = result
    if not start and ctx.get("src"):
        ref = identity, ctx["item"], ctx["src"]
        bounded(state.recent_keys, ref, (time.monotonic() + 1800, cachekey(size, tag)))
        bounded(state.link_state, ref, (identity, hashlib.sha256(loc.encode()).digest()))
    first, last, cut = row
    local_mp4 = bool(
        mime == "video/mp4"
        and session
        and ctx.get("bound_version")
        and is_senplayer(ua)
        and mp4(row)
    )
    if local_mp4 and start == 0 and len(state.jobs) < 8:
        item = ctx["item"]
        stamp = state.ticks.get((identity, item, ctx["bound_version"]), 0)
        if stamp and (identity, item) not in state.pending_stop:
            addjob(prepare_range(loc, ua, (identity, item), result, stamp, epoch=state.generation.get((identity, item), 0)))
    end = min(stop, size - 1)
    if start > end:
        return
    if start < len(first):
        aligned = bool(
            not start and end == size - 1 and session and is_senplayer(ua) and cut < len(first)
        )
        limit = 262144 if local_mp4 and start == 0 and end == size - 1 else cut if aligned else len(first)
        b = memoryview(first)[start : min(limit, end + 1)]
    elif start >= size - len(last):
        aligned = False
        b = memoryview(last)[start + len(last) - size : end + 1 + len(last) - size]
    elif local_mp4:
        return resume_response((identity, ctx["item"]), result, start, end, ctx)
    else:
        return
    if not b:
        return
    ctx.update(
        route="aligned" if aligned else "original-bytes", size=size, sent=len(b), wait=ms(now), prepare=ms(t)
    )
    return Response(
        b,
        206,
        headers={
            "Content-Type": mime,
            "Content-Range": f"bytes {start}-{start + len(b) - 1}/{size}",
            "Accept-Ranges": "bytes",
            "Cache-Control": "private, no-store",
            "ETag": tag,
        },
    )


async def proxy(scope, receive, send):
    if scope["type"] == "lifespan":
        return await lifespan(receive, send)
    if scope["type"] != "http":
        return
    req = Request(scope, receive)
    ip = req.headers.get("x-real-ip") or "local"
    t = time.monotonic()
    path = scope["path"]
    query = parse_qs(scope["query_string"].decode("latin1"))
    q = {k.lower(): v[0] for k, v in query.items() if v}
    ua = req.headers.get("user-agent", "")
    sid = hashlib.sha256((ip + "|" + q.get("playsessionid", "")).encode()).hexdigest()[:8]
    media = re.search(r"(?i)/videos/(\d+)/original\.(mkv|mp4)$", path)
    isinfo = path.lower().endswith("/playbackinfo")
    event = re.search(r"(?i)/sessions/playing(/progress|/stopped)?$", path)
    ctx = dict(sid=sid, read=0)

    raw = scope["raw_path"]
    if not raw.startswith(b"/") or raw.startswith(b"//"):
        return await Response(status_code=400)(scope, receive, send)
    url = (
        origin
        + quote_from_bytes(raw, safe="/%:@!$&()*+,;=-._~")
        + ("?" + quote_from_bytes(scope["query_string"], safe="/%?:@!$&()*+,;=-._~") if scope["query_string"] else "")
    )
    headers = {k: v for k, v in req.headers.items() if k.lower() not in drop}
    headers.update(
        {"Host": req.headers.get("host", urlsplit(origin).netloc), "X-Forwarded-For": ip, "X-Real-IP": ip}
    )
    detail = re.fullmatch(r"(?i)/(?:emby/)?(?:users/[^/]+/)?items/(\d+)(?:/playbackinfo)?/?", path)
    if detail:
        headers["accept-encoding"] = "identity"
    identity = hashlib.sha256((ip + "|" + ua + "|" + q.get("deviceid", "")).encode()).digest()
    event_data = None
    data = await req.body()
    if len(data) > 4 * MIB:
        return await Response(status_code=413)(scope, receive, send)
    if event or isinfo:
        try:
            body = json.loads(data or b"{}")
            item = str(body.get("ItemId") or (detail[1] if detail else ""))
            if item.isdigit():
                stamp = int(
                    body.get("PositionTicks") or body.get("StartTimeTicks") or q.get("starttimeticks") or 0
                )
                if isinfo and stamp > 0 and q.get("mediasourceid"):
                    bounded(state.ticks, (identity, item, version(q["mediasourceid"])), stamp)
                if event and req.method == "POST":
                    event_data = (item, body, event[0].split("/")[-1].lower(), stamp)
                log(
                    event="info" if isinfo else event[0].split("/")[-1].lower(),
                    item=item,
                    seconds=round(stamp / 10000000, 2),
                )
        except Exception:
            pass
    request = httpx.Request(req.method, url, headers=headers, content=data)
    match = re.fullmatch(r"bytes=([0-9]{1,19})-([0-9]{0,19})", req.headers.get("range", ""))
    can_join = False
    if (
        media
        and match
        and req.method == "GET"
        and not data
        and q.get("playsessionid")
        and not any(h.startswith("if-") for h in req.headers)
    ):
        clip, expiry = state.bound.get((identity, media[1], mid(q.get("mediasourceid", ""))), (None, 0))
        if not int(match[1]):
            if clip and expiry > time.monotonic():
                bounded(state.playing, (identity, media[1]), time.monotonic() + 25)
            selected = (identity, media[1], mid(q.get("mediasourceid", "")))
            gate = state.waiting.pop(selected, None)
            if gate:
                gate.set()
            if selected in state.active and is_senplayer(ua):
                ctx["preparing"] = True
        can_join = bool(clip and expiry > time.monotonic() and int(match[1]) < 12 * MIB)
    try:
        upstream = await dispatch(request, can_join, ctx)
    except httpx.HTTPError:
        log(event="upstream-error")
        return await Response(status_code=502)(scope, receive, send)
    ctx.update(rt=ms(t), status=upstream.status_code)
    if event_data and 200 <= upstream.status_code < 300:
        try:
            report(identity, *event_data, ua, headers, q)
        except Exception as e:
            log(event="report_skip", reason=type(e).__name__)
    if (
        detail
        and upstream.status_code == 200
        and "json" in upstream.headers.get("content-type", "")
        and not upstream.headers.get("content-encoding")
    ):
        try:
            rawbody = await upstream.aread()
            try:
                payload = json.loads(rawbody)
                on_metadata(
                    payload, detail[1], identity, ua, headers, q, "info" if isinfo else "detail", path
                )
                log(event="metadata", item=detail[1], sources=len(payload.get("MediaSources") or []))
            except Exception:
                log(event="meta_skip")
            res = Response(rawbody)
            res.raw_headers = [
                (k.lower(), v) for k, v in upstream.headers.raw if k.decode().lower() not in drop
            ]
            await res(scope, receive, send)
            return
        finally:
            await upstream.aclose()
    if media:
        if req.method == "GET" and upstream.status_code == 302:
            bounded(state.playing, (identity, media[1]), time.monotonic() + 25)
        src = mid(q.get("mediasourceid", ""))
        d, deadline = state.bound.get((identity, media[1], src), (None, 0))
        if deadline < time.monotonic():
            d = None
        if d and upstream.status_code == 302:
            ctx["bound_version"] = hashlib.sha256(src.encode()).hexdigest()[:20]

        ctx.update(
            open_end=bool(match and not match[2]),
            arrive=round(time.time() * 1000 - ms(t)),
            event="stream",
            item=media[1],
            start=int(match[1]) if match else -1,
            route="pass",
            clip=d["label"] if d else "-",
        )
        if (
            req.method == "GET"
            and match
            and upstream.status_code == 302
            and "set-cookie" not in upstream.headers
            and not any(h.startswith("if-") for h in req.headers)
        ):
            start = int(match[1])
            end = int(match[2] or 2**63 - 1)
            if start <= end:
                ctx["src"] = src
                try:
                    if start == 0 and q.get("playsessionid") and signed(upstream.headers.get("location", "")):
                        if d and media[2].lower() == "mp4" and is_senplayer(ua):
                            record_session(identity, media[1], src, q["playsessionid"])
                        on_start(identity, media[1], src, ua, headers, q)
                    res = await serve(
                        upstream.headers.get("location", ""),
                        ua,
                        start,
                        end,
                        t,
                        ctx,
                        identity,
                        q.get("playsessionid", ""),
                        "video/mp4" if media[2].lower() == "mp4" else "video/x-matroska",
                    )
                except Exception as e:
                    ctx["reason"] = type(e).__name__
                    res = None
                if res is not None:
                    await upstream.aclose()
                    await res(scope, receive, send)
                    ctx.pop("src", None)
                    log(**ctx, done=ms(t))
                    return
        if ctx.get("joined"):
            await upstream.aclose()
            try:
                upstream = await rt.send(request, stream=True, follow_redirects=False)
            except httpx.HTTPError:
                return await Response(status_code=502)(scope, receive, send)
        ctx.pop("src", None)
        log(**ctx, done=ms(t))
    response = StreamingResponse(
        upstream.aiter_raw(), status_code=upstream.status_code, background=BackgroundTask(upstream.aclose)
    )
    response.raw_headers = [(k.lower(), v) for k, v in upstream.headers.raw if k.decode().lower() not in drop]
    try:
        await response(scope, receive, send)
    finally:
        await upstream.aclose()


if __name__ == "__main__":
    origin = os.environ["YAMM_115_ORIGIN"].rstrip("/")
    database = sys.argv[2]
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    uvicorn.run(
        proxy,
        uds=sys.argv[1],
        access_log=False,
        proxy_headers=False,
        ws="none",
        lifespan="on",
        timeout_graceful_shutdown=3,
        log_config=None,
    )
