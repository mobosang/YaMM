"""ResourceTool playback accelerator, started as a private process by Edge115Service."""

import asyncio
import bisect
import hashlib
import json
import os
import re
import sqlite3
import struct
import sys
import time
from collections import OrderedDict, defaultdict, deque
from urllib.parse import parse_qs, unquote, urlencode, urlsplit

import httpx
import uvicorn
from starlette.background import BackgroundTask
from starlette.requests import Request
from starlette.responses import Response, StreamingResponse

from app.attachment_layout import inspect_layout

mode = "115-F2"
MIB = 1 << 20
LIMIT = 2048 * MIB
DB: str
origin: str
rt: httpx.AsyncClient
cdn: httpx.AsyncClient


def connect():
    return sqlite3.connect(DB, timeout=1)


def init():
    with connect() as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute(
            "CREATE TABLE IF NOT EXISTS parts(k TEXT PRIMARY KEY,h BLOB,t BLOB,cut INTEGER,used INTEGER,n INTEGER,digest BLOB)"
        )


def cachekey(size, tag):
    return hashlib.sha256(("115/" + str(size) + "/" + tag).encode()).hexdigest()


def save(key, first, last, cluster):
    n = len(first) + len(last)
    if n > LIMIT:
        return False
    cut = len(first)
    if cluster and first[cluster : cluster + 4] == bytes.fromhex("1f43b675"):
        cut = min(cut, ((cluster + 65536 + MIB - 1) // MIB) * MIB)
    digest = hashlib.sha256(first + last).digest()
    with connect() as db:
        db.execute("BEGIN IMMEDIATE")
        db.execute("DELETE FROM parts WHERE k=?", (key,))
        total = db.execute("SELECT coalesce(sum(n),0) FROM parts").fetchone()[0]
        while total + n > LIMIT:
            old, count = db.execute("SELECT k,n FROM parts ORDER BY used LIMIT 1").fetchone()
            db.execute("DELETE FROM parts WHERE k=?", (old,))
            total -= count
        db.execute(
            "INSERT INTO parts VALUES(?,?,?,?,?,?,?)", (key, first, last, cut, time.time_ns(), n, digest)
        )
    return True


def load_cache(key):
    with connect() as db:
        row = db.execute("SELECT h,t,cut,digest FROM parts WHERE k=?", (key,)).fetchone()
        if not row:
            return
        a, b, c, digest = row
        if hashlib.sha256(a + b).digest() != digest:
            db.execute("DELETE FROM parts WHERE k=? AND digest=?", (key, digest))
            return
        db.execute("UPDATE parts SET used=? WHERE k=?", (time.time_ns(), key))
        if (
            c == MIB
            and a.startswith(bytes.fromhex("1a45dfa3"))
            and 0 <= a.find(bytes.fromhex("1f43b675"), 0, 192 * 1024)
        ):
            c = 256 * 1024
        return a, b, c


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
            "prepare",
        )
    }
    print(json.dumps(dict(arm=mode, at_ms=int(time.time() * 1000), **safe)), flush=True)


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


seen = OrderedDict()
pending = {}
bound = OrderedDict()
throttle = OrderedDict()
waiting = {}
active = set()
jobs = set()


def bounded(table, k, v):
    table[k] = v
    table.move_to_end(k)
    if len(table) > (400 if table is following or table is positions else 96):
        table.popitem(last=False)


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


ram = OrderedDict()
fills = set()

slots = asyncio.Semaphore(1)


def addjob(coro):
    task = asyncio.create_task(coro)
    jobs.add(task)
    task.add_done_callback(lambda f: (jobs.discard(f), None if f.cancelled() else f.exception()))


def remember(k, row):
    ram[k] = row
    ram.move_to_end(k)
    while len(ram) > 3:
        ram.popitem(last=False)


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


async def fill(loc, ua, size, tag, k):
    try:
        async with slots:
            async with asyncio.timeout(28):
                first = await fetch(loc, ua, tag, size, 0, 262144)
                layout = inspect_layout(first, size)
                cluster = layout.get("clusterOffset") or layout.get("attachmentEnd")
                length = min(size - 3 * MIB, max(3 * MIB, (cluster or 0) + MIB))
                if length > 12 * MIB:
                    length = 3 * MIB
                first += await fetch(loc, ua, tag, size, len(first), length)
                last = await fetch(loc, ua, tag, size, size - 3 * MIB, size)
                if await asyncio.to_thread(save, k, first, last, cluster):
                    remember(k, await asyncio.to_thread(load_cache, k))
                    log(event="store", size=size, head=len(first), tail=len(last))
    except Exception as ex:
        log(event="fill_skip", reason=type(ex).__name__)
    finally:
        fills.discard(k)


loading = {}


async def disk_read(k):
    if k in loading:
        return await asyncio.shield(loading[k])
    if len(loading) >= 3:
        return

    async def read():
        try:
            row = await asyncio.to_thread(load_cache, k)
            if row:
                remember(k, row)
            return row
        finally:
            loading.pop(k, None)

    loading[k] = asyncio.create_task(read())
    return await asyncio.shield(loading[k])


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
            if k not in ram:
                await disk_read(k)
            bounded(seen, key, (time.monotonic() + 45, size, tag, k))
            log(event="etag", cost=ms(t), hit=k in ram, size=size)
        except Exception as e:
            log(event="check_skip", reason=type(e).__name__)
        finally:
            pending.pop(key, None)

    entry = seen.get(key)
    if not entry or entry[0] <= time.monotonic() + margin:
        if key not in pending:
            if len(pending) >= 4:
                return
            seen.pop(key, None)
            pending[key] = asyncio.create_task(check())
        await asyncio.shield(pending[key])
    entry = seen.get(key)
    if not entry or entry[0] <= time.monotonic():
        return
    _, size, tag, k = entry
    if k in ram:
        ram.move_to_end(k)
        return size, tag, ram[k]
    if play and k in speculative and k in fills:
        await asyncio.wait({speculative[k]}, timeout=0.065)
        if k in ram:
            return size, tag, ram[k]
        return
    if play and k not in fills:
        row = await disk_read(k)
        if row:
            return size, tag, row
    if play and k not in fills and len(fills) < 2:
        fills.add(k)
        addjob(defer_fill(loc, ua, size, tag, k))


# Prefetch only after an eligible detail response and a validated CDN HEAD.


views = OrderedDict()
playing = OrderedDict()
speculative = {}
spent = deque()


def budget(n):
    now = time.monotonic()
    while spent and spent[0][0] <= now - 60:
        spent.popleft()
    if sum(v for _, v in spent) + n > 30 * MIB:
        return False
    spent.append((now, n))
    return True


def interested(identity, item):
    plan = plans.get(identity)
    queued = plan and plan[0] == live_anchor(identity) and item in plan[1]
    return (queued or views.get(identity) == item) and playing.get((identity, item), 0) <= time.monotonic()


async def preload(loc, ua, identity, item, entry, opened):
    expiry, size, tag, k = entry
    try:
        await asyncio.sleep(max(0, opened + 0.45 - time.monotonic()))
        async with slots:
            if time.monotonic() > min(expiry, opened + 8) or not interested(identity, item):
                return
            if k in fills or k in ram or await disk_read(k):
                return
            if k in fills or not interested(identity, item) or not budget(6 * MIB):
                return
            fills.add(k)
            t = time.monotonic()
            log(event="detail_begin", item=item, size=size)
            try:
                async with asyncio.timeout(12):
                    first = await fetch(loc, ua, tag, size, 0, 3 * MIB)
                    layout = inspect_layout(first[:262144], size)
                    cluster = layout.get("clusterOffset") or layout.get("attachmentEnd")
                    length = min(size - 3 * MIB, max(3 * MIB, (cluster or 0) + MIB))
                    if length > 12 * MIB:
                        length = 3 * MIB
                    if length > len(first):
                        if not budget(length - len(first)):
                            return
                        first += await fetch(loc, ua, tag, size, len(first), length)
                    last = await fetch(loc, ua, tag, size, size - 3 * MIB, size)
                    if await asyncio.to_thread(save, k, first, last, cluster):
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
                fills.discard(k)
    except Exception as exc:
        log(event="detail_skip", item=item, reason=type(exc).__name__)
    finally:
        speculative.pop(k, None)


async def validate(loc, ua, identity, item, why, opened, src):
    hit = await resolve(loc, ua, identity, False, 15)
    entry = seen.get((identity, hashlib.sha256(loc.encode()).digest()))
    if entry and entry[0] > time.monotonic():
        bounded(recent_keys, (identity, item, mid(src)), (time.monotonic() + 1800, entry[3]))
        bounded(link_state, (identity, item, mid(src)), (identity, hashlib.sha256(loc.encode()).digest()))
        if hit:
            log(event="already_cached", item=item)
            stamp = ticks.get((identity, item, version(src)), 0)
            if not mp4(hit[2]) or "senplayer" not in ua.lower():
                return
            if stamp and why == "stop":
                await prepare_range(loc, ua, item, hit, stamp, why=why)
            elif stamp and len(jobs) < 8 and item not in pending_stop:
                addjob(prepare_range(loc, ua, item, hit, stamp, why=why, epoch=generation.get(item, 0)))
    if (
        hit
        or why not in ("detail", "series", "next")
        or "senplayer" not in ua.lower()
        or not interested(identity, item)
    ):
        return
    if not entry or len(speculative) >= 2:
        return
    k = entry[3]
    if k in speculative or k in fills or k in ram:
        return
    speculative[k] = asyncio.create_task(preload(loc, ua, identity, item, entry, opened))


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


series_tasks = set()
series_last = OrderedDict()
following = OrderedDict()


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


def boxes(data):
    i = 0
    while i < len(data):
        n, name = struct.unpack_from(">I4s", data, i)
        if n < 8 or n > len(data) - i:
            raise ValueError()
        yield name, memoryview(data)[i + 8 : i + n]
        i += n


def u(data, i):
    return struct.unpack_from(">I", data, i)[0]


def samples(table, fmt):
    if u(table, 4) > 250000:
        raise ValueError()
    if u(table, 4) * struct.calcsize(fmt) != len(table) - 8:
        raise ValueError()
    return list(struct.iter_unpack(fmt, table[8:]))


def mp4(row):
    return row[0][4:8] == b"ftyp"


def index_bytes(head, tail):
    for block in (tail, head):
        i = block.find(b"moov")
        if i >= 4:
            length = u(block, i - 4)
            if 8 < length <= len(block) - i + 4:
                return block[i - 4 : i - 4 + length]
    raise ValueError("incomplete moov")


def keys(tail):
    moov = dict(boxes(tail))[b"moov"]
    for name, track in boxes(moov):
        if name != b"trak":
            continue
        md = dict(boxes(dict(boxes(track))[b"mdia"]))
        if md[b"hdlr"][8:12] != b"vide":
            continue
        hd = md[b"mdhd"]
        scale = u(hd, 12 if hd[0] == 0 else 20)
        st = dict(boxes(dict(boxes(md[b"minf"]))[b"stbl"]))
        sync = {x - 1 for (x,) in samples(st[b"stss"], ">I")}
        timing = iter(samples(st[b"stts"], ">II"))
        counts = samples(st[b"stsc"], ">III")
        offsets = samples(st[b"stco"], ">I")
        sizes = st[b"stsz"]
        if u(sizes, 8) > 500000:
            raise ValueError()
        out = []
        idx = sample = ts = left = 0
        for chunk, (pos,) in enumerate(offsets, 1):
            if idx + 1 < len(counts) and chunk == counts[idx + 1][0]:
                idx += 1
            count = counts[idx][1]
            if sample + count > u(sizes, 8):
                raise ValueError()
            for _ in range(count):
                if not left:
                    left, step = next(timing)
                if sample in sync:
                    out.append((ts / scale, pos))
                pos += u(sizes, 4) or u(sizes, 12 + sample * 4)
                sample += 1
                ts += step
                left -= 1
        if sample != u(sizes, 8) or len(out) != len(sync):
            raise ValueError()
        return out
    raise ValueError()


def version(src):
    return hashlib.sha256(mid(src).encode()).hexdigest()[:20]


ticks = OrderedDict()
ranges = OrderedDict()
serial = asyncio.Lock()
# Only a recent, authorized stream can drive progress-based work.
sessions = OrderedDict()
refresh_due = OrderedDict()
link_state = OrderedDict()
last_stop = OrderedDict()


def session_id(s):
    return hashlib.sha256(str(s).encode()).digest()


def link_ready(key, margin=0):
    ref = link_state.get(key)
    entry = seen.get(ref)
    return bool(entry and entry[0] > time.monotonic() + margin and entry[3] in ram)


async def covered(key):
    identity, item, src = key
    stamp = ticks.get((identity, item, version(src)), 0)
    if not stamp:
        return True
    entry = seen.get(link_state.get(key))
    if not entry or entry[3] not in ram:
        return False
    ck = entry[3]
    head, tail, *_ = ram[ck]
    if not mp4(ram[ck]):
        return True
    try:
        pos = await asyncio.to_thread(lambda: predicted(index_bytes(head, tail), stamp))
    except Exception:
        return False
    return pos is not None and (
        pos < len(head) or any(a <= pos < a + len(data) - 262144 for a, data in ranges.get(ck, []))
    )


def record_session(identity, item, src, session):
    key = (identity, item)
    stamp = session_id(session)
    old = sessions.get(key)
    if not old or old[:2] != (src, stamp):
        bounded(refresh_due, key, time.monotonic() + 30)
    bounded(sessions, key, (src, stamp, time.monotonic() + 7200))


COOLDOWN = 5.0
WINDOW = 60.0
BLOCK = 4 * MIB
ALLOWANCE = 8 * MIB


ledger = defaultdict(deque)
generation = OrderedDict()
pending_stop = {}
current_key = OrderedDict()
clock = time.monotonic


def wait_for_budget(item, n=BLOCK):
    now = clock()
    if len(ledger) > 96:
        for old, charges in list(ledger.items()):
            if not charges or charges[-1][0] + WINDOW <= now:
                ledger.pop(old, None)
    history = ledger[item]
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
    g = generation.get(item, 0) + 1
    bounded(generation, item, g)
    old = pending_stop.pop(item, None)
    if old:
        old.cancel()
    if len(pending_stop) >= 8:
        return
    if not 0 < stamp < 86400 * 10000000:
        ticks.pop((identity, item, version(src)), None)
        return
    bounded(ticks, (identity, item, version(src)), stamp)
    bounded(last_stop, (identity, item, version(src)), time.monotonic() + WINDOW + 15)
    log(event="stop_plan", item=item, seconds=round(stamp / 1e7, 2), generation=g)

    async def latest():
        try:
            await asyncio.sleep(0.2)
            while generation.get(item, 0) == g:
                if (identity, item) in sessions:
                    return
                if link_ready(key, 15) and await covered(key):
                    log(event="resume_reuse", item=item, when="stop")
                    return
                delay = wait_for_budget(item)
                if delay > 0:
                    log(event="resume_delay", item=item, seconds=round(delay, 2), generation=g)
                    await asyncio.sleep(delay)
                    continue
                if generation.get(item, 0) != g:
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
            if pending_stop.get(item) is asyncio.current_task():
                pending_stop.pop(item, None)

    task = asyncio.create_task(latest())
    pending_stop[item] = task
    jobs.add(task)
    task.add_done_callback(jobs.discard)


def report(identity, item, body, kind, stamp, ua, headers, q):
    if "senplayer" not in ua.lower():
        return
    slot = (identity, item)
    current = sessions.get(slot)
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
        sessions.pop(slot, None)
        playing.pop(slot, None)
        replace_stop(key, stamp, ua, warm_headers(headers), {k: v for k, v in q.items() if k == "api_key"})
    elif kind == "progress" and now >= refresh_due.get(slot, 0):
        bounded(refresh_due, slot, now + 30)
        a = (now, item, src)
        targets = pick_following(identity, a)
        if not targets:
            return
        bounded(anchors, identity, a)
        schedule(identity, a, targets, ua, headers, q)


def rank(eps):
    recent = sorted((e for e in eps if e[3] and e[6] and (e[4] or e[5])), key=lambda e: e[6], reverse=True)
    if not recent:
        partial = [e for e in eps if e[5] and not e[4]]
        if partial:
            return partial[:2]
        adjacent = [
            b
            for a, b in zip(eps, eps[1:])
            if a[4] and not b[4] and b[3] and a[0] == b[0] and b[1] == a[1] + 1
        ]
        return adjacent if len(adjacent) == 1 else []
    a = recent[0]
    targets = [a] if a[5] else []
    for e in recent:
        if e[5] and e not in targets:
            targets.append(e)
    for e in eps:
        if e[0] == a[0] and a[1] < e[1] <= a[1] + 2 and e[3] and not e[4] and e not in targets:
            targets.append(e)
    return targets[:2]


def predicted(tail, stamp):
    pts = keys(tail)
    ix = bisect.bisect_right(pts, (stamp / 10000000, float("inf"))) - 1
    if ix < 0:
        return
    return pts[ix][1]


async def prepare_range(loc, ua, item, hit, stamp, why="progress", epoch=None):
    size, tag, row = hit
    if not mp4(row) or serial.locked() and why != "stop":
        return
    k = cachekey(size, tag)
    try:
        epoch = generation.get(item, 0) if epoch is None else epoch
        pos = await asyncio.to_thread(lambda: predicted(index_bytes(row[0], row[1]), stamp))
        if not pos or pos < len(row[0]) or pos >= size - len(row[1]):
            return
        async with serial:
            if generation.get(item, 0) != epoch or (item in pending_stop and why != "stop"):
                return
            if any(a <= pos < a + len(buf) - 262144 for a, buf in ranges.get(k, [])):
                log(event="resume_reuse", item=item, when=why)
                return
            lo = max(len(row[0]), pos - 262144)
            hi = min(lo + BLOCK, size - len(row[1]))
            if hi <= lo:
                return
            wait = wait_for_budget(item, hi - lo)
            if wait:
                log(event="resume_limited", item=item, seconds=round(wait, 2))
                return
            # Charge even cancelled/failed reads. Swap only after the complete 206 passes validation.
            ledger[item].append((clock(), hi - lo))
            t = time.monotonic()
            blob = await fetch(loc, ua, tag, size, lo, hi)
            if epoch != generation.get(item, 0):
                return
            previous = current_key.get(item)
            ranges[k] = [(lo, blob)]
            ranges.move_to_end(k)
            while len(ranges) > 8:
                ranges.popitem(last=False)
            bounded(current_key, item, k)
            if previous and previous != k:
                ranges.pop(previous, None)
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


def resume_response(hit, start, end, ctx):
    size, tag, row = hit
    for lo, blob in ranges.get(cachekey(size, tag), []):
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
            (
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


def has_cached(k):
    with connect() as db:
        return db.execute("SELECT 1 FROM parts WHERE k=?", (k,)).fetchone() is not None


async def episode_warm(e, identity, ua, headers, q, why):
    _, _, item, pair, *_ = e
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
    if k in active:
        return
    bounded(throttle, k, now + 15)
    if why != "next":
        bounded(views, identity, item)
    d = dict(label="115", ext=ext, opened=now)
    bounded(bound, k, (d, now + 180))
    active.add(k)
    try:
        log(event="episode_pick", when=why, item=item, season=e[0], episode=e[1])
        await asyncio.wait_for(warm(item, src, identity, ua, d, headers, q, why), 3)
    finally:
        active.discard(k)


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
        log(event="series_list", item=series, count=len(eps), eligible=sum(bool(e[3]) for e in eps))
        if not eps:
            return
        targets = register_series(identity, series, eps)
        a = live_anchor(identity)
        if a and targets is not None:
            schedule(identity, a, targets, ua, headers, q)
            return
        if views.get(identity) != series or (a and time.monotonic() - a[0] < 5):
            return
        for e in eps:
            if e[3]:
                tk = identity, e[2], version(e[3][0])
                if last_stop.get(tk, 0) < time.monotonic():
                    bounded(ticks, tk, e[5])
        picks = rank(eps)
        log(event="rank", episodes=[e[1] for e in picks], resume=[bool(e[5]) for e in picks])
        for e in picks:
            if not e[3]:
                continue
            if playing.get((identity, e[2]), 0) > time.monotonic():
                continue
            await episode_warm(e, identity, ua, headers, q, "series")
    except Exception as exc:
        log(event="series_skip", reason=type(exc).__name__)
    finally:
        series_tasks.discard((identity, series))


def on_metadata(payload, item, identity, ua, headers, q, why, path):
    if why != "detail" or payload.get("Type") != "Series" or "senplayer" not in ua.lower():
        observe(payload, item, identity, ua, headers, q, why)
        if payload.get("Type") == "Episode":
            parent = str(payload.get("SeriesId", ""))
            season, num = payload.get("ParentIndexNumber"), payload.get("IndexNumber")
            sources = payload.get("MediaSources") or []
            pair = eligible_source(sources[0]) if len(sources) == 1 else None
            if pair and parent.isdigit() and all(type(x) == int and x > 0 for x in (season, num)):
                bounded(positions, (identity, item, mid(pair[0])), (parent, season, num))
        return
    m = re.search(r"(?i)/users/([a-z0-9_-]{1,80})/items/", path)
    user = m[1] if m else q.get("userid", "")
    key = (identity, item)
    tmdb = str((payload.get("ProviderIds") or {}).get("Tmdb", ""))
    if re.fullmatch("[1-9][0-9]{0,11}", tmdb):
        bounded(series_ids, key, tmdb)
    if not re.fullmatch("[a-zA-Z0-9_-]{1,80}", user) or key in series_tasks or len(series_tasks) >= 2:
        return
    if series_last.get(key, 0) > time.monotonic():
        return
    bounded(series_last, key, time.monotonic() + 25)
    bounded(views, identity, item)
    series_tasks.add(key)
    addjob(series_lookup(item, user, identity, ua, warm_headers(headers), q))


# Keep actual playback separate from page navigation. No URLs or auth in maps.
anchors = OrderedDict()
plans = OrderedDict()
series_ids = OrderedDict()
positions = OrderedDict()
recent_keys = OrderedDict()


def live_anchor(identity):
    a = anchors.get(identity)
    return a if a and time.monotonic() - a[0] < 30 else None


def next_rows(eps):
    unique = {}
    for e in eps:
        key = e[:2]
        unique[key] = None if key in unique else e
    for a in eps:
        if not a[3] or not unique[a[:2]]:
            continue
        targets = []
        for offset in (1, 2):
            b = unique.get((a[0], a[1] + offset))
            if not b:
                break
            if b[3] and not b[4]:
                targets.append(b)
        yield a, tuple(targets)


def pick_following(identity, a):
    _, item, src = a
    match = following.get((identity, item, src))
    if match and match[0] > time.monotonic():
        return match[1]
    return None


async def play_queue(identity, a, targets, ua, headers, q):
    await asyncio.sleep(max(0, a[0] + 1.2 - time.monotonic()))
    for ep in targets:
        if live_anchor(identity) != a:
            return
        if playing.get((identity, ep[2]), 0) > time.monotonic():
            continue
        try:
            await episode_warm(ep, identity, ua, headers, q, "next")
        except Exception as exc:
            log(event="next_skip", item=ep[2], reason=type(exc).__name__)


def schedule(identity, a, targets, ua, headers, q):
    if not targets or live_anchor(identity) != a:
        return
    if plans.get(identity, (None,))[0] == a:
        return
    bounded(plans, identity, (a, tuple(e[2] for e in targets)))
    log(event="next_plan", item=a[1], episodes=[e[1] for e in targets])
    addjob(play_queue(identity, a, targets, ua, warm_headers(headers), q))


def register_series(identity, series, eps):
    a = live_anchor(identity)
    ref = positions.get((identity, a[1], a[2])) if a else None
    links = list(next_rows(eps))
    for e, targets in links:
        k = (identity, e[2], mid(e[3][0]))
        bounded(following, k, (time.monotonic() + 1800, targets))
        bounded(positions, k, (series, e[0], e[1]))
    if not a:
        return None
    # Prefer exact episode + media source. A different parent is only
    # interchangeable with a verified series TMDB id and season/episode.
    for e, targets in links:
        if e[2] == a[1] and mid(e[3][0]) == a[2]:
            return targets
    if ref:
        old, season, num = ref
        tmdb = series_ids.get((identity, series))
        if tmdb and tmdb == series_ids.get((identity, old)):
            for e, targets in links:
                if e[:2] == (season, num):
                    return targets
    return None


def on_start(identity, item, src, ua, headers, q):
    if not src or "senplayer" not in ua.lower():
        return
    a = live_anchor(identity)
    if a and a[1:] == (item, src):
        return
    a = (time.monotonic(), item, src)
    bounded(anchors, identity, a)
    targets = pick_following(identity, a)
    if targets is None:
        log(event="await_series", item=item)
    else:
        schedule(identity, a, targets, ua, headers, q)


def observe(payload, item, identity, ua, headers, q, why):
    if why == "detail":
        bounded(views, identity, item)
    for source in payload.get("MediaSources") or []:
        pair = eligible_source(source)
        if not pair:
            continue
        src, ext = pair
        d = {"opened": time.monotonic(), "label": "115", "ext": ext}
        key = (identity, item, mid(src))
        bounded(bound, key, (d, time.monotonic() + 180))
        stamp = (payload.get("UserData") or {}).get("PlaybackPositionTicks")
        if (
            type(stamp) == int
            and (stamp > 0 or why == "detail" and stamp == 0)
            and last_stop.get((identity, item, version(src)), 0) < time.monotonic()
        ):
            bounded(ticks, (identity, item, version(src)), stamp)
        log(event="matched", clip=d["label"], item=item, when=why)
        if why == "info" and len(payload["MediaSources"]) == 1 and key in waiting:
            waiting[key].set()
        if (
            len(payload["MediaSources"]) > 2
            or key in active
            or link_ready(key, 10)
            or throttle.get(key, 0) > time.monotonic() + 13
            or len(jobs) >= 6
        ):
            continue
        bounded(throttle, key, time.monotonic() + 15)
        gate = None
        if why == "detail" and len(payload["MediaSources"]) == 2 and jobs:
            gate = waiting[key] = asyncio.Event()

        async def preflight(src=src, d=d, key=key, gate=gate):
            try:
                # Let an immediate authorized GET take over before dispatching a speculative HEAD.
                await asyncio.sleep(0.055 if len(payload["MediaSources"]) > 1 else 0)
                if gate:
                    try:
                        await asyncio.wait_for(gate.wait(), 0.85)
                    except asyncio.TimeoutError:
                        pass
                    if waiting.pop(key, None) is not gate:
                        return
                active.add(key)
                await asyncio.wait_for(warm(item, src, identity, ua, d, headers, q, why), 3)
            finally:
                active.discard(key)
                waiting.pop(key, None)

        job = asyncio.create_task(preflight())
        jobs.add(job)
        job.add_done_callback(lambda f: (jobs.discard(f), None if f.cancelled() else f.exception()))


inflight = {}


async def dispatch(request, can_join, ctx):
    async def send():
        return await rt.send(request, stream=True, follow_redirects=False)

    if not can_join:
        return await send()
    # Exact request including forwarded address, auth, session, Range and all validators.
    key = hashlib.sha256(repr((request.method, str(request.url), request.headers.raw)).encode()).digest()
    existing = inflight.get(key)
    if existing is not None:
        location = await asyncio.shield(existing)
        if location:
            ctx["joined"] = True
            return httpx.Response(302, headers={"Location": location}, content=b"")
        return await send()
    if len(inflight) >= 32:
        return await send()
    result = inflight[key] = asyncio.get_running_loop().create_future()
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
        inflight.pop(key, None)
        result.set_result(loc)


async def serve(loc, ua, start, stop, t, ctx, identity, session, mime):
    if not signed(loc):
        return
    now = time.monotonic()
    if start == 0 and len(jobs) < 8:
        task = asyncio.create_task(resolve(loc, ua, identity, True))
        jobs.add(task)
        task.add_done_callback(lambda f: (jobs.discard(f), None if f.cancelled() else f.exception()))
        known = (identity, hashlib.sha256(loc.encode()).digest())
        ready = seen.get(known)
        ctx["verified_early"] = bool(ready and ready[0] > now)
        # Bound total wait, including RT time. Join one HEAD for the exact same redirect.
        recent = recent_keys.get((identity, ctx.get("item"), ctx.get("src")))
        expected = recent and recent[0] > now and recent[1] in ram
        deadline = 0.185 if (ctx.get("preparing") or expected or known in pending) else 0.080
        timeout = 0.020 if ctx["verified_early"] else max(0.003, deadline - (now - t))
        ctx["head_budget_ms"] = round(timeout * 1000)
        result = await asyncio.wait_for(asyncio.shield(task), timeout)
    else:
        if (identity, hashlib.sha256(loc.encode()).digest()) not in seen:
            return
        result = await asyncio.wait_for(resolve(loc, ua, identity, False), 0.06)
    if not result:
        return
    size, tag, row = result
    if not start and ctx.get("src"):
        ref = identity, ctx["item"], ctx["src"]
        bounded(recent_keys, ref, (time.monotonic() + 1800, cachekey(size, tag)))
        bounded(link_state, ref, (identity, hashlib.sha256(loc.encode()).digest()))
    first, last, cut = row
    local_mp4 = bool(
        mime == "video/mp4"
        and session
        and ctx.get("bound_version")
        and "senplayer" in ua.lower()
        and mp4(row)
    )
    if local_mp4 and start == 0 and len(jobs) < 8:
        item = ctx["item"]
        stamp = ticks.get((identity, item, ctx["bound_version"]), 0)
        if stamp and item not in pending_stop:
            addjob(prepare_range(loc, ua, item, result, stamp, epoch=generation.get(item, 0)))
    end = min(stop, size - 1)
    if start > end:
        return
    if start < len(first):
        aligned = bool(
            not start and end == size - 1 and session and "senplayer" in ua.lower() and cut < len(first)
        )
        limit = 262144 if local_mp4 and start == 0 and end == size - 1 else cut if aligned else len(first)
        b = memoryview(first)[start : min(limit, end + 1)]
    elif start >= size - len(last):
        aligned = False
        b = memoryview(last)[start + len(last) - size : end + 1 + len(last) - size]
    elif local_mp4:
        return resume_response(result, start, end, ctx)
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
    if scope["type"] != "http":
        return
    req = Request(scope, receive)
    ip = req.headers.get("x-real-ip") or "local"
    t = time.monotonic()
    path = req.url.path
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
        + raw.decode("ascii")
        + ("?" + scope["query_string"].decode("ascii") if scope["query_string"] else "")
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
                    bounded(ticks, (identity, item, version(q["mediasourceid"])), stamp)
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
        clip, expiry = bound.get((identity, media[1], mid(q.get("mediasourceid", ""))), (None, 0))
        if not int(match[1]):
            if clip and expiry > time.monotonic():
                bounded(playing, (identity, media[1]), time.monotonic() + 25)
            selected = (identity, media[1], mid(q.get("mediasourceid", "")))
            gate = waiting.pop(selected, None)
            if gate:
                gate.set()
            if selected in active and "senplayer" in ua.lower():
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
            bounded(playing, (identity, media[1]), time.monotonic() + 25)
        src = mid(q.get("mediasourceid", ""))
        d, deadline = bound.get((identity, media[1], src), (None, 0))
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
                        if d and media[2].lower() == "mp4" and "senplayer" in ua.lower():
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
    DB = sys.argv[2]
    init()
    rt, cdn = client(), client()
    log(event="ready")
    uvicorn.run(
        proxy,
        uds=sys.argv[1],
        access_log=False,
        proxy_headers=False,
        ws="none",
        lifespan="off",
        log_config=None,
    )
