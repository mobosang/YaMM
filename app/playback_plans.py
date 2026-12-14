"""Local MKV proofs. All writes use the caller's playback-cache transaction."""
import hashlib
import json
import time
from typing import NamedTuple

from .attachment_layout import HEAD, MAX_SPANS, MIB, SPAN_LIMIT, TAIL, LayoutInfo
from .mkv_p2 import Analysis, void_header


class VerifiedPlan(NamedTuple):
    prefix: bytes
    cluster: int
    total: int
    checksum: str

    def header_value(self):
        """Private X-YaMM-P2 wire format consumed by the Go router."""
        return f'{self.total}:{self.cluster}:{self.checksum}'


def observe(db, key, info: LayoutInfo):
    """A verified fallback outranks header hints, but never a live P2 plan."""
    verified_fallback = (info.get('state') == 'original' and
                         info.get('reason') in ('low_gain', 'large_prefix', 'capacity'))
    db.execute("""INSERT INTO media_analysis VALUES(?,?) ON CONFLICT(key) DO UPDATE SET
        document=excluded.document
        WHERE CASE
            WHEN EXISTS (SELECT 1 FROM p2_plans WHERE key=excluded.key) THEN 0
            WHEN ? THEN 1
            WHEN json_extract(document,'$.state')='ready' THEN 0
            WHEN json_extract(document,'$.attachmentBytes') IS NULL THEN 1
            WHEN json_extract(document,'$.state')='unverified' OR json_extract(document,'$.reason')='small'
                THEN json_array_length(excluded.document,'$.attachments') >
                     coalesce(json_array_length(document,'$.attachments'),0)
            ELSE 0
        END""", (key, json.dumps(info), verified_fallback))


def _spans(db, key):
    return db.execute('SELECT start,length(data) FROM spans WHERE key=? ORDER BY start', (key,)).fetchall()


def _gaps(existing, pos, end):
    for offset, length in existing:
        if offset >= end or pos >= end:
            break
        if offset > pos:
            yield pos, offset
        pos = max(pos, offset + length)
    if pos < end:
        yield pos, end


def has_cached_pair(db, key, cluster, size):
    """A later partial probe must not downgrade a complete pair to a generic tail."""
    row = db.execute("""SELECT json_extract(document,'$.cuesOffset') FROM media_analysis
                        WHERE key=? AND json_valid(document)""", (key,)).fetchone()
    if not row or type(row[0]) is not int or not cluster + MIB <= row[0] < size:
        return False
    spans = _spans(db, key)
    return not any(_gaps(spans, cluster, cluster + MIB)) and not any(_gaps(spans, row[0], size))


def _fit_windows(existing, result: Analysis, size, budget):
    """Plan changes without touching the database. Try the pair, then prefix alone."""
    first = result.info['clusterOffset']
    cues = result.info.get('cuesOffset', size)
    tail_floor = max(HEAD, size - TAIL)
    stored = sum(n for _, n in existing)

    def fit(missing):
        used = stored + sum(len(block) for _, block in missing)
        count = len(existing) + len(missing)
        discard = []
        for offset, length in existing:
            if used <= budget and count <= MAX_SPANS:
                break
            # Preserve entire spans and their ETags even for partial overlaps.
            end = offset + length
            if offset < tail_floor or end > cues or (offset < first + MIB and end > first):
                continue
            discard.append(offset)
            used -= length
            count -= 1
        if used <= budget and count <= MAX_SPANS:
            return discard, missing

    windows = result.playback_windows(size)
    if windows:
        missing = [(lo, data[lo-start:hi-start]) for start, data in windows
                   for lo, hi in _gaps(existing, start, start + len(data))]
        pair = fit(missing)
        if pair is not None:
            return pair
    return fit([])


def _include_optional(existing, discard, missing, optional, budget):
    """New probe ranges may use spare room, never replace existing or verified bytes."""
    # Only the probe's original raw ranges have a CDN validator.
    additions = [(start, block, '') for start, block in missing]
    if not optional:
        return additions
    occupied = [(start, start+n) for start, n in existing if start not in discard]
    occupied.extend((start, start+len(block)) for start, block in missing)
    remaining = budget - sum(end-start for start, end in occupied)
    for start, block, tag in optional:
        if len(occupied) >= MAX_SPANS:
            break
        end = start + len(block)
        if len(block) > remaining or any(start < hi and end > lo for lo, hi in occupied):
            continue
        additions.append((start, block, tag))
        occupied.append((start, end))
        remaining -= len(block)
    return additions


def save(db, key, size, result: Analysis, capacity, *, optional=()) -> LayoutInfo | None:
    info, prefix = result.info, result.prefix
    if prefix is None:
        observe(db, key, info)
        return info
    off, cluster = info['attachmentOffset'], info['clusterOffset']
    if not (info.get('format') == 'MKV' and info.get('state') == 'ready'
            and 0 < off <= HEAD and off < len(prefix) <= 2*MIB and len(prefix)+2*MIB <= cluster < size):
        return
    existing = _spans(db, key)
    budget = min(SPAN_LIMIT, capacity - len(prefix)) if capacity else SPAN_LIMIT
    fit = _fit_windows(existing, result, size, budget)
    if fit is None:
        info = dict(info, state='original', reason='capacity')
        observe(db, key, info)
        return info
    discard, missing = fit
    additions = _include_optional(existing, discard, missing, optional, budget)
    pack = prefix[off:]
    digest = hashlib.sha256(pack).hexdigest()
    checksum = hashlib.sha256(prefix).hexdigest()
    now = time.time()
    db.execute('DELETE FROM p2_plans WHERE key=?', (key,))
    db.execute('INSERT OR IGNORE INTO p2_packs VALUES(?,?)', (digest, pack))
    db.execute('INSERT INTO p2_plans VALUES(?,?,?,?,?,?)', (key, prefix[:off], digest, cluster, checksum, now))
    db.executemany('DELETE FROM spans WHERE key=? AND start=?', ((key, offset) for offset in discard))
    db.executemany('INSERT INTO spans VALUES(?,?,?,?,?,?)',
                   ((key, offset, block, hashlib.sha256(block).digest(), tag, now)
                    for offset, block, tag in additions))
    db.execute('INSERT OR REPLACE INTO media_analysis VALUES(?,?)', (key, json.dumps(info, separators=(',', ':'))))
    return info


def load(db, key, size):
    row = db.execute('''SELECT header,data,cluster,checksum FROM p2_plans
        JOIN p2_packs ON digest=pack WHERE key=? AND length(header)+length(data)<=?''',
                     (key, 2*MIB)).fetchone()
    if not row:
        return
    header, pack, cluster, checksum = row
    prefix = header + pack
    if (0 < len(header) <= HEAD and len(prefix)+2*MIB <= cluster < size
            and prefix[-5:] == void_header(cluster-len(prefix))
            and hashlib.sha256(prefix).hexdigest() == checksum):
        return VerifiedPlan(prefix, cluster, size, checksum)


def analyses(db, keys):
    """Fetch the visible page in one query, without reading prefixes or font data."""
    if not keys:
        return {}
    rows = db.execute('''SELECT m.key,m.document,p.key FROM media_analysis m
        LEFT JOIN p2_plans p USING(key) WHERE m.key IN (''' + ','.join('?' * len(keys)) + ')', keys)
    items = {}
    for key, document, plan in rows:
        try:
            info = json.loads(document)
        except (ValueError, TypeError):
            continue
        if not isinstance(info, dict):
            continue
        if info.get('state') == 'ready' and not plan:
            info.update(state='original', reason='evicted')
        items[key] = info
    return items
