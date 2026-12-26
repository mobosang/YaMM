"""Durable OneMedia work for already published STRMs. One reader, no in-memory backlog."""
import asyncio
import json
import logging
import sqlite3
import time
from contextlib import suppress
from pathlib import PurePosixPath

from .cd2 import DirectoryTooLarge, DriveError, cd2_read_lane
from .organizer_metrics import detail_work
from .organizer_recovery import handoff_entry
from .guangya_reader import NativeArchiveReader
from .organizer_rules import Review
from .playback_ranges import ProbeSource
from .strm import PROBE_RETRY_DELAYS
from .strm_playback import PlaybackTarget

log = logging.getLogger(__name__)
PROBE_BATCH = 4
QUEUE_WINDOW = 16
SNAPSHOT_SECONDS = 20


def foreground_busy(strm):
    if strm.preview_progress or (strm.scan_progress and strm.scan_progress.manual):
        return True
    play = strm.playback
    # Background reads have their own low-priority admission. Normal native
    # pacing between organizer requests must not look like active playback.
    return bool(play and (play.playback_busy(3) or (play.probes and (play.probes.active or play.probes.pending))))


def next_batch(strm):
    rows = strm.store.rows("""SELECT i.plan_id,i.source,i.fingerprint,i.om_hash,i.updated,i.artifacts,
            i.probe_result,i.probe_status,i.probe_due,i.notice_type,i.om_status,
            p.settings,p.push_epoch,p.source_identity FROM strm_items i JOIN strm_plans p ON i.plan_id=p.id
            WHERE i.state='done' AND i.probe_due IS NOT NULL AND i.probe_due<=?
            ORDER BY i.probe_due,i.plan_id LIMIT ?""", (time.time(), QUEUE_WINDOW))
    if not rows:
        return []
    first = rows[0]
    config = json.loads(first['settings'])
    parent = first['source'].rpartition('/')[0]
    # Only consecutive siblings share validation. Commit one copy before
    # admitting another path with the same hash, so it can hit the OM cache.
    batch, hashes = [], set()
    for item in rows:
        if (item['plan_id'] != first['plan_id'] or item['source'].rpartition('/')[0] != parent
                or item['om_hash'] and item['om_hash'] in hashes):
            break
        hashes.add(item['om_hash'])
        item['settings'] = config
        batch.append(item)
    return batch


def current(strm, item):
    return bool(strm.store.rows("""SELECT 1 FROM strm_items i JOIN strm_plans p ON i.plan_id=p.id
            WHERE i.plan_id=? AND i.source=? AND i.state='done' AND i.probe_due=? AND i.updated=?
            AND i.fingerprint=? AND i.om_hash=? AND i.artifacts=? AND p.push_epoch=? AND p.source_identity=?""",
            (item['plan_id'], item['source'], item['probe_due'], item['updated'], item['fingerprint'],
             item['om_hash'], item['artifacts'], item['push_epoch'], item['source_identity']))) and (
        strm.plan(item['plan_id']) == item['settings'])


def reschedule(strm, item, result=None):
    """Contention yields without consuming an attempt. Network failures use the normal bounded retry policy."""
    if not current(strm, item):
        return
    if result is None:
        strm.store.execute('UPDATE strm_items SET probe_due=? WHERE plan_id=? AND source=?',
                           (time.time() + 2, item['plan_id'], item['source']))
        return
    state = result['state']
    due = None
    if strm.transient_probe(result):
        attempts = json.loads(item['probe_result'] or '{}').get('attempts', 0)
        result = dict(result, attempts=attempts + 1)
        if attempts < len(PROBE_RETRY_DELAYS):
            state = 'retry'
            due = result['retry_at'] = time.time() + PROBE_RETRY_DELAYS[attempts]
    strm.store.execute("""UPDATE strm_items SET probe_status=?,probe_result=?,probe_bytes=?,probe_due=?,
        probe_key=CASE WHEN ? IN ('stale','unowned') THEN '' ELSE probe_key END,
        notice_status=CASE WHEN ? IS NULL AND notice_status='等待媒体信息'
                           THEN '缺少有效媒体流 JSON，已跳过' ELSE notice_status END
        WHERE plan_id=? AND source=?""",
        (state, json.dumps(result), result.get('bytes'), due, state, due, item['plan_id'], item['source']))


async def snapshot(drive, items):
    if len(items) < 2:
        return {}
    parent = items[0]['source'].rpartition('/')[0]
    paths = {item['source'] for item in items}
    try:
        entries = await drive.children(parent, refresh=True, limit=2000)
    except DirectoryTooLarge:
        return None
    except DriveError as exc:
        if exc.grpc_code != 'NOT_FOUND':
            raise
        return None
    # Missing or ambiguous names require individual lookups.
    found = {}
    for entry in entries:
        if entry.path in paths:
            found[entry.path] = None if entry.path in found else entry
    return found


async def verified_entry(strm, drive, item, listing):
    path = item['source']
    entry = (listing and listing.get(path)) or await drive.stat(path)
    root_id, account = json.loads(item['source_identity'])
    if isinstance(drive, NativeArchiveReader) and (drive.root.id != root_id or drive.root.account != account):
        return None
    if entry is None and not isinstance(drive, NativeArchiveReader) and (not listing or path not in listing):
        # Both before OneMedia and after reading, require a new live receipt.
        # A conflicting CD2 entry or ambiguous listing must not be overridden.
        config = item['settings']
        entry = await handoff_entry(strm.store, drive, config['profile_id'], path, config['source'],
                                    root_id=root_id)
    if (entry and not entry.directory and entry.path == path and (not account or entry.account == account)
            and list(entry.fingerprint) == json.loads(item['fingerprint'])
            and (list(entry.optical_hash) if entry.optical_hash else None) == (
                json.loads(item['om_hash']) if item['om_hash'] else None)):
        return entry


def live(strm, item, profile):
    pointer = (item['plan_id'], PurePosixPath(item['source']).with_suffix('.strm'))
    return (strm.active_export != pointer and current(strm, item)
            and profile == strm.organizer.config(item['settings']['profile_id']))


async def read_target(strm, drive, item, profile, listing):
    source = ProbeSource.from_item(item)
    config = item['settings']
    if (not config.get('probe') or config.get('mode') not in ('push', 'poll')
            or not source.path.startswith(config['source'].rstrip('/') + '/')):
        return reschedule(strm, item, {'state': 'stale'})
    if not live(strm, item, profile):
        return reschedule(strm, item)
    entry = await verified_entry(strm, drive, item, listing)
    if not entry:
        return reschedule(strm, item, {'state': 'stale'})
    if not live(strm, item, profile) or foreground_busy(strm):
        return reschedule(strm, item)
    target = PlaybackTarget(strm, source, entry, item, automatic=True)
    # The foreground has already tried the remote OM. Recheck older work
    # (including retries), while always accepting a new local cache hit.
    recheck = item['probe_status'] == 'retry' or time.time() - item['updated'] >= 60
    if not target.check_sidecar() or not await target.prepare(check_remote=recheck):
        return reschedule(strm, item, {'state': 'unowned'})
    if not live(strm, item, profile) or foreground_busy(strm):
        return reschedule(strm, item)
    if not target.ensure_manifest():
        return reschedule(strm, item, {'state': 'unavailable'})
    if target.needs_probe and (failure := await target.probe_media(drive, entry, [])):
        record_native(drive, 'extract_error')
        result = target.probe.metadata
        if not result or result.get('state') == 'ok':
            result = {'state': failure, 'bytes': result.get('bytes')}
        return reschedule(strm, item, result)
    return target


async def publish(strm, drive, target, profile, listing):
    item = target.item
    if not live(strm, item, profile):
        return reschedule(strm, item)
    if not await verified_entry(strm, drive, item, listing):
        return reschedule(strm, item, {'state': 'stale'})
    if not live(strm, item, profile):
        return reschedule(strm, item)
    outcome = target.commit()
    record_native(drive, 'publish_' + outcome)
    if outcome == 'completed' and not target.probe.metadata:
        record_native(drive, 'media_reuse')
    if outcome == 'stale':
        return reschedule(strm, item)
    if outcome == 'unowned':
        return reschedule(strm, item, {'state': 'unowned'})
    if target.has_ranges and strm.playback_ranges and target.entry.optical_hash:
        with suppress(sqlite3.Error, OSError):
            await asyncio.to_thread(target.store_ranges, strm.playback_ranges)


def failed(strm, item, exc):
    log.warning('STRM enrichment failed (%s)', type(exc).__name__)
    if isinstance(exc, (Review, ValueError, KeyError, TypeError)):
        state = 'invalid'
    else:
        state = 'timeout' if isinstance(exc, TimeoutError) else 'failed'
    reschedule(strm, item, {'state': state})


WORK_ERRORS = (DriveError, TimeoutError, sqlite3.Error, OSError, Review, ValueError, KeyError, TypeError)


def record_native(drive, event):
    if isinstance(drive, NativeArchiveReader):
        drive.guard.archive_hints.event(event)


async def process_batch(strm, drive, batch, profile):
    before = await snapshot(drive, batch)
    while batch:
        deadline = time.monotonic() + SNAPSHOT_SECONDS
        ready = []
        for item in batch[:PROBE_BATCH]:
            if foreground_busy(strm) or time.monotonic() >= deadline:
                break
            try:
                async with asyncio.timeout(60):
                    target = await read_target(strm, drive, item, profile, before)
                    if target:
                        ready.append(target)
            except WORK_ERRORS as exc:
                record_native(drive, 'read_error')
                failed(strm, item, exc)
        if not ready:
            return
        # A fresh post-read listing is also a valid pre-read listing for
        # the next siblings on this connection. Never retain it across jobs.
        rest = batch[PROBE_BATCH:] if len(ready) == PROBE_BATCH and not foreground_busy(strm) else []
        try:
            after = None if before is None else await snapshot(drive, [t.item for t in ready] + rest)
        except WORK_ERRORS as exc:
            record_native(drive, 'receipt_error')
            # Only these readers have used a probe attempt. The rest of
            # the lookahead still belongs to the durable queue.
            for target in ready:
                failed(strm, target.item, exc)
            return
        checked = time.monotonic()
        for target in ready:
            try:
                await publish(strm, drive, target, profile, after)
            except WORK_ERRORS as exc:
                record_native(drive, 'publish_error')
                failed(strm, target.item, exc)
        if time.monotonic() - checked > 1:
            return
        batch, before = rest, after


@detail_work('probe')
async def enrich_one(strm):
    """Take one bounded batch. Nothing is dequeued until the individual commit."""
    if foreground_busy(strm) or not (batch := next_batch(strm)):
        return False
    first = batch[0]
    strm.probing_plan = first['plan_id']
    try:
        config = first['settings']
        profile = strm.organizer.config(config['profile_id'])
        with cd2_read_lane('prefetch'):
            async with strm.drive(config) as drive:
                await process_batch(strm, drive, batch, profile)
    except WORK_ERRORS as exc:
        for item in batch:
            failed(strm, item, exc)
    finally:
        strm.probing_plan = None
    return True


async def enrich_loop(strm):
    while True:
        try:
            worked = await enrich_one(strm)
        except Exception:
            log.exception('STRM enrichment worker failed')
            worked = False
        await asyncio.sleep(0 if worked else 1)
