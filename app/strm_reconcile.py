"""Retire obsolete pre-rename reviews using local archive receipts and verified OM data."""
import asyncio
import hashlib
import json
import logging
import sqlite3
import time

from .cd2 import Entry
from .organizer_rules import Review
from .playback_ranges import ProbeSource, content_key
from .strm_playback import PlaybackTarget

log = logging.getLogger(__name__)
CHANGED = 'CD2 文件在生成期间发生变化'
EMPTY_REVIEW = """state='review' AND probe_status='link_error' AND message=?
    AND fingerprint='' AND om_hash='' AND artifacts='{}' AND subtitle_state='{}' AND notice_due IS NULL"""


def candidates(store):
    return store.rows(f"""SELECT plan_id,source,probe_key,updated FROM strm_items
        WHERE {EMPTY_REVIEW} ORDER BY plan_id,source""", (CHANGED,))


def reconcile(strm, old):
    """No awaits between snapshot checks and conditional retirement. Never open the video."""
    plan, path = old['plan_id'], old['source']
    store = strm.store
    if strm.probe_busy() or not store.rows(f"""SELECT 1 FROM strm_items WHERE {EMPTY_REVIEW}
            AND plan_id=? AND source=? AND probe_key=? AND updated=?""",
            (CHANGED, plan, path, old['probe_key'], old['updated'])):
        return
    fid, size, _ = json.loads(old['probe_key'])[0]
    mount = store.guangya_mount().rstrip('/') + '/'
    if not (isinstance(fid, str) and fid.isascii() and fid.isdigit()
            and type(size) is int and size > 0 and path.startswith(mount)):
        return
    config = strm.plan(plan)
    if not config['probe'] or not path.startswith(config['source'].rstrip('/') + '/'):
        return
    destinations = store.rows("""SELECT DISTINCT destination FROM organizer_files
        WHERE state='done' AND profile_id=? AND file_id=? AND size=? LIMIT 2""",
        (config['profile_id'], fid, size))
    if len(destinations) != 1:
        return
    dest = destinations[0]['destination']
    if dest == path or store.rows("SELECT 1 FROM strm_push_pending WHERE plan_id=? AND path IN (?,?)",
                                  (plan, path, dest)):
        return
    rows = store.rows("""SELECT plan_id,source,fingerprint,om_hash FROM strm_items
        WHERE plan_id=? AND source=? AND state='done' AND updated>=?""", (plan, dest, old['updated']))
    if not rows:
        return
    source = ProbeSource.from_item(rows[0])
    file_id, length, modified = json.loads(source.fingerprint)
    optical = json.loads(source.om_hash)
    if (file_id, length) != (fid, size) or not content_key(optical, length):
        return
    row = strm.playback_item(source)
    if not row:
        return
    entry = Entry(dest, fid, size=size, modified=modified, optical_hash=(optical[0], optical[1].lower()))
    # The same content can have a corrected TMDB identity. Reuse only its
    # technical media data, never the title, images or NFO of that identity.
    target = PlaybackTarget(strm, source, entry, row, cached_only=True)
    if (not target.matches() or not target.check_sidecar() or not target.cached or target.partial
            or not target.manifest or target.manifest.get('mediainfo') != hashlib.sha256(target.cached).hexdigest()):
        return
    media = json.loads(target.cached)[0]['MediaSourceInfo']
    if media.get('Size') != size or not media.get('MediaStreams'):
        return
    restored = target.original is None
    if restored:
        target.data = target.cached
        if target.commit() != 'completed':
            return
    elif target.original != target.cached:
        return
    changed = store.execute(f"""UPDATE strm_items SET state='removed',updated=?,message=?
        WHERE {EMPTY_REVIEW} AND plan_id=? AND source=? AND probe_key=? AND updated=?""",
        (time.time(), '已核对改名后的归档记录及 OM 媒体信息', CHANGED, plan, path, old['probe_key'], old['updated']))
    if changed.rowcount:
        return 'restored' if restored else 'retired'


async def reconcile_loop(strm):
    while True:
        await asyncio.sleep(5)
        try:
            reviews = candidates(strm.store)
        except sqlite3.Error as exc:
            log.warning('STRM reconciliation deferred (%s)', type(exc).__name__)
            continue
        counts = {'retired': 0, 'restored': 0}
        for old in reviews:
            await asyncio.sleep(.025)
            while strm.probe_busy():
                await asyncio.sleep(.5)
            try:
                outcome = reconcile(strm, old)
                if outcome:
                    counts[outcome] += 1
            except (Review, OSError, sqlite3.Error, ValueError, TypeError, LookupError, AttributeError) as exc:
                log.warning('STRM review retained (%s)', type(exc).__name__)
        if reviews:
            log.info('STRM reviews checked=%d retired=%d restored=%d', len(reviews), *counts.values())
        await asyncio.sleep(295)
