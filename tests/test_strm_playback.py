"""Playback-triggered OneMedia enrichment and shared probe coordination."""
import asyncio
import hashlib
import json
import sqlite3
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import httpx

from app.mkv_p2 import Analysis
from app.cd2 import DriveError, Entry
from app.cloud import Cloud, CloudError, DOWNLOAD_API
from app.om_cache import OMCache
from app.om_remote import OMRemote
from app.playback import PlaybackLinks
from app.playback_probes import POLICIES, PlaybackProbes
from app.playback_ranges import ByteSpan, PlaybackRanges
from app.strm import Exports, ReadOptions
from app.strm_metadata import Probe, ProbeResult, mediainfo
from app.strm_reconcile import candidates, reconcile, CHANGED
from tests.test_strm import FILE, SOURCE, STREAM, StrmTestCase


class PlaybackProbeTests(StrmTestCase):
    async def renamed_review(self):
        q, entry, source, sig = await self.pending_media()
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts['completed'], 1)
        self.strm.probe.read.reset_mock()
        self.drive.stat.reset_mock()
        self.store.execute("UPDATE strm_items SET fingerprint=?", (json.dumps(['123', entry.size, 'new']),))
        self.store.execute("""INSERT INTO organizer_files
            (scope,source,file_id,size,modified,state,destination,plan,created,updated)
            VALUES ('scope','old','123',?,'old','done',?,'{}',1,2)""", (entry.size, entry.path))
        self.store.execute("""INSERT INTO strm_items(plan_id,source,state,probe_status,probe_key,message,updated)
            VALUES (?,?,'review','link_error',?,?,1)""", (self.plan, SOURCE + '/old.mkv',
            json.dumps([['123', entry.size, 'old'], 10, True]), CHANGED))
        return candidates(self.store)[0], (self.out / FILE).with_name('作品.1080p-mediainfo.json')

    async def test_retire_renamed_review_is_idempotent_and_local(self):
        old, side = await self.renamed_review()
        before = side.stat().st_mtime_ns
        self.assertEqual(reconcile(self.strm, old), 'retired')
        self.assertIsNone(reconcile(self.strm, old))
        self.assertEqual(candidates(self.store), [])
        self.assertEqual(before, side.stat().st_mtime_ns)
        self.strm.probe.read.assert_not_awaited()
        self.drive.stat.assert_not_awaited()

    async def test_restore_only_media_across_corrected_tmdb_identity(self):
        old, side = await self.renamed_review()
        data = side.read_bytes()
        side.unlink()
        om = self.strm.om
        with om.db:
            om.db.execute("""UPDATE om_entries SET identity='["movie",456,null,[]]'""")
        before = om.db.execute('SELECT identity,assets FROM om_entries').fetchone()
        self.assertEqual(reconcile(self.strm, old), 'restored')
        self.assertEqual(data, side.read_bytes())
        self.assertEqual(before, om.db.execute('SELECT identity,assets FROM om_entries').fetchone())
        self.drive.stat.assert_not_awaited()
        self.strm.probe.read.assert_not_awaited()

    async def test_retain_review_on_manual_edit_or_ambiguous_receipt(self):
        old, side = await self.renamed_review()
        data = side.read_bytes()
        side.write_bytes(b'manual')
        self.assertIsNone(reconcile(self.strm, old))
        self.assertEqual(side.read_bytes(), b'manual')
        side.write_bytes(data)
        self.store.execute("""INSERT INTO organizer_files
            (scope,source,file_id,size,modified,state,destination,plan,created,updated)
            SELECT scope,'another',file_id,size,modified,state,'other',plan,created,updated
            FROM organizer_files WHERE file_id='123'""")
        self.assertIsNone(reconcile(self.strm, old))
        self.assertEqual(candidates(self.store), [old])

    async def test_probe_native_first_only_for_bound_drive_and_owner(self):
        cfg = dict(enabled=True, link_provider='native', _native_owner='owner')
        self.store.set('cloud_cache_owner', 'owner')
        service = SimpleNamespace(store=self.store, link_cache=None, dataplane=None,
                                  config=lambda: cfg, effective_upstream=lambda _: 'http://cd2:19798')
        cloud = SimpleNamespace(busy=lambda: False,
                                download_link=AsyncMock(return_value={'signedURL': 'https://a.guangyacdn.com/movie'}))
        play = PlaybackLinks(service, cloud)
        self.addAsyncCleanup(play.close)
        probe = Probe()
        probe.native_link = play.probe_link
        self.drive.uses_guangya = lambda path: path.startswith(SOURCE + '/')
        self.drive.download_link.return_value = SimpleNamespace(directUrl='https://b.guangyacdn.com/fallback',
                                                               userAgent='', additionalHeaders={})
        entry = Entry(SOURCE + '/' + FILE, '123', size=1234, optical_hash=(2, 'a'*40))
        self.assertEqual((await probe.resolve_link(self.drive, entry, 100))['Url'], 'https://a.guangyacdn.com/movie')
        self.drive.download_link.assert_not_awaited()
        self.assertEqual(cloud.download_link.await_args.args[:2], ('123', 'owner'))
        self.assertTrue(cloud.download_link.await_args.kwargs['probe'])
        cloud.download_link.side_effect = CloudError('expired', login=True)
        self.assertIn('fallback', (await probe.resolve_link(self.drive, entry, 100))['Url'])
        self.store.set('cloud_cache_owner', 'changed')
        self.assertIn('fallback', (await probe.resolve_link(self.drive, entry, 100))['Url'])
        self.store.set('cloud_cache_owner', 'owner')
        self.drive.address = 'http://other:19798'
        self.assertIn('fallback', (await probe.resolve_link(self.drive, entry, 100))['Url'])
        self.assertEqual(cloud.download_link.await_count, 2)

    async def test_probe_yields_native_cooldown_then_rechecks_binding(self):
        cfg = dict(enabled=True, link_provider='native', _native_owner='owner')
        self.store.set('cloud_cache_owner', 'owner')
        service = SimpleNamespace(store=self.store, link_cache=None, dataplane=None,
                                  config=lambda: cfg, effective_upstream=lambda _: self.drive.address)
        cloud = SimpleNamespace(busy=lambda: True, download_link=AsyncMock(
            return_value={'signedURL': 'https://a.guangyacdn.com/movie'}))
        play = PlaybackLinks(service, cloud)
        self.addAsyncCleanup(play.close)
        entry = Entry(SOURCE + '/' + FILE, '123', size=1234, optical_hash=(3, 'a'*40))
        play.wait_prefetch_slot = AsyncMock(return_value=True)
        self.assertIsNotNone(await play.probe_link(self.drive, entry))
        play.wait_prefetch_slot.assert_not_awaited()
        async def switch(*args, **kwargs):
            self.store.set('cloud_cache_owner', 'another')
            args[2]()
        cloud.download_link.side_effect = switch
        self.assertIsNone(await play.probe_link(self.drive, entry))
        self.assertEqual(cloud.download_link.await_count, 2)

    async def test_queued_probe_yields_to_playback_even_after_priority_burst(self):
        cloud = Cloud(self.store)
        self.addAsyncCleanup(cloud.http.aclose)
        cloud._priority_streak = 2
        sent = []
        async def send(url, payload, token):
            sent.append(payload)
        cloud._raw = send
        first = asyncio.Event()
        release = asyncio.Event()
        async def gate(lane):
            first.set()
            await release.wait()
        with patch('app.cloud.wait_guangya_send', side_effect=gate):
            probe = asyncio.create_task(cloud.raw(DOWNLOAD_API, 'probe', probe=True))
            await asyncio.wait_for(first.wait(), 1)
            play = asyncio.create_task(cloud.raw(DOWNLOAD_API, 'play'))
            await asyncio.sleep(0)
            release.set()
            await asyncio.wait_for(asyncio.gather(probe, play), 4)
        self.assertEqual(sent, ['play', 'probe'])
        self.assertFalse(cloud._probe_turns)

    async def test_probe_distinguishes_empty_invalid_and_denied_links(self):
        probe = Probe()
        probe.available = lambda: True
        entry = self.drive.records[SOURCE + '/' + FILE]
        for url, code in [('', 'cd2_empty_url'), ('https://invalid.example/?secret=1', 'cd2_invalid_url'),
                          (None, 'cd2_permission_denied')]:
            self.drive.download_link.return_value = SimpleNamespace(directUrl=url)
            if url is None:
                self.drive.download_link.side_effect = DriveError('secret', grpc_code='PERMISSION_DENIED')
            result = await probe.read(self.drive, entry, 5)
            self.assertEqual(result.metadata, dict(state='link_error', bytes=0, errorKind=code))

    async def test_idle_link_repair_respects_priority_and_writes_existing_om(self):
        q, entry, source, _ = await self.pending_media()
        self.strm.organizer.active_run = object()
        self.store.execute("UPDATE strm_items SET probe_status='link_error',probe_result=?",
                           (json.dumps(dict(state='link_error', attempts=4)),))
        q.offer_repair()
        self.assertIsNone(q.task)
        self.strm.organizer.active_run = None
        with patch.object(q.play, 'probe_busy', return_value=True):
            q.offer_repair()
            self.assertIsNone(q.task)
        q.offer_repair()
        await q.task
        self.assertEqual(q.counts['completed'], 1)
        self.assertTrue(self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))
        self.assertEqual(self.store.rows('SELECT probe_status FROM strm_items')[0]['probe_status'], 'ready')
        q.offer_repair()
        self.strm.probe.read.assert_awaited_once()

    async def test_idle_repair_skips_review_and_persists_retry_delay(self):
        q, entry, source, _ = await self.pending_media()
        self.strm.organizer.active_run = None
        self.store.execute("""UPDATE strm_items SET state='review',probe_status='link_error',
                            probe_result='{"state":"link_error"}'""")
        q.offer_repair()
        self.assertIsNone(q.task)
        self.store.execute("UPDATE strm_items SET state='done'")
        self.strm.probe.read.return_value = ProbeResult(dict(state='link_error', bytes=0))
        q.offer_repair()
        await q.task
        self.assertEqual(q.counts['incomplete'], 1)
        old = q.task
        q.offer_repair()
        self.assertIs(q.task, old)
        self.assertGreater(json.loads(self.store.rows('SELECT probe_result FROM strm_items')[0]['probe_result'])
                           ['repair_after'], time.time())

    async def pending_media(self, sha1='e' * 40, *, partial_on_scan=False):
        path = SOURCE + '/' + FILE
        entry = replace(self.drive.records[path], optical_hash=(2, sha1))
        self.drive.records[path] = entry
        self.strm.save(self.settings.model_copy(update={'probe': True}), self.plan)
        complete = ProbeResult({
            'state': 'ok', 'bytes': 123, 'container': 'matroska', 'ticks': 90_000_000,
            'tracks': [{'type': 'Video', 'codec': 'h264', 'width': 1920, 'height': 1080}],
            'chapters': [{'startTicks': 0, 'title': 'Intro'}]})
        initial = (dict(complete.metadata, metadataIncomplete=True, chapters=[]) if partial_on_scan
                   else {'state': 'limit', 'bytes': 120})
        self.strm.probe = SimpleNamespace(available=lambda: True, read=AsyncMock(return_value=ProbeResult(initial)))
        self.assertEqual((await self.scan())['generated'], 1)
        self.strm.probe.read.assert_awaited_once()
        self.strm.probe.read.reset_mock()
        self.strm.probe.read.return_value = complete
        self.strm.playback_ranges = cache = PlaybackRanges(self.root / 'startup.sqlite3')
        self.store.set('nova_play_router', {'enabled': True})
        self.store.set('nova_cd2_compat', {'enabled': True})
        service = SimpleNamespace(store=self.store, link_cache=None, dataplane=None,
                                  config=lambda: {'enabled': True, 'prefetch_next': True},
                                  is_dataplane_ready=lambda *args: True)
        play = PlaybackLinks(service, SimpleNamespace(busy=lambda: False))
        play.ranges = cache
        self.addAsyncCleanup(play.close)
        probes = PlaybackProbes(self.strm, play, service)
        self.addAsyncCleanup(probes.close)
        source = (self.plan, path, json.dumps(entry.fingerprint), json.dumps(entry.optical_hash))
        cache.bind('signed', entry.optical_hash, entry.size, native=True, source=source)
        self.drive.stat = AsyncMock(wraps=self.drive.stat)
        self.enterContext(patch.dict(POLICIES, {k: replace(v, delay=0) for k, v in POLICIES.items()}))
        return probes, entry, source, hashlib.sha256(b'signed').hexdigest()

    def start_with_partial_probe(self, *, retries=0):
        complete = self.strm.probe.read.return_value
        partial = ProbeResult(dict(complete.metadata, metadataIncomplete=True, chapters=[]))
        self.strm.probe.read.side_effect = [partial] + [complete] * (1 + retries)
        return complete

    async def test_playback_enriches_om_once_across_detail_progress_and_next(self):
        q, entry, source, sig = await self.pending_media()
        om = self.strm.om
        key = (*entry.optical_hash, entry.size)
        before = om.lookup_resource(*key)
        pointer = (self.out / STREAM).read_bytes()
        q.offer('detail', source, [(0, b'head', '"v1"')], sig)
        q.offer('next', source)
        q.offer('progress', source, (), sig)
        self.assertEqual(next(iter(q.pending.values())).event, 'progress')
        await q.task
        self.assertEqual((q.counts['completed'], q.counts['merged']), (1, 2))
        self.strm.probe.read.assert_awaited_once()
        self.assertEqual(self.strm.probe.read.await_args.kwargs['spans'], [(0, b'head', '"v1"')])
        self.assertTrue(self.strm.probe.read.await_args.kwargs['background'])
        self.assertEqual(self.drive.stat.await_count, 2)
        after = om.lookup_resource(*key)
        self.assertEqual(before['identity'], after['identity'])
        self.assertEqual(before['assets'], {k:v for k,v in after['assets'].items() if k != 'mediainfo'})
        data = om.lookup_mediainfo(*key)
        self.assertEqual(json.loads(data)[0]['Chapters'][0]['Name'], 'Intro')
        self.assertEqual(data, (self.out / FILE).with_name('作品.1080p-mediainfo.json').read_bytes())
        self.assertEqual((self.out / STREAM).read_bytes(), pointer)
        self.assertEqual(self.store.rows('SELECT plan_id,bytes FROM strm_onemedia_reads WHERE run_id=0'),
                         [dict(plan_id=self.plan, bytes=123)])
        q.recent.clear()
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts['hit'], 1)
        self.assertEqual(self.drive.stat.await_count, 2)
        self.assertEqual((await self.scan())['unchanged'], 1)
        self.strm.probe.read.assert_awaited_once()

    async def check_optional_range_failure(self, error, *, partial=False):
        q, entry, source, sig = await self.pending_media()
        self.strm.probe.read.return_value.metadata['metadataIncomplete'] = partial
        self.strm.probe.read.return_value.spans = (ByteSpan(0, b'head', ''),)
        with patch.object(self.strm.playback_ranges, 'store_probe', side_effect=error) as save:
            with self.assertLogs('app.playback_probes', 'WARNING'):
                q.offer('progress', source, (), sig)
                await q.task
        save.assert_called_once()
        media = self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size)
        self.assertIsNotNone(media)
        self.assertEqual((self.out / FILE).with_name('作品.1080p-mediainfo.json').read_bytes(), media)
        row = self.store.rows('SELECT probe_status FROM strm_items WHERE source=?', (entry.path,))[0]
        self.assertEqual(row['probe_status'], 'ready')
        self.assertEqual(q.counts['failed'], 0)
        self.assertEqual(q.counts['incomplete' if partial else 'completed'], 1)
        self.assertIsNone(q.saving)
        if partial:
            self.assertFalse(q.recent)
        else:
            q.offer('progress', source, (), sig)
            await q.task
            self.assertEqual(q.counts['merged'], 1)
            self.strm.probe.read.assert_awaited_once()

    async def test_committed_media_survives_locked_range_database(self):
        await self.check_optional_range_failure(sqlite3.OperationalError('database is locked'))

    async def test_committed_media_survives_range_io_error(self):
        await self.check_optional_range_failure(OSError('range storage unavailable'))

    async def test_partial_media_remains_retryable_after_range_io_error(self):
        await self.check_optional_range_failure(OSError('range storage unavailable'), partial=True)

    async def test_media_commit_error_still_fails_and_allows_retry(self):
        q, _, source, sig = await self.pending_media()
        self.strm.probe.read.return_value.spans = (ByteSpan(0, b'head', ''),)
        with patch('app.playback_probes.PlaybackTarget.commit', side_effect=sqlite3.OperationalError('locked')), \
                patch.object(self.strm.playback_ranges, 'store_probe') as save, \
                self.assertLogs('app.playback_probes', 'WARNING'):
            q.offer('progress', source, (), sig)
            await q.task
        save.assert_not_called()
        self.assertEqual(q.counts['failed'], 1)
        self.assertFalse(q.recent)
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts['completed'], 1)

    async def test_probe_reset_waits_for_inflight_range_write(self):
        q, _, source, sig = await self.pending_media()
        self.strm.probe.read.return_value.spans = (ByteSpan(0, b'head', ''),)
        loop = asyncio.get_running_loop()
        writing, release = asyncio.Event(), threading.Event()

        def save(*args):
            loop.call_soon_threadsafe(writing.set)
            release.wait(5)

        with patch.object(self.strm.playback_ranges, 'store_probe', side_effect=save):
            q.offer('progress', source, (), sig)
            await asyncio.wait_for(writing.wait(), 2)
            reset = asyncio.create_task(q.reset())
            try:
                await asyncio.gather(q.task, return_exceptions=True)
                await asyncio.sleep(0)
                self.assertFalse(reset.done())
            finally:
                release.set()
                await asyncio.wait_for(reset, 2)
        self.assertIsNone(q.saving)
        self.assertFalse(q.recent)

    async def test_interrupted_detail_does_not_suppress_later_progress(self):
        q, entry, source, sig = await self.pending_media()

        def interrupt(path):
            q.play.last_activity = time.monotonic()
            return entry

        self.drive.stat.side_effect = interrupt
        q.offer('detail', source, (), sig)
        await q.task
        self.strm.probe.read.assert_not_awaited()
        self.drive.stat.side_effect = None
        q.play.last_activity = 0
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts['completed'], 1)
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts['merged'], 1)
        self.strm.probe.read.assert_awaited_once()

    async def test_progress_during_interrupted_detail_keeps_playback_bytes(self):
        q, entry, source, sig = await self.pending_media()
        started = asyncio.Event()
        spans = [(0, b'from-player', '"v1"')]

        def interrupt(path):
            q.play.last_activity = time.monotonic()
            q.offer('progress', source, spans, sig)
            started.set()
            return entry

        self.drive.stat.side_effect = interrupt
        q.offer('detail', source, (), sig)
        await asyncio.wait_for(started.wait(), 2)
        self.drive.stat.side_effect = None
        q.play.last_activity = 0
        q.changed.set()
        await asyncio.wait_for(q.task, 2)
        self.assertEqual(q.counts['completed'], 1)
        self.strm.probe.read.assert_awaited_once()
        self.assertEqual(self.strm.probe.read.await_args.kwargs['spans'], spans)

    async def test_cancel_prefetch_drops_already_queued_next_probe(self):
        q, _, source, _ = await self.pending_media()
        q.play.probes = q
        q.offer('next', source)
        q.play.cancel_prefetch()
        self.assertFalse(q.pending)
        await q.task
        self.drive.stat.assert_not_awaited()
        self.strm.probe.read.assert_not_awaited()

    async def test_playback_keeps_binding_when_promoted_from_next_episode(self):
        q, entry, source, sig = await self.pending_media()
        q.offer('next', source)
        q.offer('progress', source, (), sig)
        q.cancel_next()
        await q.task
        self.assertEqual(q.counts['completed'], 1)
        self.assertIsNotNone(self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))

    async def test_probe_expires_before_capacity_and_same_key_merge(self):
        q, entry, source, sig = await self.pending_media()
        # The worker may be awaiting a different file when these requests expire.
        for i in range(8):
            optical = (2, f'{i+1:040x}')
            other = (*source[:3], json.dumps(optical))
            q.ranges.bind(str(i), optical, entry.size, native=True, source=other)
            q.offer('progress', other, (), hashlib.sha256(str(i).encode()).hexdigest())
        self.assertEqual(len(q.pending), 8)
        q.offer('progress', source, (), sig)
        self.assertEqual(len(q.pending), 8)
        self.assertNotIn(sig, [req.signature for req in q.pending.values()])
        for req in q.pending.values():
            req.expires = 0
        q.offer('progress', source, (), sig)
        self.assertEqual(len(q.pending), 1)
        queued = next(iter(q.pending.values()))
        queued.expires = 0
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts, {'completed': 1})
        self.strm.probe.read.assert_awaited_once()

    def new_playback_grant(self, q, entry, source):
        q.ranges.bind('new', entry.optical_hash, entry.size, native=True, source=source)
        return hashlib.sha256(b'new').hexdigest()

    async def test_queued_progress_refreshes_grant_and_bytes_with_original_deadline(self):
        q, entry, source, old = await self.pending_media()
        q.offer('progress', source, [(0, b'old', '"old"')], old)
        first = next(iter(q.pending.values()))
        first.expires -= 20
        deadline = first.due, first.expires
        new = self.new_playback_grant(q, entry, source)
        spans = [(0, b'new', '"new"')]
        q.offer('progress', source, spans, new)
        q.ranges.bindings.pop(old)
        # A late report for an invalidated grant cannot displace the new one.
        q.offer('progress', source, [(0, b'old', '"old"')], old)
        queued = next(iter(q.pending.values()))
        self.assertEqual((queued.due, queued.expires), deadline)
        await q.task
        self.assertEqual(q.counts['completed'], 1)
        self.strm.probe.read.assert_awaited_once()
        self.assertEqual(self.strm.probe.read.await_args.kwargs['spans'], spans)

    async def test_new_grant_does_not_inherit_old_bytes(self):
        q, entry, source, old = await self.pending_media()
        q.offer('progress', source, [(0, b'old', '"old"')], old)
        new = self.new_playback_grant(q, entry, source)
        q.offer('progress', source, (), new)
        await q.task
        self.assertEqual(q.counts['completed'], 1)
        self.assertFalse(self.strm.probe.read.await_args.kwargs['spans'])

    async def test_progress_during_active_progress_retries_only_if_needed(self):
        q, entry, source, old = await self.pending_media()
        spans = [(0, b'fresh', '"v2"')]

        def refresh(path):
            self.drive.stat.side_effect = None
            new = self.new_playback_grant(q, entry, source)
            q.offer('progress', source, spans, new)
            q.ranges.bindings.pop(old)
            return entry

        self.drive.stat.side_effect = refresh
        q.offer('progress', source, [(0, b'old', '"v1"')], old)
        await q.task
        self.assertEqual(q.counts['stale'], 1)
        self.assertEqual(q.counts['completed'], 1)
        self.strm.probe.read.assert_awaited_once()
        self.assertEqual(self.strm.probe.read.await_args.kwargs['spans'], spans)

    async def test_successful_active_progress_merges_replacement_grant(self):
        q, entry, source, old = await self.pending_media()
        new = self.new_playback_grant(q, entry, source)

        def refresh(*args, **kwargs):
            q.offer('progress', source, (), new)
            return self.strm.probe.read.return_value

        self.strm.probe.read.side_effect = refresh
        q.offer('progress', source, (), old)
        await q.task
        self.assertEqual(q.counts, {'completed': 1, 'merged': 1})
        self.assertEqual(self.drive.stat.await_count, 2)
        self.strm.probe.read.assert_awaited_once()

    async def test_progress_during_successful_detail_does_not_repeat_work(self):
        q, _, source, sig = await self.pending_media()

        def progress(*args, **kwargs):
            q.offer('progress', source, (), sig)
            return self.strm.probe.read.return_value

        self.strm.probe.read.side_effect = progress
        q.offer('detail', source, (), sig)
        await q.task
        self.assertEqual(q.counts, {'completed': 1, 'merged': 1})
        self.assertEqual(self.drive.stat.await_count, 2)
        self.strm.probe.read.assert_awaited_once()

    async def test_partial_sidecar_uses_supplement_without_republishing(self):
        from test_om_media import sample, encoded
        q, entry, source, sig = await self.pending_media(partial_on_scan=True)
        raw = sample()
        raw[0]['MediaSourceInfo']['Size'] = entry.size
        fp = (*entry.optical_hash, entry.size)
        om = self.strm.om
        before = om.manifest(om.stored_key(*fp))
        self.assertTrue(before.incomplete)
        self.assertTrue(om.import_shenyi(*fp, encoded(raw)))
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts['completed'], 1)
        self.strm.probe.read.assert_not_awaited()
        self.assertEqual(om.manifest(om.stored_key(*fp)), before)
        sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')
        self.assertEqual(sidecar.read_bytes(), om.lookup_mediainfo(*fp))

    async def test_partial_detail_can_be_completed_by_real_progress(self):
        q, _, source, sig = await self.pending_media()
        self.start_with_partial_probe()
        q.offer('detail', source, (), sig)
        await q.task
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(self.strm.probe.read.await_count, 2)
        self.assertEqual(q.counts, {'incomplete': 1, 'completed': 1})
        media = json.loads((self.out / FILE).with_name('作品.1080p-mediainfo.json').read_bytes())
        self.assertEqual(media[0]['Chapters'][0]['Name'], 'Intro')

    async def test_partial_probe_survives_cached_mount_rewrite(self):
        q, entry, source, sig = await self.pending_media()
        self.start_with_partial_probe()
        q.offer('detail', source, (), sig)
        await q.task
        self.assertEqual(q.counts, {'incomplete': 1})
        self.strm.save(self.settings.model_copy(update={'probe': True, 'mount': '/new' + SOURCE}), self.plan)
        self.assertEqual((await self.scan())['om_hits'], 1)
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts, {'incomplete': 1, 'completed': 1})
        self.assertEqual(self.strm.probe.read.await_count, 2)
        media = json.loads(self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))
        self.assertEqual(media[0]['Chapters'][0]['Name'], 'Intro')

    async def rename_and_play(self, queue, entry, name):
        """A new path must get its own STRM row, with the very same content."""
        self.drive.records.pop(entry.path)
        new = replace(entry, path=entry.path.rsplit('/', 1)[0] + '/' + name + '.mkv')
        self.drive.records[new.path] = new
        run = await self.scan()
        self.assertEqual((run['generated'], run['om_hits'], run['issues']), (1, 1, 0))
        source = (self.plan, new.path, json.dumps(new.fingerprint), json.dumps(new.optical_hash))
        queue.ranges.bind(name, new.optical_hash, new.size, native=True, source=source)
        queue.offer('progress', source, (), hashlib.sha256(name.encode()).hexdigest())
        await queue.task
        sidecar = self.out / Path(FILE).parent / (name + '-mediainfo.json')
        data = self.strm.om.lookup_mediainfo(*new.optical_hash, new.size)
        self.assertEqual(sidecar.read_bytes(), data)
        return new, json.loads(data)[0]['Chapters']

    async def test_partial_playback_survives_rename_and_reopen_then_full_hit(self):
        q, entry, source, sig = await self.pending_media()
        self.start_with_partial_probe()
        q.offer('detail', source, (), sig)
        await q.task
        self.assertEqual(q.counts, {'incomplete': 1})
        self.strm.om.close()
        self.strm.om = OMCache(self.root / 'om-cache')
        self.addCleanup(self.strm.om.close)
        new, chapters = await self.rename_and_play(q, entry, 'renamed')
        self.assertEqual(q.counts, {'incomplete': 1, 'completed': 1})
        self.assertEqual([ch['Name'] for ch in chapters], ['Intro'])
        q.recent.clear()  # Do not let the five-minute cooldown mask a redundant read.
        _, again = await self.rename_and_play(q, new, 'complete')
        self.assertEqual(again, chapters)
        self.assertEqual(q.counts['hit'], 1)
        self.assertEqual(self.strm.probe.read.await_count, 2)

    async def test_partial_scan_survives_rename_and_same_bytes_can_be_complete(self):
        q, entry, _, _ = await self.pending_media(partial_on_scan=True)
        # Chapters may legitimately be empty. Finishing the probe then produces
        # the same sidecar digest and still has to clear the incomplete state.
        self.strm.probe.read.return_value.metadata['chapters'] = []
        new, chapters = await self.rename_and_play(q, entry, 'renamed')
        self.assertEqual(chapters, [])
        self.assertEqual(q.counts, {'completed': 1})
        q.recent.clear()
        await self.rename_and_play(q, new, 'complete')
        self.assertEqual(q.counts['hit'], 1)
        self.strm.probe.read.assert_awaited_once()

    async def test_upgrade_recovers_partial_for_rename_from_owned_strm_record(self):
        q, entry, _, _ = await self.pending_media(partial_on_scan=True)
        typ, sha = entry.optical_hash
        with self.store.db:
            self.store.db.execute('UPDATE strm_items SET om_hash=? WHERE source=?',
                                  (json.dumps([typ, ' ' + sha.upper() + ' ']), entry.path))
        self.assertEqual([row[:3] for row in self.store.partial_strm_media()], [(typ, sha, entry.size)])
        old = self.strm.om
        with old.db:
            old.db.execute('ALTER TABLE om_entries DROP COLUMN partial_mediainfo')
        old.close()
        self.strm.om = OMCache(self.root / 'om-cache', legacy_partials=self.store.partial_strm_media)
        self.addCleanup(self.strm.om.close)
        self.assertTrue(self.strm.om.media_with_state(typ, sha, entry.size)[1])
        _, chapters = await self.rename_and_play(q, entry, 'upgraded')
        self.assertEqual([ch['Name'] for ch in chapters], ['Intro'])
        self.assertEqual(q.counts, {'completed': 1})

    def pending_contribution(self, entry):
        om = self.strm.om
        key = (*entry.optical_hash, entry.size)
        peer = OMRemote(om, 'https://offline.invalid', 'dummy' * 8, transport=httpx.MockTransport(self.upstream))
        self.addAsyncCleanup(peer.close)
        identity = om.db.execute('SELECT identity FROM om_entries WHERE sha1=?', (entry.optical_hash[1],)).fetchone()[0]
        with om.db:
            peer.confirm((*key, identity), dict(fingerprint=list(key), at=time.time(), account=peer.limit_key))
            om.db.execute('UPDATE om_contributions SET due=NULL')
        peer.wake.clear()
        return peer

    def test_export_update_requires_an_owned_regular_file_within_limit(self):
        self.out.mkdir(parents=True, exist_ok=True)
        exports = Exports(self.out)
        name = 'media-mediainfo.json'
        self.assertEqual(exports.read_for_update(name, None), (True, None))
        digest = exports.write(name, b'abc')
        self.assertEqual(exports.read_for_update(name, None), (False, None))
        self.assertEqual(exports.read_for_update(name, 'other'), (False, None))
        self.assertEqual(exports.read_for_update(name, digest), (True, b'abc'))
        with patch('app.strm.MAX_ASSET_BYTES', 2):
            self.assertEqual(exports.read_for_update(name, digest), (False, None))
        (self.out / 'directory').mkdir()
        self.assertEqual(exports.read_for_update('directory', digest), (False, None))
        self.assertEqual((self.out / name).read_bytes(), b'abc')

    async def test_hand_edited_partial_sidecar_blocks_om_and_contribution(self):
        q, entry, source, sig = await self.pending_media()
        om = self.strm.om
        key = (*entry.optical_hash, entry.size)
        complete = self.start_with_partial_probe()
        q.offer('detail', source, (), sig)
        await q.task
        before = om.lookup_mediainfo(*key)
        sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')
        self.assertEqual(sidecar.read_bytes(), before)
        peer = self.pending_contribution(entry)
        for manual in (b'{"edited":true}', mediainfo(complete.metadata, entry.size)):
            sidecar.write_bytes(manual)
            q.offer('progress', source, (), sig)
            await q.task
            self.assertEqual(sidecar.read_bytes(), manual)
            self.assertEqual(om.lookup_mediainfo(*key), before)
            self.assertFalse(peer.wake.is_set())
            self.assertEqual(tuple(om.db.execute('SELECT version,due FROM om_contributions').fetchone()), (1, None))
            self.assertFalse(q.recent)
        self.assertEqual(q.counts, {'incomplete': 1, 'unowned': 2})
        self.strm.probe.read.assert_awaited_once()
        # Restoring the managed file permits a later playback to finish the job.
        sidecar.write_bytes(before)
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts['completed'], 1)
        self.assertEqual(sidecar.read_bytes(), om.lookup_mediainfo(*key))
        self.assertTrue(peer.wake.is_set())

    async def test_sidecar_created_during_probe_prevents_writeback(self):
        q, entry, source, sig = await self.pending_media()
        sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')

        def edit(*args, **kwargs):
            sidecar.write_bytes(b'manual')
            return self.strm.probe.read.return_value

        self.strm.probe.read.side_effect = edit
        with patch.object(self.strm.om, 'complete_media', wraps=self.strm.om.complete_media) as write:
            q.offer('progress', source, (), sig)
            await q.task
        write.assert_not_called()
        self.assertEqual(sidecar.read_bytes(), b'manual')
        self.assertIsNone(self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))
        self.assertEqual(q.counts, {'unowned': 1})

    async def test_sidecar_write_failure_leaves_om_unchanged_for_retry(self):
        q, entry, source, sig = await self.pending_media()
        sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')
        with patch.object(Exports, 'write', side_effect=OSError('full')), self.assertLogs('app.playback_probes', 'WARNING'):
            q.offer('progress', source, (), sig)
            await q.task
        self.assertEqual(q.counts, {'failed': 1})
        self.assertIsNone(self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))
        self.assertFalse(sidecar.exists())
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts['completed'], 1)
        self.assertEqual(sidecar.read_bytes(), self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))

    async def test_playback_export_requires_an_active_om_transaction(self):
        queue, entry, source, signature = await self.pending_media()
        events = self.store.rows('SELECT * FROM strm_events')
        schemas = [row[1] for row in self.strm.om.db.execute('PRAGMA database_list')]
        sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')

        def record_too_early(*args, record_export, incomplete, head_tail_hash=None):
            record_export()
            return True

        with patch.object(self.strm.om, 'complete_media', side_effect=record_too_early):
            with self.assertLogs('app.playback_probes', 'WARNING') as logs:
                queue.offer('progress', source, (), signature)
                await queue.task
        self.assertIn('OperationalError', logs.output[0])
        self.assertFalse(sidecar.exists())
        self.assertEqual(self.store.rows('SELECT * FROM strm_events'), events)
        self.assertIsNone(self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))
        self.assertEqual([row[1] for row in self.strm.om.db.execute('PRAGMA database_list')], schemas)

    async def test_playback_rolls_back_sidecar_on_strm_database_failure(self):
        q, entry, source, sig = await self.pending_media()
        sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')
        key = (*entry.optical_hash, entry.size)
        self.start_with_partial_probe()
        q.offer('detail', source, (), sig)
        await q.task
        original = sidecar.read_bytes()
        self.store.db.executescript('''
            CREATE TRIGGER abort_event BEFORE INSERT ON strm_events WHEN NEW.run_id=0 BEGIN
                SELECT RAISE(ABORT,'generation event failed');
            END;
        ''')
        with self.assertLogs('app.playback_probes', 'WARNING') as logs:
            q.offer('progress', source, (), sig)
            await q.task
        self.assertIn('IntegrityError', logs.output[0])
        self.assertEqual(q.counts['failed'], 1)
        self.assertEqual(sidecar.read_bytes(), original)
        self.assertEqual(self.strm.om.lookup_mediainfo(*key), original)
        self.assertFalse(q.recent)

    async def check_om_commit_failure(self, *, partial):
        q, entry, source, sig = await self.pending_media()
        om = self.strm.om
        key = (*entry.optical_hash, entry.size)
        sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')
        if partial:
            self.start_with_partial_probe(retries=1)
            q.offer('detail', source, (), sig)
            await q.task
            self.assertEqual(q.counts['incomplete'], 1)
        original = om.lookup_mediainfo(*key)
        self.assertEqual(bool(original), partial)
        peer = self.pending_contribution(entry)
        peer.fill = AsyncMock(return_value=False)

        def snapshot():
            return (self.store.rows('SELECT * FROM strm_items WHERE source=?', (entry.path,)),
                    self.store.rows('SELECT * FROM strm_events WHERE run_id=0'),
                    [tuple(r) for r in om.db.execute('SELECT * FROM om_contributions')])

        before = snapshot()
        # Fail COMMIT itself, after the manifest, export row and event were written.
        om.db.executescript('''
            PRAGMA foreign_keys=ON;
            CREATE TEMP TABLE parent(id INTEGER PRIMARY KEY);
            CREATE TEMP TABLE missing(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
            CREATE TEMP TRIGGER fail_on_commit AFTER UPDATE OF assets ON main.om_entries BEGIN
                INSERT INTO missing VALUES (999);
            END;
        ''')
        with self.assertLogs('app.playback_probes', 'WARNING') as logs:
            q.offer('progress', source, (), sig)
            await q.task
        self.assertIn('IntegrityError', logs.output[0])
        self.assertEqual(q.counts['failed'], 1)
        self.assertEqual(snapshot(), before)
        self.assertEqual(om.lookup_mediainfo(*key), original)
        self.assertEqual(sidecar.read_bytes() if sidecar.exists() else None, original)
        self.assertEqual(om.media_with_state(*key), (original, partial))
        self.assertFalse(q.recent)
        self.assertFalse(peer.wake.is_set())
        self.assertFalse(om.db.in_transaction or self.store.db.in_transaction)
        self.assertEqual([r[1] for r in om.db.execute('PRAGMA database_list') if r[1] != 'temp'], ['main'])

        om.db.execute('DROP TRIGGER temp.fail_on_commit')
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual((q.counts['completed'], q.counts['hit']), (1, 0))
        self.assertEqual(self.strm.probe.read.await_count, 3 if partial else 2)
        self.assertTrue(peer.wake.is_set())
        items, events, _ = snapshot()
        self.assertEqual(len(events), len(before[1]) + 1)
        data = sidecar.read_bytes()
        self.assertEqual(om.lookup_mediainfo(*key), data)
        self.assertEqual(json.loads(data)[0]['Chapters'][0]['Name'], 'Intro')
        self.assertEqual(json.loads(items[0]['artifacts'])[sidecar.relative_to(self.out).as_posix()],
                         hashlib.sha256(data).hexdigest())

    async def test_om_commit_failure_restores_partial_export_and_retries(self):
        await self.check_om_commit_failure(partial=True)

    async def test_om_commit_failure_rolls_back_first_export_and_retries(self):
        await self.check_om_commit_failure(partial=False)

    async def test_playback_om_conflict_keeps_new_manual_edit(self):
        q, entry, source, sig = await self.pending_media()
        sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')

        def changed(*args, **kwargs):
            sidecar.write_bytes(b'manual during commit')
            return False

        with patch.object(self.strm.om, 'complete_media', side_effect=changed):
            q.offer('progress', source, (), sig)
            await q.task
        self.assertEqual(q.counts, {'stale': 1})
        self.assertEqual(sidecar.read_bytes(), b'manual during commit')
        self.assertIsNone(self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))

    async def test_playback_om_conflict_removes_only_new_generated_sidecar(self):
        q, _, source, sig = await self.pending_media()
        sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')
        with patch.object(self.strm.om, 'complete_media', return_value=False):
            q.offer('progress', source, (), sig)
            await q.task
        self.assertEqual(q.counts, {'stale': 1})
        self.assertFalse(sidecar.exists())
        self.assertFalse(q.recent)

    async def test_reused_media_completes_rebuilt_manifest_for_current_identity(self):
        queue, entry, source, sig = await self.pending_media()
        om = self.strm.om
        key = (*entry.optical_hash, entry.size, '["movie",123,null,[]]')
        original = om.lookup(key)
        self.assertNotIn('mediainfo', original)
        data = mediainfo(self.strm.probe.read.return_value.metadata, entry.size)
        old = (*key[:3], '["movie",333,null,[]]')
        self.assertTrue(om.put(old, 'old.strm', {'nfo': b'<movie/>', 'mediainfo': data}))
        other = sqlite3.connect(om.path)
        self.addCleanup(other.close)
        lookup = om._content_manifest

        def read_then_rebuild(*fingerprint):
            # Only one row per SHA-1. Restore the current identity between the
            # content lookup and the identity-specific manifest lookup.
            cached = lookup(*fingerprint)
            with other:
                other.execute('UPDATE om_entries SET identity=?,tmdb_id=123,assets=? WHERE sha1=?',
                              (key[3], json.dumps(original), key[1]))
            return cached

        with patch.object(om, '_content_manifest', side_effect=read_then_rebuild):
            queue.offer('progress', source, (), sig)
            await queue.task
        self.assertEqual(queue.counts, {'completed': 1})
        self.strm.probe.read.assert_not_awaited()
        self.assertEqual(om.lookup(key), {**original, 'mediainfo': hashlib.sha256(data).hexdigest()})
        self.assertIsNone(om.lookup(old))
        self.assertEqual((self.out / FILE).with_name('作品.1080p-mediainfo.json').read_bytes(), data)

    async def test_ready_playback_cannot_claim_media_from_corrected_identity(self):
        queue, entry, source, sig = await self.pending_media()
        om = self.strm.om
        corrected = (*entry.optical_hash, entry.size, '["movie",333,null,[]]')
        data = mediainfo(self.strm.probe.read.return_value.metadata, entry.size)
        self.assertTrue(om.put(corrected, 'corrected.strm', {'nfo': b'<movie/>', 'mediainfo': data}))
        before = om.lookup(corrected)
        self.strm.update(self.plan, entry.path, probe_status='ready', probe_result='')
        queue.offer('progress', source, (), sig)
        await queue.task
        self.assertEqual(queue.counts, {'stale': 1})
        self.assertFalse(queue.recent)
        self.assertEqual(om.lookup(corrected), before)
        self.drive.stat.assert_not_awaited()
        self.strm.probe.read.assert_not_awaited()

    async def test_cached_playback_rolls_back_if_om_changes_during_sidecar_write(self):
        queue, entry, source, sig = await self.pending_media()
        om = self.strm.om
        key = (*entry.optical_hash, entry.size, '["movie",123,null,[]]')
        data = mediainfo(self.strm.probe.read.return_value.metadata, entry.size)
        self.assertTrue(om.complete_media(key, data, None))
        original_write = Exports.write
        replacement = mediainfo(dict(self.strm.probe.read.return_value.metadata, chapters=[]), entry.size)
        self.assertNotEqual(data, replacement)

        def replace_media(exports, name, content, **kwargs):
            digest = original_write(exports, name, content, **kwargs)
            self.assertTrue(om.complete_media(key, replacement, digest))
            return digest

        with patch.object(Exports, 'write', replace_media):
            queue.offer('progress', source, (), sig)
            await queue.task
        self.assertEqual(queue.counts, {'stale': 1})
        self.assertFalse(queue.recent)
        self.assertFalse((self.out / FILE).with_name('作品.1080p-mediainfo.json').exists())
        self.assertEqual(om.lookup_mediainfo(*key[:3]), replacement)
        self.assertFalse(self.store.rows('SELECT * FROM strm_events WHERE run_id=0'))
        self.strm.probe.read.assert_not_awaited()

    async def check_remote_completes_partial(self, *, same_bytes):
        q, entry, source, sig = await self.pending_media(partial_on_scan=True)
        om = self.strm.om
        fp = (*entry.optical_hash, entry.size)
        original, partial = om.media_with_state(*fp)
        self.assertTrue(partial)
        data = original if same_bytes else mediainfo(self.strm.probe.read.return_value.metadata, entry.size)
        digest = hashlib.sha256(data).hexdigest()
        record = om.lookup_resource(*fp)
        before = record['assets'].copy()
        record['assets'] = {'mediainfo': digest}
        calls = []

        def respond(request):
            calls.append((request.method, request.url.path))
            if request.url.path.endswith('/lookup'):
                return httpx.Response(200, json={'resource': record})
            return httpx.Response(200, content=data)

        peer = OMRemote(om, 'https://offline.invalid', 'dummy' * 8, transport=httpx.MockTransport(respond))
        self.addAsyncCleanup(peer.close)
        with patch.object(om, 'complete_media', wraps=om.complete_media) as write:
            q.offer('progress', source, (), sig)
            await q.task
            self.assertEqual(q.counts, {'completed': 1})
            self.strm.probe.read.assert_not_awaited()
            write.assert_not_called()
        expected = [('GET', '/api/om-cache/lookup')]
        if not same_bytes:
            expected.append(('GET', '/api/om-cache/assets/' + digest))
        self.assertEqual(calls, expected)
        self.assertEqual(om.media_with_state(*fp), (data, False))
        self.assertEqual(om.lookup_resource(*fp)['assets'], {**before, 'mediainfo': digest})
        self.assertEqual((self.out / FILE).with_name('作品.1080p-mediainfo.json').read_bytes(), data)
        self.assertFalse(await peer.publish_next())
        q.recent.clear()
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts['hit'], 1)
        self.assertEqual(calls, expected)
        self.strm.probe.read.assert_not_awaited()

    async def test_partial_playback_prefers_complete_remote_over_onemedia(self):
        await self.check_remote_completes_partial(same_bytes=False)

    async def test_partial_playback_same_remote_digest_needs_no_download(self):
        await self.check_remote_completes_partial(same_bytes=True)

    async def test_partial_playback_remote_miss_falls_back_to_one_probe(self):
        q, entry, source, sig = await self.pending_media(partial_on_scan=True)
        om = self.strm.om
        calls = []

        def respond(request):
            calls.append(request.url.path)
            return httpx.Response(200, json={'resource': None})

        peer = OMRemote(om, 'https://offline.invalid', 'dummy' * 8, transport=httpx.MockTransport(respond))
        self.addAsyncCleanup(peer.close)
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(calls, ['/api/om-cache/lookup'])
        self.strm.probe.read.assert_awaited_once()
        self.assertEqual(q.counts, {'completed': 1})
        data, partial = om.media_with_state(*entry.optical_hash, entry.size)
        self.assertFalse(partial)
        self.assertEqual(json.loads(data)[0]['Chapters'][0]['Name'], 'Intro')

    async def test_remote_playback_media_is_exported_without_recontribution(self):
        q, entry, source, sig = await self.pending_media()
        om = self.strm.om
        data = mediainfo(self.strm.probe.read.return_value.metadata, entry.size)

        async def fill(key, name, *, need_media):
            self.assertTrue(need_media)
            resource = om.lookup_resource(*key[:3])
            previous = om.manifest(key)
            resource['assets']['mediainfo'] = om.put_blob(data)
            return om.accept_remote(key, name, resource, previous)

        remote = SimpleNamespace(fill=AsyncMock(side_effect=fill), complete_assets=Mock())
        with patch.object(om, 'remote', remote), patch.object(om, 'complete_media', wraps=om.complete_media) as write:
            q.offer('progress', source, (), sig)
            await q.task
        self.assertEqual(q.counts['completed'], 1)
        remote.fill.assert_awaited_once()
        self.strm.probe.read.assert_not_awaited()
        self.assertEqual(om.lookup_mediainfo(*entry.optical_hash, entry.size), data)
        self.assertEqual((self.out / FILE).with_name('作品.1080p-mediainfo.json').read_bytes(), data)
        write.assert_not_called()
        remote.complete_assets.assert_not_called()

    async def check_export_race(self, *, cached=True, replacement=False, manual=False, original=None):
        q, entry, source, sig = await self.pending_media()
        om = self.strm.om
        key = (*entry.optical_hash, entry.size, '["movie",123,null,[]]')
        data = mediainfo(self.strm.probe.read.return_value.metadata, entry.size)
        if cached:
            self.assertTrue(om.complete_media(key, data, None))
        sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')
        if original is not None:
            sidecar.write_bytes(original)
            owned = json.loads(self.store.rows('SELECT artifacts FROM strm_items')[0]['artifacts'])
            owned[sidecar.relative_to(self.out).as_posix()] = hashlib.sha256(original).hexdigest()
            self.strm.update(self.plan, entry.path, artifacts=json.dumps(owned))
        other = sqlite3.connect(self.store.path, timeout=1)
        self.addCleanup(other.close)
        write = Exports.write
        changed = []

        def change_after_write(exports, name, content, **kwargs):
            digest = write(exports, name, content, **kwargs)
            if not changed and content == data:
                with other:
                    if replacement:
                        cursor = other.execute('UPDATE strm_items SET om_hash=? WHERE plan_id=? AND source=?',
                                               (json.dumps((2, 'a' * 40)), self.plan, entry.path))
                    else:
                        cursor = other.execute('DELETE FROM strm_items WHERE plan_id=? AND source=?',
                                               (self.plan, entry.path))
                    changed.append(cursor.rowcount)
                if manual:
                    sidecar.write_bytes(b'manual')
            return digest

        with patch.object(Exports, 'write', change_after_write), patch.object(om, 'complete_media', wraps=om.complete_media) as save:
            q.offer('progress', source, (), sig)
            await q.task
        self.assertEqual(changed, [1])
        self.assertEqual(q.counts, {'stale': 1})
        self.assertFalse(q.recent)
        self.assertEqual(sidecar.read_bytes() if sidecar.exists() else None, b'manual' if manual else original)
        self.assertFalse(self.store.rows('SELECT * FROM strm_events WHERE run_id=0'))
        self.assertFalse(self.store.rows("SELECT * FROM strm_items WHERE probe_status='ready' OR notice_due IS NOT NULL"))
        self.assertEqual(om.lookup_mediainfo(*key[:3]), data if cached else None)
        self.assertEqual(save.call_count, 0 if cached else 1)
        self.assertEqual(self.strm.probe.read.await_count, 0 if cached else 1)

    async def test_cached_export_deleted_item_removes_new_sidecar(self):
        await self.check_export_race()

    async def test_cached_export_replaced_item_restores_prior_sidecar(self):
        await self.check_export_race(replacement=True, original=b'prior file')

    async def test_cached_export_deleted_item_preserves_concurrent_edit(self):
        await self.check_export_race(manual=True)

    async def test_new_probe_replaced_item_rolls_back_manifest_and_sidecar(self):
        await self.check_export_race(cached=False, replacement=True)

    async def test_uppercase_stored_hash_matches_same_cd2_content(self):
        q, entry, source, sig = await self.pending_media(sha1='E' * 40)
        current = replace(entry, optical_hash=(2, 'e' * 40))
        self.drive.stat.return_value = current
        peer = self.pending_contribution(current)
        peer.fill = AsyncMock(return_value=False)
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts, {'completed': 1})
        self.strm.probe.read.assert_awaited_once()
        self.assertTrue(self.strm.om.lookup_mediainfo(2, 'e' * 40, entry.size))
        self.assertTrue(peer.wake.is_set())

    async def test_uppercase_stored_hash_cannot_overwrite_corrected_identity(self):
        q, entry, source, sig = await self.pending_media(sha1='E' * 40)
        om = self.strm.om
        corrected = (2, 'e' * 40, entry.size, '["movie",333,null,[]]')
        self.assertTrue(om.put(corrected, 'corrected.strm', {'nfo': b'<movie/>'}))
        before = om.lookup(corrected)
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts, {'stale': 1})
        self.assertEqual(om.lookup(corrected), before)
        self.drive.stat.assert_not_awaited()
        self.strm.probe.read.assert_not_awaited()

    async def test_probe_rejects_source_change_disabled_plan_and_expired_binding(self):
        q, entry, source, sig = await self.pending_media()
        self.drive.stat.side_effect = [entry, replace(entry, optical_hash=(2, 'd'*40))]
        q.offer('progress', source, (), sig)
        await q.task
        self.assertIsNone(self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))
        self.assertFalse((self.out / FILE).with_name('作品.1080p-mediainfo.json').exists())
        self.strm.playback_ranges.invalidate()
        q.recent.clear()
        q.offer('progress', source, (), sig)
        await q.task
        self.strm.save(self.settings, self.plan)
        q.recent.clear()
        q.offer('next', source)
        await q.task
        self.assertEqual(q.counts['stale'], 3)
        self.assertEqual(self.drive.stat.await_count, 2)
        self.strm.probe.read.assert_awaited_once()

    async def test_probe_rechecks_plan_and_pointer_before_writeback(self):
        q, entry, source, sig = await self.pending_media()
        pointer = self.out / STREAM
        original = pointer.read_bytes()
        for change in ('pointer', 'settings'):
            with self.subTest(change=change):
                def change_during_probe(*args, **kwargs):
                    if change == 'pointer':
                        pointer.write_bytes(b'edited\n')
                    else:
                        self.strm.save(self.settings, self.plan)
                    return self.strm.probe.read.return_value

                self.strm.probe.read.side_effect = change_during_probe
                q.recent.clear()
                q.offer('progress', source, (), sig)
                await q.task
                self.assertIsNone(self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))
                self.assertFalse((self.out / FILE).with_name('作品.1080p-mediainfo.json').exists())
                if change == 'pointer':
                    self.assertEqual(pointer.read_bytes(), b'edited\n')
                    pointer.write_bytes(original)
        self.assertEqual(q.counts['stale'], 2)
        self.assertEqual(self.strm.probe.read.await_count, 2)

    async def test_probe_yields_at_startup_and_recovers_pruned_entry(self):
        q, entry, source, sig = await self.pending_media()
        om = self.strm.om
        om.db.execute('DELETE FROM om_entries')
        om.db.commit()
        q.play.last_activity = time.monotonic()
        q.offer('progress', source, (), sig)
        await asyncio.sleep(.01)
        self.drive.stat.assert_not_awaited()
        q.play.last_activity = 0
        q.play.resolving = lambda: True
        q.changed.set()
        await asyncio.sleep(.01)
        self.drive.stat.assert_not_awaited()
        q.play.resolving = lambda: False
        # A CD2 episode timer can be asleep for hours while no link is in flight.
        q.play.pending['next'] = asyncio.create_task(asyncio.sleep(3600))
        q.changed.set()
        await asyncio.wait_for(q.task, 3)
        self.assertEqual(q.counts['completed'], 1)
        self.assertTrue(om.lookup_mediainfo(*entry.optical_hash, entry.size))

    async def test_progress_rejects_invalid_full_media_fingerprint(self):
        q, entry, source, sig = await self.pending_media()
        self.strm.probe.read.return_value.analysis = Analysis({'reason':'fingerprint'})
        q.offer('progress', source, (), sig)
        await q.task
        self.assertEqual(q.counts['incomplete'], 1)
        self.assertFalse(self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size))

    @unittest.skipUnless(Probe.available(), 'packaged OneMedia worker required')
    async def test_progress_with_original_bytes_runs_real_onemedia_and_fills_om(self):
        from tests.test_playback_ranges import SparseMKV
        data = bytes(SparseMKV(128)[0:100_000])
        q, entry, source, sig = await self.pending_media(hashlib.sha1(data).hexdigest())
        self.strm.probe = Probe()
        self.addAsyncCleanup(self.strm.probe.close)
        self.drive.uses_guangya = lambda path: True
        self.drive.download_link = AsyncMock(side_effect=AssertionError('cached playback must not sign a URL'))
        q.offer('progress', source, [(0, data, '"v1"')], sig)
        await q.task
        self.assertEqual(q.counts, {'completed': 1})
        self.drive.download_link.assert_not_awaited()
        media = self.strm.om.lookup_mediainfo(*entry.optical_hash, entry.size)
        self.assertIn(b'1920', media)
        self.assertIn(b'vp9', media.lower())
        self.assertEqual(self.store.rows('SELECT bytes FROM strm_onemedia_reads WHERE run_id=0')[0]['bytes'], 0)

    async def test_concurrent_probes_keep_independent_export_settings(self):
        _, entry, _, _ = await self.pending_media()
        other = replace(entry, path=entry.path + '.mkv', id='other', optical_hash=(2, 'f'*40))
        probe = self.strm.probe = Probe()
        probe.available = lambda: True
        worker = SimpleNamespace(stdin=SimpleNamespace(write=Mock(), drain=AsyncMock()))
        probe._ensure_worker = AsyncMock(return_value=worker)
        probe._receive = AsyncMock(return_value=ProbeResult({'state': 'ok', 'bytes': 0}))
        waiting, release = asyncio.Event(), asyncio.Event()

        async def link(path):
            if path == entry.path:
                waiting.set()
                await release.wait()
            return SimpleNamespace(directUrl='https://example.guangyacdn.com/movie', additionalHeaders={}, userAgent='')

        self.drive.download_link = link
        self.drive.uses_guangya = lambda path: True
        counts = {'probe_bytes': 0, 'probe_unknown': 0}
        self.store.set('nova_play_router', {'enabled': True, 'startup_acceleration': False})
        options = ReadOptions(run_id=1, limit=5, counts=counts, media_kind='movie')
        first = asyncio.create_task(self.strm.read_media(self.drive, entry, options))
        try:
            await asyncio.wait_for(waiting.wait(), 2)
            self.store.set('nova_play_router', {'enabled': True, 'startup_acceleration': True})
            await self.strm.read_media(self.drive, other, replace(options, run_id=None, background=True))
        finally:
            release.set()
            await asyncio.wait_for(first, 2)
        packets = [json.loads(call.args[0]) for call in worker.stdin.write.call_args_list]
        # The second operation reaches the worker first, with export enabled.
        self.assertEqual([packet['ExportRanges'] for packet in packets], [True, False])

    async def test_shared_probe_respects_waiters_disabled_range_export(self):
        _, entry, _, _ = await self.pending_media()
        started, release = asyncio.Event(), asyncio.Event()

        async def read(*args, **kwargs):
            started.set()
            await release.wait()
            return ProbeResult(dict(state='ok', bytes=17, tracks=[{'type': 'Video'}]),
                               (ByteSpan(0, b'abc', ''),), Analysis({'state': 'ready'}, prefix=b'p2'))

        self.strm.probe.read.side_effect = read
        counts = {'probe_bytes': 0, 'probe_unknown': 0}
        options = ReadOptions(limit=5, counts=counts, media_kind='movie', background=True)
        owner = asyncio.create_task(self.strm.read_media(self.drive, entry, options))
        await asyncio.wait_for(started.wait(), 2)
        self.store.set('nova_play_router', {'enabled': True, 'startup_acceleration': False})
        waiter = asyncio.create_task(self.strm.read_media(self.drive, entry, replace(options, run_id=1, background=False)))
        await asyncio.sleep(0)
        release.set()
        result, reused = await asyncio.gather(owner, waiter)
        self.assertEqual(result.analysis.prefix, b'p2')
        self.assertEqual(result.spans[0][1], b'abc')
        self.assertEqual(reused.metadata, dict(state='ok', bytes=0, tracks=result.metadata['tracks']))
        self.assertFalse(reused.spans)
        self.assertIsNone(reused.analysis)
        result.metadata['tracks'].clear()
        self.assertEqual(reused.metadata['tracks'], [{'type': 'Video'}])
        self.strm.probe.read.assert_awaited_once()

    async def test_concurrent_om_probe_shares_one_read_and_independent_results(self):
        _, entry, _, _ = await self.pending_media()
        started, release = asyncio.Event(), asyncio.Event()
        async def read(*args, **kwargs):
            started.set()
            await release.wait()
            return ProbeResult({'state':'ok', 'bytes':17}, (ByteSpan(0, b'abc', ''),), head_tail_hash='b' * 64)
        self.strm.probe.read.side_effect = read
        counts = {'probe_bytes':0, 'probe_unknown':0}
        options = ReadOptions(limit=5, counts=counts, media_kind='movie', plan_id=self.plan)
        first = asyncio.create_task(self.strm.read_media(self.drive, entry, options))
        await started.wait()
        second = asyncio.create_task(self.strm.read_media(self.drive, entry, replace(options, run_id=1)))
        await asyncio.sleep(0)
        release.set()
        result, reused = await asyncio.gather(first, second)
        self.assertEqual(result.spans, reused.spans)
        self.assertEqual(reused.head_tail_hash, 'b' * 64)
        self.assertEqual(json.loads(json.dumps(result.metadata)), {'state': 'ok', 'bytes': 17})
        self.assertEqual((reused.metadata['bytes'], counts['probe_bytes']), (0, 17))
        self.strm.probe.read.assert_awaited_once()
        self.assertFalse(self.strm.probe.read.await_args.kwargs.get('background', False))

    async def test_higher_budget_retries_incomplete_shared_probe_once(self):
        _, entry, _, _ = await self.pending_media()
        started, release = asyncio.Event(), asyncio.Event()

        async def read(drive, file, limit, **kwargs):
            started.set()
            await release.wait()
            return ProbeResult({'state': 'ok', 'bytes': limit*100, 'metadataIncomplete': limit == 1})

        self.strm.probe.read.side_effect = read
        counts = {'probe_bytes': 0, 'probe_unknown': 0}

        def request(limit):
            options = ReadOptions(limit=limit, counts=counts, media_kind='movie')
            return asyncio.create_task(self.strm.read_media(self.drive, entry, options))

        small = request(1)
        await started.wait()
        same, larger, other = request(1), request(5), request(5)
        await asyncio.sleep(0)
        release.set()
        results = await asyncio.gather(small, same, larger, other)
        self.assertEqual([r.metadata['metadataIncomplete'] for r in results], [True, True, False, False])
        self.assertEqual([r.metadata['bytes'] for r in results], [100, 0, 500, 0])
        self.assertEqual(counts['probe_bytes'], 600)
        self.assertEqual([call.args[2] for call in self.strm.probe.read.await_args_list], [1, 5])

    async def test_failed_probe_leader_releases_waiter_without_caching_failure(self):
        _, entry, _, _ = await self.pending_media()
        started, release = asyncio.Event(), asyncio.Event()

        async def read(*args, **kwargs):
            if not started.is_set():
                started.set()
                await release.wait()
                raise OSError('probe interrupted')
            return ProbeResult({'state': 'ok', 'bytes': 17})

        self.strm.probe.read.side_effect = read
        counts = {'probe_bytes': 0, 'probe_unknown': 0}
        options = ReadOptions(limit=5, media_kind='movie', counts=counts)
        first = asyncio.create_task(self.strm.read_media(self.drive, entry, options))
        await asyncio.wait_for(started.wait(), 2)
        waiting = asyncio.create_task(self.strm.read_media(self.drive, entry, options))
        await asyncio.sleep(0)
        release.set()
        with self.assertRaisesRegex(OSError, 'probe interrupted'):
            await first
        self.assertEqual((await asyncio.wait_for(waiting, 2)).metadata['bytes'], 17)
        self.assertEqual(counts, {'probe_bytes': 17, 'probe_unknown': 1})
        self.assertEqual((await self.strm.read_media(self.drive, entry, options)).metadata['bytes'], 17)
        self.assertEqual(self.strm.probe.read.await_count, 3)

    async def test_cancelled_probe_waiter_leaves_one_read_for_other_budgets(self):
        _, entry, _, _ = await self.pending_media()
        started, release = asyncio.Event(), asyncio.Event()

        async def read(*args, **kwargs):
            started.set()
            await release.wait()
            return ProbeResult({'state': 'ok', 'bytes': 40, 'metadataIncomplete': False})

        self.strm.probe.read.side_effect = read
        counts = {'probe_bytes': 0, 'probe_unknown': 0}
        options = ReadOptions(limit=1, counts=counts, media_kind='movie')
        first = asyncio.create_task(self.strm.read_media(self.drive, entry, options))
        await started.wait()
        cancelled = asyncio.create_task(self.strm.read_media(self.drive, entry, replace(options, run_id=1, limit=5)))
        waiting = asyncio.create_task(self.strm.read_media(self.drive, entry, replace(options, run_id=2, limit=10)))
        await asyncio.sleep(0)
        cancelled.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await cancelled
        release.set()
        results = await asyncio.wait_for(asyncio.gather(first, waiting), 2)
        self.assertEqual([r.metadata['bytes'] for r in results], [40, 0])
        self.strm.probe.read.assert_awaited_once()
        self.assertFalse(self.strm._probing)
