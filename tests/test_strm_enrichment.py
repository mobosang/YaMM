"""STRM push coalescing and durable automatic OneMedia work, with no external I/O."""
import asyncio
import json
import time
from dataclasses import replace
from pathlib import PurePosixPath
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx

from app import cd2
from app.organizer_lookup import LookupError
from app.organizer_rules import Review
from app.store import Store
from app.strm_enrichment import enrich_one
from app.strm_metadata import ProbeResult, StrmMetadata
from app.strm_queue import (PUSH_BATCH_SIZE, echo_candidates, enqueue_paths, fold_rename_echoes,
                            handoff, queue_counts, ready_paths)
from tests.test_strm import FILE, MOUNT, SOURCE, STREAM, StrmTestCase


VIDEO = SOURCE + '/' + FILE
PARENT = VIDEO.rpartition('/')[0]
OLD = PARENT + '/release.mkv'


class AutoExportTests(StrmTestCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.entry = replace(self.drive.records[VIDEO], id='123', optical_hash=(3, 'a' * 40))
        self.drive.records[VIDEO] = self.entry
        self.sidecar = (self.out / FILE).with_name('作品.1080p-mediainfo.json')
        self.media = ProbeResult({
            'state': 'ok', 'bytes': 32768, 'container': 'matroska', 'ticks': 90_000_000,
            'tracks': [{'type': 'Video', 'codec': 'h264', 'width': 1920, 'height': 1080}]},
            head_tail_hash='b' * 64)
        self.reader = AsyncMock(return_value=self.media)
        self.strm.probe = SimpleNamespace(available=lambda: True, read=self.reader)
        self.configure()

    def configure(self, **kwargs):
        config = self.settings.model_copy(update={'mode': 'push', 'probe': True, **kwargs})
        self.strm.save(config, self.plan)

    async def push(self, *paths):
        run = self.strm.start(self.plan, 'push', paths or (VIDEO,))
        await self.strm.running
        summary = self.store.rows('SELECT * FROM strm_runs WHERE id=?', (run,))[0]
        self.assertEqual((summary['state'], summary['issues']), ('done', 0), summary)

    def item(self):
        return self.store.rows('SELECT * FROM strm_items WHERE source=?', (VIDEO,))[0]

    async def fail_push(self):
        self.strm.defer_path(self.plan, VIDEO, 0)
        run = self.strm.start(self.plan, 'push', [VIDEO])
        await self.strm.running
        self.assertEqual(self.store.rows('SELECT issues FROM strm_runs WHERE id=?', (run,)), [{'issues': 1}])
        return self.item()

    async def test_first_failure_survives_early_echo_directory_scan_restart_and_exhaustion(self):
        error = LookupError('获取 TMDB 图片失败或超时')
        with patch.object(StrmMetadata, 'describe', AsyncMock(side_effect=error)) as lookup:
            for n, delay in enumerate((60, 300, 1800), 1):
                before = time.time()
                row = await self.fail_push()
                self.assertEqual((row['fingerprint'], row['review_attempts']), ('', n))
                self.assertTrue(before + delay <= row['review_due'] <= time.time() + delay)
                self.strm.defer_path(self.plan, VIDEO, 0)
                await self.push()
                await self.push(PARENT)
                self.assertEqual(self.strm.pending[self.plan][VIDEO], row['review_due'])
                self.assertEqual(queue_counts(self.store.db)[self.plan]['generation_retries'], 1)
                self.assertEqual(lookup.await_count, n)
                if n == 1:
                    reopened = Store(self.root)
                    try:
                        self.assertEqual(reopened.rows('SELECT review_key,review_due FROM strm_items')[0],
                                         dict(review_key=row['review_key'], review_due=row['review_due']))
                    finally:
                        reopened.db.close()
                self.store.execute('UPDATE strm_items SET review_due=1')
            row = await self.fail_push()
            self.assertEqual((row['review_attempts'], row['review_due']), (4, None))
            for _ in range(3):
                self.strm.defer_path(self.plan, VIDEO, 0)
                await self.push()
            self.assertNotIn(self.plan, self.strm.pending)
            self.assertEqual(lookup.await_count, 4)
            self.assertEqual(len(self.strm.logs(self.plan)['events']), 4)
        self.assertEqual((await self.scan())['generated'], 1)
        self.assertEqual((self.item()['review_attempts'], self.item()['review_key']), (0, ''))

    async def test_replacement_failure_preserves_success_identity_and_changed_hash_unblocks(self):
        await self.push()
        original = self.item()
        new = replace(self.entry, id='456', optical_hash=(3, 'b' * 40))
        self.drive.records[VIDEO] = new
        with patch.object(StrmMetadata, 'describe', AsyncMock(side_effect=Review('需人工核对'))) as lookup:
            failed = await self.fail_push()
            self.assertEqual((failed['fingerprint'], failed['om_hash']),
                             (original['fingerprint'], original['om_hash']))
            self.assertIsNone(failed['review_due'])
            await self.push()
            lookup.assert_awaited_once()
        self.drive.records[VIDEO] = replace(new, optical_hash=(3, 'c' * 40))
        await self.push()
        self.assertEqual((self.item()['state'], self.item()['review_key']), ('done', ''))

    async def test_later_handoff_survives_failure_then_restores_retry_deadline(self):
        async def collide(*args):
            with self.store.db as db:
                handoff(db, 1, VIDEO)
            raise LookupError('temporary')
        with patch.object(StrmMetadata, 'describe', side_effect=collide):
            row = await self.fail_push()
        self.assertEqual(self.strm.pending[self.plan][VIDEO], 0)
        await self.push()
        self.assertEqual(self.strm.pending[self.plan][VIDEO], row['review_due'])

    async def test_bad_optional_image_is_not_cached_and_does_not_block_export(self):
        def upstream(req):
            if req.url.path.endswith('/p.jpg'):
                return httpx.Response(200, content=b'<html>invalid</html>')
            return self.upstream(req)
        async with httpx.AsyncClient(transport=httpx.MockTransport(upstream)) as client:
            with patch.object(self.strm, 'http', client):
                await self.push()
                await self.push()
        self.assertTrue((self.out / STREAM).is_file())
        self.assertFalse(list(self.out.rglob('poster.jpg')))
        self.assertEqual(len(list(self.out.rglob('fanart.jpg'))), 1)
        self.assertEqual(self.item()['state'], 'done')
        self.assertNotIn('poster', json.loads(self.strm.om.db.execute('SELECT assets FROM om_entries').fetchone()[0]))
        self.assertNotIn(self.plan, self.strm.pending)
        self.reader.assert_not_awaited()

    def receipt(self, state='done'):
        plan = {'destination': VIDEO, 'incoming': {'optical_hash': self.entry.optical_hash},
                'steps': [{'source': OLD, 'mode': 'rename', 'destination': VIDEO}]}
        self.store.execute("""INSERT INTO organizer_files
            (scope,source,file_id,size,modified,state,destination,plan,created,updated)
            VALUES ('scope','original',?,?,'1',?,?,?,1,2)""",
            (self.entry.id, self.entry.size, state, VIDEO, json.dumps(plan)))
        with self.store.db as db:
            if state == 'done':
                handoff(db, 1, VIDEO)
            enqueue_paths(db, self.plan, SOURCE, [OLD], time.time() - 1, event=True)

    async def test_confirmed_rename_skips_missing_old_name_and_prioritizes_handoff(self):
        self.receipt()
        with self.store.db as db:
            enqueue_paths(db, self.plan, SOURCE, [VIDEO], time.time() + 30, event=True)
        self.drive.stat = AsyncMock(wraps=self.drive.stat)
        self.assertEqual(queue_counts(self.store.db)[self.plan]['handoff_count'], 1)
        await self.push(*ready_paths(self.store.db, self.plan, time.time()))
        self.assertNotIn(OLD, [c.args[0] for c in self.drive.stat.await_args_list])
        self.assertNotIn(self.plan, self.strm.pending)
        self.assertTrue((self.out / STREAM).is_file())
        self.reader.assert_not_awaited()

    def test_rename_needs_matching_file_and_event_revision(self):
        self.receipt()
        db = self.store.db
        for entries in ([replace(self.entry, id='another')], [replace(self.entry, size=2)],
                        [replace(self.entry, optical_hash=(3, 'c' * 40))],
                        [self.entry, replace(self.entry, path=OLD)], [self.entry, self.entry], []):
            self.assertFalse(fold_rename_echoes(db, self.plan, 1, echo_candidates(db, self.plan, PARENT), entries))
        before = echo_candidates(db, self.plan, PARENT)
        self.assertIn(OLD, before)
        with db:
            enqueue_paths(db, self.plan, SOURCE, [OLD], time.time() + 5, event=True)
            self.assertFalse(fold_rename_echoes(db, self.plan, 1, before, [self.entry]))
        self.assertIn(OLD, self.strm.pending[self.plan])
        self.assertNotIn(OLD, echo_candidates(db, self.plan, PARENT))

    def test_retiring_other_versions_after_rename_does_not_hide_the_receipt(self):
        self.receipt()
        db = self.store.db
        plan = json.loads(db.execute('SELECT plan FROM organizer_files').fetchone()[0])
        plan['steps'].append({'mode': 'recycle', 'retire': True, 'source': 'another'})
        with db:
            db.execute('UPDATE organizer_files SET plan=?', (json.dumps(plan),))
            echoes = echo_candidates(db, self.plan, PARENT)
            self.assertEqual(fold_rename_echoes(db, self.plan, 1, echoes, [self.entry]), {OLD})

    async def test_existing_old_pointer_is_pruned_and_reused_name_is_preserved(self):
        self.drive.records[OLD] = replace(self.entry, path=OLD, id='456', optical_hash=(3, 'c' * 40))
        self.receipt()
        await self.push(OLD, VIDEO)
        old_pointer = (self.out / FILE).with_name('release.strm')
        self.assertTrue(old_pointer.is_file())
        del self.drive.records[OLD]
        self.strm.defer_path(self.plan, OLD, 0)
        self.assertNotIn(OLD, echo_candidates(self.store.db, self.plan, PARENT))
        await self.push(OLD, VIDEO)
        self.assertFalse(old_pointer.exists())
        self.assertTrue((self.out / STREAM).is_file())

    async def test_mid_rename_defers_without_losing_a_failed_move(self):
        self.receipt('moving')
        self.drive.records[OLD] = replace(self.drive.records.pop(VIDEO), path=OLD)
        await self.push(OLD)
        self.assertGreater(self.strm.pending[self.plan][OLD], time.time())
        self.assertFalse(self.store.rows('SELECT * FROM strm_items'))
        self.store.execute("UPDATE organizer_files SET state='review'")
        self.strm.defer_path(self.plan, OLD, 0)
        await self.push(OLD)
        self.assertTrue((self.out / FILE).with_name('release.strm').is_file())

    def test_large_archive_stream_still_allows_real_events(self):
        with self.store.db as db:
            for n in range(100):
                handoff(db, 1, f'{PARENT}/{n}.mkv')
            enqueue_paths(db, self.plan, SOURCE, [PARENT, OLD], 1, event=True)
            batch = ready_paths(db, self.plan, time.time())
        self.assertEqual(len(set(batch)), PUSH_BATCH_SIZE)
        self.assertTrue({PARENT, OLD}.issubset(batch))

    async def test_nova_receives_pointer_before_probe_and_restart_keeps_work(self):
        self.nova_readonly = True
        self.configure(emby_notify=True, notify_target='novaemby', emby_url='http://nova:8098',
                       emby_token='test', emby_root='/nova-strm', emby_delay=0)
        await self.push()
        self.assertEqual((self.out / STREAM).read_text(), MOUNT + '/' + FILE + '\n')
        self.assertTrue((self.out / FILE).with_suffix('.nfo').exists())
        self.assertFalse(self.sidecar.exists())
        self.assertEqual(self.item()['probe_status'], 'queued')
        queues = queue_counts(self.store.db)[self.plan]
        self.assertEqual((queues['probe_pending'], queues['notice_pending'], queues['pending_count']), (1, 1, 0))
        await self.strm.notify(self.plan, self.strm.plan(self.plan))
        self.assertEqual(sum(r.method == 'POST' for r in self.requests), 1)
        self.reader.assert_not_awaited()
        reopened = Store(self.root)
        self.addCleanup(reopened.db.close)
        self.strm.store = reopened
        self.assertTrue(await enrich_one(self.strm))
        self.assertTrue(self.sidecar.is_file())
        self.assertEqual(self.item()['probe_status'], 'ready')
        self.assertIsNone(self.item()['probe_due'])
        self.assertEqual(self.strm.om.get_head_tail_hash(*self.entry.optical_hash, self.entry.size), 'b' * 64)
        self.assertEqual(self.store.rows('SELECT bytes FROM strm_onemedia_reads'), [{'bytes': 32768}])
        await self.strm.notify(self.plan, self.strm.plan(self.plan))
        self.assertEqual(sum(r.method == 'POST' for r in self.requests), 1)
        self.assertFalse(await enrich_one(self.strm))
        self.reader.assert_awaited_once()
        self.assertTrue(self.reader.await_args.kwargs['background'])

    async def test_poll_without_hash_holds_ordinary_emby_until_sidecar(self):
        self.drive.records[VIDEO] = replace(self.entry, optical_hash=None)
        self.configure(mode='poll', emby_notify=True, emby_url='http://fake/emby',
                       emby_token='test', emby_root='/new', emby_delay=0)
        self.strm.start(self.plan, 'poll')
        await self.strm.running
        self.reader.assert_not_awaited()
        self.assertIsNone(self.item()['notice_due'])
        self.assertEqual(self.item()['notice_status'], '等待媒体信息')
        self.assertTrue(await enrich_one(self.strm))
        self.assertTrue(self.sidecar.is_file())
        self.assertEqual(self.item()['notice_type'], 'Created')
        self.assertIsNotNone(self.item()['notice_due'])
        self.assertFalse(self.strm.om.db.execute('SELECT 1 FROM om_entries').fetchone())

    async def test_playback_and_same_pointer_have_priority(self):
        await self.push()
        self.strm.playback = SimpleNamespace(playback_busy=lambda quiet: True, probes=None)
        self.drive.stat = AsyncMock(wraps=self.drive.stat)
        self.assertFalse(await enrich_one(self.strm))
        self.strm.playback = None
        self.strm.active_export = (self.plan, PurePosixPath(VIDEO).with_suffix('.strm'))
        await enrich_one(self.strm)
        self.drive.stat.assert_not_awaited()
        self.reader.assert_not_awaited()
        self.assertEqual(self.item()['probe_status'], 'queued')
        self.strm.active_export = None
        await self.scan()
        self.reader.assert_awaited_once()
        self.assertFalse(await enrich_one(self.strm))

    async def test_unowned_sidecar_is_never_overwritten(self):
        await self.push()
        self.sidecar.write_bytes(b'manual')
        await enrich_one(self.strm)
        self.reader.assert_not_awaited()
        self.assertEqual(self.sidecar.read_bytes(), b'manual')
        self.assertEqual(self.item()['probe_status'], 'unowned')

    async def test_changed_identity_during_read_never_commits(self):
        await self.push()

        async def replace_file(*args, **kwargs):
            self.drive.records[VIDEO] = replace(self.entry, optical_hash=(3, 'd' * 40))
            return self.media

        self.reader.side_effect = replace_file
        await enrich_one(self.strm)
        self.assertEqual(self.item()['probe_status'], 'stale')
        self.assertFalse(self.sidecar.exists())
        self.assertFalse(self.strm.om.lookup_mediainfo(*self.entry.optical_hash, self.entry.size))

    async def test_siblings_share_fresh_checks_but_reject_individual_changes(self):
        paths = []
        for i in range(4):
            path = f'{PARENT}/release-{i}.mkv'
            paths.append(path)
            self.drive.records[path] = replace(self.entry, path=path, id=str(i), optical_hash=(3, f'{i+1:040x}'))
        await self.push(*paths)
        self.drive.children = AsyncMock(wraps=self.drive.children)
        self.drive.stat = AsyncMock(wraps=self.drive.stat)
        manual = (self.out / FILE).with_name('release-1-mediainfo.json')

        async def change_before_commit(*args, **kwargs):
            self.assertEqual(cd2._read_context.get()[0], 'prefetch')
            if self.reader.await_count == 4:
                self.drive.records[paths[0]] = replace(self.drive.records[paths[0]], modified='2')
                manual.write_bytes(b'manual')
            return self.media

        self.reader.side_effect = change_before_commit
        await enrich_one(self.strm)
        states = self.store.rows('SELECT probe_status FROM strm_items ORDER BY source')
        self.assertEqual([row['probe_status'] for row in states], ['stale', 'unowned', 'ready', 'ready'])
        self.assertEqual(manual.read_bytes(), b'manual')
        self.assertEqual(self.drive.children.await_count, 2)
        self.assertTrue(all(c.kwargs['refresh'] for c in self.drive.children.await_args_list))
        self.drive.stat.assert_not_awaited()
        self.assertFalse(await enrich_one(self.strm))

    async def test_same_fingerprint_and_later_push_reuse_complete_media(self):
        self.drive.records[OLD] = replace(self.entry, id='456', path=OLD)
        await self.push(VIDEO, OLD)
        self.assertTrue(await enrich_one(self.strm))
        self.assertTrue(await enrich_one(self.strm))
        self.assertFalse(await enrich_one(self.strm))
        self.assertTrue(self.sidecar.exists())
        self.assertTrue(self.sidecar.with_name('release-mediainfo.json').exists())
        third = PARENT + '/other.mkv'
        self.drive.records[third] = replace(self.entry, id='789', path=third)
        await self.push(third)
        self.assertFalse(await enrich_one(self.strm))
        self.assertTrue(self.sidecar.with_name('other-mediainfo.json').exists())
        self.reader.assert_awaited_once()

    async def test_failed_probe_cannot_poison_another_id_with_the_same_hash(self):
        self.drive.records[OLD] = replace(self.entry, id='456', path=OLD)
        self.reader.side_effect = [TimeoutError(), self.media]
        await self.push(VIDEO, OLD)
        self.assertTrue(await enrich_one(self.strm))
        self.assertTrue(await enrich_one(self.strm))
        rows = self.store.rows('SELECT source,probe_status FROM strm_items ORDER BY source')
        self.assertCountEqual([r['probe_status'] for r in rows], ['retry', 'ready'])
        self.assertEqual(self.reader.await_count, 2)
        self.store.execute("UPDATE strm_items SET probe_due=1 WHERE probe_status='retry'")
        self.assertTrue(await enrich_one(self.strm))
        self.assertEqual(self.reader.await_count, 2)
        self.assertEqual(self.store.rows("SELECT count(*) AS n FROM strm_items WHERE probe_status='ready'")[0]['n'], 2)

    async def test_post_check_is_next_precheck_on_the_same_connection(self):
        paths = [f'{PARENT}/release-{i}.mkv' for i in range(8)]
        for i, path in enumerate(paths, 1):
            self.drive.records[path] = replace(self.entry, path=path, id=str(i), optical_hash=(3, f'{i:040x}'))
        await self.push(*paths)
        self.drive.children = AsyncMock(wraps=self.drive.children)
        self.drive.stat = AsyncMock(wraps=self.drive.stat)
        await enrich_one(self.strm)
        self.assertEqual(self.reader.await_count, 8)
        self.assertEqual(self.drive.children.await_count, 3)
        self.drive.stat.assert_not_awaited()
        self.assertFalse(await enrich_one(self.strm))

    async def test_failed_postcheck_charges_only_the_read_siblings(self):
        paths = [f'{PARENT}/release-{i}.mkv' for i in range(6)]
        for i, path in enumerate(paths, 1):
            self.drive.records[path] = replace(self.entry, path=path, id=str(i), optical_hash=(3, f'{i:040x}'))
        await self.push(*paths)
        self.drive.children = AsyncMock(side_effect=[
            list(self.drive.records.values()), cd2.DriveError('temporary lookup failure')])
        await enrich_one(self.strm)
        self.assertEqual(self.reader.await_count, 4)
        queues = queue_counts(self.store.db)[self.plan]
        self.assertEqual((queues['probe_pending'], queues['retry_count']), (2, 4))
        self.assertFalse(list(self.out.rglob('*-mediainfo.json')))

    async def test_manual_mode_cancels_ordinary_emby_wait_and_pending_probe(self):
        self.configure(emby_notify=True, emby_url='http://fake/emby',
                       emby_token='test', emby_root='/new', emby_delay=0)
        await self.push()
        self.assertEqual(self.item()['notice_status'], '等待媒体信息')
        self.configure(mode='manual', emby_notify=True, emby_url='http://fake/emby',
                       emby_token='test', emby_root='/new', emby_delay=0)
        self.assertIsNone(self.item()['probe_due'])
        self.assertEqual(self.item()['notice_status'], '配置已变化，已取消')
        self.assertFalse(await enrich_one(self.strm))
        self.reader.assert_not_awaited()
        self.assertTrue((self.out / STREAM).exists())

    async def test_changed_mount_account_blocks_automatic_read(self):
        root = self.drive.records[SOURCE]
        self.drive.records[SOURCE] = replace(root, account='first')
        self.drive.records[VIDEO] = replace(self.entry, account='first')
        await self.push()
        self.drive.records[VIDEO] = replace(self.entry, account='second')
        await enrich_one(self.strm)
        self.reader.assert_not_awaited()
        self.assertEqual(self.item()['probe_status'], 'stale')
        self.assertFalse(self.sidecar.exists())

    async def test_large_directory_falls_back_to_exact_lookups(self):
        self.drive.records[OLD] = replace(self.entry, path=OLD, id='456', optical_hash=(3, 'c' * 40))
        await self.push(VIDEO, OLD)
        self.drive.children = AsyncMock(side_effect=cd2.DirectoryTooLarge('large'))
        self.drive.stat = AsyncMock(wraps=self.drive.stat)
        await enrich_one(self.strm)
        self.assertEqual(self.drive.stat.await_count, 4)
        self.assertEqual(self.reader.await_count, 2)
        self.assertFalse(await enrich_one(self.strm))

    async def test_playback_between_siblings_yields_and_keeps_the_other_item(self):
        self.drive.records[OLD] = replace(self.entry, path=OLD, id='456', optical_hash=(3, 'c' * 40))
        await self.push(VIDEO, OLD)

        async def start_playback(*args, **kwargs):
            self.strm.playback = SimpleNamespace(playback_busy=lambda quiet: True, probes=None)
            return self.media

        self.reader.side_effect = start_playback
        await enrich_one(self.strm)
        self.assertFalse(await enrich_one(self.strm))
        self.reader.assert_awaited_once()
        self.assertEqual(queue_counts(self.store.db)[self.plan]['probe_pending'], 1)
        self.strm.playback = None
        self.reader.side_effect = None
        await enrich_one(self.strm)
        self.assertEqual(queue_counts(self.store.db)[self.plan]['probe_pending'], 0)
        self.assertEqual(self.reader.await_count, 2)

    async def test_cancellation_and_disable_during_probe(self):
        await self.push()
        waiting = asyncio.Event()

        async def stall(*args, **kwargs):
            waiting.set()
            await asyncio.Event().wait()

        self.reader.side_effect = stall
        task = asyncio.create_task(enrich_one(self.strm))
        await asyncio.wait_for(waiting.wait(), timeout=3)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertIsNone(self.strm.probing_plan)
        self.assertIsNotNone(self.item()['probe_due'])

        async def disable(*args, **kwargs):
            self.configure(probe=False)
            return self.media

        self.reader.side_effect = disable
        await enrich_one(self.strm)
        self.assertFalse(self.sidecar.exists())
        self.assertIsNone(self.item()['probe_due'])
        self.assertFalse(await enrich_one(self.strm))
        self.assertEqual(self.reader.await_count, 2)
