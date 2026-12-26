"""Offline same-season native archive replay. --paced uses the production send clocks."""
import argparse
import asyncio
import json
import sys
import time
import unittest
from unittest.mock import patch
from collections import Counter, defaultdict
from dataclasses import replace

from app import organizer
from app.cloud import Cloud, DOWNLOAD_API, NATIVE_QPS
from app.organizer_guangya import NativePlanReads
from app.organizer_metrics import detail_work
from app.organizer_rules import filename_quality
from app.organizer_schedule import DirectoryPrefix
from scripts.benchmark_organizer_local import rolling_peak
from tests.test_organizer_guangya import NativeArchiveTests


class Series(NativeArchiveTests):
    async def runTest(self):
        episodes, padding = self.options.episodes, self.options.padding
        interval = self.options.upgrade_every
        if interval:
            self.upgrade()
            del self.cloud.delete_cleanup_targets, self.cloud.task
            self.entries.pop('17')
        if self.options.wash or interval:
            self.org.save(dict(wash=True, stable_seconds=5, scan_concurrency=4))
        if self.options.cold_season:
            self.assertFalse(interval, 'a new season cannot have existing residents')
        else:
            self.entries['15'] = self.season
        self.entries.pop('16')
        expected, residents, removed = {}, {}, []
        versions = self.options.versions
        if versions:
            self.assertFalse(interval, 'test multiple slots separately from replacements')
            self.org.save(dict(wash=True, stable_seconds=5))
            self.org.import_rules("""
quality:
  - id: balanced
    version: {enabled: true, dimensions: [resolution], max_versions: 2}
""")
        if self.options.expired_proof:
            # Expire each initial planning result, never the new proof
            # acquired inside the same submission turn.
            target = NativePlanReads.target

            async def expire(reads, *args, **kwargs):
                result = await target(reads, *args, **kwargs)
                if reads.proof and not getattr(reads, 'expired', False):
                    reads.proof = replace(reads.proof, finished=time.monotonic()-2)
                    reads.expired = True
                return result

            self.enterContext(patch.object(NativePlanReads, 'target', expire))
        for i in range(1, episodes + 1):
            fid = str(i+1000)
            ep = (i+1)//2 if versions else i
            suffix = (' - 1080p' if i % 2 else ' - 2160p') if versions else ''
            name = f'S01E{ep:02}{suffix}.mkv'
            self.entries[fid] = replace(self.original, id=fid, path=f'{self.parent.path}/{name}',
                                        optical_hash=(3, f'{i:040x}'))
            expected[fid] = f'{self.season.path}/目标剧 - {name}'
            if interval and i % interval == 0:
                old = str(i+3000)
                residents[old] = fid
                self.entries[old] = replace(self.original, id=old, path=expected[fid],
                                            optical_hash=(3, f'{i+3000:040x}'))
        for i in range(padding):
            fid = str(i+2000)
            self.entries[fid] = replace(self.original, id=fid, path=f'{self.parent.path}/{i}.txt')
        for i in range(self.options.root_padding):
            fid = str(i + 10000)
            self.entries[fid] = replace(self.original, id=fid, path=f'{self.source.path}/root-{i}.txt')

        arrival = self.options.arrival
        self.assertLess(arrival, episodes)
        delayed = {}
        if arrival:
            self.org.save(dict(transfer_trigger=True, merge_seconds=0))
            for fid in list(expected)[-arrival:]:
                delayed[fid] = self.entries.pop(fid)

        base = self.org.identify_candidate.return_value
        first_identified = None

        async def identify(lookup, rules, config, entry, **kwargs):
            nonlocal first_identified
            if first_identified is None:
                first_identified = time.monotonic() - start
            ep = int(entry.id) - 1000
            if versions:
                ep = (ep + 1)//2
            return replace(base, clues=replace(base.clues, episodes=(ep,)),
                           facts=filename_quality(entry.name, rules) if versions else base.facts,
                           final_name=expected[entry.id].rsplit('/', 1)[1])

        self.org.identify_candidate.side_effect = identify
        rechecks = 0
        if self.options.recheck_next:
            # Controlled pressure test: one queued source verification after
            # each confirmed batch. The same input and schedule on both builds.
            execute = organizer.execute_archive

            async def archive_then_verify(org, context, *args):
                nonlocal rechecks
                result = await execute(org, context, *args)
                next_entry = next((self.entries[fid] for fid in expected if fid in self.entries
                                   and self.entries[fid].path.startswith(self.parent.path + '/')), None)
                if next_entry:
                    view = context.read_drive
                    entry = replace(next_entry, account=view.account)
                    async with detail_work('verify'):
                        self.assertEqual(await view.admit(entry, 0), entry)
                    rechecks += 1
                return result

            self.enterContext(patch.object(organizer, 'execute_archive', archive_then_verify))
        starts, times, listings = defaultdict(list), [], Counter()
        playback = interrupted_run = None
        detail_ids, endpoint_wait, backoff = Counter(), Counter(), Counter()
        if self.options.staged_queue:
            # A deterministic producer: at the initial lookup only two episodes
            # are ready. The next two become visible during the second detail.
            upcoming = DirectoryPrefix.upcoming

            def staged(prefix, *, recycle=False):
                members = upcoming(prefix, recycle=recycle)
                if recycle or not members or detail_ids[members[0].entry.id]:
                    return members
                return members[:1]

            self.enterContext(patch.object(DirectoryPrefix, 'upcoming', staged))
        first_move = None
        moved_at = {}
        original_info = self.info

        def info(entry):
            data = original_info(entry)
            if entry.id in moved_at:
                data['ctime'] = moved_at[entry.id]
            return data

        self.info = info

        async def simulate(url, data, token):
            nonlocal playback, first_move, interrupted_run
            times.append(time.monotonic())
            starts[url].append(times[-1])
            if self.options.paced and hasattr(self.cloud, '_native_samples'):
                _, _, local, wait = self.cloud._native_samples[url][-1]
                endpoint_wait[url] += local
                backoff[url] += wait
            if url.endswith('/get_file_detail'):
                detail_ids[data['fileId']] += 1
            if url.endswith('/move_file') and first_move is None:
                first_move = times[-1] - start
            if url == DOWNLOAD_API:
                return {}
            if url.endswith('/delete_file'):
                old, = data['fileIds']
                self.assertIn(old, residents)
                new = residents[old]
                self.assertEqual(self.entries[new].path, self.season.path + '/' + self.entries[new].name)
                self.assertEqual(self.entries.pop(old).path, expected[new])
                self.assertTrue(self.store.rows('SELECT 1 FROM directory_clear_claims WHERE file_id=?', (old,)))
                removed.append(old)
                return {'data': {'taskId': 'recycle-' + old}}
            if str(data.get('taskId', '')).startswith('recycle-'):
                return {'data': {'status': 2}}
            if url.endswith('/get_file_list'):
                listings[data['parentId']] += 1
                if self.options.paced and playback is None and data['parentId'] == self.season.id:
                    playback = asyncio.create_task(Cloud.raw(self.cloud, DOWNLOAD_API, {}, 't'))
                    await asyncio.sleep(0)
            elif playback:
                self.assertTrue(playback.done(), 'background request passed a queued player')
            response = await self.response(url, data, token, probe=True, before_send=lambda: None)
            if self.options.move_ctime and url.endswith('/move_file'):
                moved_at.update(dict.fromkeys(data['fileIds'], int(time.time())))
            if delayed and url.endswith('/rename'):
                # A confirmed transfer into the SAME directory as the full scan.
                self.entries.update(delayed)
                delayed.clear()
                with self.store.db:
                    self.org.triggers.enqueue(1, self.parent.path, 'transfer', time.time())
                interrupted_run = self.org.active_run
                interrupted_run.turns.next_poll = 0
            return response

        async def send(url, data, token, **opts):
            self.assertTrue(opts['probe'])
            if self.options.paced:
                return await Cloud.raw(self.cloud, url, data, token, **opts)
            opts['before_send']()
            return await simulate(url, data, token)

        self.cloud._raw, self.cloud.raw = simulate, send
        start = time.monotonic()
        self.org.start(1)
        await self.org.execute_run(self.org.ready_run())
        scans, followups, first_completed = 0, 0, len(self.renamed)
        if arrival:
            progress = json.loads(self.store.rows('SELECT local_progress FROM organizer_trigger_state')[0]['local_progress'])
            self.assertGreater(progress['index'].get('transfer_turns', 0), 0)
            scans = progress['scanned']
            # Include deferred work and its real cooldown. Never compare the cost
            # of processing only the first pass with a complete 100-episode run.
            while self.store.rows('SELECT 1 FROM organizer_changes') and followups < 3:
                due = self.store.rows('SELECT min(retry_at) due FROM organizer_changes')[0]['due']
                await asyncio.sleep(max(0, due - time.time()))
                reason, batch = self.org.triggers.due(1, self.org.config(), time.time())
                self.assertEqual(reason, 'transfer')
                self.org.start(1, trigger=reason, batch=batch)
                await self.org.execute_run(self.org.ready_run())
                stats = self.store.rows('SELECT local_progress FROM organizer_trigger_state')[0]
                scans += json.loads(stats['local_progress'])['scanned']
                followups += 1
            self.assertFalse(self.store.rows('SELECT 1 FROM organizer_changes'))
        elapsed = time.monotonic() - start
        if playback:
            await playback
        run = self.store.rows("SELECT state,message FROM organizer_runs")[-1]
        self.assertEqual(run['state'], 'done', run['message'])
        failures = self.store.rows("SELECT state,message FROM organizer_files WHERE state<>'done' LIMIT 3")
        self.assertFalse(failures, failures)
        self.assertEqual({fid: self.entries[fid].path for fid in expected}, expected)
        self.assertCountEqual([fid for group in self.moves for fid in group], list(expected))
        self.assertCountEqual(removed, list(residents))
        if versions:
            order = [fid for batch in self.moves for fid in batch]
            for i in range(1, episodes, 2):
                self.assertLess(order.index(str(i+1000)), order.index(str(i+1001)))
            for group in self.moves:
                self.assertEqual(len(group), len({(int(fid)+1)//2 for fid in group}))
        self.assertTrue(all(1 <= len(group) <= 4 for group in self.moves))
        self.assertTrue(all(len(group) == 1 or not set(group).intersection(residents.values())
                            for group in self.moves))
        self.assertEqual(len(self.renamed), episodes)
        self.org.drive.assert_not_called()
        requests = len(times) - len(starts[DOWNLOAD_API])
        ordinary = [group for group in self.moves if not set(group).intersection(residents.values())]
        ordinary_details = [detail_ids[fid] for batch in ordinary for fid in batch]
        result = dict(episodes=episodes, padding=padding, wash=bool(self.options.wash or interval or versions),
                      versions=versions, expired_proof=self.options.expired_proof,
                      move_ctime=self.options.move_ctime, cold_season=self.options.cold_season,
                      staged_queue=self.options.staged_queue,
                      upgrades=len(removed), ordinary_batches=len(ordinary),
                      ordinary_fill=round(100*(episodes-len(removed))/(4*len(ordinary)), 1) if ordinary else None,
                      batches=len(self.moves), fill=round(100*episodes/(4*len(self.moves)), 1),
                      requests=requests, per100=round(requests*100/episodes, 1),
                      calls={url.rsplit('/', 1)[1]: len(seq) for url, seq in starts.items() if seq},
                      root_pages=listings[self.source.id], source_pages=listings[self.parent.id],
                      season_pages=listings[self.season.id],
                      detail_source=detail_ids[self.parent.id], detail_target=detail_ids[self.season.id],
                      ordinary_detail_histogram=dict(Counter(ordinary_details)),
                      ordinary_detail_mean=round(sum(ordinary_details)/len(ordinary_details), 3) if ordinary else None,
                      detail_upgrade=sum(detail_ids[k] for k in residents.values()),
                      detail_old=sum(detail_ids[k] for k in residents),
                      detail_video=sum(detail_ids[k] for k in expected))
        if arrival:
            result.update(arrival=arrival, turns=progress['index']['transfer_turns'],
                          yields=progress['index'].get('transfer_yields', 0), scans=scans,
                          resumed=progress['index'].get('transfer_resumed', 0),
                          recognition_reuse=progress['index'].get('transfer_recognition_reuse', 0),
                          root_detail_reuse=progress['index'].get('discovery_detail_reuse', 0),
                          first_completed=first_completed, followups=followups,
                          shared=progress['index'].get('transfer_shared', 0),
                          identified=self.org.identify_candidate.await_count,
                          pending_events=len(self.store.rows('SELECT 1 FROM organizer_changes')))
            files = interrupted_run.status({}).get('file_progress')
            if files:
                result['first_progress'] = files
                self.assertEqual(files['done'], first_completed)
                self.assertEqual(files['total'], sum(files[k] for k in ('done', 'retired', 'pending', 'review', 'skipped')))
                if not followups:
                    self.assertEqual(files['total'], episodes)
        stats = self.store.rows('SELECT local_progress FROM organizer_trigger_state')[0]
        index = json.loads(stats['local_progress'])['index']
        result['checks'] = {k: v for k, v in index.items()
                            if k.startswith(('landing_', 'ordinary_batch_', 'verify_parent_', 'native_edition_',
                                             'inventory_', 'series_identity_'))}
        if self.options.recheck_next:
            self.assertGreater(rechecks, 0)
            result['post_batch_rechecks'] = rechecks
        if self.options.paced:
            self.assertIsNotNone(playback)
            rate = self.cloud.native_rates()['get_file_detail']
            if 'source_totals' in rate:
                result['detail_sources'] = rate['source_totals']
                result['directory_details'] = sum(n for k, n in rate['source_totals'].items() if k.endswith('_dir'))
                self.assertEqual(sum(rate['source_totals'].values()), sum(detail_ids.values()))
                self.assertEqual(sum(rate['sources'].values()), rate['calls'])
            peaks = {}
            for url, seq in starts.items():
                if seq:
                    peaks[url.rsplit('/', 1)[1]] = rolling_peak(seq)
                    if url not in NATIVE_QPS:
                        self.assertTrue(url.endswith('/delete_file'))
                        continue
                    self.assertLessEqual(rolling_peak(seq), NATIVE_QPS[url])
                    if hasattr(self.cloud, '_native_samples'):
                        for earlier, later in zip(seq, seq[1:]):
                            self.assertGreaterEqual(later - earlier, 1 / (.9 * NATIVE_QPS[url]) - .002)
            result.update(seconds=round(elapsed, 2), per_min=round(60*episodes/elapsed, 2),
                          first_identified=round(first_identified, 2), first_move=round(first_move, 2),
                          avg={k: round(n/elapsed, 3) for k, n in result['calls'].items()},
                          endpoint_wait_s={url.rsplit('/', 1)[1]: round(n, 2) for url, n in endpoint_wait.items()},
                          backoff_s={url.rsplit('/', 1)[1]: round(n, 2) for url, n in backoff.items()},
                          peak=rolling_peak(times), peaks=peaks)
        print(json.dumps(result), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--paced', action='store_true')
    parser.add_argument('--recheck-next', action='store_true', help='verify one remaining sibling after each batch')
    parser.add_argument('--versions', action='store_true', help='interleave two versions of every episode')
    parser.add_argument('--expired-proof', action='store_true', help='exercise the fresh dual recheck path')
    parser.add_argument('--move-ctime', action='store_true', help='stamp each moved file at move time, unchanged on rename')
    parser.add_argument('--cold-season', action='store_true', help='create a missing Season 01 before the first batch')
    parser.add_argument('--staged-queue', action='store_true', help='make the next siblings ready during preflight')
    parser.add_argument('--wash', action='store_true', help='enable wash and wait five seconds for stability')
    parser.add_argument('--upgrade-every', type=int, choices=range(1, 101), metavar='N',
                        help='replace an existing 1080p resident every N episodes, with native receipts')
    parser.add_argument('--episodes', type=int, choices=range(1, 101), default=100, metavar='1..100')
    parser.add_argument('--padding', type=int, default=314)
    parser.add_argument('--root-padding', type=int, default=0, help='extra non-video files at source root')
    parser.add_argument('--arrival', type=int, default=0, choices=range(100), metavar='0..99',
                        help='deposit last N episodes into the source directory during the first rename')
    Series.options = parser.parse_args()
    sys.exit(not unittest.TextTestRunner().run(Series()).wasSuccessful())
