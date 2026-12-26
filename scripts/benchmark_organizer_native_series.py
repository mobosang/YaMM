"""Offline same-season native archive replay. --paced uses the production send clocks."""
import argparse
import asyncio
import json
import sys
import time
import unittest
from collections import Counter, defaultdict
from dataclasses import replace

from app.cloud import Cloud, DOWNLOAD_API, NATIVE_QPS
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
        self.entries['15'] = self.season
        self.entries.pop('16')
        expected, residents, removed = {}, {}, []
        for i in range(1, episodes + 1):
            fid = str(i+1000)
            self.entries[fid] = replace(self.original, id=fid, path=f'{self.parent.path}/S01E{i:02}.mkv',
                                        optical_hash=(3, f'{i:040x}'))
            expected[fid] = f'{self.season.path}/目标剧 - S01E{i:02}.mkv'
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

        base = self.org.identify_candidate.return_value
        first_identified = None

        async def identify(lookup, rules, config, entry, **kwargs):
            nonlocal first_identified
            if first_identified is None:
                first_identified = time.monotonic() - start
            ep = int(entry.id) - 1000
            return replace(base, clues=replace(base.clues, episodes=(ep,)), final_name=expected[entry.id].rsplit('/', 1)[1])

        self.org.identify_candidate.side_effect = identify
        starts, times, listings = defaultdict(list), [], Counter()
        playback = None
        detail_ids, endpoint_wait, backoff = Counter(), Counter(), Counter()
        first_move = None

        async def simulate(url, data, token):
            nonlocal playback, first_move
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
            return await self.response(url, data, token, probe=True, before_send=lambda: None)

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
        self.assertTrue(all(1 <= len(group) <= 4 for group in self.moves))
        self.assertTrue(all(len(group) == 1 or not set(group).intersection(residents.values())
                            for group in self.moves))
        self.assertEqual(len(self.renamed), episodes)
        self.org.drive.assert_not_called()
        requests = len(times) - len(starts[DOWNLOAD_API])
        ordinary = [group for group in self.moves if not set(group).intersection(residents.values())]
        result = dict(episodes=episodes, padding=padding, wash=bool(self.options.wash or interval),
                      upgrades=len(removed), ordinary_batches=len(ordinary),
                      ordinary_fill=round(100*(episodes-len(removed))/(4*len(ordinary)), 1) if ordinary else None,
                      batches=len(self.moves), fill=round(100*episodes/(4*len(self.moves)), 1),
                      requests=requests, per100=round(requests*100/episodes, 1),
                      calls={url.rsplit('/', 1)[1]: len(seq) for url, seq in starts.items() if seq},
                      root_pages=listings[self.source.id], source_pages=listings[self.parent.id],
                      season_pages=listings[self.season.id],
                      detail_source=detail_ids[self.parent.id], detail_target=detail_ids[self.season.id],
                      detail_video=sum(detail_ids[k] for k in expected))
        if self.options.paced:
            self.assertIsNotNone(playback)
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
    parser.add_argument('--wash', action='store_true', help='enable wash and wait five seconds for stability')
    parser.add_argument('--upgrade-every', type=int, choices=range(1, 101), metavar='N',
                        help='replace an existing 1080p resident every N episodes, with native receipts')
    parser.add_argument('--episodes', type=int, choices=range(1, 101), default=100, metavar='1..100')
    parser.add_argument('--padding', type=int, default=314)
    parser.add_argument('--root-padding', type=int, default=0, help='extra non-video files at source root')
    Series.options = parser.parse_args()
    sys.exit(not unittest.TextTestRunner().run(Series()).wasSuccessful())
