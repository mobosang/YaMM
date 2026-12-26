"""Offline parent rechecks and native archive -> STRM -> OneMedia handoff."""
import argparse
import asyncio
import json
import sys
import time
import unittest
from collections import Counter, defaultdict
from contextlib import contextmanager
from dataclasses import replace
from unittest.mock import patch

import httpx

from app.cd2 import Entry
from app.cloud import Cloud, DOWNLOAD_API, NATIVE_QPS
from app.organizer import CachedDrive, ScanContext, ScanRun, organizer_scope
from app.organizer_guangya import NativeDrive
from app.organizer_metrics import detail_work
from app.organizer_lookup import TMDB
from app.organizer_rules import Rules
from app.strm import StrmSettings
from app.strm_enrichment import enrich_one
from app.strm_metadata import ProbeResult
from scripts.benchmark_organizer_local import rolling_peak
from tests.test_organizer_guangya import NativeArchiveTests, RULES


class Reuse(NativeArchiveTests):
    @contextmanager
    def measure(self, name):
        start = time.monotonic()
        counts = self.counts = Counter()
        yield
        self.results[name] = dict(calls=dict(counts), total=sum(counts.values()),
                                  seconds=round(time.monotonic()-start, 3))

    async def parents(self):
        files = []
        for n in range(4):
            parent = replace(self.parent, path=self.source.path+f'/P{n}', id=str(50+n))
            self.entries[parent.id] = parent
            for i in range(4):
                fid = str(100+4*i+n)
                entry = replace(self.original, path=parent.path+f'/{i}.mkv', id=fid,
                                optical_hash=(3, f'{int(fid):040x}'))
                self.entries[fid] = entry
                files.append(entry)
        config = self.org.config()
        view = await NativeDrive.open(self.org.directory_guard, config)
        await view.children(view.source.path)
        drive = CachedDrive(view)
        drive.directories = view
        scope = organizer_scope(config, view.source, 1)
        ctx = ScanContext(view, drive, view.source, None, None, config, scope, ScanRun(0, 1))
        refreshed = {}
        # Alternate four parents as in a replay of interleaved checkpoint members.
        async with detail_work('verify'):
            with self.measure('verify_16'):
                for file in sorted(files, key=lambda e: e.id):
                    entry = replace(file, account=view.account)
                    checked, _ = await self.org.verify_entry(ctx, entry, refreshed, replay=True)
                    self.assertEqual(checked, entry)
        self.results['verify_16']['reused'] = view.index_counts['verify_parent_reuse']

        # Discovery overlaps three checks per parent. Each caller independently
        # admits the member it was given, even if the first caller is delayed.
        with self.measure('overlap_16'):
            for parent in sorted({f.path.rsplit('/', 1)[0] for f in files}):
                siblings = [replace(f, account=view.account) for f in files if f.path.startswith(parent+'/')]
                view.invalidate(parent)
                found, *checked = await asyncio.gather(
                    view.children(parent, discovery=True), *(view.admit(f, 0) for f in siblings[1:]))
                self.assertCountEqual(found, siblings)
                self.assertEqual(checked, siblings[1:])
        self.results['overlap_16']['joined'] = view.index_counts['verify_parent_joined']

    async def series(self):
        """Eight separate batches with matching release labels, two workers per turn."""
        run = ScanRun(1, 1)
        root = self.source.path
        cfg = dict(source=root, tmdb_token='test', ai_url='https://ai.invalid/v1/chat/completions',
                   ai_model='test', ai_token='')
        show = dict(id=242, name='样本剧', original_name='样本剧', first_air_date='2024-01-01')

        async def handle(request):
            await asyncio.sleep(0)
            path = request.url.path
            if path == '/v1/chat/completions':
                self.counts['ai'] += 1
                answer = dict(title=show['name'], en_title='', year=2024, media_type='tv', season=1, episodes=[])
                return httpx.Response(200, json={'choices': [{'message': {'content': json.dumps(answer)}}]})
            self.counts['tmdb'] += 1
            if path == '/3/tv/242/season/1':
                return httpx.Response(200, json={'episodes': [{'episode_number': n} for n in range(1, 17)]})
            if path == '/3/tv/242':
                return httpx.Response(200, json=show)
            hits = [show] if path == '/3/search/tv' and request.url.params.get('query') == show['name'] else []
            return httpx.Response(200, json={'results': hits})

        async with httpx.AsyncClient(transport=httpx.MockTransport(handle)) as client:
            with self.measure('identity_16'):
                for first in range(1, 17, 2):
                    lookup = TMDB(client, cfg, Rules([RULES], '', ''), run_id=run.id)
                    if hasattr(run, 'series_identities'):
                        lookup.series_identities = run.series_identities.bind((1, root, 1), run.index_counts)
                    ids = (first, first+1)
                    files = [Entry(f'{root}/包{i}/同剧/隐名剧.2024.S01E{i:02}.1080p.mkv', str(i), size=100)
                             for i in ids]
                    results = await asyncio.gather(*(lookup.recognize(file) for file in files))
                    self.assertEqual([(c.tmdb, c.season, c.episodes) for c, _ in results],
                                     [(242, 1, (i,)) for i in ids])
        self.results['identity_16'].update(counters=dict(run.index_counts), episodes=16)

    async def consumers(self):
        # Prepare a completed five-episode native archive, including the real
        # durable push handoff. Exclude this setup from both downstream times.
        service, pid = self.export_plan()
        self.same_season()
        self.restamp_moves()
        service.save(StrmSettings(name='光鸭', source=self.archive.path, mount='/media',
                                  output='export', mode='push', probe=True), pid)
        await self.scan()
        paths = [self.entries[str(fid)].path for fid in range(16, 21)]

        async def probe(drive, entry, limit, **kwargs):
            self.assertTrue(kwargs['background'])
            await service.probe.resolve_link(drive, entry, limit)
            return ProbeResult(dict(state='ok', bytes=0, container='matroska', ticks=90_000_000,
                                    tracks=[dict(type='Video', codec='h264', width=1920, height=1080)]))

        self.install()
        self.enterContext(patch.object(service.probe, 'available', return_value=True))
        self.enterContext(patch.object(service.probe, 'read', side_effect=probe))
        self.enterContext(patch('app.strm.StrmMetadata.describe',
                                return_value=(b'<episodedetails/>', b'<tvshow/>', {})))
        with self.measure('strm_5'):
            job = service.start(pid, 'push', paths)
            await service.running
        row, = self.store.rows('SELECT state,issues,generated FROM strm_runs WHERE id=?', (job,))
        self.assertEqual(row, dict(state='done', issues=0, generated=5))
        self.assertEqual(len(list((self.store.path.parent/'strm'/'export').rglob('*.strm'))), 5)
        with self.measure('probe_5'):
            for _ in paths:
                if not await enrich_one(service):
                    break
        rows = self.store.rows('SELECT probe_status FROM strm_items WHERE plan_id=?', (pid,))
        self.assertEqual([r['probe_status'] for r in rows], ['ready']*5)
        self.assertEqual(self.counts['get_res_download_url'], 5)
        self.results['handoff_totals'] = dict(getattr(self.org.directory_guard.archive_hints, 'totals', {}))

    def install(self):
        async def simulate(url, data, token):
            self.times[url].append(time.monotonic())
            self.counts[url.rsplit('/', 1)[1]] += 1
            if url == DOWNLOAD_API:
                return {'data': {'signedURL': 'https://edge.guangyacdn.com/test'}}
            return await self.response(url, data, token, probe=True, before_send=lambda: None)

        async def send(url, data, token, **opts):
            self.assertTrue(opts['probe'])
            if self.options.paced:
                return await Cloud.raw(self.cloud, url, data, token, **opts)
            opts['before_send']()
            return await simulate(url, data, token)

        self.cloud._raw, self.cloud.raw = simulate, send

    async def runTest(self):
        self.times, self.results, self.counts = defaultdict(list), {}, Counter()
        if self.options.scenario == 'parents':
            self.install()
            await self.parents()
            self.assertFalse(self.sent)
        elif self.options.scenario == 'series':
            await self.series()
            self.assertFalse(self.sent)
        else:
            await self.consumers()
        self.org.drive.assert_not_called()
        if self.options.paced:
            for url, starts in self.times.items():
                self.assertLessEqual(rolling_peak(starts), NATIVE_QPS[url])
                for prev, now in zip(starts, starts[1:]):
                    self.assertGreaterEqual(now-prev, 1 / (.9 * NATIVE_QPS[url]) - .002)
        print(json.dumps(self.results), flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('scenario', choices=('parents', 'consumers', 'series'))
    parser.add_argument('--paced', action='store_true')
    Reuse.options = parser.parse_args()
    sys.exit(not unittest.TextTestRunner().run(Reuse()).wasSuccessful())
