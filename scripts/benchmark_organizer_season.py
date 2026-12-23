"""Isolated season replay. --paced uses YaMM's real shared clock with a simulated disk."""
import argparse
import asyncio
import json
import tempfile
import time
from collections import Counter
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from app.cd2 import Entry, wait_guangya_send
from app.organizer import Organizer, ScanRun
from app.organizer_rules import Clues
from app.store import Store
from tests.organizer_fixtures import ARCHIVE, SOURCE, TARGET, EpisodeDrive, configure


class SeasonDrive(EpisodeDrive):
    def __init__(self, count, paced):
        super().__init__(count)
        self.paced = paced
        self.ready.set()
        self.requests = Counter()
        self.starts = []
        folder = SOURCE + '/Show'
        self.tree[folder] = [replace(e, path=folder + '/' + e.name) for e in self.tree[SOURCE]]
        self.tree[SOURCE] = [Entry(folder, 'show', directory=True)]

    async def start(self, kind):
        if self.paced:
            await wait_guangya_send()
        self.starts.append(time.monotonic())
        self.requests[kind] += 1
        await asyncio.sleep(.005)

    async def stat(self, *args, **kwargs):
        await self.start('stat')
        return await super().stat(*args, **kwargs)

    async def children(self, *args, **kwargs):
        await self.start('list')
        return await super().children(*args, **kwargs)

    async def move(self, *args, **kwargs):
        await self.start('move')
        return await super().move(*args, **kwargs)

    async def move_many(self, *args, **kwargs):
        await self.start('move_many')
        return await super().move_many(*args, **kwargs)

    async def rename(self, *args, **kwargs):
        await self.start('rename')
        return await super().rename(*args, **kwargs)


async def exercise(count=100, paced=False, rename=True):
    with tempfile.TemporaryDirectory() as tmp:
        store = Store(Path(tmp))
        scan = Organizer(store, asyncio.Lock())
        drive = SeasonDrive(count, paced)
        configure(scan, drive, rename=rename)
        identify = scan.identify_candidate
        active = peak = 0

        def parse(name, *_):
            return Clues('Show', 2020, 'tv', None, 1, (int(name.split('S01E')[1]),))

        scan.rules = lambda cfg: SimpleNamespace(naming={'standard': {}}, name_rules=parse)

        async def lookup(tmdb, rules, config, entry, **kw):
            nonlocal active, peak
            active += 1
            peak = max(active, peak)
            try:
                await asyncio.sleep(.012)
                item = await identify(tmdb, rules, config, entry)
                tmdb.series_cache[SOURCE + '/Show'] = dict(tmdb=1, season=1, names={'show'}, year=2020, years=[])
                return item
            finally:
                active -= 1

        scan.identify_candidate = lookup
        try:
            start = time.monotonic()
            await scan.scan(run=ScanRun(0, 1))
            seconds = time.monotonic() - start
            done = store.rows("SELECT count(*) n FROM organizer_files WHERE state='done'")[0]['n']
            assert done == len(drive.tree[TARGET]) == count, (done, drive.requests)
            assert all(e.name == ('Final.' if rename else '') + f'Show.S01E{int(e.id):02}.mkv'
                       for e in drive.tree[TARGET])
            times = drive.starts
            rolling = max(sum(t <= v < t+1 for v in times) for t in times)
            if paced:
                assert rolling <= 5, rolling
            return dict(done=done, seconds=round(seconds, 3), per_min=round(done * 60 / seconds, 2),
                        calls=len(times), by_type=drive.requests, peak_checks=peak,
                        batches=[len(b) for b in drive.batches], peak_qps=rolling if paced else None)
        finally:
            await scan.close()
            store.db.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--paced', action='store_true')
    parser.add_argument('--no-rename', action='store_true')
    args = parser.parse_args()
    print(json.dumps(asyncio.run(exercise(paced=args.paced, rename=not args.no_rename))))
