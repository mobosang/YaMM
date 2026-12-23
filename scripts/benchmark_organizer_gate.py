"""Replay 100 episodes with the real organizer and a counted, offline CD2 transport."""
import argparse
import asyncio
import inspect
import json
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace

from app.cd2 import Entry
from app.cloud import OperationLock
from app.organizer import IdentifiedCandidate, Organizer, ScanRun
from app.organizer_rules import Clues
from app.store import Store
from scripts.benchmark_organizer_season import SeasonDrive
from tests.organizer_fixtures import ARCHIVE, SOURCE, configure


async def replay(seasons=4, subtitles=False, paced=False, *, contention=False, nested=False, fixed=False):
    with tempfile.TemporaryDirectory() as tmp:
        store = Store(Path(tmp))
        org = Organizer(store, OperationLock())
        drive = SeasonDrive(100, paced)
        configure(org, drive, rename=True)
        drive.tree = {SOURCE: [], ARCHIVE: []}
        expected = {}
        for season in range(1, seasons + 1):
            folder = f'Season {season:02}'
            src, dst = SOURCE + '/' + folder, ARCHIVE + '/' + folder
            drive.tree[SOURCE].append(Entry(src, 'src' + folder, directory=True))
            drive.tree[ARCHIVE].append(Entry(dst, 'dst' + folder, directory=True))
            drive.tree[src], drive.tree[dst] = [], []
            if nested:
                drive.tree[src].append(Entry(src + '/Subs', 'subs' + folder, directory=True))
                drive.tree[src + '/Subs'] = []
            for ep in range(1, 100 // seasons + 1):
                for ext in (('mkv', 'srt') if subtitles else ('mkv',)):
                    name = f'Show.S{season:02}E{ep:02}.{ext}'
                    path = src + '/Subs' if nested and ext == 'srt' else src
                    drive.tree[path].append(Entry(path + '/' + name, name, size=100 + ep, modified='1'))
                    expected[name] = dst + '/Final.' + name

        def parse(name, *_):
            return Clues('Show', 2020, 'tv', 1, int(name[6:8]), (int(name[9:].split('.')[0]),))

        org.rules = lambda cfg: SimpleNamespace(naming={'standard': {}}, name_rules=parse)

        async def lookup(tmdb, rules, config, entry, **kw):
            await asyncio.sleep(.002)
            clues = parse(entry.name)
            return IdentifiedCandidate(clues, {'title': 'Show'}, f'Season {clues.season:02}',
                                       'Final.' + entry.name, 'TV', {})

        org.identify_candidate = lookup
        competitor = None
        first_done = None
        original_finish = org.finish_archive_batch
        original_result = org.log_result

        async def recycle(gate):
            # Always backlogged. Model five shared sends per exclusive recycle turn.
            options = {'recycle': True} if 'recycle' in inspect.signature(gate.enter).parameters else {}
            turns = 0
            while not fixed or turns < 32:
                async with gate.enter(**options) as ticket:
                    if fixed:
                        for done, _ in ticket.running():
                            await done.wait()
                    turns += 1
                    for _ in range(5):
                        await drive.start('recycle')

        async def finish(ctx, batch, finish_move, gate):
            nonlocal competitor
            if competitor is None:
                competitor = asyncio.create_task(recycle(gate))
                await asyncio.sleep(0)
            await original_finish(ctx, batch, finish_move, gate)

        def result(run, job_id):
            nonlocal first_done
            original_result(run, job_id)
            if first_done is None and store.rows("SELECT id FROM organizer_files WHERE id=? AND state='done'", (job_id,)):
                first_done = time.monotonic() - start

        if contention:
            org.finish_archive_batch = finish
        org.log_result = result
        try:
            start = time.monotonic()
            await org.scan(run=ScanRun(0, 1))
            elapsed = time.monotonic() - start
            calls = len(drive.starts)
            archive_calls = calls - drive.requests['recycle']
            if fixed:
                await competitor
                assert drive.requests['recycle'] == 160
            drained = time.monotonic() - start
            done = store.rows("SELECT count(*) n FROM organizer_files WHERE state='done'")[0]['n']
            files = [e for entries in drive.tree.values() for e in entries if not e.directory]
            assert done == 100 and len(files) == len(expected) and {e.id: e.path for e in files} == expected, (
                done, drive.requests, store.rows("SELECT state,message FROM organizer_files LIMIT 1"))
            peak = max(sum(t <= v < t + 1 for v in drive.starts) for t in drive.starts)
            assert not paced or peak <= 5
            return dict(seasons=seasons, subtitles=subtitles, done=done, seconds=round(elapsed, 3),
                        nested=nested, contention=contention, first=round(first_done, 3),
                        archive_calls=archive_calls, through_archive=calls, drained=round(drained, 3),
                        per_min=round(done * 60 / elapsed, 2), calls=len(drive.starts), by_type=drive.requests,
                        batches=[len(b) for b in drive.batches], peak_qps=peak if paced else None)
        finally:
            if competitor:
                competitor.cancel()
                await asyncio.gather(competitor, return_exceptions=True)
            await org.close()
            store.db.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--paced', action='store_true')
    parser.add_argument('--priority', action='store_true')
    parser.add_argument('--fixed', action='store_true')
    args = parser.parse_args()
    if args.fixed:
        print(json.dumps(asyncio.run(replay(1, False, args.paced, contention=True, fixed=True))))
        raise SystemExit
    if args.priority:
        for subs, mixed in ((False, False), (False, True), (True, True)):
            print(json.dumps(asyncio.run(replay(1, subs, args.paced, contention=mixed, nested=subs))), flush=True)
        raise SystemExit
    for seasons, subs in ((4, False), (1, True)):
        print(json.dumps(asyncio.run(replay(seasons, subs, args.paced))), flush=True)
