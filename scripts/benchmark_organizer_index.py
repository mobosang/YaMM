"""Offline scan comparison. Use --media for cold seasons and TMDB directories."""
import argparse
import asyncio
import json
from dataclasses import replace
from pathlib import Path
import statistics
import sys
import tempfile
import time

# Direct script execution can benchmark a different checkout selected by cwd.
if not __package__:
    sys.path[:0] = [str(Path.cwd()), str(Path(__file__).resolve().parents[1])]
from app.cd2 import Entry
from app.organizer import Organizer
from app.organizer_rules import Review
from app.store import Store
from tests.organizer_fixtures import CountingFakeDrive, configure_pipeline


async def sample(root, media=False):
    source, archive = '/光鸭云盘/in', '/光鸭云盘/Media'
    names = ([f'Season {i:02}' if i % 2 else f'Movie {{tmdb-{100+i}}}' for i in range(100)]
             if media else [f'D{i}' for i in range(100)])
    folders = [Entry(f'{source}/{name}', str(i), directory=True, modified='1') for i, name in enumerate(names)]
    tree = {source: folders, archive: []}
    for folder in folders:
        tree[folder.path] = [Entry(f'{folder.path}/{i}.mkv', f'{folder.id}-{i}', size=5000, modified='1')
                             for i in range(10)]
    drive = CountingFakeDrive(tree)
    store = Store(root)
    manager = Organizer(store, asyncio.Lock())
    configure_pipeline(manager, drive, source, archive, 0)
    verified, identified = [], []
    original = manager.verify_entry

    async def verify(context, entry, *args, **kwargs):
        verified.append(entry.path)
        return await original(context, entry, *args, **kwargs)

    async def identify(lookup, rules, config, entry):
        identified.append(entry.path)
        raise Review('fixture')

    manager.verify_entry = verify
    manager.identify_candidate = identify
    results = {}
    try:
        for phase, expected in [('cold', 1000), ('unchanged', 0), ('changed', 10)]:
            if phase == 'changed':
                for i, folder in enumerate(folders[:10]):
                    drive.tree[source][i] = replace(folder, modified='2')
                    drive.tree[folder.path].append(Entry(folder.path + '/new.mkv', f'new{i}', size=5000, modified='2'))
            verified.clear()
            identified.clear()
            drive.children_calls.clear()
            start = time.perf_counter()
            await manager.scan()
            elapsed = time.perf_counter() - start
            if not len(set(identified)) == len(identified) == expected:
                raise AssertionError('Unexpected or duplicate identifications')
            results[phase] = [elapsed * 1000, len(drive.children_calls), len(verified), len(identified)]
            if media:
                results[phase].append(sum(refresh for _, refresh in drive.children_calls))
    finally:
        await manager.close()
        store.db.close()
    return results


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--media', action='store_true', help='Use season and TMDB directory names')
    args = parser.parse_args()
    runs = []
    for _ in range(5):
        with tempfile.TemporaryDirectory() as root:
            runs.append(await sample(root, args.media))
    print(json.dumps({phase: [round(statistics.median(values), 2)
                              for values in zip(*(row[phase] for row in runs))]
                      for phase in runs[0]}))


if __name__ == '__main__':
    asyncio.run(main())
