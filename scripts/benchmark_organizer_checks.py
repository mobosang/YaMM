"""Offline recognition/writer overlap. Run with the checkout under test as cwd."""
import argparse
import asyncio
from pathlib import Path
from statistics import median
import sys
import tempfile
from time import perf_counter

# Direct script execution can benchmark a different checkout selected by cwd.
if not __package__:
    sys.path[:0] = [str(Path.cwd()), str(Path(__file__).resolve().parents[1])]
from app.cd2 import Entry
from app.organizer import Organizer, ScanCursor, ScanRun
from app.store import Store
from tests.organizer_fixtures import CountingFakeDrive, configure_pipeline

SOURCE, TARGET = '/光鸭云盘/in', '/光鸭云盘/Media'


async def delay(ms):
    # Windows asyncio timers can wake early by one clock tick.
    end = perf_counter() + ms / 1000
    while (remaining := end - perf_counter()) > 0:
        await asyncio.sleep(remaining)


async def sample(check_ms, move_ms, due=False):
    entries = [Entry(f'{SOURCE}/{i:02}.mkv', str(i), size=5000, modified='1') for i in range(20)]
    drive = CountingFakeDrive({SOURCE: entries, TARGET: []})
    with tempfile.TemporaryDirectory() as root:
        store = Store(root)
        manager = Organizer(store, asyncio.Lock())
        try:
            configure_pipeline(manager, drive, SOURCE, TARGET, 0)
            identify, move = manager.identify_candidate, drive.move
            active = peak = calls = 0

            async def delayed_check(*args, **kwargs):
                nonlocal active, peak, calls
                active += 1
                calls += 1
                peak = max(active, peak)
                try:
                    if check_ms:
                        await delay(check_ms)
                    return await identify(*args, **kwargs)
                finally:
                    active -= 1

            async def delayed_move(*args, **kwargs):
                if move_ms:
                    await delay(move_ms)
                return await move(*args, **kwargs)

            manager.identify_candidate = delayed_check
            drive.move = delayed_move
            run = None
            if due:
                # Replay only the due phase of a checkpoint, excluding the stability timer.
                saved = ScanRun(0, 1)
                saved.cursor = ScanCursor([], set())
                saved.stability_due = {entry.path: 0 for entry in entries}
                run = ScanRun(0, 1)
                run.restore(saved.checkpoint())
            start = perf_counter()
            await manager.scan(run=run, finish_stability=bool(run))
            elapsed = (perf_counter() - start) * 1000
            if calls != len(entries):
                raise AssertionError('Unexpected identification count')
            if [p for p, _ in drive.move_calls] != [e.path for e in entries]:
                raise AssertionError('Moves out of order')
            if len(store.rows("SELECT id FROM organizer_files WHERE state='done'")) != calls:
                raise AssertionError('Missing completed move')
            return elapsed, (peak, calls, len(drive.children_calls), len(drive.stat_calls), len(drive.move_calls))
        finally:
            await manager.close()
            store.db.close()


async def main():
    print('identify_ms move_ms median_ms peak calls list stat move')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--due', action='store_true', help='Replay due stability checks')
    parser.add_argument('--slow-writer', action='store_true', help='Simulate 200 ms moves')
    args = parser.parse_args()
    scenarios = [(5, 200)] if args.slow_writer else [(0, 0), (30, 0), (5, 30)]
    for check, move in scenarios:
        results = [await sample(check, move, args.due) for _ in range(3)]
        if not all(stats[1:] == results[0][1][1:] for _, stats in results):
            raise AssertionError('Call counts changed between repetitions')
        print(check, move, round(median(t for t, _ in results), 1),
              max(stats[0] for _, stats in results), *results[0][1][1:])


if __name__ == '__main__':
    asyncio.run(main())
