"""Offline CD2 pipeline comparison. Run this same script in both source trees."""
import asyncio
import json
import tempfile
import time
from collections import Counter
from pathlib import Path

from app.cd2 import Entry
from app.organizer import Organizer, ScanRun
from app.store import Store
from tests.organizer_fixtures import ARCHIVE, SOURCE, CountingFakeDrive, configure_pipeline


async def exercise(mode, count=12, delay=.06, *, receipt_overlap=0):
    with tempfile.TemporaryDirectory() as tmp:
        store = Store(Path(tmp))
        scan = Organizer(store, asyncio.Lock())
        drive = CountingFakeDrive({SOURCE: [], ARCHIVE: []})
        configure_pipeline(scan, drive, SOURCE, ARCHIVE, 0)
        for i in range(count):
            directory = await drive.mkdir(SOURCE, f'D{i:02}')
            drive.tree[directory.path] = [Entry(f'{directory.path}/{i}.mkv', str(i), size=5000, modified='1')]
            await drive.mkdir(ARCHIVE, f'T{i}')
        identify, plan = scan.identify_candidate, scan.plan
        send, receipt = drive.move, scan.applying_entries_fresh
        active, peak = Counter(), Counter()
        enough_receipts = asyncio.Event()
        order = []
        combined = 0

        async def lookup(*args, **kwargs):
            if mode == 'slow' and args[3].id == str(count - 1):
                await asyncio.sleep(delay * 4)
            result = await identify(*args, **kwargs)
            result.relative = 'T' + ('0' if mode == 'shared' else args[3].id)
            return result

        async def landing(*args, **kwargs):
            data = await plan(*args, **kwargs)
            dest = ARCHIVE + '/' + kwargs['identified'].relative + '/' + args[4].name
            data['destination'] = data['steps'][0]['destination'] = dest
            return data

        async def timed(stage, fn, *args, **kwargs):
            nonlocal combined
            assert scan.operation_lock.locked()
            active[stage] += 1
            combined = max(combined, sum(active.values()))
            peak[stage] = max(peak[stage], active[stage])
            try:
                if stage == 'receipt' and receipt_overlap:
                    if active[stage] >= receipt_overlap:
                        enough_receipts.set()
                    await asyncio.wait_for(enough_receipts.wait(), 3)
                elif stage == mode or mode == 'shared':
                    await asyncio.sleep(delay)
                return await fn(*args, **kwargs)
            finally:
                active[stage] -= 1

        async def move(*args, **kwargs):
            # CD2 reserves after quota and before transport latency.
            if reserve := kwargs.pop('before_send', None):
                reserve()
            order.append((Path(args[0]).stem, round(1000 * (time.monotonic() - start))))
            return await timed('send', send, *args, **kwargs)

        async def confirm(*args, **kwargs):
            return await timed('receipt', receipt, *args, **kwargs)

        scan.identify_candidate, scan.plan = lookup, landing
        drive.move, scan.applying_entries_fresh = move, confirm
        run = ScanRun(0, 1)
        try:
            start = time.monotonic()
            await asyncio.wait_for(scan.scan(run=run), 10)
            elapsed = time.monotonic() - start
            done = store.rows("SELECT count(*) AS n FROM organizer_files WHERE state='done'")[0]['n']
            assert done == count == len(order) == len({name for name, _ in order}), (done, order, run.results)
            assert not scan.operation_lock.locked() and not run.pending_entries
            return dict(ms=round(1000 * elapsed), first=order[0][0], first_ms=order[0][1], peak=dict(peak),
                        completed=done, combined=combined, listings=len(drive.children_calls))
        finally:
            await scan.close()
            store.db.close()


async def main():
    for mode in ('slow', 'send', 'receipt', 'shared'):
        print(mode, json.dumps(await exercise(mode)), flush=True)


if __name__ == '__main__':
    asyncio.run(main())
