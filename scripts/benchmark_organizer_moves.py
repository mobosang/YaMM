"""Offline CD2 call-count comparison using the same scan and queued TV episodes."""
import asyncio
from pathlib import Path
import sys
import tempfile

# Direct script execution can benchmark a different checkout selected by cwd.
if not __package__:
    sys.path[:0] = [str(Path.cwd()), str(Path(__file__).resolve().parents[1])]
from tests.organizer_fixtures import EpisodeDrive, configure, SOURCE, TARGET
from app.organizer import Organizer
from app.store import Store


async def sample(count, rename, grouped):
    drive = EpisodeDrive(count)
    if not grouped:
        drive.move_many = None
    with tempfile.TemporaryDirectory() as root:
        store = Store(root)
        manager = Organizer(store, asyncio.Lock())
        try:
            configure(manager, drive, rename=rename)
            await manager.scan()
            if drive.tree[SOURCE]:
                raise AssertionError('Source still contains files')
            if len(drive.tree[TARGET]) != count:
                raise AssertionError('Unexpected target count')
            if len(store.rows("SELECT id FROM organizer_files WHERE state='done'")) != count:
                raise AssertionError('Missing completed move')
            # The fake implements one batch by applying each file to its in-memory tree.
            single = len(drive.move_calls) - sum(map(len, drive.batches))
            calls = (len(drive.stat_calls), len(drive.children_calls),
                     len(drive.batches) + single, len(drive.rename_calls))
            names = sorted((e.name, e.id, e.size) for e in drive.tree[TARGET])
            return names, (*calls, sum(calls))
        finally:
            await manager.close()
            store.db.close()


async def main():
    print('episodes rename | stat list move rename total | stat list move rename total')
    for count in (1, 4, 8, 12):
        for rename in (False, True):
            before, serial = await sample(count, rename, False)
            after, batch = await sample(count, rename, True)
            if before != after:
                raise AssertionError('Batch and serial outputs differ')
            print(count, rename, '|', *serial, '|', *batch)


if __name__ == '__main__':
    asyncio.run(main())
