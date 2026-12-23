"""Offline comparison. Run with python -m scripts.benchmark_organizer_p01 in each source tree."""
import asyncio
import json
import time
from unittest.mock import patch

from app.cd2 import DriveError, Entry
from app.organizer import organizer_scope
from app.organizer_lookup import TMDBUnavailable
from app.organizer_rules import Review
from tests.test_organizer import OrganizerTests, SOURCE


async def exercise(case):
    fixture = OrganizerTests()
    await fixture.asyncSetUp()
    try:
        scan, drive, store = fixture.scan, fixture.drive, fixture.store
        cloud = fixture.native_cloud()
        scan.save({'stable_seconds': 0})
        scope = organizer_scope(scan.config(), drive.entries[SOURCE], 1)
        if case in ('remove', 'failure'):
            ids = []
            for n in range(32):
                path = SOURCE + f'/discard-{n}.mp4'
                drive.add(path, str(n))
                row = scan.discover(scope, drive.entries[path])
                scan.update(row['id'], state='review')
                ids.append(row['id'])
            await scan.batch_review_action(1, 'remove', ids)
        if case == 'failure':
            drive.add(SOURCE + '/movie.mkv', 'new')
        if case == 'missing':
            for i in range(277):
                scan.discover(scope, Entry(f'{SOURCE}/gone{i}/s1/video.mp4', str(i), size=9000))
        if case == 'independent':
            for i in range(16):
                folder = SOURCE + f'/Title-{i}'
                drive.add_folder(folder)
                drive.add(folder + '/movie.mkv', str(i))
        if case == 'music':
            folder = SOURCE + '/Kpop Music Videos Master Bugs! Melon 2160p 4K 1080p'
            drive.add_folder(folder)
            for i in range(20):
                drive.add(folder + f'/Artist - Song {i} (Bugs! 1080p).mp4', str(i))
        original, listing = drive.children, cloud.pages.side_effect
        reads = 0

        async def children(path, refresh=False):
            nonlocal reads
            reads += 1
            await asyncio.sleep(.003)
            if '/gone' in path:
                raise DriveError('missing', operation='GetSubFiles', grpc_code='NOT_FOUND')
            return await original(path, refresh)

        async def pages(*args):
            await asyncio.sleep(.01)
            return await listing(*args)

        async def identify(*args):
            if case == 'failure':
                raise TMDBUnavailable('exhausted')
            await asyncio.sleep(.08)
            raise Review('mock')

        drive.children = children
        cloud.pages.side_effect = pages
        scan.start(1)
        start = time.monotonic()
        with patch.object(scan, 'identify_candidate', side_effect=identify) as lookup:
            await scan.execute_run(scan.ready_run())
        elapsed = time.monotonic() - start
        result = store.rows('SELECT state FROM organizer_runs ORDER BY id DESC LIMIT 1')[0]
        assert result['state'] == ('paused' if case == 'failure' else 'done'), result
        return dict(seconds=round(elapsed, 3), cd2_lists=reads-cloud.pages.await_count, native_lists=cloud.pages.await_count, recognition=lookup.await_count,
                    submissions=cloud.delete_cleanup_targets.await_count, receipts=cloud.task.await_count,
                    retired=store.rows("SELECT count(*) n FROM organizer_files WHERE state='retired'")[0]['n'])
    finally:
        await cloud.http.aclose()
        await fixture.scan.close()
        await fixture.tmdb.aclose()
        fixture.store.db.close()
        fixture.directory.cleanup()


async def main():
    for case in ('failure', 'remove', 'missing', 'music', 'independent'):
        print(case, json.dumps(await exercise(case)), flush=True)


if __name__ == '__main__':
    asyncio.run(main())
