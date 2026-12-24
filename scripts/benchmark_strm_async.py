"""Replay identical STRM pushes on both revisions, entirely offline.

Run from the repository root with python -m scripts.benchmark_strm_async.
--wall uses real elapsed time and a shortened stub probe, without the virtual send clock.
"""
import argparse
import asyncio
import json
import time
from collections import Counter, deque
from contextlib import AsyncExitStack
from types import SimpleNamespace
from unittest.mock import patch

from app import cd2
from app.strm_metadata import ProbeResult, StrmMetadata
from app.strm_queue import enqueue_paths, handoff, ready_paths
from tests.test_strm import SOURCE, StrmTestCase

try:
    from app.strm_enrichment import enrich_one
except ModuleNotFoundError as exc:
    if exc.name != 'app.strm_enrichment':
        raise
    enrich_one = None


class ReplayLoop(asyncio.SelectorEventLoop):
    """Advance idle waits to the next timer. Only the fixtures below provide I/O."""
    now = 1_000.0

    def time(self):
        return self.now

    def _run_once(self):
        if not self._ready and self._scheduled:
            self.now = max(self.now, self._scheduled[0]._when)
        super()._run_once()


async def replay(count, echoes, wall):
    async with AsyncExitStack() as stack:
        case = StrmTestCase()
        case.addCleanup = stack.callback
        case.addAsyncCleanup = stack.push_async_callback
        await case.asyncSetUp()
        strm, drive, db = case.strm, case.drive, case.store.db
        strm.save(case.settings.model_copy(update={'mode': 'push', 'probe': True}), case.plan)
        drive.records = {SOURCE: drive.records[SOURCE]}
        with db:
            for i in range(1, max(count, echoes) + 1):
                parent = f'{SOURCE}/电视剧/样本 [tmdbid-321]/Season {(i-1)//50+1:02}'
                dest = f'{parent}/样本 - S{(i-1)//50+1:02}E{(i-1)%50+1:02}.mkv'
                old = f'{parent}/release.{i:04}.mkv'
                entry = cd2.Entry(dest, str(i), size=100_000, optical_hash=(3, f'{i:040x}'))
                drive.records[dest] = entry
                plan = {'destination': dest, 'incoming': {'optical_hash': entry.optical_hash},
                        'steps': [{'mode': 'rename', 'source': old, 'destination': dest}]}
                db.execute("""INSERT INTO organizer_files
                    (scope,source,file_id,size,modified,state,destination,plan,created,updated)
                    VALUES ('sample',?,?,?,'','done',?,?,1,2)""",
                           (old, entry.id, entry.size, dest, json.dumps(plan)))
                if i <= count:
                    handoff(db, 1, dest)
                if i <= echoes:
                    enqueue_paths(db, case.plan, SOURCE, [old], 1, event=True)

        loop = asyncio.get_running_loop()
        if not wall:
            stack.enter_context(patch.object(cd2, 'monotonic_ns', lambda: round(loop.time() * 1e9)))
            stack.enter_context(patch.object(cd2, '_guangya_send_clock', cd2._GuangyaSendClock()))
            epoch = time.time() - loop.time()
            stack.enter_context(patch.object(time, 'time', lambda: epoch + loop.time()))
        original_stat, original_children, original_update = drive.stat, drive.children, strm.update
        counts, starts, published = Counter(), deque(), []

        def sent(kind):
            counts[kind] += 1
            if not wall:
                now = cd2.monotonic_ns()
                while starts and starts[0] <= now - 1_000_000_000:
                    starts.popleft()
                starts.append(now)
                counts['peak'] = max(counts['peak'], len(starts))

        async def stat(path):
            if not wall:
                async with cd2.CD2.request_slot('status', True):
                    sent('stat')
            else:
                sent('stat')
            if '/release.' in path:
                counts['old_stat'] += 1
            await asyncio.sleep(.001 if wall else .04)
            return await original_stat(path)

        async def children(path, refresh=False, *, limit=None):
            if not wall:
                async with cd2.CD2.request_slot('directory', True):
                    sent('list')
            else:
                sent('list')
            await asyncio.sleep(.001 if wall else .04)
            return await original_children(path, refresh)

        async def probe(*args, background=False, **kwargs):
            for lane, name in [('api', 'link'), ('prefetch' if background else 'api', 'range')]:
                if not wall:
                    await cd2.wait_guangya_send(lane)
                sent(name)
            await asyncio.sleep(.05 if wall else 5.21)
            return ProbeResult({'state': 'ok', 'bytes': 32768, 'ticks': 90_000_000, 'container': 'mkv',
                                'tracks': [{'type': 'Video', 'codec': 'h264', 'width': 1920, 'height': 1080}]})

        def update(*args, **fields):
            original_update(*args, **fields)
            if fields.get('state') == 'done':
                published.append(loop.time() - start)

        async def describe(*_):
            return b'<episodedetails/>', b'<tvshow/>', {}

        stack.enter_context(patch.object(StrmMetadata, 'describe', describe))
        drive.stat, drive.children, strm.update = stat, children, update
        strm.probe = SimpleNamespace(available=lambda: True, read=probe)

        async def background():
            while db.execute("SELECT count(*) FROM strm_items WHERE probe_status='ready'").fetchone()[0] < count:
                if not await enrich_one(strm):
                    await asyncio.sleep(.005 if wall else 1)
                if loop.time() - start > count * 30:
                    raise RuntimeError('OneMedia failed to drain')

        start = loop.time()
        worker = asyncio.create_task(background()) if enrich_one else None
        while batch := ready_paths(db, case.plan, time.time()):
            run = strm.start(case.plan, 'push', batch)
            await strm.running
            result = db.execute('SELECT state,issues,message FROM strm_runs WHERE id=?', (run,)).fetchone()
            assert tuple(result[:2]) == ('done', 0), tuple(result)
            counts['batches'] += 1
        drained = loop.time() - start
        if worker:
            await worker
        completed = loop.time() - start
        assert len(published) == count == len(list(case.out.rglob('*.strm')))
        assert len(list(case.out.rglob('*-mediainfo.json'))) == counts['link'] == count
        assert not strm.pending and counts['peak'] <= 5
        total = sum(counts[k] for k in ('stat', 'list', 'link', 'range'))
        return dict(new=count, old=echoes, first=round(published[0], 3), last=round(published[-1], 3),
                    paths_done=round(drained, 3), all_done=round(completed, 3),
                    total=total, old_stat=counts['old_stat'], **{k: v for k, v in counts.items() if k != 'old_stat'})


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--wall', action='store_true')
    args = parser.parse_args()
    for size, stale in [(65, 477), (100, 100), (100, 0)]:
        with asyncio.Runner(loop_factory=None if args.wall else ReplayLoop) as runner:
            print(json.dumps(runner.run(replay(size, stale, args.wall))), flush=True)
