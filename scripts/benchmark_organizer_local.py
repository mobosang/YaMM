"""End-to-end offline replay. --paced uses the production shared 5 QPS clock for every fake RPC."""
import argparse
import asyncio
import json
import tempfile
import time
from collections import Counter
from contextlib import nullcontext
from dataclasses import replace
from pathlib import Path

from app.cd2 import CD2, GUANGYA_LANES, DriveError, Entry, guangya_request_queue, wait_guangya_send
from app.cloud import Cloud
from app.organizer import RECYCLE_BATCH_LIMIT, ScanRun
from tests.local_pack import Pack, SHOW, DEST, SERIES

PLAYBACK_CASES = ('playback', 'duplicates-playback')
LANE_CASES = ('cd2', *PLAYBACK_CASES)
DUPLICATE_CASES = ('duplicates', 'grouped', 'duplicates-playback')
SCENARIOS = ('series', 'mixed', 'recovery', 'best-first', 'no-hash', 'subtitles',
             'duplicates', 'grouped', *LANE_CASES)
CD2_OPERATIONS = {'stat': 'status', 'children': 'directory', 'move': 'mutation',
                  'move_many': 'mutation', 'rename': 'mutation', 'mkdir': 'mutation'}


def rolling_peak(times):
    """Highest number of starts in any half-open one-second interval."""
    left = peak = 0
    for right, now in enumerate(times):
        while times[left] <= now - 1:
            left += 1
        peak = max(peak, right - left + 1)
    return peak


class Traffic:
    """Count network boundaries, not the fake drive's in-memory per-member changes."""

    def __init__(self, paced, scenario, episodes):
        self.paced = paced
        self.lanes = scenario in LANE_CASES
        self.calls = Counter()
        self.times = []
        self.cd2 = []
        self.playback_ms = []
        self.issued = 0
        self.injections = set(range(1, 2 * episodes, 20)) if scenario in PLAYBACK_CASES else set()
        self.play_during_recycle = scenario == 'duplicates-playback'
        self.playback_tasks = []

    async def playback(self, operation):
        queue = guangya_request_queue()
        # The requesting task enters its shared slot before yielding to this task.
        lanes = GUANGYA_LANES if operation in CD2_OPERATIONS else ('api',)
        assert any(queue.pending[lane] for lane in lanes), f'no queued {operation} request'
        before = len(self.times)
        start = time.monotonic()
        await wait_guangya_send('playback')
        sent = time.monotonic()
        assert len(self.times) == before, 'playback did not win the next shared turn'
        self.times.append(sent)
        self.playback_tasks.append(operation)
        self.playback_ms.append(round(1000 * (sent - start), 2))

    def counted(self, name, method):
        lane = CD2_OPERATIONS.get(name) if self.lanes else None

        async def send(*args, **kwargs):
            if self.paced and not lane:
                await wait_guangya_send()
            async with (CD2.request_slot(lane, True) if lane else nullcontext()):
                now = time.monotonic()
                self.times.append(now)
                if lane:
                    self.cd2.append(now)
                self.calls[name] += 1
                await asyncio.sleep(.002)
                return await method(*args, **kwargs)

        async def request(*args, **kwargs):
            number = self.issued
            self.issued += 1
            if self.play_during_recycle and name == 'recycle':
                self.injections.add(number)
            if number in self.injections:
                async with asyncio.TaskGroup() as group:
                    group.create_task(self.playback(name))
                    return await send(*args, **kwargs)
            return await send(*args, **kwargs)
        return request

    def summary(self, episodes):
        count = self.calls.total()
        assert count + len(self.playback_ms) == len(self.times)
        assert len(self.injections) == len(self.playback_ms)
        peak = rolling_peak(self.times) if self.paced else None
        if self.paced:
            assert peak <= 5, peak
        data = dict(calls=self.calls, requests_per_100=round(count * 100 / episodes, 1), rolling_peak=peak)
        if self.lanes:
            data.update(cd2_peak=rolling_peak(self.cd2), playback_ms=self.playback_ms,
                        playback_tasks=self.playback_tasks)
            assert data['cd2_peak'] <= 4, data
        return data


def batch_stats(run, drive, deleted):
    batches = [len(b) for b in drive.batches]
    slots = run.progress.metrics['move_slots']
    assert run.progress.metrics['move_batches'] == len(batches)
    assert sum(batches) == run.progress.metrics['move_files'] <= slots
    recycled = [len(b) for b in deleted]
    assert all(1 <= count <= RECYCLE_BATCH_LIMIT for count in recycled)
    recycle_slots = len(recycled) * RECYCLE_BATCH_LIMIT
    return dict(batches=batches, move_slots=slots, move_fill=run.progress.throughput()['move_fill'],
                recycle_sizes=recycled, recycle_fill=round(100 * sum(recycled) / recycle_slots, 1) if recycled else None)


async def lost_receipts(pack):
    """Drop the first refresh after each successful move, including a singleton tail."""
    original = pack.drive.children
    seen = 0

    async def fail_once(path, refresh=False):
        nonlocal seen
        if refresh and path == SHOW and len(pack.drive.move_calls) > seen:
            seen = len(pack.drive.move_calls)
            raise DriveError('missing move receipt')
        return await original(path, refresh)

    pack.drive.children = fail_once
    try:
        await pack.run()
    finally:
        pack.drive.children = original
    assert not pack.drive.tree[SHOW] and not pack.drive.rename_calls
    assert {row['state'] for row in pack.rows().values()} == {'uncertain'}
    pack.drive.batches.clear()
    pack.drive.move_calls.clear()


async def prepare_recovery(pack, root):
    """Give each reader the same kind of persisted batch, independent of its own scheduling."""
    seed = Pack(root / 'seed', 'local_index')
    try:
        seed.drive = pack.drive
        await lost_receipts(seed)
        rows = seed.store.rows('SELECT * FROM organizer_files ORDER BY id')
        assert all(row['cursor'] == 0 and json.loads(row['plan'])['steps'][0]['mode'] == 'move' for row in rows)
        columns = list(rows[0])
        with pack.store.db as db:
            db.executemany(f"INSERT INTO organizer_files ({','.join(columns)}) VALUES ({','.join('?' for _ in columns)})",
                           ([r[k] for k in columns] for r in rows))
    finally:
        await seed.close()


def interleave_duplicates(pack):
    """Alternate new episodes with exact copies of previously indexed season-two videos."""
    drive = pack.drive
    existing = SERIES + '/Season 02'
    drive.tree[SERIES].append(Entry(existing, 'season-2', directory=True))
    originals, incoming = [], []
    for i, episode in enumerate(drive.tree[SHOW], 1):
        name = f'SampleShow.S02E{i:02}.2160p.mkv'
        old = replace(episode, path=f'{existing}/{name}', id=f'old-{i}', optical_hash=(3, f'{i:040x}'))
        originals.append(old)
        incoming.extend((episode, replace(old, path=f'{SHOW}/{name}', id=f'copy-{i}')))
    with pack.store.db as db:
        db.executemany("""INSERT INTO strm_items(plan_id,source,fingerprint,state,updated,om_hash)
            VALUES(1,?,?,'done',0,?)""", ((e.path, json.dumps(e.fingerprint), json.dumps(e.optical_hash))
                                           for e in originals))
    drive.tree[SHOW] = incoming
    drive.tree[existing] = list(originals)
    return existing, originals


def populate(drive, episodes, versions, scenario):
    if scenario == 'mixed':
        return drive.interleave(episodes), {}
    expected, subtitles = {}, {}
    resolutions = (720, 1080, 2160)[-versions:]
    if scenario == 'best-first':
        resolutions = resolutions[::-1]
    for ep in range(1, episodes + 1):
        for resolution in resolutions:
            entry = drive.add(ep, resolution)
            if resolution == 2160:
                expected[entry.id] = (DEST, f'S01E{ep:02}')
            if scenario == 'no-hash':
                drive.tree[SHOW][-1] = replace(entry, optical_hash=None)
            if scenario == 'subtitles':
                sidecar = replace(entry, path=entry.path[:-4] + '.zh.srt', id='sub-' + entry.id, size=1234,
                                  optical_hash=None)
                subtitles[sidecar.id] = entry.id
                drive.tree[SHOW].append(sidecar)
    return expected, subtitles


async def measure(strategy, episodes, versions, paced, scenario='series'):
    if not __debug__:
        raise RuntimeError('Replay requires Python assertions. Disable -O.')
    if scenario not in SCENARIOS or strategy not in ('pipeline', 'local_index'):
        raise ValueError('unsupported replay')
    if not 1 <= episodes <= 100 or versions not in variants(scenario):
        raise ValueError('invalid episode or version count')
    if not paced and scenario in LANE_CASES:
        raise ValueError('CD2 lanes and playback require --paced')
    with tempfile.TemporaryDirectory() as root:
        pack = Pack(Path(root), strategy)
        traffic = Traffic(paced, scenario, episodes)
        drive, cloud = pack.drive, pack.cloud

        async def page(url, payload):
            assert url == '/file/get_file_list'
            rows = await pack.listing(url, payload)
            start = payload['page'] * payload['pageSize']
            return {'list': rows[start:start + payload['pageSize']], 'total': len(rows)}

        try:
            expected, subtitles = populate(drive, episodes, versions, scenario)
            if scenario in DUPLICATE_CASES:
                existing, originals = interleave_duplicates(pack)
                if scenario == 'grouped':
                    incoming = drive.tree[SHOW]
                    drive.tree[SHOW] = incoming[::2] + incoming[1::2]
            inputs = {entry.id for entry in drive.tree[SHOW]} - subtitles.keys()
            if scenario == 'recovery':
                await prepare_recovery(pack, Path(root))
            for name in CD2_OPERATIONS:
                setattr(drive, name, traffic.counted(name, getattr(drive, name)))
            cloud.pages = Cloud.pages.__get__(cloud)
            cloud.call = traffic.counted('page', page)
            done, archived_before_recycle = [], []

            async def recycle(ids, *, expected_owner):
                archived_before_recycle.append(sum(fid in expected for fid, _ in done))
                return await pack.recycle(ids, expected_owner=expected_owner)

            cloud.delete_cleanup_targets = traffic.counted('recycle', recycle)
            cloud.task = traffic.counted('receipt', cloud.task)
            pack.store.db.create_function('record_done', 1, lambda fid: done.append((fid, time.monotonic())))
            pack.store.db.execute("""CREATE TEMP TRIGGER record_archive AFTER UPDATE OF state ON organizer_files
                WHEN NEW.state='done' AND OLD.state!='done' BEGIN SELECT record_done(NEW.file_id); END""")
            if traffic.lanes:
                pack.org.save({'cd2_request_qps': 4})
            run = ScanRun(pack.org.start(1) if traffic.lanes else 0, 1)
            start = time.monotonic()
            await pack.org.scan(run=run)
            duration = time.monotonic() - start
            contents = [(folder, e) for folder in {v[0] for v in expected.values()} for e in drive.tree[folder]]
            archived = [(folder, e) for folder, e in contents if e.id not in subtitles]
            paths = {e.id: e.path for _, e in contents}
            assert len(paths) == len(contents) == episodes + len(subtitles)
            assert all(paths[sub] == paths[vid][:-4] + '.zh.srt' for sub, vid in subtitles.items())
            assert not drive.tree[SHOW] and {e.id for _, e in archived} == expected.keys()
            assert len(archived) == episodes
            # Pipeline may complete a lower-quality version before replacing it.
            # Count its RPCs but never count that episode twice in the denominator.
            winners = [at for fid, at in done if fid in expected]
            assert Counter(fid for fid, _ in done if fid in expected) == Counter(expected.keys())
            assert len({fid for fid, _ in done}) == len(done) == len(drive.rename_calls) - len(subtitles)
            for folder, entry in archived:
                target, code = expected[entry.id]
                assert (folder, entry.name) == (target, f'SampleShow - {code}.2160p.mkv'), entry.name
            rows = pack.rows()
            assert all(rows[fid]['state'] == 'done' for fid in expected)
            if scenario == 'recovery':
                assert not traffic.calls['move'] and not traffic.calls['move_many']
            deleted = [fid for batch in pack.deleted for fid in batch]
            if scenario in DUPLICATE_CASES:
                assert drive.tree[existing] == originals
                assert all(rows[fid]['state'] == 'retired' and
                           json.loads(rows[fid]['plan'])['wash_rejection'] == 'duplicate_sha1'
                           for fid in deleted)
            assert len(set(deleted)) == len(deleted) == len(inputs) - episodes
            assert set(deleted) == inputs - expected.keys()
            return dict(strategy=strategy, scenario=scenario, episodes=episodes, versions=versions,
                        **traffic.summary(episodes),
                        seconds=round(duration, 3), first_done_seconds=round(done[0][1] - start, 3),
                        first_winner_seconds=round(winners[0] - start, 3), archive_writes=len(done),
                        episodes_per_min=round(60 * episodes / duration, 2) if paced else None,
                        **batch_stats(run, drive, pack.deleted), index=run.index_counts,
                        archived_before_recycle=archived_before_recycle,
                        tmdb=sum(pack.requests.values()))
        finally:
            await pack.close()


def variants(scenario):
    if scenario == 'series':
        return (1, 2, 3)
    return (3,) if scenario == 'best-first' else (1,)


async def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--paced', action='store_true')
    parser.add_argument('--episodes', type=int, default=100)
    parser.add_argument('--versions', type=int, choices=[1, 2, 3], nargs='+', default=[1, 3])
    parser.add_argument('--strategy', choices=['pipeline', 'local_index'], nargs='+', default=['pipeline', 'local_index'])
    parser.add_argument('--scenario', choices=(*SCENARIOS, 'all'), default='series',
                        help='all runs the complete matrix, including CD2 lane and playback comparisons')
    args = parser.parse_args()
    if not 1 <= args.episodes <= 100:
        parser.error('the offline season has episodes 1 through 100')
    if args.scenario in (*LANE_CASES, 'all') and not args.paced:
        parser.error('use --paced to exercise production lanes')
    for scenario in SCENARIOS if args.scenario == 'all' else (args.scenario,):
        for versions in args.versions if scenario == 'series' else variants(scenario):
            for strategy in args.strategy:
                print(json.dumps(await measure(strategy, args.episodes, versions, args.paced, scenario)), flush=True)


if __name__ == '__main__':
    asyncio.run(main())
