"""Offline replay. Run python -m scripts.benchmark_organizer_turns [--paced] on both revisions.

Pass --profile to exercise just the arrival case with the observed merge and stability delays.
Use --large to apply the observed 4 QPS/4 readers/15 s merge/5 s stability settings to
both cases and start the arrival case with 48 videos. Combine with --profile for arrivals only.
Add --playback to inject four playback requests against already queued organizer requests.
"""
import asyncio
import json
import sys
import time
import unittest
from dataclasses import replace

from app.cloud import NATIVE_INTERVAL_SECONDS
from app.organizer import confirm_indexed_folder
from scripts.benchmark_organizer_local import Traffic, rolling_peak
from tests.test_organizer_directories import ARCHIVE, ROOT, DirectoryFallbackTests, folder, row


class Replay(DirectoryFallbackTests):
    paced = False
    profile = False
    playback = False
    large = False

    async def runTest(self):
        self.local_scan()
        if self.profile or self.large:
            self.org.save({'merge_seconds': 15, 'merge_max_seconds': 60, 'stable_seconds': 5})
        if self.large:
            self.org.save({'cd2_request_qps': 4, 'scan_concurrency': 4})
        # Each episode has a distinct revision. Only the target branch is shared.
        failed = 17 if self.conflicts else 0
        original = 48 if self.large and not failed else 12
        self.visible[:] = [replace(self.movie, id=str(800+i), path=f'{ROOT.path}/{i:02}.mkv',
                                   size=100+i) for i in range(failed + original)]
        self.pages[ROOT.id] = [row(entry, ROOT) for entry in self.visible]
        damaged, missing, *hidden = (replace(folder(i, ARCHIVE), read_only=True) for i in range(610, 615))
        cd2 = [folder(i, damaged) for i in range(1000, 1100)]
        self.cd2[damaged.path] = cd2
        self.folders[damaged.path] = replace(damaged, read_only=False)
        native_rows = cd2[1:] + [folder(2000, damaged), folder(2001, damaged)]
        self.pages[damaged.id] = [row(e, damaged) for e in native_rows]
        original_plan = self.org.plan

        async def plan(drive, lookup, rules, config, entry, *args, **kwargs):
            if self.conflicts:
                n = int(entry.id) - 800
                if n < 9:
                    await drive.children(damaged.path, refresh=True)
                elif n < 13:
                    drive.directories.branches[ARCHIVE.path] = {missing.path: missing}
                    await drive.children(missing.path, refresh=True)
                elif n < 17:
                    # Observed multiplicities of the five individual failures: 9,4,2,1,1.
                    await confirm_indexed_folder(drive, hidden[max(0, n - 14)])
            return await original_plan(drive, lookup, rules, config, entry, *args, **kwargs)

        self.org.plan = plan
        traffic = Traffic(self.paced, 'cd2' if self.paced else 'series', 0)
        if self.playback:
            traffic.injections.update((1, 21, 41, 61))
        stat = self.drive.stat.side_effect
        list_entries = self.drive._list_children.side_effect
        move = self.drive.move.side_effect
        arrival = replace(self.movie, path=ROOT.path + '/arrival.mkv', id='900')
        arrived = 0
        last_page = 0

        async def listing(path, refresh, *, limit=None):
            entries, count = await list_entries(path, refresh)
            return entries[:limit], count

        async def transfer(path, target, **kwargs):
            nonlocal arrived
            result = await move(path, target, **kwargs)
            if not self.conflicts and not arrived:
                self.visible.append(arrival)
                arrived = time.time()
                with self.store.db:
                    self.org.triggers.enqueue(1, arrival.path, 'transfer', arrived)
                if not self.paced:
                    # Fast mode advances only the local event poll, never the merge deadline.
                    turns = getattr(self.org.active_run, 'turns', None)
                    if turns:
                        turns.next_poll = 0
            self.pages[ROOT.id] = [row(entry, ROOT) for entry in self.visible]
            self.pages[ARCHIVE.id] = [row(entry, ARCHIVE) for entry in self.cd2[ARCHIVE.path]]
            return result

        page = traffic.counted('page', self.call)

        async def native(*args, **kwargs):
            nonlocal last_page
            if self.paced:
                await asyncio.sleep(max(0, last_page + NATIVE_INTERVAL_SECONDS - time.monotonic()))
            result = await page(*args, **kwargs)
            last_page = time.monotonic()
            return result

        self.drive.stat.side_effect = traffic.counted('stat', stat)
        self.drive._list_children.side_effect = traffic.counted('children', listing)
        self.drive.move.side_effect = traffic.counted('move', transfer)
        self.cloud._call_url.side_effect = native
        start = time.time()
        self.org.start(1)
        for _ in range(2):
            queued = self.org.ready_run()
            self.assertIsNotNone(queued)
            await self.org.execute_run(queued)
            run = self.store.rows('SELECT state,message FROM organizer_runs WHERE id=?', (queued['id'],))[0]
            self.assertEqual(run['state'], 'done', run['message'])
            if not self.store.rows('SELECT 1 FROM organizer_changes'):
                break
            self.assertTrue(self.org.schedule_due(time.time()))
        elapsed = time.time() - start
        done = self.store.rows("SELECT source,updated FROM organizer_files WHERE state='done' ORDER BY updated,id")
        waiting = self.store.rows("SELECT id FROM organizer_files WHERE state='waiting' AND retry_at>0")
        self.assertEqual((len(done), len(waiting)), (original + int(not failed), failed),
                         self.store.rows("""SELECT state,substr(message,1,40) reason,count(*) n
                             FROM organizer_files GROUP BY state,reason LIMIT 10"""))
        self.assertFalse(self.store.rows('SELECT 1 FROM organizer_changes'))
        self.assertEqual(len(done), self.drive.move.await_count)
        result = dict(scenario='conflicts' if failed else 'arrival', paced=self.paced, large=self.large,
                      cd2_qps=self.org.config()['cd2_request_qps'],
                      done=len(done), deferred=len(waiting), calls=dict(traffic.calls),
                      total=traffic.calls.total(), seconds=round(elapsed, 3))
        if self.paced:
            result.update(peak=rolling_peak(traffic.times), per_minute=round(len(done)*60/elapsed, 2))
            self.assertLessEqual(result['peak'], 5)
        if self.playback:
            self.assertEqual(len(traffic.playback_ms), 4)
            result.update(playback_ms=traffic.playback_ms)
        if arrived:
            i = next(i for i, item in enumerate(done) if item['source'] == arrival.path)
            result.update(position=i+1, arrival_seconds=round(done[i]['updated']-arrived, 3))
        print(json.dumps(result), flush=True)


if __name__ == '__main__':
    Replay.profile = '--profile' in sys.argv
    Replay.large = '--large' in sys.argv
    Replay.playback = '--playback' in sys.argv
    Replay.paced = '--paced' in sys.argv or Replay.profile or Replay.large or Replay.playback
    suite = unittest.TestSuite()
    for conflicts in ((False,) if Replay.profile else (True, False)):
        case = Replay()
        case.conflicts = conflicts
        suite.addTest(case)
    sys.exit(not unittest.TextTestRunner().run(suite).wasSuccessful())
