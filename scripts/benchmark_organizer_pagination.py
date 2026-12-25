"""Offline reproduction of unsubmitted holds, a truncated source root and one arrival.

Run against either checkout with python -m scripts.benchmark_organizer_pagination [--paced].
No user data or cloud access. --paced uses the real CD2 and Guangya admission clocks.
"""
import json
import sys
import time
import unittest
from dataclasses import replace

from app import cloud
from app.organizer import archive_video_key, organizer_scope
from scripts.benchmark_organizer_local import Traffic, rolling_peak
from tests.test_organizer_directories import ARCHIVE, ROOT, DirectoryFallbackTests, folder, row


class Replay(DirectoryFallbackTests):
    async def runTest(self):
        paced = '--paced' in sys.argv
        self.local_scan()
        self.org.save({'cd2_request_qps': 4})
        config = self.org.config()
        scope = organizer_scope(config, ROOT, 1)
        current, incoming = folder(801), folder(802)
        self.visible[:2] = [current, incoming]
        other = [replace(self.visible[-1], path=ROOT.path+f'/{i}.txt', id=str(i)) for i in range(1000, 1577)]
        self.pages[ROOT.id] = [row(e, ROOT) for e in self.visible + other]
        self.cd2[current.path] = [replace(self.movie, path=current.path+f'/{i}.mkv', id=str(600+i), size=42+i)
                                   for i in range(12)]
        self.cd2[incoming.path] = []
        for parent in (current, incoming):
            self.pages[parent.id] = [row(e, parent) for e in self.cd2[parent.path]]
        new = replace(self.movie, path=incoming.path+'/new.mkv', id='900')
        # 15 never-sent plans across 13 hidden directories. Isolate the directory
        # guard by using non-destructive synthetic move plans throughout.
        targets = []
        for k, count in enumerate((9, 1, 1, 1, 1)):
            category = folder(2000+k, ARCHIVE)
            self.cd2[ARCHIVE.path].append(category)
            entries = [folder(3000+200*k+i, category) for i in range(100+count)]
            self.cd2[category.path] = entries[:100]
            self.pages[category.id] = [row(e, category) for e in entries]
            targets.extend(entries[100:])
        for i, target in enumerate(targets + targets[:2]):
            e = replace(self.movie, path=ROOT.path+f'/held/{i}.mkv', id=str(4000+i))
            job = self.org.discover(scope, e)
            plan = await self.org.plan(None, None, None, config, e, scope)
            plan['destination'] = plan['steps'][0]['destination'] = target.path+'/'+e.name
            plan['wash_basis'] = dict(folder=target.path, videos=archive_video_key([]))
            self.org.update(job['id'], state='planned', destination=plan['destination'], plan=json.dumps(plan),
                            message='CD2 暂不能确认光鸭目录身份 · '+target.path)
        self.store.execute("UPDATE organizer_files SET retry_count=2,retry_at=1 WHERE state='planned'")

        traffic = Traffic(paced, 'cd2' if paced else 'series', 0)
        listing, moving = self.drive._list_children.side_effect, self.drive.move.side_effect
        last_page = arrived = 0
        page = traffic.counted('page', self.call)

        async def native(*args, **kwargs):
            nonlocal last_page
            if paced and hasattr(cloud, 'NATIVE_INTERVAL_SECONDS'):
                # Only the baseline has the legacy post-response delay.
                import asyncio
                await asyncio.sleep(max(0, last_page + cloud.NATIVE_INTERVAL_SECONDS - time.monotonic()))
            result = await page(*args, **kwargs)
            last_page = time.monotonic()
            return result

        async def read(path, refresh, *, limit=None):
            entries, count = await listing(path, refresh)
            return entries[:limit], count

        async def move(path, target, **options):
            nonlocal arrived
            result = await moving(path, target, **options)
            if not arrived:
                self.cd2[incoming.path].append(new)
                self.pages[incoming.id] = [row(new, incoming)]
                arrived = time.time()
                with self.store.db:
                    self.org.triggers.enqueue(1, new.path, 'transfer', arrived)
                self.org.active_run.turns.next_poll = 0
            return result

        self.drive._list_children.side_effect = traffic.counted('children', read)
        self.drive.move.side_effect = traffic.counted('move', move)
        self.drive.stat.side_effect = traffic.counted('stat', self.drive.stat.side_effect)
        self.cloud._call_url.side_effect = native
        start = time.time()
        self.org.start(1)
        await self.org.execute_run(self.org.ready_run())
        elapsed = time.time() - start
        run = self.store.rows('SELECT state,message FROM organizer_runs')[-1]
        self.assertEqual(run['state'], 'done', run['message'])
        done = self.store.rows("SELECT source,updated FROM organizer_files WHERE state='done' ORDER BY updated,id")
        held = self.store.rows("SELECT retry_count FROM organizer_files WHERE state='planned' AND cursor=0")
        self.assertEqual((len(done), len(held), traffic.calls['move']), (13, 15, 13))
        self.assertTrue(all(r['retry_count'] == 3 for r in held))
        arrival = next(i for i, r in enumerate(done) if r['source'] == new.path)
        result = dict(paced=paced, calls=dict(traffic.calls), total=traffic.calls.total(), done=len(done),
                      held=len(held), first=round(done[0]['updated']-start, 3), seconds=round(elapsed, 3),
                      arrival_position=arrival+1, arrival_wait=round(done[arrival]['updated']-arrived, 3))
        if paced:
            result.update(peak=rolling_peak(traffic.times), per_minute=round(len(done)*60/elapsed, 2))
            self.assertLessEqual(result['peak'], 5)
        print(json.dumps(result), flush=True)


if __name__ == '__main__':
    sys.exit(not unittest.TextTestRunner().run(Replay()).wasSuccessful())
