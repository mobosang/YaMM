"""One new episode in a 414-member season, same fake provider in both runs.

Use --paced for real admission clocks and a playback request, --upgrade
to include a lower quality resident and its recycle receipt. No socket is used.
"""
import asyncio
import json
import sys
import time
import unittest
from collections import Counter, defaultdict
from dataclasses import replace
from posixpath import dirname
from unittest.mock import AsyncMock

from app.cd2 import CD2
from app.cloud import Cloud, DOWNLOAD_API
from scripts.benchmark_organizer_local import rolling_peak
from tests.test_organizer_guangya import NativeArchiveTests


class Replay(NativeArchiveTests):
    async def runTest(self):
        paced = '--paced' in sys.argv
        upgrade = '--upgrade' in sys.argv
        counts, times = Counter(), []
        starts = defaultdict(list)
        self.entries['15'] = self.season
        for n in range(2, 416):
            self.entries[str(1000+n)] = replace(
                self.original, id=str(1000+n), path=self.season.path+f'/目标剧 - S01E{n:02}.mkv',
                optical_hash=(3, f'{n:040x}'))
        if upgrade:
            self.upgrade()
            del self.cloud.delete_cleanup_targets, self.cloud.task
        if not self.native:
            self.org.save(dict(guangya_native=False, cd2_url='http://cd2', cd2_token='fixture'))
            self.org.drive = lambda *args: self.drive

        def mark(op):
            counts[op] += 1
            times.append(time.monotonic())
            starts[op].append(times[-1])

        async def children(path, refresh, **kwargs):
            async with CD2.request_slot('directory', paced):
                mark('children')
                items = [e for e in self.entries.values() if dirname(e.path) == path][:100]
                return items, len(items)

        async def stat(path):
            async with CD2.request_slot('status', paced):
                mark('stat')
                return next((e for e in self.entries.values() if e.path == path), None)

        self.drive._list_children = AsyncMock(side_effect=children)
        self.drive.stat.side_effect = stat
        playback = None

        async def simulate(url, data, token):
            nonlocal playback
            if url == DOWNLOAD_API:
                mark('playback')
                return {}
            mark(url.rsplit('/', 1)[1])
            if paced and playback is None and data.get('parentId') == self.season.id:
                playback = asyncio.create_task(Cloud.raw(self.cloud, DOWNLOAD_API, {}, 't'))
                await asyncio.sleep(0)
            elif playback:
                self.assertTrue(playback.done(), 'organizer passed playback')
            if url.endswith('/delete_file'):
                self.assertTrue(upgrade and self.native)
                self.assertEqual(data['fileIds'], ['17'])
                self.assertEqual(self.entries['16'].path, self.season.path+'/01.mkv')
                self.assertTrue(self.store.rows("SELECT 1 FROM directory_clear_claims WHERE file_id='17'"))
                self.entries.pop('17')
                return {'data': {'taskId': 'recycle'}}
            if data.get('taskId') == 'recycle':
                return {'data': {'status': 2}}
            return await self.response(url, data, token, probe=True, before_send=lambda: None)

        async def send(url, data, token, **opts):
            self.assertTrue(opts['probe'])
            if paced:
                return await Cloud.raw(self.cloud, url, data, token, **opts)
            opts['before_send']()
            return await simulate(url, data, token)

        self.cloud._raw, self.cloud.raw = simulate, send
        start = time.monotonic()
        self.org.start(1)
        await self.org.execute_run(self.org.ready_run())
        run = self.store.rows('SELECT * FROM organizer_runs')[-1]
        self.assertEqual(run['state'], 'done', run['message'])
        video = self.store.rows("SELECT state,message FROM organizer_files WHERE file_id='16'")[0]
        result = dict(native=self.native, upgrade=upgrade, calls=dict(counts), state=video['state'],
                      seconds=round(time.monotonic()-start, 2), requests=counts.total()-counts['playback'])
        if self.native:
            self.assertEqual(video['state'], 'done', video['message'])
            self.assertEqual(self.sent, ['move_file', 'rename'])
            self.assertEqual(counts['delete_file'], int(upgrade))
            self.assertEqual(self.entries['16'].path, self.dest)
            self.org.drive.assert_not_called()
        else:
            self.assertIn('CD2', video['message'])
            self.assertFalse(self.sent)
        if paced:
            await playback
            result.update(peak=rolling_peak(times), peaks={k: rolling_peak(v) for k, v in starts.items()})
            for op in ('get_file_list', 'get_task_status'):
                self.assertLessEqual(result['peaks'].get(op, 0), 5)
            for op in ('get_file_detail', 'create_dir', 'move_file', 'rename', 'playback'):
                self.assertLessEqual(result['peaks'].get(op, 0), 2)
        print(json.dumps(result), flush=True)


if __name__ == '__main__':
    suite = unittest.TestSuite()
    for native in (False, True):
        case = Replay()
        case.native = native
        suite.addTest(case)
    sys.exit(not unittest.TextTestRunner().run(suite).wasSuccessful())
