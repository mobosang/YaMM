import unittest
from types import SimpleNamespace
from unittest.mock import patch

from app.cloud import Cloud
from app.organizer import Organizer, Review, ScanRun
from app.organizer_metrics import measuring, sent
from app.organizer_native import NativePages


class NativePageTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.rows = [dict(fileId=str(i), fileName=str(i), fileSize=99, resType=1) for i in range(301)]
        self.calls = []
        self.cloud = SimpleNamespace(call=self.page)
        self.cloud.pages = Cloud.pages.__get__(self.cloud)
        self.cache = NativePages()

    async def page(self, path, body):
        self.calls.append(body['page'])
        start = body['page'] * 100
        return {'list': self.rows[start:start+100], 'total': len(self.rows)}

    async def lookup(self, owner='owner'):
        self.calls.clear()
        return await self.cache.lookup(self.cloud, owner, 'parent', {'101'})

    async def test_hints_never_reuse_file_identity(self):
        await self.lookup()
        self.assertEqual(self.calls, [0, 1, 2, 3])
        self.rows[101]['fileSize'] = 100
        result = await self.lookup()
        self.assertEqual(self.calls, [1])
        with self.assertRaises(Review):
            Organizer.native_video(result, SimpleNamespace(name='101', id='101', size=99))
        await self.lookup('new')
        self.assertEqual(self.calls, [0, 1, 2, 3])
        with patch('app.organizer_native.time.monotonic', return_value=10**12):
            await self.lookup()
        self.assertEqual(self.calls, [0, 1, 2, 3])

    async def test_page_shift_and_count_change_force_full_recheck(self):
        await self.lookup()
        self.rows[101], self.rows[0] = self.rows[0], self.rows[101]
        await self.lookup()
        self.assertEqual(self.calls, [1, 0, 1, 2, 3])
        self.rows.pop()
        await self.lookup()
        self.assertEqual(self.calls, [0, 0, 1, 2])

    async def test_confirmed_removal_shifts_only_matching_owner(self):
        await self.lookup()
        self.cache.confirmed('owner', 'parent', ['1', '2'])
        del self.rows[1:3]
        await self.lookup()
        self.assertEqual(self.calls, [0])

    def test_throughput_checkpoint_and_scope(self):
        run = ScanRun(1, 1)
        with measuring(run.progress.metrics):
            sent('native_pages')
            sent('cd2')
        sent('cd2')
        self.assertIsNone(run.progress.throughput()['per_hundred'])
        run.progress.metrics.update(archived=2, move_files=8, move_batches=1)
        run.progress.recycle_files, run.progress.recycle_batches = 16, 1
        restored = ScanRun(2, 1)
        restored.restore(run.checkpoint())
        report = restored.progress.throughput()
        self.assertEqual(report['per_hundred'], 100)
        self.assertEqual(report['move_fill'], 50)
        self.assertEqual(report['recycle_fill'], 50)
