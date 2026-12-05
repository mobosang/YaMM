import asyncio
import json
from datetime import datetime
from pathlib import Path
import tempfile
import unittest
from unittest.mock import AsyncMock

from app.directory_clear import DirectoryClear
from app.organizer import Organizer
from app.organizer_retirement import OrganizerRetirement, next_retirement_cleanup, retirement_status
from app.store import Store, TRANSFER_DAY_TIMEZONE


ROOT = '/光鸭云盘/淘汰'
DAY = 86400
NOW = datetime(2026, 12, 3, 5, tzinfo=TRANSFER_DAY_TIMEZONE).timestamp()


class NativeCloud:
    def __init__(self):
        self.operation_lock = asyncio.Lock()
        self.history_cache = {}
        self.paths = {'': [{'id':'retired','name':'淘汰'}], 'retired':[{'id':'movie','name':'电影'}]}
        self.entries = {name: {'fileId':key, 'fileName':name, 'resType':1, 'fileSize':42, 'utime':1}
                        for key, name in [('confirmed','旧片.mkv'), ('recent','新淘汰.mkv'), ('unconfirmed','回执不明.mkv'),
                                          ('untracked','其他文件.mkv'), ('changed','改过大小.mkv')]}
        self.entries['改过大小.mkv']['fileSize'] = 43
        self.delete_cleanup_targets = AsyncMock(return_value='native-trash-task')
        self.task = AsyncMock(return_value=True)

    async def folders(self, parent):
        return self.paths.get(parent, [])

    async def pages(self, path, params):
        assert path == '/file/get_file_list' and params == {'parentId':'movie'}
        return list(self.entries.values())


class RetirementTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.store = Store(Path(tmp.name))
        self.addCleanup(self.store.db.close)
        self.store.set('cloud_token', {'access_token':'test'})
        self.store.set('cloud_cache_owner', 'test-owner')
        self.cloud = NativeCloud()
        self.organizer = Organizer(self.store, self.cloud.operation_lock)
        self.addAsyncCleanup(self.organizer.close)
        self.clear = DirectoryClear(self.store, self.cloud)
        self.schedule = OrganizerRetirement(self.store, self.cloud, self.organizer, self.clear)
        self.organizer.save({'retired':ROOT,'retired_cleanup':True,'retired_keep_days':7})
        self.store.execute('UPDATE organizer_retirement_schedule SET next_at=? WHERE profile_id=1', (NOW,))

    def retire_record(self, key, filename, age, cursor=2, directory=ROOT+'/电影'):
        plan = {'settings':{'retired':ROOT},'steps':[{'retire':False,'mode':'move','destination':'/光鸭云盘/Media/new.mkv','entry':{'id':'new','size':1}},
            {'retire':True,'mode':'move','destination':directory+'/'+filename,'entry':{'id':key,'size':42}}]}
        self.store.execute('''INSERT INTO organizer_files(scope,source,file_id,size,modified,state,plan,cursor,created,updated)
            VALUES ('case',?, ?,42,'','done',?,?,?,?)''',(filename,key,json.dumps(plan),cursor,NOW-age*DAY,NOW-age*DAY))

    async def test_schedule_only_queues_confirmed_aged_matches_and_waits_for_receipt(self):
        self.retire_record('confirmed','旧片.mkv',8)
        self.retire_record('recent','新淘汰.mkv',1)
        self.retire_record('unconfirmed','回执不明.mkv',8,cursor=1)
        self.retire_record('changed','改过大小.mkv',8)
        await self.schedule.tick(NOW)
        self.assertIsNone(self.clear.latest())
        self.assertEqual(retirement_status(self.store,1)['total'],1)
        self.cloud.delete_cleanup_targets.assert_not_awaited()
        await self.clear.step()
        self.cloud.delete_cleanup_targets.assert_awaited_once_with(['confirmed'])
        self.assertEqual(retirement_status(self.store,1)['done'],0)
        self.store.execute('UPDATE directory_clear_parts SET next_at=0')
        await self.clear.step()
        await self.clear.step()
        status = retirement_status(self.store,1)
        self.assertEqual((status['state'],status['done']),('done',1))
        self.assertEqual(self.organizer.profile(1)['next_retired_cleanup'], next_retirement_cleanup(NOW,'03:00'))

    def test_expiration_tracks_flat_and_legacy_retirement_paths(self):
        self.retire_record('flat', '新布局.mkv', 8, directory=ROOT)
        self.retire_record('nested', '旧布局.mkv', 8)
        self.assertEqual(self.schedule.expired(1, ROOT, NOW-7*DAY),
                         {'/淘汰': {'flat': ('新布局.mkv', 42)}, '/淘汰/电影': {'nested': ('旧布局.mkv', 42)}})

    async def test_changing_retention_blocks_unsubmitted_delete(self):
        self.retire_record('confirmed','旧片.mkv',8)
        await self.schedule.tick(NOW)
        self.organizer.save({'retired_keep_days':10})
        await self.clear.step()
        self.assertEqual(retirement_status(self.store,1)['state'],'blocked')
        self.cloud.delete_cleanup_targets.assert_not_awaited()

    async def test_moved_parent_stops_delete_even_if_old_directory_id_still_exists(self):
        self.retire_record('confirmed','旧片.mkv',8)
        await self.schedule.tick(NOW)
        self.cloud.paths['retired'] = [{'id':'replacement','name':'电影'}]
        await self.clear.step()
        self.assertEqual(retirement_status(self.store,1)['state'],'blocked')
        self.cloud.delete_cleanup_targets.assert_not_awaited()
