import os
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from app import main
from app.om_cache import OMCache
from app.om_center import OMCenter, Connection
from app.shenyi_admin import ShenyiAction, dashboard, retry
from app.shenyi_source import Source
from app.shenyi_sync import ShenyiSync
from app.store import Store

API = '/api/om-cache/shenyi'
TOKEN = 'z' * 32


class ShenyiManagementTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        base = Path(temp.name)
        self.cache = OMCache(base / 'om')
        self.addCleanup(self.cache.close)
        self.store = Store(base)
        self.addCleanup(self.store.db.close)
        self.source = Source(base / 'strm', base / 'cd2.db', base / 'tidy.db')
        self.source.root.mkdir()
        self.source.cd2.touch()
        self.enterContext(patch.object(Source, 'mounted', return_value=self.source))
        self.enterContext(patch.dict(os.environ, {'YAMM_SHENYI_SYNC': '', 'YAMM_OM_URL': ''}))
        self.store.set('om_connection', dict(url='http://om.local', token=TOKEN, writable=True))
        self.center = OMCenter(self.store, self.cache)
        self.center.start()
        self.addAsyncCleanup(self.center.close)

    async def action(self, action, **kwargs):
        return await self.center.shenyi_action(ShenyiAction(
            action=action, revision=self.center.revision, **kwargs))

    async def test_change_rate_keeps_cursor_and_listener(self):
        await self.action('enable')
        await self.action('backfill')
        state = await self.center.shenyi_dashboard()
        self.assertEqual(state['rate'], 8)
        listener = self.center.listener
        await self.action('rate', rate=10)
        self.assertIs(self.center.listener, listener)
        with self.assertRaises(ValueError):
            await self.center.shenyi_action(ShenyiAction(action='rate', rate=1, revision=state['revision']))
        for invalid in (0, 4, 16, True, '5', None):
            with self.assertRaises(ValueError):
                await self.action('rate', rate=invalid)
        await self.center.close()
        self.center.start()
        state = await self.center.shenyi_dashboard()
        self.assertTrue(state['backfill'])
        self.assertEqual(state['rate'], 10)

    async def test_enable_pause_restore_and_disable(self):
        self.assertFalse((await self.center.shenyi_dashboard())['enabled'])
        await self.action('enable')
        first = self.center.listener
        await self.action('backfill')
        self.assertTrue(first.done())
        self.assertTrue((await self.center.shenyi_dashboard())['backfill'])
        await self.center.close()
        self.center.start()
        self.assertTrue((await self.center.shenyi_dashboard())['backfill'])
        await self.action('pause')
        state = await self.center.shenyi_dashboard()
        self.assertTrue(state['enabled'])
        self.assertFalse(state['backfill'])
        await self.action('disable')
        await self.center.close()
        self.center.start()
        self.assertIsNone(self.center.listener)
        self.assertFalse((await self.center.shenyi_dashboard())['enabled'])

    async def test_missing_mount_and_readonly(self):
        with patch.object(Source, 'availability', return_value=dict(strm=True, cd2=False, tidy=True)):
            with self.assertRaisesRegex(ValueError, '挂载'):
                await self.action('enable')
        await self.center.save(Connection(mode='read', url='http://om.local'))
        with self.assertRaisesRegex(ValueError, '可写'):
            await self.action('enable')

    async def test_connection_change_rejects_stale_actions(self):
        await self.action('enable')
        old = self.center.listener
        cmd = ShenyiAction(action='backfill', revision=self.center.revision)
        await self.center.save(Connection(mode='write', url='http://second.local', token='s' * 32))
        self.assertTrue(old.done())
        self.assertIsNone(self.center.listener)
        with self.assertRaisesRegex(ValueError, '设置已变化'):
            await self.center.shenyi_action(cmd)
        self.assertIsNone((await self.center.shenyi_dashboard())['queue'])

    def test_queue_statistics_and_scoped_retries(self):
        sync = ShenyiSync(self.cache, self.source)
        sync.attach('account')
        rows = [('uploaded', ''), ('existing', ''), ('protected', 'local_primary'),
                ('protected', 'remote_primary'), ('protected', ''), ('duplicate', ''),
                ('historical', ''), ('pending', 'remote')] + [('invalid', 'invalid')] * 11
        with self.cache.db as db:
            for i, (status, detail) in enumerate(rows):
                ticket = f'{i:032x}' if i >= 7 else None
                db.execute("""INSERT INTO shenyi_jobs
                    (scope,path,stamp,live,event_id,status,attempts,due,detail,ticket)
                    VALUES(?,?,'',?,42,?,3,?,?,?)""",
                    ('account', f'secret/episode{i}.strm', int(i != 8), status,
                     time.time()+120 if i == 7 else 0, detail, ticket))
            db.execute("""INSERT INTO shenyi_jobs(scope,path,stamp,live,event_id,status,attempts,due,detail,ticket)
                VALUES('other','hidden.strm','',1,0,'invalid',3,0,'invalid','x')""")
        stats = dashboard(sync, 1)
        self.assertEqual((stats['total'], stats['local_hits'], stats['remote_hits'], stats['protected']),
                         (18, 1, 2, 1))
        self.assertEqual((stats['failed'], stats['retryable'], stats['pages']), (12, 11, 2))
        self.assertEqual(len(dashboard(sync, 2)['failures']), 2)
        self.assertNotIn('secret', str(stats))
        ticket = next(row['ticket'] for row in stats['failures'] if not row['history'])
        cmd = ShenyiAction(action='retry', revision='0'*32, ticket=ticket)
        self.assertEqual(retry(sync, cmd), 1)
        self.assertEqual(db.execute("SELECT count(*) FROM shenyi_jobs WHERE scope='account' AND event_id=0").fetchone()[0], 1)
        with self.assertRaises(ValueError):
            retry(sync, cmd)
        self.assertEqual(retry(sync, ShenyiAction(action='retry_all', revision='0'*32)), 10)
        self.assertEqual(db.execute("SELECT count(*) FROM shenyi_jobs WHERE scope='account' AND event_id=0").fetchone()[0], 11)
        self.assertEqual(dashboard(sync, 1)['failed'], 1)
        self.assertEqual(db.execute("SELECT status FROM shenyi_jobs WHERE scope='other'").fetchone()[0], 'invalid')
        self.assertEqual(db.execute("SELECT count(*) FROM shenyi_jobs WHERE status='uploaded'").fetchone()[0], 1)

    def test_p2_migration_preserves_terminal_jobs(self):
        db = self.cache.db
        db.execute("""CREATE TABLE shenyi_jobs(scope,path,stamp,live,event_id,status,attempts,due,
                    PRIMARY KEY(scope,path)) WITHOUT ROWID""")
        db.execute("INSERT INTO shenyi_jobs VALUES('scope','bad.strm','',1,0,'unmatched',7,0)")
        sync = ShenyiSync(self.cache, self.source)
        sync.attach('scope')
        failure = dashboard(sync, 1)['failures'][0]
        self.assertEqual(failure['attempts'], 7)
        self.assertEqual(len(failure['ticket']), 32)


class ShenyiAPITests(unittest.TestCase):
    def test_management_routes_and_validation(self):
        with tempfile.TemporaryDirectory() as root, patch.object(main, 'DATA', Path(root)), patch.dict(
                os.environ, {'YAMM_OM_URL': '', 'YAMM_SHENYI_SYNC': ''}), TestClient(main.app) as web:
            self.assertEqual(web.get(API).status_code, 403)
            web.headers['X-Sbtg-Client'] = 'web'
            state = web.get(API).json()
            self.assertFalse(state['writable'])
            command = dict(action='enable', revision=state['revision'])
            self.assertEqual(web.post(API, json=command).status_code, 400)
            self.assertEqual(web.post(API, json=dict(command, path='/etc')).status_code, 422)
            self.assertEqual(web.post(API, json=dict(command, action='delete')).status_code, 422)
