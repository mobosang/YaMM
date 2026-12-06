import asyncio
import tempfile
import unittest
from pathlib import Path

from app.nova_cd2_service import NovaCD2CompatService, NovaCD2CompatSettings
from app.nova_play_router import NovaPlayRouterService, NovaPlayRouterSettings
from app.organizer import Organizer
from app.store import Store
from app.strm import Strm, StrmSettings


class FakeGoDataplane:
    """In-memory mock of GoDataplaneClient control endpoints."""

    def __init__(self):
        self.active = True
        self.cd2_cfg = {}
        self.router_cfg = {}
        self.clear_calls = 0

    def post(self, path, payload):
        if path == '/control/cd2-compat':
            self.cd2_cfg = dict(payload)
            return {
                'running': bool(payload.get('enabled')),
                'bound_host': payload.get('listen_host', '0.0.0.0') if payload.get('enabled') else '',
                'bound_port': payload.get('listen_port', 19799) if payload.get('enabled') else 0,
                'error': '',
            }
        if path == '/control/play-router':
            self.router_cfg = dict(payload)
            return {
                'running': bool(payload.get('enabled')),
                'bound_host': payload.get('listen_host', '0.0.0.0') if payload.get('enabled') else '',
                'bound_port': payload.get('listen_port', 29991) if payload.get('enabled') else 0,
                'cache_size': 3,
                'direct_hits': 12,
                'default_hits': 5,
                'error': '',
            }
        if path == '/control/play-router/clear-cache':
            self.clear_calls += 1
            return {'cleared': 3}
        raise AssertionError(f'Unexpected POST {path}')

    def get(self, path):
        if path == '/control/status':
            return {
                'engine': 'go',
                'cd2_compat': {
                    'running': bool(self.cd2_cfg.get('enabled')),
                    'bound_host': self.cd2_cfg.get('listen_host', '') if self.cd2_cfg.get('enabled') else '',
                    'bound_port': self.cd2_cfg.get('listen_port', 0) if self.cd2_cfg.get('enabled') else 0,
                    'error': '',
                },
                'play_router': {
                    'running': bool(self.router_cfg.get('enabled')),
                    'bound_host': self.router_cfg.get('listen_host', '') if self.router_cfg.get('enabled') else '',
                    'bound_port': self.router_cfg.get('listen_port', 0) if self.router_cfg.get('enabled') else 0,
                    'cache_size': 3,
                    'direct_hits': 12,
                    'default_hits': 5,
                    'error': '',
                },
            }
        raise AssertionError(f'Unexpected GET {path}')


class GoDataplaneBridgeTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name)
        self.store = Store(self.data)
        self.organizer = Organizer(self.store, asyncio.Lock())
        self.organizer.save_recognition({'tmdb_token': 'tok'})
        self.organizer.save({
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'cd2-tok',
            'source': '/光鸭云盘/in',
            'archive': '/光鸭云盘/Media',
        }, 1)
        self.strm = Strm(self.store, self.organizer, self.data / 'strm')
        self.strm.save(StrmSettings(
            name='Guangya',
            profile_id=1,
            source='/光鸭云盘/Media',
            mount='/CloudNAS/光鸭云盘/Media',
            output='gy',
            emby_notify=True,
            notify_target='novaemby',
            emby_url='http://nova:8098',
            emby_token='nova-secret',
            emby_root='/strm/gy',
        ))

    async def asyncTearDown(self):
        await self.organizer.close()
        self.store.db.close()
        self.tmp.cleanup()

    async def test_services_delegate_config_status_and_clear_cache_to_go_dataplane(self):
        dp = FakeGoDataplane()
        cd2_svc = NovaCD2CompatService(self.store, self.organizer, None, dataplane=dp)
        router_svc = NovaPlayRouterService(self.store, self.strm, dataplane=dp)

        st_cd2 = cd2_svc.save(NovaCD2CompatSettings(
            enabled=True,
            listen_host='0.0.0.0',
            listen_port=19799,
            upstream_cd2_url='',
            auto_sync_organizer_archives=True,
        ))
        self.assertEqual(st_cd2['engine'], 'go')
        self.assertTrue(st_cd2['running'])
        self.assertEqual(dp.cd2_cfg['upstream_cd2_url'], 'http://127.0.0.1:19798')
        self.assertEqual(dp.cd2_cfg['source_roots'], ['/光鸭云盘/Media/'])

        st_rt = await router_svc.save(NovaPlayRouterSettings(
            enabled=True,
            listen_host='0.0.0.0',
            listen_port=29991,
            default_upstream='http://rt:29990',
            direct_upstream='',
            nova_api_key='',
            auto_sync_strm_prefixes=True,
        ))
        self.assertEqual(st_rt['engine'], 'go')
        self.assertTrue(st_rt['running'])
        self.assertEqual(st_rt['direct_hits'], 12)
        self.assertEqual(dp.router_cfg['direct_upstream'], 'http://nova:8098')
        self.assertEqual(dp.router_cfg['nova_api_key'], 'nova-secret')
        self.assertIn('/strm/gy/', dp.router_cfg['direct_prefixes'])

        cleared = router_svc.clear_cache()
        self.assertEqual(cleared, 3)
        self.assertEqual(dp.clear_calls, 1)


if __name__ == '__main__':
    unittest.main()
