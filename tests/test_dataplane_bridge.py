import asyncio
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace

import httpx

from app.cd2 import Entry
from app.dataplane_client import GoDataplaneClient
from app.nova_cd2_service import NovaCD2CompatService, NovaCD2CompatSettings
from app.nova_play_router import NovaPlayRouterService, NovaPlayRouterSettings
from app.organizer import Organizer
from app.organizer_traffic import OrganizerTraffic
from app.store import Store
from app.strm import Exports, Strm, StrmSettings


class FakeGoDataplane:
    """In-memory mock of GoDataplaneClient control endpoints."""

    def __init__(self):
        self.active = True
        self.cd2_cfg = {}
        self.router_cfg = {}
        self.traffic_cfg = {}
        self.watchers = []
        self.downloads = []
        self.queued_events = {}
        self.clear_calls = 0

    def post(self, path, payload, *, timeout=None):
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
        if path == '/control/traffic':
            self.traffic_cfg = dict(payload)
            return {'enabled': bool(payload.get('enabled')), 'running': bool(payload.get('enabled')), 'error': ''}
        if path == '/control/strm/download-to-file':
            self.downloads.append(dict(payload))
            return {'sha256': 'a' * 64, 'bytes': 512}
        if path == '/control/strm/watchers':
            self.watchers = list(payload.get('watchers') or [])
            return {'ok': True}
        raise AssertionError(f'Unexpected POST {path}')

    def get(self, path, *, timeout=None):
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
                'traffic': {
                    'enabled': bool(self.traffic_cfg.get('enabled')),
                    'running': bool(self.traffic_cfg.get('enabled')),
                    'source': OrganizerTraffic.key(
                        self.traffic_cfg.get('cd2_url', ''),
                        self.traffic_cfg.get('cloud_path', '/光鸭云盘'),
                    ),
                    'current': {'timestamp': 1000.0, 'total_bps': 4096.0, 'probe_bps': 512.0},
                    'error': '',
                },
            }
        if path == '/control/strm/events':
            evs = dict(self.queued_events)
            self.queued_events.clear()
            return {'events': evs, 'connections': {str(w['plan_id']): '已监听 CD2 推送（Go）' for w in self.watchers}}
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

    async def test_traffic_and_strm_io_delegate_to_go_dataplane(self):
        dp = FakeGoDataplane()
        traffic = OrganizerTraffic(self.store, self.organizer, dataplane=dp)
        traffic.save({'enabled': True, 'profile_id': 1, 'cloud_path': '/光鸭云盘'})
        self.assertTrue(dp.traffic_cfg['enabled'])
        self.assertEqual(dp.traffic_cfg['cd2_url'], 'http://127.0.0.1:19798')
        st = traffic.status()
        self.assertEqual(st['engine'], 'go')
        self.assertEqual(st['current'], (1000.0, 4096.0, 512.0))

        # STRM subtitle streaming download & push watcher sync via Go
        strm = Strm(self.store, self.organizer, self.data / 'strm', dataplane=dp)
        plan_id = strm.save(StrmSettings(
            name='Push Plan',
            profile_id=1,
            source='/光鸭云盘/Media',
            mount='/CloudNAS/光鸭云盘/Media',
            output='push-out',
            mode='push',
            push_delay=15,
        ))
        dp.queued_events[str(plan_id)] = [
            {'path': '/光鸭云盘/Media/Movie/A.mkv', 'new_path': '/光鸭云盘/Media/Movie/B.mkv', 'is_directory': False},
            {'path': '/光鸭云盘/Media/Movie/poster.jpg', 'new_path': '', 'is_directory': False},
            {'path': '/光鸭云盘/Media/SubDir/S.zh.srt', 'new_path': '', 'is_directory': False},
        ]
        strm._sync_go_watchers(strm.plans())
        self.assertEqual(len(dp.watchers), 1)
        self.assertEqual(dp.watchers[0]['plan_id'], plan_id)
        self.assertEqual(strm.connections[plan_id], '已监听 CD2 推送（Go）')
        # Single video rename queues only video paths (not parent dir); poster ignored; subtitle queues parent dir.
        self.assertIn('/光鸭云盘/Media/Movie/A.mkv', strm.pending[plan_id])
        self.assertIn('/光鸭云盘/Media/Movie/B.mkv', strm.pending[plan_id])
        self.assertNotIn('/光鸭云盘/Media/Movie', strm.pending[plan_id])
        self.assertNotIn('/光鸭云盘/Media/Movie/poster.jpg', strm.pending[plan_id])
        self.assertIn('/光鸭云盘/Media/SubDir', strm.pending[plan_id])

        # Streaming subtitle offload
        class FakeDrive:
            async def download_link(self, path):
                return SimpleNamespace(directUrl='https://cdn.guangyacdn.com/sub.srt', userAgent='UA/1', additionalHeaders={})

        out_dir = (self.data / 'strm' / 'push-out').resolve()
        out_dir.mkdir(parents=True, exist_ok=True)
        exports = Exports(out_dir)
        sub_entry = Entry('/光鸭云盘/Media/Movie/A.zh.srt', 's1', False, 512, '2026-01-01T00:00:00Z', False, 'acc1', None)
        sha = await strm.write_subtitle_entry(FakeDrive(), exports, 'Movie/A.zh.srt', sub_entry, None)
        self.assertEqual(sha, 'a' * 64)
        self.assertEqual(len(dp.downloads), 1)
        self.assertEqual(dp.downloads[0]['url'], 'https://cdn.guangyacdn.com/sub.srt')

    async def test_supervisor_recovers_after_exit(self):
        client = GoDataplaneClient(self.data / 'links.sqlite3', state_db_path=self.data / 'state.sqlite3')
        client.configured = True
        client._active = False
        restarts = 0
        recovered = asyncio.Event()

        def fake_restart():
            nonlocal restarts
            restarts += 1
            client._proc = SimpleNamespace(poll=lambda: None)
            client._base_url = 'http://127.0.0.1:18080'
            return True

        async def on_recovered():
            recovered.set()

        client.restart = fake_restart
        task = asyncio.create_task(client.supervise(on_recovered, interval=0.05))
        try:
            await asyncio.wait_for(recovered.wait(), timeout=2.0)
            self.assertGreaterEqual(restarts, 1)
            self.assertTrue(client.active)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_slow_dataplane_control_call_does_not_block_healthz_and_healthz_degrades(self):
        import app.main as main_mod

        class SlowDataplane(FakeGoDataplane):
            def __init__(self):
                super().__init__()
                self.configured = True
                self.delay = 0.35

            def get(self, path, *, timeout=None):
                if path == '/control/status' and self.delay > 0:
                    time.sleep(self.delay)
                return super().get(path, timeout=timeout)

        dp = SlowDataplane()
        cd2_svc = NovaCD2CompatService(self.store, self.organizer, None, dataplane=dp)
        router_svc = NovaPlayRouterService(self.store, self.strm, dataplane=dp)
        traffic_svc = OrganizerTraffic(self.store, self.organizer, dataplane=dp)
        cd2_svc.save(NovaCD2CompatSettings(enabled=True, listen_host='0.0.0.0', listen_port=19799))

        orig_state = {
            'dataplane': getattr(main_mod.app.state, 'dataplane', None),
            'nova_cd2': getattr(main_mod.app.state, 'nova_cd2', None),
            'nova_router': getattr(main_mod.app.state, 'nova_router', None),
            'organizer_traffic': getattr(main_mod.app.state, 'organizer_traffic', None),
        }
        main_mod.app.state.dataplane = dp
        main_mod.app.state.nova_cd2 = cd2_svc
        main_mod.app.state.nova_router = router_svc
        main_mod.app.state.organizer_traffic = traffic_svc
        try:
            transport = httpx.ASGITransport(app=main_mod.app)
            async with httpx.AsyncClient(transport=transport, base_url='http://testserver') as http:
                slow_task = asyncio.create_task(
                    http.get('/api/nova/status', headers={'x-sbtg-client': 'web'})
                )
                await asyncio.sleep(0.05)
                t0 = time.monotonic()
                hz = await http.get('/healthz')
                elapsed = time.monotonic() - t0
                self.assertEqual(hz.status_code, 200)
                self.assertLess(elapsed, 0.25)
                st = await slow_task
                self.assertEqual(st.status_code, 200)

                # When Go dataplane crashes while an entrypoint is enabled, /healthz must degrade to 503.
                dp.active = False
                hz_down = await http.get('/healthz')
                self.assertEqual(hz_down.status_code, 503)
                self.assertEqual(hz_down.json().get('status'), 'degraded')
        finally:
            for key, val in orig_state.items():
                if val is None:
                    if hasattr(main_mod.app.state, key):
                        delattr(main_mod.app.state, key)
                else:
                    setattr(main_mod.app.state, key, val)

    async def test_manual_subtitle_ownership_idle_polling_and_url_log_sanitization(self):
        from app.strm import _sanitize_error_urls

        class TrackingDataplane(FakeGoDataplane):
            def __init__(self):
                super().__init__()
                self.calls = []

            def post(self, path, payload, *, timeout=None):
                self.calls.append(('POST', path))
                if path == '/control/strm/download-to-file':
                    # Simulate Go finding an existing identical unowned local file (returns empty sha256)
                    return {'sha256': payload.get('expected_sha256', ''), 'bytes': 512, 'written': False}
                return super().post(path, payload, timeout=timeout)

            def get(self, path, *, timeout=None):
                self.calls.append(('GET', path))
                return super().get(path, timeout=timeout)

        dp = TrackingDataplane()
        strm = Strm(self.store, self.organizer, self.data / 'strm', dataplane=dp)

        # 1. With no push plans configured, _async_sync_go_watchers must not poll Go at all.
        await strm._async_sync_go_watchers(strm.plans())
        self.assertEqual(dp.calls, [])

        # 2. Manually placed identical local subtitle must NOT return a sha256 / become owned.
        class FakeDrive:
            async def download_link(self, path):
                return SimpleNamespace(directUrl='https://cdn.example/sub.srt?token=secret', userAgent='UA/1', additionalHeaders={})

        out_dir = (self.data / 'strm' / 'manual-sub').resolve()
        out_dir.mkdir(parents=True, exist_ok=True)
        exports = Exports(out_dir)
        sub_entry = Entry('/光鸭云盘/Media/Movie/A.zh.srt', 's1', False, 512, '2026-01-01T00:00:00Z', False, 'acc1', None)
        sha = await strm.write_subtitle_entry(FakeDrive(), exports, 'Movie/A.zh.srt', sub_entry, None)
        self.assertIsNone(sha)

        # 3. Signed URL query parameters must be stripped from error log messages.
        sanitized = _sanitize_error_urls('Get "https://cdn.example/sub.srt?token=secret&sig=123": connection refused')
        self.assertNotIn('token=secret', sanitized)
        self.assertNotIn('sig=123', sanitized)
        self.assertIn('https://cdn.example/sub.srt', sanitized)


if __name__ == '__main__':
    unittest.main()
