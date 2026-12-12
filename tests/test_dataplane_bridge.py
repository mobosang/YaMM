import asyncio
import tempfile
import threading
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
    async def test_playback_trace_is_on_demand_and_management_only(self):
        from unittest.mock import Mock, patch
        from app import main

        dp = Mock(active=True)
        dp.get.return_value = {'events': [{'kind': 'playing', 'item_id': '42'}]}
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://localhost') as client:
            url = '/api/nova/play-router/trace'
            headers = {'X-Sbtg-Client': 'web'}
            with patch.dict(main.app.state._state, dataplane=dp):
                self.assertEqual((await client.get(url)).status_code, 403)
                dp.get.assert_not_called()
                res = await client.get(url, headers=headers)
                self.assertEqual(res.json(), dp.get.return_value)
                self.assertEqual(res.headers['cache-control'], 'no-store')
                dp.get.assert_called_once_with('/control/play-router/trace', timeout=2.0)
                dp.get.side_effect = RuntimeError('sensitive upstream details')
                self.assertEqual((await client.get(url, headers=headers)).status_code, 503)
                dp.active = False
                self.assertEqual((await client.get(url, headers=headers)).status_code, 503)

    def test_startup_requires_managed_playback_and_never_exposes_loopback_port(self):
        from types import SimpleNamespace
        compat = {'enabled': True}
        playback = SimpleNamespace(port=45678, service=SimpleNamespace(config=lambda: compat))
        router = NovaPlayRouterService(self.store, self.strm, playback=playback)
        cfg = router.config()
        self.assertEqual(router._build_dataplane_payload(cfg)['startup_port'], 45678)
        status = router._format_status(cfg, remote={'startup': {'hits': 5}, 'startup_port': 45678})
        self.assertEqual(status['startup']['hits'], 5)
        self.assertNotIn('startup_port', status)
        self.assertEqual(router._build_dataplane_payload({**cfg,'startup_acceleration':False})['startup_port'], 0)
        compat['enabled'] = False
        self.assertEqual(router._build_dataplane_payload(cfg)['startup_port'], 0)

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

    async def test_go_cache_clear_requires_valid_receipt(self):
        from fastapi import HTTPException
        from unittest.mock import Mock

        dp = FakeGoDataplane()
        svc = NovaPlayRouterService(self.store, self.strm, dataplane=dp)
        dp.post = Mock(side_effect=[TimeoutError('sensitive'), {}, {'cleared': 0}])
        with self.assertRaises(HTTPException) as err:
            await svc.aclear_cache()
        self.assertEqual(err.exception.status_code, 503)
        self.assertNotIn('sensitive', err.exception.detail)
        with self.assertRaises(HTTPException):
            svc.clear_cache()
        self.assertEqual(await svc.aclear_cache(), 0)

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

    async def test_strm_run_survives_plan_deletion_during_go_events_wait_and_keeps_other_plan_running(self):
        events_entered = threading.Event()
        release_events = threading.Event()

        class BlockingEventsDataplane(FakeGoDataplane):
            def __init__(self):
                super().__init__()
                self.first_events = True

            def get(self, path, *, timeout=None):
                if path == '/control/strm/events' and self.first_events:
                    self.first_events = False
                    events_entered.set()
                    release_events.wait(timeout=3.0)
                return super().get(path, timeout=timeout)

        dp = BlockingEventsDataplane()
        strm = Strm(self.store, self.organizer, self.data / 'strm', dataplane=dp)
        # Remove default plan from setUp so we control plans A and B cleanly.
        for pid in list(strm.plans()):
            strm.delete(pid)

        plan_a = strm.save(StrmSettings(
            name='Plan A',
            profile_id=1,
            source='/光鸭云盘/Media/A',
            mount='/CloudNAS/光鸭云盘/Media/A',
            output='out-a',
            mode='push',
            push_delay=1,
        ))
        plan_b = strm.save(StrmSettings(
            name='Plan B',
            profile_id=1,
            source='/光鸭云盘/Media/B',
            mount='/CloudNAS/光鸭云盘/Media/B',
            output='out-b',
            mode='push',
            push_delay=1,
            emby_notify=True,
            notify_target='novaemby',
            emby_url='http://nova:8098',
            emby_token='nova-secret',
            emby_root='/strm/out-b',
        ))
        # A cached deadline must not enable full scans for plans in push-only mode.
        strm.next_full[plan_a] = 0
        strm.next_full[plan_b] = 0

        dp.queued_events[str(plan_a)] = [{'path': '/光鸭云盘/Media/A/gone.mkv', 'new_path': '', 'is_directory': False}]
        dp.queued_events[str(plan_b)] = [{'path': '/光鸭云盘/Media/B/new.mkv', 'new_path': '', 'is_directory': False}]

        started = []
        notified = []
        b_started = asyncio.Event()

        def fake_start(pid, trigger='manual', paths=()):
            started.append((pid, trigger, tuple(paths)))
            if pid == plan_b:
                b_started.set()

        async def fake_notify(pid, cfg):
            notified.append(pid)

        strm.start = fake_start
        strm.notify = fake_notify

        task = asyncio.create_task(strm.run())
        try:
            # Wait until background loop is inside GET /control/strm/events.
            deadline = time.monotonic() + 3.0
            while not events_entered.is_set() and time.monotonic() < deadline:
                await asyncio.sleep(0.02)
            self.assertTrue(events_entered.is_set())

            # Delete plan A while run() is awaiting Go, then release Go response.
            strm.delete(plan_a)
            release_events.set()

            await asyncio.wait_for(b_started.wait(), timeout=5.0)
            self.assertFalse(task.done(), 'Strm.run() crashed after plan deletion')
            self.assertFalse(strm.http.is_closed)
            self.assertNotIn(plan_a, strm.pending)
            self.assertTrue(all(pid != plan_a for pid, _, _ in started))
            self.assertIn((plan_b, 'push', ('/光鸭云盘/Media/B/new.mkv',)), started)
            self.assertTrue(all(trigger == 'push' for _, trigger, _ in started))
            self.assertIn(plan_b, notified)
        finally:
            release_events.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_cd2_bind_failure_degrades_healthz_and_supervisor_reconciles_when_port_freed(self):
        import app.main as main_mod

        class FlakyPortDataplane(FakeGoDataplane):
            def __init__(self):
                super().__init__()
                self.configured = True
                self.port_busy = True

            def post(self, path, payload, *, timeout=None):
                if path == '/control/cd2-compat' and payload.get('enabled') and self.port_busy:
                    self.cd2_cfg = dict(payload)
                    raise ValueError('端口 0.0.0.0:19799 启动失败：address already in use')
                return super().post(path, payload, timeout=timeout)

            def get(self, path, *, timeout=None):
                res = super().get(path, timeout=timeout)
                if path == '/control/status' and self.port_busy:
                    res['cd2_compat']['running'] = False
                return res

        dp = FlakyPortDataplane()
        cd2_svc = NovaCD2CompatService(self.store, self.organizer, None, dataplane=dp)
        router_svc = NovaPlayRouterService(self.store, self.strm, dataplane=dp)
        traffic_svc = OrganizerTraffic(self.store, self.organizer, dataplane=dp)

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
            await cd2_svc.asave(NovaCD2CompatSettings(enabled=True, listen_host='0.0.0.0', listen_port=19799))
            self.assertFalse(cd2_svc._dp_running)

            transport = httpx.ASGITransport(app=main_mod.app)
            async with httpx.AsyncClient(transport=transport, base_url='http://testserver') as http:
                hz_busy = await http.get('/healthz')
                self.assertEqual(hz_busy.status_code, 503)
                self.assertEqual(hz_busy.json().get('cd2_compat'), 'down')

                # Release the port and let reconciliation retry without re-saving.
                dp.port_busy = False
                st = await asyncio.to_thread(dp.get, '/control/status')
                self.assertTrue(st['cd2_compat']['running'])
                await cd2_svc.aapply()
                self.assertTrue(cd2_svc._dp_running)

                hz_ok = await http.get('/healthz')
                self.assertEqual(hz_ok.status_code, 200)
        finally:
            for key, val in orig_state.items():
                if val is None:
                    if hasattr(main_mod.app.state, key):
                        delattr(main_mod.app.state, key)
                else:
                    setattr(main_mod.app.state, key, val)

    async def test_traffic_python_fallback_exits_without_double_counting_when_go_recovers(self):
        dp = FakeGoDataplane()
        dp.active = False
        traffic = OrganizerTraffic(self.store, self.organizer, dataplane=dp)
        traffic.save({'enabled': True, 'profile_id': 1, 'cloud_path': '/光鸭云盘'})

        fetch_entered = asyncio.Event()
        release_fetch = asyncio.Event()
        recorded = []

        class FakeDrive:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def downloads(self):
                fetch_entered.set()
                await release_fetch.wait()
                return [SimpleNamespace(filePath='/光鸭云盘/Media/a.mkv', bytesPerSecond=2000.0, process=['emby'])]

        traffic.drive = lambda addr, tok: FakeDrive()
        orig_record = traffic.record
        traffic.record = lambda src, now, rates: (recorded.append((src, now, rates)), orig_record(src, now, rates))

        task = asyncio.create_task(traffic.run())
        try:
            await asyncio.wait_for(fetch_entered.wait(), timeout=2.0)
            # Go recovers while Python fallback is mid-fetch.
            dp.active = True
            await traffic.async_dataplane()
            release_fetch.set()
            await asyncio.sleep(0.1)
            # Stale Python fallback sample must be discarded, never double-counted into SQLite.
            self.assertEqual(recorded, [])
            self.assertTrue(dp.traffic_cfg.get('enabled'))
        finally:
            release_fetch.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_out_of_order_cd2_config_and_go_restart_invalidates_healthz_until_rebound(self):
        import app.main as main_mod

        b_entered = threading.Event()
        release_b = threading.Event()

        class VersionedDataplane(FakeGoDataplane):
            def __init__(self):
                super().__init__()
                self.configured = True
                self.instance_id = 1
                self.applied_cd2_ver = 0

            def post(self, path, payload, *, timeout=None):
                if path == '/control/cd2-compat':
                    ver = int(payload.get('config_version') or 0)
                    if payload.get('listen_port') == 19801:
                        b_entered.set()
                        release_b.wait(timeout=3.0)
                    if ver > 0 and ver < self.applied_cd2_ver:
                        # Mirror Go's ConfigVersion guard: ignore stale out-of-order config
                        return {
                            'running': bool(self.cd2_cfg.get('enabled')),
                            'bound_host': self.cd2_cfg.get('listen_host', '0.0.0.0'),
                            'bound_port': self.cd2_cfg.get('listen_port', 0),
                            'error': '',
                        }
                    self.applied_cd2_ver = max(self.applied_cd2_ver, ver)
                return super().post(path, payload, timeout=timeout)

        dp = VersionedDataplane()
        cd2_svc = NovaCD2CompatService(self.store, self.organizer, None, dataplane=dp)
        router_svc = NovaPlayRouterService(self.store, self.strm, dataplane=dp)
        traffic_svc = OrganizerTraffic(self.store, self.organizer, dataplane=dp)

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
            # Part A: Out-of-order config delivery (save B paused -> save C completes -> release B).
            task_b = asyncio.create_task(cd2_svc.asave(NovaCD2CompatSettings(enabled=True, listen_host='0.0.0.0', listen_port=19801)))
            deadline = time.monotonic() + 3.0
            while not b_entered.is_set() and time.monotonic() < deadline:
                await asyncio.sleep(0.02)
            self.assertTrue(b_entered.is_set())

            st_c = await cd2_svc.asave(NovaCD2CompatSettings(enabled=True, listen_host='0.0.0.0', listen_port=19802))
            self.assertEqual(st_c['bound_port'], 19802)

            release_b.set()
            await task_b
            self.assertEqual(dp.cd2_cfg['listen_port'], 19802)
            self.assertEqual(cd2_svc.config()['listen_port'], 19802)

            # Part B: Go process restarts (instance_id increments) before recovery pushes configs -> /healthz must be 503.
            await router_svc.save(NovaPlayRouterSettings(
                enabled=True, listen_host='0.0.0.0', listen_port=29991,
                default_upstream='http://rt:29990', direct_upstream='http://nova:8098',
            ))
            transport = httpx.ASGITransport(app=main_mod.app)
            async with httpx.AsyncClient(transport=transport, base_url='http://testserver') as http:
                self.assertEqual((await http.get('/healthz')).status_code, 200)

                # Simulate new Go subprocess coming up with empty listener state before recover_dataplane() runs.
                dp.instance_id += 1
                hz_pre_recover = await http.get('/healthz')
                self.assertEqual(hz_pre_recover.status_code, 503)

                # Only after BOTH enabled services finish applying on the new instance does /healthz return 200.
                await cd2_svc.aapply()
                self.assertEqual((await http.get('/healthz')).status_code, 503)
                await router_svc.apply()
                self.assertEqual((await http.get('/healthz')).status_code, 200)
        finally:
            release_b.set()
            for key, val in orig_state.items():
                if val is None:
                    if hasattr(main_mod.app.state, key):
                        delattr(main_mod.app.state, key)
                else:
                    setattr(main_mod.app.state, key, val)

    async def test_traffic_continues_python_sampling_when_go_control_traffic_fails_then_hands_off(self):
        class RejectTrafficDataplane(FakeGoDataplane):
            def __init__(self):
                super().__init__()
                self.reject_traffic = True

            def post(self, path, payload, *, timeout=None):
                if path == '/control/traffic' and self.reject_traffic:
                    raise ValueError('traffic control temporarily unavailable')
                return super().post(path, payload, timeout=timeout)

        dp = RejectTrafficDataplane()
        traffic = OrganizerTraffic(self.store, self.organizer, dataplane=dp)
        traffic.save({'enabled': True, 'profile_id': 1, 'cloud_path': '/光鸭云盘'})

        sample_count = 0
        two_samples = asyncio.Event()

        class FakeDrive:
            async def __aenter__(self):
                return self

            async def __aexit__(self, *args):
                return False

            async def downloads(self):
                nonlocal sample_count
                sample_count += 1
                if sample_count >= 2:
                    two_samples.set()
                return [SimpleNamespace(filePath='/光鸭云盘/Media/a.mkv', bytesPerSecond=3000.0, process=['emby'])]

        traffic.drive = lambda addr, tok: FakeDrive()
        # Speed up wait() for the unit test so two fallback samples complete quickly.
        async def fast_wait():
            await asyncio.sleep(0.05)
        traffic.wait = fast_wait

        task = asyncio.create_task(traffic.run())
        try:
            # While POST /control/traffic fails, Python must keep sampling (not drop to 0 samples).
            await asyncio.wait_for(two_samples.wait(), timeout=2.0)
            self.assertGreaterEqual(sample_count, 2)
            self.assertIsNotNone(traffic.current)

            # Once POST /control/traffic recovers, Go takes over and Python stops sampling.
            dp.reject_traffic = False
            await asyncio.sleep(0.2)
            count_after_handoff = sample_count
            await asyncio.sleep(0.2)
            self.assertEqual(sample_count, count_after_handoff)
            self.assertTrue(dp.traffic_cfg.get('enabled'))
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def test_section6_derived_versions_in_process_port_switch_healthz_and_lost_traffic_reply(self):
        import app.main as main_mod

        switch_entered = threading.Event()
        release_switch = threading.Event()

        class Section6Dataplane(FakeGoDataplane):
            def __init__(self):
                super().__init__()
                self.configured = True
                self.instance_id = 1
                self.drop_traffic_reply = True

            def post(self, path, payload, *, timeout=None):
                if path == '/control/cd2-compat' and payload.get('listen_port') == 19888:
                    switch_entered.set()
                    release_switch.wait(timeout=3.0)
                if path == '/control/traffic':
                    # Apply on Go side, then drop the HTTP reply to simulate timeout/lost response.
                    super().post(path, payload, timeout=timeout)
                    if self.drop_traffic_reply:
                        raise TimeoutError('simulated lost response after Go applied traffic config')
                    return {'enabled': True, 'running': True, 'error': ''}
                return super().post(path, payload, timeout=timeout)

        dp = Section6Dataplane()
        cd2_svc = NovaCD2CompatService(self.store, self.organizer, None, dataplane=dp)
        router_svc = NovaPlayRouterService(self.store, self.strm, dataplane=dp)
        traffic_svc = OrganizerTraffic(self.store, self.organizer, dataplane=dp)

        # 6.2: Initial _config_ver must start >= 1 (never 0).
        self.assertGreaterEqual(cd2_svc._config_ver, 1)
        self.assertGreaterEqual(router_svc._config_ver, 1)

        # 6.1: Derived STRM prefix refresh must strictly bump router config_version.
        await router_svc.save(NovaPlayRouterSettings(
            enabled=True, listen_host='0.0.0.0', listen_port=29991,
            default_upstream='http://rt:29990', direct_upstream='http://nova:8098',
        ))
        ver_before = dp.router_cfg['config_version']
        await router_svc.arefresh_runtime()
        self.assertGreater(dp.router_cfg['config_version'], ver_before)

        # 6.3A: POST /control/traffic applies in Go but reply is lost -> probe /control/status confirms takeover.
        traffic_svc.save({'enabled': True, 'profile_id': 1, 'cloud_path': '/光鸭云盘'})
        taken = await traffic_svc.async_dataplane()
        self.assertTrue(taken)
        self.assertTrue(traffic_svc._go_ready_for(OrganizerTraffic.key('http://127.0.0.1:19798', '/光鸭云盘')))

        # 6.4: In-process port switch A -> B must immediately mark /healthz 503 until B binds.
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
            await cd2_svc.asave(NovaCD2CompatSettings(enabled=True, listen_host='0.0.0.0', listen_port=19799))
            transport = httpx.ASGITransport(app=main_mod.app)
            async with httpx.AsyncClient(transport=transport, base_url='http://testserver') as http:
                self.assertEqual((await http.get('/healthz')).status_code, 200)

                switch_task = asyncio.create_task(
                    cd2_svc.asave(NovaCD2CompatSettings(enabled=True, listen_host='0.0.0.0', listen_port=19888))
                )
                deadline = time.monotonic() + 3.0
                while not switch_entered.is_set() and time.monotonic() < deadline:
                    await asyncio.sleep(0.02)
                self.assertTrue(switch_entered.is_set())

                # Mid-switch window: A stopped, B not yet bound -> /healthz must return 503.
                self.assertEqual((await http.get('/healthz')).status_code, 503)

                release_switch.set()
                await switch_task
                # B is now bound -> /healthz returns 200.
                self.assertEqual((await http.get('/healthz')).status_code, 200)
        finally:
            release_switch.set()
            for key, val in orig_state.items():
                if val is None:
                    if hasattr(main_mod.app.state, key):
                        delattr(main_mod.app.state, key)
                else:
                    setattr(main_mod.app.state, key, val)

    async def test_traffic_sqlite_lease_prevents_double_count_when_all_control_fails_and_rejects_old_token(self):
        class DeadControlDataplane(FakeGoDataplane):
            def __init__(self):
                super().__init__()
                self.fail_all = True
                self.stale_token_status = False

            def post(self, path, payload, *, timeout=None):
                if path == '/control/traffic' and (self.fail_all or self.stale_token_status):
                    raise TimeoutError('control post lost')
                return super().post(path, payload, timeout=timeout)

            def get(self, path, *, timeout=None):
                if path == '/control/status':
                    if self.fail_all:
                        raise TimeoutError('control status lost')
                    if self.stale_token_status:
                        return {
                            'engine': 'go',
                            'traffic': {
                                'enabled': True,
                                'running': True,
                                'source': OrganizerTraffic.key('http://127.0.0.1:19798', '/光鸭云盘'),
                                'config_hash': OrganizerTraffic.config_hash('http://127.0.0.1:19798', '/光鸭云盘', 'cd2-tok'),
                                'error': '',
                            },
                        }
                return super().get(path, timeout=timeout)

        dp = DeadControlDataplane()
        dp.pid = 4242
        traffic = OrganizerTraffic(self.store, self.organizer, dataplane=dp)
        traffic.save({'enabled': True, 'profile_id': 1, 'cloud_path': '/光鸭云盘'})

        src = OrganizerTraffic.key('http://127.0.0.1:19798', '/光鸭云盘')
        old_hash = OrganizerTraffic.config_hash('http://127.0.0.1:19798', '/光鸭云盘', 'cd2-tok')
        self.store.db.execute('''CREATE TABLE IF NOT EXISTS organizer_cd2_traffic_lease (
            source TEXT PRIMARY KEY, owner TEXT NOT NULL, owner_id TEXT NOT NULL DEFAULT '', config_hash TEXT NOT NULL, expires_at REAL NOT NULL
        )''')
        self.store.db.execute(
            'INSERT OR REPLACE INTO organizer_cd2_traffic_lease VALUES (?, ?, ?, ?, ?)',
            (src, 'go', 'go-4242-3', old_hash, time.time() + 15.0),
        )
        self.store.db.commit()

        # 1. Both POST /control/traffic AND GET /control/status fail, but live Go (pid 4242) holds SQLite lease -> Go owns it!
        self.assertTrue(await traffic.async_dataplane())
        self.assertTrue(traffic._go_ready_for(src, old_hash))
        self.assertTrue(traffic._go_source_owned(src))

        # 2. Late Python record() must be blocked atomically while live Go owns the source lease!
        traffic.previous = (1000.0, (2000.0, 0.0))
        traffic.record(src, 1005.0, (2000.0, 0.0))
        rows = self.store.rows('SELECT COUNT(*) AS n FROM organizer_cd2_traffic WHERE source=?', (src,))
        self.assertEqual(rows[0]['n'], 0)

        # 3. Switch token on the SAME (cd2_url, cloud_path):
        #    Go still holds old_hash -> async_dataplane() returns False (not taken over with new token),
        #    AND _go_source_owned(src) is STILL True so Python does NOT double-count while Go is sampling!
        dp.fail_all = False
        dp.stale_token_status = True
        traffic.save({'enabled': True, 'profile_id': 1, 'cloud_path': '/光鸭云盘', 'monitor_token': 'new-token-xyz'})
        new_hash = OrganizerTraffic.config_hash('http://127.0.0.1:19798', '/光鸭云盘', 'new-token-xyz')
        self.assertFalse(await traffic.async_dataplane())
        self.assertFalse(traffic._go_ready_for(src, new_hash))
        self.assertTrue(traffic._go_source_owned(src))

        # 4. If Go crashes and restarts with a NEW pid (9999), the stale lease from old pid (4242) must be ignored!
        dp.pid = 9999
        dp.instance_id = 2
        self.assertFalse(traffic._go_lease_active(src))
        self.assertFalse(traffic._go_source_owned(src))

        # 5. If Go returns running=True WITH a fetch error, Python must NOT treat it as taken over!
        self.assertFalse(traffic._record_go_sync(
            traffic._dataplane_payload(), 2,
            {'enabled': True, 'running': True, 'source': src, 'config_hash': new_hash, 'error': 'CD2 令牌拒绝'},
        ))

        # 6. If Go returns running=True with current=None (first fetch not done yet, no lease), Python must NOT yield yet!
        self.assertFalse(traffic._record_go_sync(
            traffic._dataplane_payload(), 2,
            {'enabled': True, 'running': True, 'source': src, 'config_hash': new_hash, 'current': None, 'error': ''},
        ))

        # 7. Shared SQLite cursor preserves continuity when Go and Python alternate samples!
        self.store.db.execute('''CREATE TABLE IF NOT EXISTS organizer_cd2_traffic_cursor (
            source TEXT PRIMARY KEY, sampled_at REAL NOT NULL, total_bps REAL NOT NULL, probe_bps REAL NOT NULL
        )''')
        self.store.db.execute(
            'INSERT OR REPLACE INTO organizer_cd2_traffic_cursor VALUES (?, ?, ?, ?)',
            (src, 2000.0, 1000.0, 0.0),
        )
        self.store.db.commit()
        traffic.previous = None
        traffic.record(src, 2005.0, (1000.0, 0.0))
        # Stale earlier sample (2004.5 <= 2005.0) must NOT double-count or rewind cursor!
        traffic.record(src, 2004.5, (1000.0, 0.0))
        row = self.store.rows('SELECT SUM(bytes) AS b, SUM(sampled_seconds) AS s FROM organizer_cd2_traffic WHERE source=?', (src,))[0]
        self.assertEqual(row['s'], 5.0)
        self.assertEqual(row['b'], 5000.0)
        cur_row = self.store.rows('SELECT sampled_at FROM organizer_cd2_traffic_cursor WHERE source=?', (src,))[0]
        self.assertEqual(cur_row['sampled_at'], 2005.0)

        # 8. Manually disabling traffic clears cursor so quickly re-enabling does NOT backfill the paused interval.
        traffic.save({'enabled': False})
        self.assertEqual(self.store.rows('SELECT COUNT(*) AS n FROM organizer_cd2_traffic_cursor WHERE source=?', (src,))[0]['n'], 0)
        # While disabled, record() must be a no-op.
        traffic.record(src, 2007.0, (1000.0, 0.0))
        self.assertEqual(self.store.rows('SELECT COUNT(*) AS n FROM organizer_cd2_traffic_cursor WHERE source=?', (src,))[0]['n'], 0)
        traffic.save({'enabled': True})
        traffic.record(src, 2008.0, (1000.0, 0.0))
        row_after = self.store.rows('SELECT SUM(bytes) AS b, SUM(sampled_seconds) AS s FROM organizer_cd2_traffic WHERE source=?', (src,))[0]
        self.assertEqual(row_after['s'], 5.0)
        self.assertEqual(row_after['b'], 5000.0)

        # 9. Late-returning asave(enabled=False) after a concurrent asave(enabled=True) must NOT clear the new cursor!
        disable_entered = threading.Event()
        release_disable = threading.Event()

        class PausingDisableDataplane(FakeGoDataplane):
            def post(self, path, payload, *, timeout=None):
                if path == '/control/traffic' and not payload.get('enabled'):
                    disable_entered.set()
                    release_disable.wait(timeout=3.0)
                return super().post(path, payload, timeout=timeout)

        dp2 = PausingDisableDataplane()
        traffic2 = OrganizerTraffic(self.store, self.organizer, dataplane=dp2)
        await traffic2.asave({'enabled': True, 'profile_id': 1, 'cloud_path': '/光鸭云盘'})
        disable_task = asyncio.create_task(traffic2.asave({'enabled': False}))
        dl = time.monotonic() + 3.0
        while not disable_entered.is_set() and time.monotonic() < dl:
            await asyncio.sleep(0.02)
        self.assertTrue(disable_entered.is_set())

        # Re-enable and seed a fresh cursor while disable_task is still waiting on Go.
        await traffic2.asave({'enabled': True})
        self.store.db.execute(
            'INSERT OR REPLACE INTO organizer_cd2_traffic_cursor VALUES (?, ?, ?, ?)',
            (src, 3000.0, 1000.0, 0.0),
        )
        self.store.db.commit()

        release_disable.set()
        await disable_task
        # Cursor seeded after re-enable must still exist!
        self.assertEqual(self.store.rows('SELECT COUNT(*) AS n FROM organizer_cd2_traffic_cursor WHERE source=?', (src,))[0]['n'], 1)

    async def test_same_port_api_key_update_degrades_healthz_until_go_applies_new_version(self):
        import app.main as main_mod

        class FailingKeyUpdateDataplane(FakeGoDataplane):
            def __init__(self):
                super().__init__()
                self.configured = True
                self.instance_id = 1
                self.fail_router = False

            def post(self, path, payload, *, timeout=None):
                if path == '/control/play-router' and self.fail_router:
                    raise TimeoutError('lost token update')
                return super().post(path, payload, timeout=timeout)

        dp = FailingKeyUpdateDataplane()
        cd2_svc = NovaCD2CompatService(self.store, self.organizer, None, dataplane=dp)
        router_svc = NovaPlayRouterService(self.store, self.strm, dataplane=dp)
        traffic_svc = OrganizerTraffic(self.store, self.organizer, dataplane=dp)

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
            await router_svc.save(NovaPlayRouterSettings(
                enabled=True, listen_host='0.0.0.0', listen_port=29991,
                default_upstream='http://rt:29990', direct_upstream='http://nova:8098',
                nova_api_key='old-key',
            ))
            transport = httpx.ASGITransport(app=main_mod.app)
            async with httpx.AsyncClient(transport=transport, base_url='http://testserver') as http:
                self.assertEqual((await http.get('/healthz')).status_code, 200)

                # Same port, only nova_api_key changes, push fails -> /healthz MUST return 503!
                dp.fail_router = True
                await router_svc.save(NovaPlayRouterSettings(
                    enabled=True, listen_host='0.0.0.0', listen_port=29991,
                    default_upstream='http://rt:29990', direct_upstream='http://nova:8098',
                    nova_api_key='new-key',
                ))
                self.assertEqual((await http.get('/healthz')).status_code, 503)

                # Once retry succeeds and Go applies the new config_version -> /healthz returns 200!
                dp.fail_router = False
                await router_svc.apply()
                self.assertEqual((await http.get('/healthz')).status_code, 200)

                # A late failure of an earlier POST for the SAME config_version must NOT downgrade /healthz back to 503!
                dp.fail_router = True
                await router_svc.apply(router_svc.config(), config_ver=router_svc._config_ver)
                self.assertEqual((await http.get('/healthz')).status_code, 200)
        finally:
            for key, val in orig_state.items():
                if val is None:
                    if hasattr(main_mod.app.state, key):
                        delattr(main_mod.app.state, key)
                else:
                    setattr(main_mod.app.state, key, val)


if __name__ == '__main__':
    unittest.main()
