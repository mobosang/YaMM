import asyncio
import os
import socket
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import httpx

from app import cd2_pb2 as wire
from app.cd2_link_cache import CD2LinkCache
from app.nova_cd2_service import (
    FRAME,
    NovaCD2CompatService,
    NovaCD2CompatSettings,
    archive_path,
    normalize_source_roots,
)
from app.nova_play_router import (
    NovaPlayRouterService,
    NovaPlayRouterSettings,
    normalize_prefixes,
)
from app.organizer import Organizer
from app.organizer_traffic import OrganizerTraffic
from app.store import Store
from app.strm import Strm, StrmSettings
from app.telegram import Telegram


def free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(('127.0.0.1', 0))
        return s.getsockname()[1]


def framed(message):
    data = message.SerializeToString()
    return FRAME.pack(0, len(data)) + data


class PlugAndPlayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name)
        self.store = Store(self.data)
        self.organizer = Organizer(self.store, asyncio.Lock())

    async def asyncTearDown(self):
        await self.organizer.close()
        self.store.db.close()
        self.tmp.cleanup()

    def test_custom_guangya_mount_propagates_to_organizer_and_traffic(self):
        self.assertEqual(self.store.guangya_mount(), '/光鸭云盘')
        cleaned = self.store.set_guangya_mount('/MyGuangya/')
        self.assertEqual(cleaned, '/MyGuangya')
        self.assertEqual(self.organizer.guangya_mount(), '/MyGuangya')
        traffic = OrganizerTraffic(self.store, self.organizer)
        self.assertEqual(traffic.config()['cloud_path'], '/MyGuangya')
        with self.assertRaises(ValueError):
            self.store.set_guangya_mount('/../bad')

        # Enabling retired_cleanup requires the configured guangya_mount prefix
        with self.assertRaises(ValueError):
            self.organizer.save({
                'cd2_url': 'http://127.0.0.1:19798',
                'cd2_token': 'tok',
                'source': '/MyGuangya/in',
                'archive': '/MyGuangya/media',
                'retired': '/光鸭云盘/trash',
                'retired_cleanup': True,
            }, 1)
        self.organizer.save({
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'tok',
            'source': '/MyGuangya/in',
            'archive': '/MyGuangya/media',
            'retired': '/MyGuangya/trash',
            'retired_cleanup': True,
        }, 1)

    async def test_telegram_proxy_webui_override_and_redaction(self):
        tg = Telegram(self.store, self.data)
        with mock.patch.dict(os.environ, {'TELEGRAM_PROXY_URL': 'http://envuser:envpass@10.0.0.1:8080'}):
            info = tg.proxy_info()
            self.assertEqual(info['source'], 'env')
            self.assertEqual(info['display'], 'http://10.0.0.1:8080')
            self.assertTrue(info['auth'])
            self.assertNotIn('envpass', info['display'])

            # Override via WebUI
            saved = await tg.set_proxy('http://u:secret@192.168.1.9:7890')
            self.assertEqual(saved['source'], 'webui')
            self.assertEqual(saved['display'], 'http://192.168.1.9:7890')
            self.assertTrue(saved['auth'])
            self.assertEqual(tg.proxy_url(), 'http://u:secret@192.168.1.9:7890')

            # Explicit clear overrides env fallback back to direct
            cleared = await tg.set_proxy('')
            self.assertEqual(cleared['source'], 'none')
            self.assertFalse(cleared['configured'])
            self.assertEqual(tg.proxy_url(), '')

            # Reject invalid scheme
            with self.assertRaises(ValueError):
                await tg.set_proxy('socks5://127.0.0.1:1080')

    def test_strm_webui_mounts_and_per_plan_nova_series_index(self):
        extra_strm = (self.data / 'custom-strm').resolve()
        extra_strm.mkdir()
        nova_idx = (self.data / 'nova-idx').resolve()
        nova_idx.mkdir()

        self.organizer.save_recognition({'tmdb_token': 'tmdb-tok'})
        self.organizer.save({
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'cd2-tok',
            'source': '/光鸭云盘/in',
            'archive': '/光鸭云盘/Media',
        }, 1)

        strm = Strm(self.store, self.organizer, self.data / 'strm')
        saved_mounts = strm.save_mounts([str(extra_strm)])
        self.assertEqual(saved_mounts, [extra_strm.as_posix()])

        plan_id = strm.save(StrmSettings(
            name='Nova 剧集',
            profile_id=1,
            source='/光鸭云盘/Media',
            mount='/CloudNAS/光鸭云盘/Media',
            output=str(extra_strm),
            emby_notify=True,
            notify_target='novaemby',
            emby_url='http://127.0.0.1:8098',
            emby_token='nova-tok',
            emby_root='/strm/guangya',
            nova_series_index=str(nova_idx),
        ))
        cfg = strm.plan(plan_id)
        self.assertEqual(cfg['nova_series_index'], nova_idx.as_posix())
        self.assertEqual(strm.nova_index_dir(cfg), nova_idx)

        # Reject overlapping nova_series_index with output dir
        with self.assertRaises(ValueError):
            strm.save(StrmSettings(
                name='Bad Overlap',
                profile_id=1,
                source='/光鸭云盘/Media',
                mount='/CloudNAS/光鸭云盘/Media',
                output=str(extra_strm),
                emby_notify=True,
                notify_target='novaemby',
                emby_url='http://127.0.0.1:8098',
                emby_token='nova-tok',
                emby_root='/strm/guangya',
                nova_series_index=str(extra_strm / 'sub'),
            ))

    async def test_embedded_nova_cd2_compat_service_dynamic_roots_and_lifecycle(self):
        self.organizer.save({
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'cd2-tok',
            'source': '/MyGuangya/in',
            'archive': '/MyGuangya/Movies',
        }, 1)
        cache = CD2LinkCache(self.data / 'links.sqlite3')
        svc = NovaCD2CompatService(self.store, self.organizer, cache)
        port = free_port()
        try:
            st = svc.save(NovaCD2CompatSettings(
                enabled=True,
                listen_host='127.0.0.1',
                listen_port=port,
                upstream_cd2_url='',
                auto_sync_organizer_archives=True,
                source_roots=['/MyGuangya/Extra'],
            ))
            self.assertTrue(st['running'])
            self.assertEqual(st['effective_upstream'], 'http://127.0.0.1:19798')
            self.assertEqual(st['effective_source_roots'], ['/MyGuangya/Movies/', '/MyGuangya/Extra/'])

            # Custom archive_path matching
            req = wire.GetDownloadUrlPathRequest(path='/MyGuangya/Movies/a.mkv', get_direct_url=True)
            self.assertEqual(archive_path(framed(req), normalize_source_roots(['/MyGuangya/Movies'])), '/MyGuangya/Movies/a.mkv')

            async with httpx.AsyncClient(trust_env=False) as client:
                resp = await client.get(f'http://127.0.0.1:{port}/healthz')
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.text, 'ok\n')
        finally:
            svc.stop()
        self.assertFalse(svc.status()['running'])

    async def test_embedded_nova_play_router_service_auto_prefixes_and_lifecycle(self):
        self.organizer.save_recognition({'tmdb_token': 'tmdb-tok'})
        self.organizer.save({
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'cd2-tok',
            'source': '/光鸭云盘/in',
            'archive': '/光鸭云盘/Media',
        }, 1)
        strm = Strm(self.store, self.organizer, self.data / 'strm')
        nova_idx = (self.data / 'series-idx').resolve()
        nova_idx.mkdir()
        strm.save(StrmSettings(
            name='Nova Plan',
            profile_id=1,
            source='/光鸭云盘/Media',
            mount='/CloudNAS/光鸭云盘/Media',
            output='guangya',
            emby_notify=True,
            notify_target='novaemby',
            emby_url='http://127.0.0.1:8098',
            emby_token='secret-nova-key',
            emby_root='/strm/guangya',
            nova_series_index=str(nova_idx),
        ))

        svc = NovaPlayRouterService(self.store, strm)
        port = free_port()
        try:
            st = await svc.save(NovaPlayRouterSettings(
                enabled=True,
                listen_host='127.0.0.1',
                listen_port=port,
                default_upstream='http://127.0.0.1:29990',
                direct_upstream='',
                nova_api_key='',
                auto_sync_strm_prefixes=True,
                extra_direct_prefixes=['/custom/guangya'],
            ))
            self.assertTrue(st['running'])
            self.assertEqual(st['effective_direct_upstream'], 'http://127.0.0.1:8098')
            self.assertIn('/strm/guangya/', st['effective_prefixes'])
            self.assertIn('/CloudNAS/光鸭云盘/Media/', st['effective_prefixes'])
            self.assertIn('/custom/guangya/', st['effective_prefixes'])
            self.assertFalse(st['nova_api_key_saved'])

            async with httpx.AsyncClient(trust_env=False) as client:
                resp = await client.get(f'http://127.0.0.1:{port}/healthz')
                self.assertEqual(resp.status_code, 200)
                body = resp.json()
                self.assertTrue(body['ok'])
                self.assertIn('/strm/guangya/', body['direct_prefixes'])
        finally:
            await svc.stop()
        self.assertFalse(svc.status()['running'])

    def test_main_app_api_endpoints_for_plug_and_play(self):
        from fastapi.testclient import TestClient
        import app.main as main_mod

        headers = {'X-Sbtg-Client': 'web'}
        orig_data = main_mod.DATA
        main_mod.DATA = self.data / 'app-e2e'
        try:
            with TestClient(main_mod.app) as client:
                st = client.get('/api/state', headers=headers)
                self.assertEqual(st.status_code, 200)
                body = st.json()
                self.assertEqual(body['guangya_mount'], '/光鸭云盘')
                self.assertIn('proxy', body['telegram'])

                r_mount = client.post('/api/settings/guangya-mount', json={'path': '/GuangyaCustom'}, headers=headers)
                self.assertEqual(r_mount.status_code, 200)
                self.assertEqual(r_mount.json()['guangya_mount'], '/GuangyaCustom')

                r_proxy = client.post('/api/telegram/proxy', json={'url': 'http://127.0.0.1:7890'}, headers=headers)
                self.assertEqual(r_proxy.status_code, 200)
                self.assertEqual(r_proxy.json()['proxy']['display'], 'http://127.0.0.1:7890')

                r_nova = client.get('/api/nova/status', headers=headers)
                self.assertEqual(r_nova.status_code, 200)
                nova = r_nova.json()
                self.assertFalse(nova['cd2_compat']['running'])
                self.assertFalse(nova['play_router']['running'])
        finally:
            main_mod.DATA = orig_data


if __name__ == '__main__':
    unittest.main()
