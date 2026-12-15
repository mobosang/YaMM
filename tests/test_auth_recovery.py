import asyncio
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import test_playback_links as fixtures
from app.cloud import CloudError


import unittest

class AuthRecovery(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.PlaybackTests.asyncSetUp
    configure = fixtures.PlaybackTests.configure
    cloud_request = fixtures.PlaybackTests.cloud_request
    cd2_request = fixtures.PlaybackTests.cd2_request

    async def test_expired_falls_back_once_without_native_cache(self):
        self.cloud.download_link = AsyncMock(side_effect=CloudError('expired', login=True))
        with patch('app.playback.wait_guangya_send', new_callable=AsyncMock) as gate:
            status, _, _ = await self.links.resolve(fixtures.request(), fixtures.HEADERS)
            self.assertEqual(status, 200)
            gate.assert_awaited_once_with('playback')
        self.assertEqual([c[0] for c in self.calls], ['cd2'])
        self.assertEqual(self.cache.clear(), 0)

    async def test_busy_or_bad_caller_never_falls_back(self):
        self.cloud.download_link = AsyncMock(side_effect=CloudError('busy', retryable=True))
        self.assertEqual((await self.links.resolve(fixtures.request(), fixtures.HEADERS))[0], 503)
        self.cloud.download_link.side_effect = CloudError('expired', login=True)
        self.assertEqual((await self.links.resolve(fixtures.request(), {**fixtures.HEADERS,'Authorization':'Bearer wrong'}))[0], 403)
        self.assertFalse(self.calls)

    async def test_refresh_and_notification(self):
        tg = SimpleNamespace(state='connected',client=SimpleNamespace(send_message=AsyncMock()))
        self.store.set('cloud_token',dict(access_token='old', refresh_token='secret', expires_at=time.time()+180))
        self.cloud.raw = AsyncMock(return_value={'error':'invalid_grant'})
        await self.cloud.check_auth(tg)
        await self.cloud.check_auth(tg)
        self.assertTrue(self.cloud.login_expired)
        self.assertEqual(self.cloud.raw.await_count,1)
        tg.client.send_message.assert_awaited_once()
        self.assertEqual(tg.client.send_message.call_args.args[0],'me')
        self.assertNotIn('secret',str(tg.client.send_message.call_args))
        self.cloud.save_token(dict(access_token='new',refresh_token='ok'), True)
        self.assertFalse(self.cloud.login_expired)
        await self.cloud.check_auth(tg)
        self.assertEqual(self.cloud.raw.await_count,1)

    async def test_proactive_shared_clock(self):
        self.store.set('cloud_token',dict(access_token='old',refresh_token='secret',expires_at=time.time()+240))
        self.cloud._raw = AsyncMock(return_value=dict(access_token='new',refresh_token='ok'))
        with patch('app.cloud.wait_guangya_send',new_callable=AsyncMock) as gate:
            await asyncio.gather(self.cloud.check_auth(None),self.cloud.check_auth(None))
            gate.assert_awaited_once()
        self.assertEqual(self.store.get('cloud_token')['access_token'],'new')

    async def test_transient_refresh_failure(self):
        self.store.set('cloud_token',dict(access_token='old',refresh_token='secret',expires_at=time.time()+120))
        self.cloud.raw=AsyncMock(side_effect=CloudError('busy',retryable=True))
        await self.cloud.check_auth(None)
        self.assertFalse(self.cloud.login_expired)
        self.assertEqual(await self.cloud.token(),'old')

    async def test_path_denied_does_not_escalate(self):
        self.configure(source_roots=[fixtures.EXTRA], native_client_token='client-one')
        for code in ('PERMISSION_DENIED', 'UNAUTHENTICATED'):
            with patch.object(fixtures.CD2, 'unary', side_effect=fixtures.DriveError('hidden',grpc_code=code)):
                res=await self.links.resolve(fixtures.request(fixtures.EXTERNAL_VIDEO),fixtures.HEADERS)
            self.assertEqual(res[0],403)
            self.assertIn(code,self.links.path_error)
            self.assertNotIn('NovaEmby 令牌无',self.links.path_error)
            self.assertFalse(self.calls)
            self.assertFalse(self.cloud.login_expired)

    async def test_combined_qps(self):
        self.store.set('cloud_token',dict(access_token='old',refresh_token='secret',expires_at=time.time()+120))
        sent=[]
        async def renew(*args):
            sent.append(time.monotonic())
            return dict(access_token='new',refresh_token='ok')
        self.cloud._raw=renew
        self.cloud.download_link=AsyncMock(side_effect=CloudError('expired',login=True))
        def cd2(req):
            sent.append(time.monotonic())
            return self.cd2_request(req)
        import httpx
        await self.links.http.aclose()
        self.links.http=httpx.AsyncClient(transport=httpx.MockTransport(cd2))
        self.addAsyncCleanup(self.links.http.aclose)
        await asyncio.gather(self.cloud.check_auth(None),
            *(self.links.resolve(fixtures.request(),fixtures.HEADERS) for _ in range(10)))
        self.assertEqual(len(sent),11)
        self.assertTrue(all(b-a>=1 for a,b in zip(sent,sent[5:])))
        print('11 starts, max rolling QPS',max(sum(t<=p<t+1 for p in sent) for t in sent))

    async def test_rejected_native_retry_then_latched(self):
        self.store.set('cloud_token',dict(access_token='old',refresh_token='old-r',expires_at=time.time()+1200))
        self.cloud.raw=AsyncMock(side_effect=[CloudError('401',login=True),dict(access_token='new',refresh_token='new-r'),CloudError('401',login=True)])
        for _ in range(2):
            res=await self.links.resolve(fixtures.request(),fixtures.HEADERS)
            self.assertEqual(res[0],200)
        self.assertTrue(self.cloud.login_expired)
        self.assertEqual(self.cloud.raw.await_count,3)
