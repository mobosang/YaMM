"""Local OM center: live connection settings and explicit remote administration."""
import asyncio
import json
import logging
import os
import secrets
import sqlite3
import time
from dataclasses import replace
from typing import Literal

import httpx
from pydantic import BaseModel, Field, SecretStr

from .om_remote import OMRemote, retry_seconds, validate_peer
from .shenyi_sync import DEFAULT_RATE, ShenyiSync
from .shenyi_source import Source
from .shenyi_admin import ShenyiAction, dashboard, retry


class Connection(BaseModel, extra='forbid'):
    mode: Literal['local', 'read', 'write', 'environment'] = 'write'
    url: str = Field('', max_length=2048)
    token: SecretStr = Field(SecretStr(''), max_length=1024)


class ClientAction(BaseModel, extra='forbid'):
    url: str = Field(max_length=2048)
    admin_token: SecretStr = Field(min_length=24, max_length=1024)
    action: Literal['list', 'create', 'revoke']
    name: str = Field('', max_length=60)
    writable: bool = True
    client_id: str | None = Field(None, pattern='^[0-9a-f]{32}$')


def environment():
    url = os.getenv('YAMM_OM_URL', '').strip().rstrip('/')
    if not url:
        return None
    return dict(url=url, token=os.getenv('YAMM_OM_TOKEN', '').strip(), writable=True)


async def management_request(client, method, path, key, **options):
    """Do not relay arbitrary upstream error bodies or redirect credentials."""
    try:
        async with asyncio.timeout(5):
            async with client.stream(method, path, headers={'Authorization': 'Bearer ' + key}, **options) as res:
                if res.status_code == 429:
                    seconds = retry_seconds(res.headers.get('Retry-After'))
                    raise ValueError(f'远程服务限流，请在 {seconds} 秒后重试')
                if res.status_code in (401, 403):
                    raise ValueError('令牌无效或权限不足，请核对令牌及服务端配置')
                if res.status_code == 404:
                    raise ValueError('接口或客户端不存在，请确认服务地址及版本')
                if res.status_code == 204:
                    return {}
                res.raise_for_status()
                data = bytearray()
                async for chunk in res.aiter_bytes(65536):
                    data.extend(chunk)
                    if len(data) > 1024 * 1024:
                        raise ValueError('缓存服务响应过大')
                result = json.loads(data)
                if not isinstance(result, dict):
                    raise ValueError('缓存服务返回格式有误')
                return result
    except (httpx.HTTPError, OSError, json.JSONDecodeError, UnicodeError, RecursionError):
        raise ValueError('无法连接 OM 服务，请检查地址、网络与 HTTPS 证书') from None


class OMCenter:
    def __init__(self, store, cache):
        self.store, self.cache = store, cache
        self.lock = asyncio.Lock()
        self.worker = None
        self.shenyi = self.listener = None
        self.revision = secrets.token_hex(16)
        self.issue = ''

    def start(self):
        if self.cache is None:
            return
        config = self.store.get('om_connection')
        if config is None:
            config = environment()
        if config:
            try:
                if 'write_token' in config:
                    # Preserve explicitly read-only connections. Retire the old write secret.
                    config = dict(config)
                    config['writable'] = bool(config.pop('write_token'))
                    self.store.set('om_connection', config)
                self._activate(OMRemote(self.cache, **config, attach=False))
            except (ValueError, httpx.InvalidURL, sqlite3.Error):
                self.issue = '远程配置不可用，正在使用本地缓存'
                logging.getLogger(__name__).warning('OM configuration unavailable, keeping local cache only')

    def _activate(self, peer):
        self.cache.remote = peer
        self.worker = asyncio.create_task(peer.run()) if peer and peer.writable else None
        self.revision = secrets.token_hex(16)
        self.shenyi = None
        if peer and peer.writable:
            source = Source.environment()
            sync = ShenyiSync(self.cache, source or Source.mounted())
            scope = sync.account(peer)
            config = self.store.get('shenyi_sync')
            if config is None and not source:
                return
            if config is not None:
                if config.get('scope') != scope:
                    return
                sync.source = replace(sync.source, backfill=config['backfill'])
                sync.set_rate(config.get('rate', DEFAULT_RATE))
            sync.attach(scope)
            self.shenyi = sync
            if config is None or config['enabled']:
                self.listener = asyncio.create_task(sync.run())

    @staticmethod
    async def _stop(peer, worker):
        if worker:
            worker.cancel()
            await asyncio.gather(worker, return_exceptions=True)
        if peer:
            await peer.close()

    async def _stop_listener(self):
        if self.listener:
            self.listener.cancel()
            await asyncio.gather(self.listener, return_exceptions=True)
            self.listener = None
            self.shenyi.scan = None

    async def close(self):
        await self._stop_listener()
        if self.cache is not None:
            await self._stop(self.cache.remote, self.worker)

    async def shenyi_dashboard(self, page=1):
        async with self.lock:
            peer = self.cache.remote if self.cache else None
            source = self.shenyi.source if self.shenyi else Source.mounted()
            mounts = await asyncio.to_thread(source.availability)
            wait = max(peer.limited_for('lookup', 'upload'), peer.retry_at - time.monotonic()) if peer else 0
            return dict(revision=self.revision, enabled=self.listener is not None,
                        rate=self.shenyi.rate if self.shenyi else DEFAULT_RATE,
                        effective_rate=self.shenyi.effective_rate if self.shenyi else DEFAULT_RATE,
                        throughput=self.shenyi.throughput() if self.listener else 0,
                        writable=bool(peer and peer.writable), mounts=mounts,
                        backfill=source.backfill, cooldown=max(0, int(wait + .999)),
                        queue=dashboard(self.shenyi, page) if self.shenyi else None)

    async def shenyi_action(self, command: ShenyiAction):
        async with self.lock:
            if command.revision != self.revision:
                raise ValueError('连接或监听设置已变化，请刷新后再操作')
            peer = self.cache.remote if self.cache else None
            if not peer or not peer.writable:
                raise ValueError('请先配置可写的远程 OM 连接')
            action = command.action
            if (action == 'rate') != (command.rate is not None):
                raise ValueError('请为调速操作指定每秒处理条数')
            if action == 'rate':
                sync = self.shenyi or ShenyiSync(self.cache, Source.mounted())
                if not sync.scope:
                    sync.attach(sync.account(peer))
                self.store.set('shenyi_sync', dict(scope=sync.scope, enabled=self.listener is not None,
                                                   backfill=sync.source.backfill, rate=command.rate))
                sync.set_rate(command.rate)
                self.shenyi = sync
                self.revision = secrets.token_hex(16)
                return dict(retried=0)
            if action != 'enable' and self.listener is None:
                raise ValueError('请先开启监听')
            if action in ('retry', 'retry_all'):
                return dict(retried=retry(self.shenyi, command))
            sync = self.shenyi or ShenyiSync(self.cache, Source.mounted())
            if action in ('enable', 'backfill'):
                mounts = await asyncio.to_thread(sync.source.availability)
                if not mounts['strm'] or not mounts['cd2']:
                    raise ValueError('请先只读挂载 MediaTidy 输出目录和 CD2 缓存目录')
            if action == 'enable' and self.listener is not None:
                raise ValueError('监听已开启')
            if not sync.scope:
                sync.attach(sync.account(peer))
            enabled = action != 'disable'
            history = action == 'backfill'
            self.store.set('shenyi_sync', dict(scope=sync.scope, enabled=enabled, backfill=history, rate=sync.rate))
            await self._stop_listener()
            sync.source = replace(sync.source, backfill=history)
            sync.scan_at = sync.poll_at = 0
            sync.issue = ''
            sync.scan_issue = ''
            self.shenyi = sync
            self.revision = secrets.token_hex(16)
            if enabled:
                self.listener = asyncio.create_task(sync.run())
            return dict(retried=0)

    def status(self):
        cache = self.cache
        peer = cache.remote if cache else None
        return dict(available=cache is not None, issue=self.issue,
                    shenyi=self.shenyi.status() if self.listener else dict(enabled=False),
                    total=cache.db.execute('SELECT COUNT(*) FROM om_entries').fetchone()[0] if cache else 0,
                    lookups=dict(cache.lookups) if cache else dict(local=0, remote=0, miss=0),
                    mode=('write' if peer.writable else 'read') if peer else 'local',
                    url=peer.url if peer else '',
                    from_env=self.store.get('om_connection') is None and bool(environment()),
                    has_env=bool(environment()), cooling=bool(peer and time.monotonic() < peer.retry_at),
                    limits={scope: int(deadline - time.monotonic()) + 1 for scope, deadline in peer.limited_until.items()
                            if deadline > time.monotonic()} if peer else {},
                    progress=peer.progress() if peer else None,
                    recent=cache.recent_activity() if cache else [])

    def _config(self, form):
        if not self.cache:
            raise ValueError('本地 OM 缓存库暂不可用')
        if form.mode == 'local':
            return {}
        if form.mode == 'environment':
            config = environment()
            if not config:
                raise ValueError('环境变量未配置远程服务')
        else:
            url = form.url.strip().rstrip('/')
            peer = self.cache.remote
            # Never forward saved credentials to a different URL, even during a test.
            same = peer and peer.url == url
            token = form.token.get_secret_value().strip() or (peer.token if same else '')
            config = dict(url=url, token=token, writable=form.mode == 'write')
        validate_peer(config['url'], config['token'])
        return config

    async def save(self, form):
        async with self.lock:
            config = self._config(form)
            peer = OMRemote(self.cache, **config, attach=False) if config else None
            try:
                self.store.set('om_connection', None if form.mode == 'environment' else config)
            except sqlite3.Error:
                if peer:
                    await peer.close()
                raise
            old, worker = self.cache.remote, self.worker
            await self._stop_listener()
            self._activate(peer)
            self.issue = ''
            await self._stop(old, worker)
            return self.status()

    async def test(self, form):
        config = self._config(form)
        if not config:
            raise ValueError('请先选择远程模式')
        async with httpx.AsyncClient(base_url=config['url'] + '/api/om-cache/', trust_env=False,
                                    follow_redirects=False, timeout=4) as client:
            started = time.monotonic()
            result = await management_request(client, 'GET', 'access', config['token'])
            if result.get('version') != 1 or result.get('role') != 'read':
                raise ValueError('API Key 权限或服务版本不匹配')
            if config['writable'] and result.get('writable') is not True:
                raise ValueError('当前 API Key 仅可读取，请切换为远程只读或检查服务端权限')
        return dict(ms=round((time.monotonic() - started) * 1000), writable=config['writable'],
                    clients=result.get('clients') is True)

    def _peer(self, url):
        peer = self.cache.remote if self.cache else None
        if not peer or peer.url != url:
            raise ValueError('远程连接已更改，请刷新后再试')
        return peer

    async def clients(self, action):
        peer = self._peer(action.url)
        key = action.admin_token.get_secret_value().strip()
        validate_peer(peer.url, key)
        if action.action == 'create':
            if not action.name.strip():
                raise ValueError('请填写客户端名称')
            return await management_request(peer.client, 'POST', 'clients', key,
                                            json={'name': action.name.strip(), 'writable': action.writable})
        if action.action == 'revoke':
            if not action.client_id:
                raise ValueError('请指定客户端')
            return await management_request(peer.client, 'DELETE', 'clients/' + action.client_id, key)
        result = await management_request(peer.client, 'GET', 'clients', key)
        if not isinstance(result.get('clients'), list):
            raise ValueError('无法获取客户端列表，请检查服务版本')
        return result
