import argparse
import asyncio
import hashlib
import json
import logging
import os
import re
import time
from contextlib import asynccontextmanager, nullcontext
from urllib.parse import urlsplit

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from .edge115_service import Edge115Service

log = logging.getLogger('nova_play_router')

VIDEO_STREAM_RE = re.compile(r'^/(?:emby/)?videos/([^/]+)/(?:original(?:\.[^/]+)?|stream(?:\.[^/]+)?|master\.m3u8|main\.m3u8)$', re.I)
PLAYBACK_INFO_RE = re.compile(r'^/(?:emby/)?items/([^/]+)/playbackinfo/?$', re.I)
HOP_BY_HOP_HEADERS = {
    'connection', 'keep-alive', 'proxy-authenticate', 'proxy-authorization',
    'te', 'trailers', 'transfer-encoding', 'upgrade', 'host',
}
CACHE_TTL_SECONDS = 300
CACHE_MAX_ENTRIES = 10_000


def normalize_prefixes(prefixes):
    cleaned = []
    for raw in prefixes or ():
        val = (raw or '').strip()
        if not val:
            continue
        if any(ord(c) < 32 or c == '\\' for c in val):
            raise ValueError(f'分流路径前缀包含无效字符：{val}')
        if not val.startswith('/'):
            val = '/' + val
        if not val.endswith('/'):
            val += '/'
        if val not in cleaned:
            cleaned.append(val)
    return tuple(cleaned)


def validate_http_url(raw, label):
    val = (raw or '').strip().rstrip('/')
    if not val:
        return ''
    parsed = urlsplit(val)
    if (parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username or parsed.password
            or parsed.port == 0 or parsed.query or parsed.fragment or any(ord(c) <= 32 for c in val)):
        raise ValueError(f'{label}格式错误，需为 http:// 或 https:// 地址')
    return val


def match_video_item_id(path):
    m = VIDEO_STREAM_RE.match(path or '')
    return m.group(1) if m else None


def extract_media_source_id(request: Request):
    for key, val in request.query_params.multi_items():
        if key.lower() == 'mediasourceid' and val.strip():
            return val.strip()
    return ''


def _path_matches_prefixes(candidate, prefixes):
    if not isinstance(candidate, str) or not candidate:
        return False
    for prefix in prefixes:
        if candidate.startswith(prefix) or candidate == prefix.rstrip('/'):
            return True
    return False


def _is_virtual_stream_path(candidate):
    if not isinstance(candidate, str) or not candidate.strip():
        return True
    lower = candidate.strip().lower()
    return lower.startswith(('/videos/', '/emby/videos/', 'http://', 'https://'))


def _extract_real_path(source_dict):
    if not isinstance(source_dict, dict):
        return ''
    for key in ('Path', 'FilePath', 'RealPath', 'SourcePath', 'StrmPath'):
        val = source_dict.get(key)
        if isinstance(val, str) and val.strip() and not _is_virtual_stream_path(val):
            return val.strip()
    return ''


def _find_media_source(item_data, media_source_id):
    sources = [ms for ms in (item_data.get('MediaSources') or ()) if isinstance(ms, dict)]
    if not media_source_id:
        return None, sources
    for ms in sources:
        if str(ms.get('Id', '')).strip() == media_source_id:
            return ms, sources
    return None, sources


def _classify_item_sync(item_data, prefixes, media_source_id=''):
    """Return True (direct), False (default), or None (multi-version virtual path needs version lookup)."""
    if not isinstance(item_data, dict) or not prefixes:
        return False
    selected, sources = _find_media_source(item_data, media_source_id)
    if media_source_id and sources:
        if selected is not None:
            real_path = _extract_real_path(selected)
            if real_path:
                return _path_matches_prefixes(real_path, prefixes)
            # Only single-version items may safely fall back to Item.Path; in multi-version items,
            # NovaEmby sets the same parent ItemId on every version, so always run source-level lookup.
            if len(sources) == 1:
                return _path_matches_prefixes(item_data.get('Path'), prefixes)
            return None
        if len(sources) > 1 or any(str(ms.get('Id', '')).strip() for ms in sources):
            return False
    if len(sources) > 1:
        # Multi-version item without an explicit MediaSourceId: preserve primary-version routing via Item.Path.
        if _path_matches_prefixes(item_data.get('Path'), prefixes):
            return True
        real_paths = [_extract_real_path(ms) for ms in sources]
        return bool(real_paths) and all(real_paths) and all(_path_matches_prefixes(p, prefixes) for p in real_paths)
    candidates = []
    if isinstance(item_data.get('Path'), str):
        candidates.append(item_data['Path'])
    for ms in sources:
        real_path = _extract_real_path(ms)
        if real_path:
            candidates.append(real_path)
    return any(_path_matches_prefixes(c, prefixes) for c in candidates)


def item_matches_prefixes(item_data, prefixes, media_source_id=''):
    result = _classify_item_sync(item_data, prefixes, media_source_id=media_source_id)
    return bool(result)


def extract_client_token(request: Request):
    values = [v for h in ('x-emby-token', 'x-mediabrowser-token') for v in request.headers.getlist(h)]
    values.extend(v for k, v in request.query_params.multi_items() if k.lower() in ('api_key', 'x-emby-token', 'token'))
    for header in ('x-emby-authorization', 'authorization'):
        for auth in request.headers.getlist(header):
            values.extend(re.findall(r'(?:^|[,\s])Token\s*=\s*"([^"]+)"', auth, re.I))
    tokens = {v.strip() for v in values if v.strip()}
    return tokens.pop() if len(tokens) == 1 else ''


class RouterRuntime:
    def __init__(self, default_upstream: str, direct_upstream: str, direct_prefixes: tuple[str, ...], nova_api_key: str = ''):
        self.default_base = default_upstream.rstrip('/')
        self.direct_base = direct_upstream.rstrip('/')
        self.prefixes = normalize_prefixes(direct_prefixes)
        self.nova_api_key = nova_api_key or ''
        self.cache: dict[tuple[str, str] | tuple[bytes, str, str], tuple[bool, float]] = {}
        self.generation = 0
        self.direct_hits = 0
        self.default_hits = 0

    def update(self, default_upstream: str, direct_upstream: str, direct_prefixes: tuple[str, ...], nova_api_key: str = ''):
        new_prefixes = normalize_prefixes(direct_prefixes)
        new_direct = direct_upstream.rstrip('/')
        if new_prefixes != self.prefixes or new_direct != self.direct_base or (nova_api_key or '') != self.nova_api_key:
            self.cache.clear()
            self.generation += 1
        self.default_base = default_upstream.rstrip('/')
        self.direct_base = new_direct
        self.prefixes = new_prefixes
        self.nova_api_key = nova_api_key or ''

    def clear_cache(self):
        cleared = len(self.cache)
        self.cache.clear()
        self.generation += 1
        return cleared


def create_app(
    default_upstream: str,
    direct_upstream: str,
    direct_prefixes: tuple[str, ...],
    nova_api_key: str = '',
    *,
    cache_ttl: int = CACHE_TTL_SECONDS,
    http_client: httpx.AsyncClient | None = None,
    runtime: RouterRuntime | None = None,
    media_source_resolver=None,
):
    rt = runtime or RouterRuntime(default_upstream, direct_upstream, direct_prefixes, nova_api_key)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if http_client is not None:
            app.state.client = http_client
            yield
        else:
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(connect=10.0, read=120.0, write=30.0, pool=10.0),
                follow_redirects=False,
                trust_env=False,
            ) as client:
                app.state.client = client
                yield

    app = FastAPI(title='NovaEmby Path-Prefix Play Router', lifespan=lifespan)
    app.state.runtime = rt

    async def _lookup_version_real_path(direct_base: str, item_id: str, media_source_id: str,
                                        selected_source: dict, headers: dict) -> str:
        # 1. Optional injected resolver for authoritative (direct_base, item_id, media_source_id) -> real path
        if media_source_resolver is not None:
            resolved = media_source_resolver(direct_base, item_id, media_source_id, selected_source)
            if asyncio.iscoroutine(resolved):
                resolved = await resolved
            if isinstance(resolved, str) and resolved.strip() and not _is_virtual_stream_path(resolved):
                return resolved.strip()

        # 2. Query NovaEmby read-only item metadata by MediaSourceId first (real NovaEmby contract:
        #    GET /emby/Items?Ids=<MediaSourceId>&Fields=Path,MediaSources returns parent numeric Id,
        #    a single-element MediaSources matching MediaSourceId, and the version's real STRM Path).
        candidate_ids = []
        for raw_id in (media_source_id, selected_source.get('ItemId')):
            cid = str(raw_id or '').strip()
            if cid and cid != item_id and cid not in candidate_ids:
                candidate_ids.append(cid)
        for cid in candidate_ids:
            try:
                v_resp = await app.state.client.get(
                    f'{direct_base}/emby/Items',
                    params={'Ids': cid, 'Fields': 'Path,MediaSources'},
                    headers=headers,
                    timeout=5.0,
                )
                if v_resp.status_code != 200:
                    continue
                v_data = v_resp.json()
                v_items = v_data.get('Items') if isinstance(v_data, dict) else None
                if not isinstance(v_items, list):
                    continue
                for v_item in v_items:
                    if not isinstance(v_item, dict):
                        continue
                    v_sources = [ms for ms in (v_item.get('MediaSources') or ()) if isinstance(ms, dict)]
                    matched_ms = next(
                        (ms for ms in v_sources if str(ms.get('Id', '')).strip() == media_source_id),
                        None,
                    )
                    if matched_ms is not None:
                        real_ms = _extract_real_path(matched_ms)
                        if real_ms:
                            return real_ms
                        if len(v_sources) == 1:
                            v_path = _extract_real_path(v_item)
                            if v_path:
                                return v_path
                        continue
                    # Reject unrelated items or multi-source items that do not contain media_source_id.
                    if not v_sources and str(v_item.get('Id', '')).strip() == cid:
                        v_path = _extract_real_path(v_item)
                        if v_path:
                            return v_path
            except (httpx.HTTPError, ValueError):
                continue
        return ''

    async def resolve_stream_upstream(item_id: str, request: Request, media_source_id='') -> tuple[bool, str, str]:
        gen = rt.generation
        prefixes = rt.prefixes
        direct_base = rt.direct_base
        default_base = rt.default_base
        if not prefixes or not direct_base:
            return False, direct_base, default_base
        media_source_id = extract_media_source_id(request) or media_source_id
        token = rt.nova_api_key or extract_client_token(request)
        # A configured catalog key has a single view. RouterRuntime.update
        # invalidates it on key rotation. Caller-specific views need a scope.
        cache_key = (item_id, media_source_id) if rt.nova_api_key else (
            hashlib.sha256(token.encode()).digest(), item_id, media_source_id)
        now = time.monotonic()
        cached = rt.cache.get(cache_key)
        if cached is not None and cached[1] > now:
            return cached[0], direct_base, default_base
        headers = {'X-Emby-Token': token} if token else {}
        try:
            resp = await app.state.client.get(
                f'{direct_base}/emby/Items',
                params={'Ids': item_id, 'Fields': 'Path,MediaSources'},
                headers=headers,
                timeout=5.0,
            )
            if resp.status_code != 200:
                log.warning('Item lookup failed item_id=%s status=%s', item_id, resp.status_code)
                return False, direct_base, default_base
            data = resp.json()
            items = data.get('Items') if isinstance(data, dict) else None
            if not items or not isinstance(items[0], dict):
                return False, direct_base, default_base
            item_obj = items[0]
            classified = _classify_item_sync(item_obj, prefixes, media_source_id=media_source_id)
            resolved_path = item_obj.get('Path', '')
            if classified is None:
                selected_source, _ = _find_media_source(item_obj, media_source_id)
                version_path = await _lookup_version_real_path(
                    direct_base, item_id, media_source_id, selected_source or {}, headers,
                )
                if not version_path:
                    log.warning(
                        'Multi-version virtual source missing real path instance=%s item_id=%s media_source_id=%s; '
                        'routing to default without caching',
                        direct_base, item_id, media_source_id,
                    )
                    return False, direct_base, default_base
                resolved_path = version_path
                matched = _path_matches_prefixes(version_path, prefixes)
            else:
                matched = classified
            if rt.generation == gen:
                if len(rt.cache) >= CACHE_MAX_ENTRIES:
                    rt.cache.clear()
                rt.cache[cache_key] = (matched, now + cache_ttl)
            log.info(
                'Classified item_id=%s media_source_id=%s route=%s path=%s',
                item_id,
                media_source_id or '-',
                'direct(novaemby)' if matched else 'default(resource-tool)',
                resolved_path,
            )
            return matched, direct_base, default_base
        except (httpx.HTTPError, ValueError) as error:
            log.warning('Item lookup error item_id=%s err=%s', item_id, error)
            return False, direct_base, default_base

    @app.get('/healthz')
    async def healthz():
        return JSONResponse({'ok': True, 'direct_prefixes': list(rt.prefixes), 'cache_size': len(rt.cache)})

    @app.api_route('/{full_path:path}', methods=['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'HEAD', 'OPTIONS'])
    async def proxy(full_path: str, request: Request):
        raw_path = request.url.path
        target_base = rt.default_base
        item_id = match_video_item_id(raw_path) if request.method in ('GET', 'HEAD') else None
        info = PLAYBACK_INFO_RE.fullmatch(raw_path) if request.method in ('GET', 'HEAD', 'POST') else None
        selected = ''
        if info:
            item_id = info[1]
            if request.method == 'POST' and not extract_media_source_id(request):
                body = await request.body()
                if body and len(body) <= 256 * 1024:
                    try:
                        payload = json.loads(body)
                    except (ValueError, RecursionError):
                        payload = None
                    if isinstance(payload, dict):
                        selected = next((v.strip() for k, v in payload.items()
                                         if k.lower() == 'mediasourceid' and isinstance(v, str)), '')
        if item_id is not None:
            matched, snap_direct, snap_default = await resolve_stream_upstream(item_id, request, selected)
            if matched:
                target_base = snap_direct
                rt.direct_hits += 1
                log.info('Routing direct stream item_id=%s path=%s', item_id, raw_path)
            else:
                target_base = snap_default
                rt.default_hits += 1

        if not target_base:
            return Response(content='Upstream not configured', status_code=503)

        query = request.url.query
        target_url = f'{target_base}{raw_path}' + (f'?{query}' if query else '')
        fwd_headers = [
            (k, v) for k, v in request.headers.raw
            if k.decode('latin-1').lower() not in HOP_BY_HOP_HEADERS
        ]
        client_host = request.client.host if request.client else ''
        if client_host and not any(k.decode('latin-1').lower() == 'x-real-ip' for k, _ in fwd_headers):
            fwd_headers.append((b'x-real-ip', client_host.encode('latin-1')))

        body = await request.body()
        upstream_req = app.state.client.build_request(
            request.method, target_url, headers=fwd_headers, content=body if body else None,
        )
        try:
            upstream_resp = await app.state.client.send(upstream_req, stream=True)
        except httpx.HTTPError as error:
            log.warning('Upstream error target=%s path=%s err=%s', target_base, raw_path, error)
            return Response(content='Upstream unavailable', status_code=502)

        resp_headers = [
            (k.decode('latin-1'), v.decode('latin-1'))
            for k, v in upstream_resp.headers.raw
            if k.decode('latin-1').lower() not in HOP_BY_HOP_HEADERS
        ]

        async def stream_body():
            try:
                async for chunk in upstream_resp.aiter_bytes():
                    yield chunk
            finally:
                await upstream_resp.aclose()

        response = StreamingResponse(stream_body(), status_code=upstream_resp.status_code)
        for k, v in resp_headers:
            response.headers.append(k, v)
        return response

    return app


class NovaPlayRouterSettings(BaseModel):
    enabled: bool = Field(default=False, strict=True)
    startup_acceleration: bool = Field(default=True, strict=True)
    guangya_simulcast: bool = Field(default=False, strict=True)
    startup_115: bool = Field(default=False, strict=True)
    listen_host: str = Field(default='0.0.0.0', max_length=255)
    listen_port: int = Field(default=29991, ge=1024, le=65535, strict=True)
    default_upstream: str = Field(default='', max_length=2048)
    direct_upstream: str = Field(default='', max_length=2048)
    nova_api_key: str = Field(default='', max_length=8192)
    auto_sync_strm_prefixes: bool = Field(default=True, strict=True)
    extra_direct_prefixes: list[str] = Field(default_factory=list, max_length=100)


class NovaPlayRouterService:
    def __init__(self, store, strm, dataplane=None, *, playback=None):
        self.store = store
        self.strm = strm
        self.dataplane = dataplane
        self.playback = playback
        self._lock = asyncio.Lock()
        self._server = None
        self._task = None
        self._runtime = None
        self._bound = None
        self.edge115 = Edge115Service()
        self._config_ver = 1
        self._dp_running = None
        self._dp_instance_id = None
        self._dp_bound_target = None
        self._dp_applied_ver = 0
        self.error = ''

    def config(self):
        defaults = NovaPlayRouterSettings().model_dump()
        saved = self.store.get('nova_play_router', {})
        if not isinstance(saved, dict):
            saved = {}
        return {**defaults, **saved}

    def _is_guangya_plan(self, plan):
        mount = self.store.guangya_mount()
        source = (plan.get('source') or '').strip()
        return source == mount or source.startswith(mount + '/')

    def effective_direct_upstream(self, config=None):
        cfg = config if config is not None else self.config()
        explicit = (cfg.get('direct_upstream') or '').strip()
        if explicit:
            return explicit
        for plan in self.strm.plans().values():
            if self._is_guangya_plan(plan) and plan.get('notify_target') == 'novaemby' and plan.get('emby_url'):
                return plan['emby_url'].rstrip('/')
        return ''

    def effective_api_key(self, config=None):
        cfg = config if config is not None else self.config()
        explicit = (cfg.get('nova_api_key') or '').strip()
        if explicit:
            return explicit
        direct_up = self.effective_direct_upstream(cfg).rstrip('/')
        if not direct_up:
            return ''
        for plan in self.strm.plans().values():
            if (self._is_guangya_plan(plan) and plan.get('notify_target') == 'novaemby'
                    and (plan.get('emby_url') or '').rstrip('/') == direct_up and plan.get('emby_token')):
                return plan['emby_token'].strip()
        return ''

    def effective_prefixes(self, config=None):
        cfg = config if config is not None else self.config()
        raw = []
        if cfg.get('auto_sync_strm_prefixes', True):
            direct_up = self.effective_direct_upstream(cfg).rstrip('/')
            needs_env_index = False
            for plan in self.strm.plans().values():
                if not self._is_guangya_plan(plan):
                    continue
                plan_url = (plan.get('emby_url') or '').rstrip('/')
                if direct_up and plan_url and plan_url != direct_up:
                    continue
                for key in ('emby_root', 'mount', 'nova_series_index'):
                    val = (plan.get(key) or '').strip()
                    if val:
                        raw.append(val)
                if plan.get('notify_target') == 'novaemby' and not (plan.get('nova_series_index') or '').strip():
                    needs_env_index = True
            if needs_env_index and self.strm.nova_index:
                raw.append(self.strm.nova_index.as_posix())
        raw.extend(cfg.get('extra_direct_prefixes') or [])
        return normalize_prefixes(raw)

    def validate(self, settings: NovaPlayRouterSettings):
        current = self.config()
        cfg = settings.model_dump()
        host = cfg['listen_host'].strip() or '0.0.0.0'
        if any(c.isspace() or ord(c) < 32 for c in host):
            raise ValueError('分流监听地址格式无效')
        cfg['listen_host'] = host
        cfg['default_upstream'] = validate_http_url(cfg['default_upstream'], '默认上游代理地址')
        cfg['direct_upstream'] = validate_http_url(cfg['direct_upstream'], 'NovaEmby 直连地址')
        api_key = cfg['nova_api_key'].strip()
        if api_key:
            if any(ord(c) < 32 for c in api_key):
                raise ValueError('NovaEmby API 令牌包含无效字符')
            cfg['nova_api_key'] = api_key
        elif cfg['direct_upstream'] != (current.get('direct_upstream') or ''):
            cfg['nova_api_key'] = ''
        else:
            cfg['nova_api_key'] = current.get('nova_api_key', '')
        cfg['extra_direct_prefixes'] = list(normalize_prefixes(cfg['extra_direct_prefixes']))
        if cfg['guangya_simulcast'] and cfg['enabled']:
            cd2 = self.playback.service.config() if self.playback else {}
            if (not cfg['startup_acceleration'] or not cd2.get('enabled') or cd2.get('link_provider') != 'native'
                    or not self.playback.port or not self.playback.ranges):
                raise ValueError('光鸭同播复制需要 Go 分流、光鸭起播加速和光鸭原生取链')
        if cfg['startup_115']:
            upstream = urlsplit(cfg['default_upstream'])
            if upstream.path.strip('/') or upstream.query or upstream.fragment or upstream.username is not None:
                raise ValueError('115 加速需要 ResourceTool 的根地址，请移除路径、凭据和查询参数')
        if cfg['enabled']:
            if not cfg['default_upstream']:
                raise ValueError('启用播放分流前请填写默认上游地址（如 115 / resource-tool）')
            if not self.effective_direct_upstream(cfg):
                raise ValueError('启用播放分流前请填写 NovaEmby 直连地址（或在 STRM 方案中先配置 NovaEmby）')
        return cfg

    async def save(self, settings: NovaPlayRouterSettings):
        cfg = self.validate(settings)
        self.store.set('nova_play_router', cfg)
        self._config_ver += 1
        ver = self._config_ver
        await self.apply(cfg, config_ver=ver)
        return await self.astatus()

    def _target_bind(self, cfg):
        return (cfg.get('listen_host') or '0.0.0.0', int(cfg.get('listen_port') or 29991))

    def _build_dataplane_payload(self, cfg, *, config_ver=None):
        host, port = self._target_bind(cfg)
        startup_port = 0
        if (cfg.get('startup_acceleration', True) and self.playback and self.playback.port
                and self.playback.service.config().get('enabled')):
            startup_port = self.playback.port
        return {
            'startup_port': startup_port,
            'guangya_simulcast': bool(startup_port and cfg.get('guangya_simulcast')),
            'edge115_socket': self.edge115.endpoint(cfg),
            'probe_token': getattr(self.playback, 'probe_token', '') if startup_port else '',
            'enabled': bool(cfg.get('enabled')),
            'listen_host': host,
            'listen_port': port,
            'default_upstream': cfg.get('default_upstream') or '',
            'direct_upstream': self.effective_direct_upstream(cfg),
            'nova_api_key': self.effective_api_key(cfg),
            'direct_prefixes': list(self.effective_prefixes(cfg)),
            'config_version': int(self._config_ver if config_ver is None else config_ver),
        }

    def is_dataplane_ready(self, cfg=None):
        if self.dataplane is None or not self.dataplane.active:
            return False
        inst = getattr(self.dataplane, 'instance_id', 0)
        if not (self._dp_running is True and self._dp_instance_id == inst and self._dp_applied_ver == self._config_ver):
            return False
        cur = cfg if cfg is not None else self.config()
        if not cur.get('enabled'):
            return True
        return self._dp_bound_target == self._target_bind(cur)

    def _prepare_target_transition(self, cfg):
        target = self._target_bind(cfg) if cfg.get('enabled') else None
        if target != self._dp_bound_target:
            self._dp_running = False
            self._dp_bound_target = None
        return target

    def _push_dataplane(self, cfg, *, config_ver=None):
        ver = self._config_ver if config_ver is None else config_ver
        if ver < self._config_ver:
            return
        inst = getattr(self.dataplane, 'instance_id', 0)
        target = self._prepare_target_transition(cfg)
        payload = self._build_dataplane_payload(cfg, config_ver=ver)
        try:
            st = self.dataplane.post('/control/play-router', payload)
            if ver == self._config_ver and inst == getattr(self.dataplane, 'instance_id', 0):
                running = bool(st.get('running')) and (
                    not cfg.get('enabled') or int(st.get('bound_port') or 0) == payload['listen_port']
                )
                self._dp_running = running
                self._dp_instance_id = inst
                self._dp_bound_target = target if running else None
                self._dp_applied_ver = int(st.get('config_version') or ver) if running else 0
                self.error = st.get('error', '')
        except Exception as exc:
            if ver == self._config_ver and inst == getattr(self.dataplane, 'instance_id', 0):
                already_confirmed = (
                    self._dp_running is True
                    and self._dp_instance_id == inst
                    and self._dp_applied_ver >= ver
                )
                if not already_confirmed:
                    self._dp_running = False
                    self._dp_instance_id = inst
                    self._dp_bound_target = None
                    self._dp_applied_ver = 0
                    self.error = str(exc)

    def refresh_runtime(self):
        self._config_ver += 1
        ver = self._config_ver
        if self.dataplane is not None and self.dataplane.active:
            self._push_dataplane(self.config(), config_ver=ver)
            return
        if self._runtime is not None:
            cfg = self.config()
            self._runtime.update(
                cfg.get('default_upstream', ''),
                self.effective_direct_upstream(cfg),
                self.effective_prefixes(cfg),
                self.effective_api_key(cfg),
            )

    async def arefresh_runtime(self):
        self._config_ver += 1
        ver = self._config_ver
        if self.dataplane is not None and self.dataplane.active:
            await self.apply(self.config(), config_ver=ver)
            return
        if self._runtime is not None:
            cfg = self.config()
            self._runtime.update(
                cfg.get('default_upstream', ''),
                self.effective_direct_upstream(cfg),
                self.effective_prefixes(cfg),
                self.effective_api_key(cfg),
            )

    def _clear_go_cache(self):
        try:
            result = self.dataplane.post('/control/play-router/clear-cache', {})
            count = result['cleared']
            if type(count) is not int or count < 0:
                raise ValueError('invalid cache count')
            return count
        except Exception as exc:
            log.warning('Go router cache clear failed (%s)', type(exc).__name__)
            raise HTTPException(503, '分流缓存清空未确认，请检查 Go 服务后重试') from None

    def clear_cache(self):
        if self.dataplane is not None and self.dataplane.active:
            return self._clear_go_cache()
        return self._runtime.clear_cache() if self._runtime is not None else 0

    async def aclear_cache(self):
        if self.dataplane is not None and self.dataplane.active:
            return await asyncio.to_thread(self._clear_go_cache)
        return self._runtime.clear_cache() if self._runtime is not None else 0

    async def apply(self, config=None, *, config_ver=None):
        cfg = config if config is not None else self.config()
        ver = self._config_ver if config_ver is None else config_ver
        if self.dataplane is not None and self.dataplane.active:
            if ver < self._config_ver:
                return
            async with self._lock:
                if ver < self._config_ver:
                    return
                await self._stop_locked()
                if ver < self._config_ver:
                    return
                await self.edge115.configure(cfg, self.store)
            if ver < self._config_ver:
                return
            inst = getattr(self.dataplane, 'instance_id', 0)
            target = self._prepare_target_transition(cfg)
            payload = self._build_dataplane_payload(cfg, config_ver=ver)
            try:
                st = await asyncio.to_thread(self.dataplane.post, '/control/play-router', payload)
                if ver == self._config_ver and inst == getattr(self.dataplane, 'instance_id', 0):
                    running = bool(st.get('running')) and (
                        not cfg.get('enabled') or int(st.get('bound_port') or 0) == payload['listen_port']
                    )
                    self._dp_running = running
                    self._dp_instance_id = inst
                    self._dp_bound_target = target if running else None
                    self._dp_applied_ver = int(st.get('config_version') or ver) if running else 0
                    self.error = st.get('error', '')
            except Exception as exc:
                if ver == self._config_ver and inst == getattr(self.dataplane, 'instance_id', 0):
                    already_confirmed = (
                        self._dp_running is True
                        and self._dp_instance_id == inst
                        and self._dp_applied_ver >= ver
                    )
                    if not already_confirmed:
                        self._dp_running = False
                        self._dp_instance_id = inst
                        self._dp_bound_target = None
                        self._dp_applied_ver = 0
                        self.error = str(exc)
            return
        async with self._lock:
            if ver < self._config_ver:
                return
            await self.edge115.stop()
            if not cfg.get('enabled'):
                await self._stop_locked()
                self.error = ''
                return
            default_up = cfg.get('default_upstream', '')
            direct_up = self.effective_direct_upstream(cfg)
            prefixes = self.effective_prefixes(cfg)
            api_key = self.effective_api_key(cfg)
            target_bind = (cfg['listen_host'], int(cfg['listen_port']))
            if (self._server is not None and self._task is not None and not self._task.done()
                    and self._bound == target_bind and self._runtime is not None):
                self._runtime.update(default_up, direct_up, prefixes, api_key)
                self.error = ''
                return
            await self._stop_locked()
            runtime = RouterRuntime(default_up, direct_up, prefixes, api_key)
            router_app = create_app(default_up, direct_up, prefixes, api_key, runtime=runtime)
            uv_config = uvicorn.Config(
                router_app,
                host=target_bind[0],
                port=target_bind[1],
                log_config=None,
                log_level='warning',
                access_log=False,
            )
            server = uvicorn.Server(uv_config)
            server.install_signal_handlers = lambda: None
            server.capture_signals = nullcontext
            self._server = server
            self._runtime = runtime
            self._bound = target_bind
            self.error = ''

            async def _serve():
                try:
                    await server.serve()
                except SystemExit as exc:
                    self.error = f'端口 {target_bind[0]}:{target_bind[1]} 启动失败（退出码 {exc.code}）'
                    log.warning('Built-in NovaEmby play router failed to bind %s:%s', *target_bind)
                except OSError as exc:
                    self.error = f'端口 {target_bind[0]}:{target_bind[1]} 启动失败：{exc.strerror or exc}'
                    log.warning('Built-in NovaEmby play router OS error: %s', exc)

            self._task = asyncio.create_task(_serve(), name='nova-play-router')
            deadline = time.monotonic() + 3.0
            while time.monotonic() < deadline:
                if server.started or self._task.done():
                    break
                await asyncio.sleep(0.05)
            if self._task.done() and not server.started:
                if not self.error:
                    self.error = f'端口 {target_bind[0]}:{target_bind[1]} 未能成功监听'
                await self._stop_locked()
            else:
                log.info('Started built-in NovaEmby play router on %s:%s', *target_bind)

    async def _stop_locked(self):
        server, task = self._server, self._task
        self._server = self._task = self._runtime = self._bound = None
        if server is not None:
            server.should_exit = True
        if task is not None and not task.done():
            try:
                await asyncio.wait_for(task, timeout=3.0)
            except asyncio.TimeoutError:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def stop(self):
        async with self._lock:
            await self._stop_locked()
            await self.edge115.stop()

    def _format_status(self, cfg, *, remote=None):
        public = {k: v for k, v in cfg.items() if k != 'nova_api_key'}
        copies = getattr(self.playback, 'simulcast', None)
        if copies is not None:
            public['simulcast'] = copies.status()
        public['startup_115_running'] = bool(
            remote and remote.get('running') and remote.get('edge115_socket')
            and self.edge115.endpoint(cfg) == remote['edge115_socket'])
        effective_direct = self.effective_direct_upstream(cfg)
        effective_prefixes = list(self.effective_prefixes(cfg))
        if remote is not None:
            return {
                **public,
                'engine': 'go',
                'nova_api_key_saved': bool(cfg.get('nova_api_key')),
                'running': bool(remote.get('running')),
                'bound_host': remote.get('bound_host', ''),
                'bound_port': int(remote.get('bound_port') or 0),
                'effective_direct_upstream': effective_direct,
                'effective_prefixes': effective_prefixes,
                'cache_size': int(remote.get('cache_size') or 0),
                'direct_hits': int(remote.get('direct_hits') or 0),
                'default_hits': int(remote.get('default_hits') or 0),
                'startup': remote.get('startup') or {},
                'error': remote.get('error') or self.error,
            }
        running = bool(self._server is not None and self._server.started
                       and self._task is not None and not self._task.done())
        return {
            **public,
            'engine': 'python',
            'nova_api_key_saved': bool(cfg.get('nova_api_key')),
            'running': running,
            'bound_host': self._bound[0] if self._bound else '',
            'bound_port': self._bound[1] if self._bound else 0,
            'effective_direct_upstream': effective_direct,
            'effective_prefixes': effective_prefixes,
            'cache_size': len(self._runtime.cache) if self._runtime else 0,
            'direct_hits': self._runtime.direct_hits if self._runtime else 0,
            'default_hits': self._runtime.default_hits if self._runtime else 0,
            'error': self.error,
        }

    def status(self):
        cfg = self.config()
        if self.dataplane is not None and self.dataplane.active:
            try:
                remote = self.dataplane.get('/control/status').get('play_router') or {}
                return self._format_status(cfg, remote=remote)
            except Exception as exc:
                self.error = f'Go 数据面通信失败：{exc}'
        return self._format_status(cfg)

    async def astatus(self):
        cfg = self.config()
        if self.dataplane is not None and self.dataplane.active:
            try:
                data = await asyncio.to_thread(self.dataplane.get, '/control/status')
                remote = data.get('play_router') or {}
                return self._format_status(cfg, remote=remote)
            except Exception as exc:
                self.error = f'Go 数据面通信失败：{exc}'
        return self._format_status(cfg)


def main():
    parser = argparse.ArgumentParser(description='NovaEmby path-prefix play router (Guangya direct vs 115 resource-tool)')
    parser.add_argument('--listen-host', default=os.environ.get('ROUTER_HOST', '0.0.0.0'))
    parser.add_argument('--listen-port', type=int, default=int(os.environ.get('ROUTER_PORT', '29991')))
    parser.add_argument('--default-upstream', default=os.environ.get('DEFAULT_UPSTREAM', ''))
    parser.add_argument('--direct-upstream', default=os.environ.get('DIRECT_UPSTREAM', ''))
    parser.add_argument(
        '--direct-prefix', action='append', default=[],
        help='Item path prefix routed directly to NovaEmby (repeatable)',
    )
    parser.add_argument('--nova-api-key', default=os.environ.get('NOVA_API_KEY', ''))
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    prefixes = args.direct_prefix or [
        p.strip() for p in os.environ.get('DIRECT_PREFIXES', '').split(',') if p.strip()
    ]
    app = create_app(args.default_upstream, args.direct_upstream, tuple(prefixes), args.nova_api_key)
    uvicorn.run(app, host=args.listen_host, port=args.listen_port, log_level='warning')


if __name__ == '__main__':
    main()
