import argparse
import logging
import os
import re
import time
from contextlib import asynccontextmanager

import httpx
import uvicorn
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse, StreamingResponse

log = logging.getLogger('nova_play_router')

VIDEO_STREAM_RE = re.compile(r'^/(?:emby/)?videos/([^/]+)/(?:original(?:\.[^/]+)?|stream(?:\.[^/]+)?|master\.m3u8|main\.m3u8)$', re.I)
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
        if not val.startswith('/'):
            val = '/' + val
        if not val.endswith('/'):
            val += '/'
        if val not in cleaned:
            cleaned.append(val)
    return tuple(cleaned)


def match_video_item_id(path):
    m = VIDEO_STREAM_RE.match(path or '')
    return m.group(1) if m else None


def item_matches_prefixes(item_data, prefixes):
    if not isinstance(item_data, dict) or not prefixes:
        return False
    candidates = []
    if isinstance(item_data.get('Path'), str):
        candidates.append(item_data['Path'])
    for ms in item_data.get('MediaSources') or ():
        if isinstance(ms, dict) and isinstance(ms.get('Path'), str):
            candidates.append(ms['Path'])
    for candidate in candidates:
        for prefix in prefixes:
            if candidate.startswith(prefix) or candidate == prefix.rstrip('/'):
                return True
    return False


def extract_client_token(request: Request):
    for header in ('x-emby-token', 'x-mediabrowser-token'):
        val = request.headers.get(header)
        if val:
            return val.strip()
    for param in ('api_key', 'X-Emby-Token', 'Token'):
        val = request.query_params.get(param)
        if val:
            return val.strip()
    for header in ('x-emby-authorization', 'authorization'):
        auth = request.headers.get(header) or ''
        m = re.search(r'Token="([^"]+)"', auth, re.I)
        if m:
            return m.group(1).strip()
    return ''


def create_app(
    default_upstream: str,
    direct_upstream: str,
    direct_prefixes: tuple[str, ...],
    nova_api_key: str = '',
    *,
    cache_ttl: int = CACHE_TTL_SECONDS,
    http_client: httpx.AsyncClient | None = None,
):
    default_base = default_upstream.rstrip('/')
    direct_base = direct_upstream.rstrip('/')
    prefixes = normalize_prefixes(direct_prefixes)
    cache: dict[str, tuple[bool, float]] = {}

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

    async def should_route_direct(item_id: str, request: Request) -> bool:
        if not prefixes:
            return False
        now = time.monotonic()
        cached = cache.get(item_id)
        if cached is not None and cached[1] > now:
            return cached[0]
        token = nova_api_key or extract_client_token(request)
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
                return False
            data = resp.json()
            items = data.get('Items') if isinstance(data, dict) else None
            if not items or not isinstance(items[0], dict):
                return False
            matched = item_matches_prefixes(items[0], prefixes)
            if len(cache) >= CACHE_MAX_ENTRIES:
                cache.clear()
            cache[item_id] = (matched, now + cache_ttl)
            log.info(
                'Classified item_id=%s route=%s path=%s',
                item_id,
                'direct(novaemby)' if matched else 'default(resource-tool)',
                items[0].get('Path', ''),
            )
            return matched
        except (httpx.HTTPError, ValueError) as error:
            log.warning('Item lookup error item_id=%s err=%s', item_id, error)
            return False

    @app.get('/healthz')
    async def healthz():
        return JSONResponse({'ok': True, 'direct_prefixes': list(prefixes), 'cache_size': len(cache)})

    @app.api_route('/{full_path:path}', methods=['GET', 'POST', 'PUT', 'PATCH', 'DELETE', 'HEAD', 'OPTIONS'])
    async def proxy(full_path: str, request: Request):
        raw_path = request.url.path
        target_base = default_base
        item_id = match_video_item_id(raw_path) if request.method in ('GET', 'HEAD') else None
        if item_id is not None and await should_route_direct(item_id, request):
            target_base = direct_base
            log.info('Routing direct stream item_id=%s path=%s', item_id, raw_path)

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


def main():
    parser = argparse.ArgumentParser(description='NovaEmby path-prefix play router (Guangya direct vs 115 resource-tool)')
    parser.add_argument('--listen-host', default=os.environ.get('ROUTER_HOST', '0.0.0.0'))
    parser.add_argument('--listen-port', type=int, default=int(os.environ.get('ROUTER_PORT', '29991')))
    parser.add_argument('--default-upstream', default=os.environ.get('DEFAULT_UPSTREAM', 'http://192.168.100.250:29990'))
    parser.add_argument('--direct-upstream', default=os.environ.get('DIRECT_UPSTREAM', 'http://192.168.100.250:8098'))
    parser.add_argument(
        '--direct-prefix', action='append', default=[],
        help='Item path prefix routed directly to NovaEmby (repeatable)',
    )
    parser.add_argument('--nova-api-key', default=os.environ.get('NOVA_API_KEY', ''))
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    prefixes = args.direct_prefix or [
        p.strip() for p in os.environ.get(
            'DIRECT_PREFIXES',
            '/sbtg2cloud-strm/,/series-index/guangya/,/series-index/guangya-test/,/CloudNAS/CloudDrive/光鸭云盘/',
        ).split(',') if p.strip()
    ]
    app = create_app(args.default_upstream, args.direct_upstream, tuple(prefixes), args.nova_api_key)
    uvicorn.run(app, host=args.listen_host, port=args.listen_port, log_level='warning')


if __name__ == '__main__':
    main()
