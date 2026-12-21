"""Resolve MediaTidy refresh paths against NovaEmby's existing TV indexes."""

import asyncio
import hashlib
import json
import logging
import os
import re
from contextlib import asynccontextmanager, suppress
from pathlib import Path, PurePosixPath

import httpx
from fastapi import FastAPI, HTTPException, Request, Response

from app.nova_play_router import HOP_BY_HOP_HEADERS
from app.organizer_rules import Review
from app.strm import Strm


TV_ROOTS = {
    '/media/电视剧': 'main',
    '/media/1/电视剧': 'main-1',
    '/media/2/电视剧': 'main-2',
}
SEASON = re.compile(r'(?:s(?:eason)?[ ._-]*\d+|specials|第[\d零一二三四五六七八九十百两]+季)', re.I)
NOTIFY_PATHS = frozenset(('/library/media/updated', '/emby/library/media/updated'))
AUTH_HEADERS = frozenset(('authorization', 'x-emby-authorization', 'x-emby-token', 'x-mediabrowser-token'))
MAX_NOTICE_BYTES = 4 * 1024 * 1024
log = logging.getLogger('nova_notify_relay')


def tv_root(value):
    return next((root for root in TV_ROOTS if value == root or value.startswith(root + '/')), None)


def contains_strm(folder):
    return any(entry.suffix.casefold() == '.strm' and not entry.is_symlink() and entry.is_file()
               for entry in folder.iterdir())


def episode_folder(name):
    return SEASON.fullmatch(name) or name.casefold() in ('extras', 'sp', 'ova')


def find_new_series(ancestors, media):
    media = media.resolve(strict=True)
    fallback = None
    for target in ancestors:
        folder = media / target.relative_to('/media').as_posix()
        if not folder.is_dir() or folder.resolve() != folder:
            continue
        nfo = folder / 'tvshow.nfo'
        identified = not nfo.is_symlink() and nfo.is_file()
        if not identified and (fallback or episode_folder(folder.name)):
            continue
        if fallback or contains_strm(folder) or any(
            episode_folder(child.name) and not child.is_symlink() and child.is_dir() and contains_strm(child)
            for child in folder.iterdir()
        ):
            if identified:
                return target.as_posix()
            fallback = target.as_posix()
    return fallback


def resolve_updates(updates, media, index, managed, allowed):
    aliases_by_root = {}
    ready = []
    unresolved = 0
    converted = 0
    for update in updates:
        path_key = 'Path' if 'Path' in update else 'path'
        raw = update.get(path_key)
        root = tv_root(raw.rstrip('/')) if isinstance(raw, str) else None
        if root is None:
            ready.append(update)
            continue
        name = TV_ROOTS[root]
        group = index / name
        notice = PurePosixPath(raw)
        if (name not in allowed or raw.rstrip('/') != notice.as_posix() or '..' in notice.parts
                or notice.as_posix() == root or not group.is_dir() or group.is_symlink()):
            unresolved += 1
            continue
        try:
            if name not in aliases_by_root:
                aliases = aliases_by_root[name] = {}
                for link in sorted(group.iterdir()):
                    if link.is_symlink():
                        with suppress(FileNotFoundError):
                            aliases.setdefault(os.readlink(link), link.as_posix())
            aliases = aliases_by_root[name]
            ancestors = [p for p in (notice, *notice.parents) if p.is_relative_to(root) and p.as_posix() != root]
            target = next((p.as_posix() for p in ancestors if p.as_posix() in aliases), None)
            update_type = update.get('UpdateType', update.get('updateType', ''))
            if target is None and str(update_type).casefold() not in ('deleted', 'removed'):
                target = find_new_series(ancestors, media)
            if target is None:
                unresolved += 1
                continue
            new_alias = target not in aliases
            alias = Strm.nova_alias(group, aliases, target)
            if new_alias:
                marker = hashlib.sha256(target.encode()).hexdigest()
                (managed / marker).touch()
            rewritten = PurePosixPath('/series-index') / name / PurePosixPath(alias).name / notice.relative_to(target)
            ready.append({**update, path_key: rewritten.as_posix()})
            converted += 1
        except (OSError, ValueError, Review):
            unresolved += 1
            log.warning('Could not resolve a TV refresh path in %s', name)
    return ready, converted, unresolved


def create_app(upstream, media=Path('/media'), index=Path('/series-index'), managed=Path('/managed'), *, transport=None):
    @asynccontextmanager
    async def lifespan(app):
        async with httpx.AsyncClient(base_url=upstream, timeout=20, trust_env=False, transport=transport) as client:
            app.state.client = client
            yield

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.get('/healthz')
    async def health():
        if not media.is_dir() or not managed.is_dir() or any(not (index / name).is_dir() for name in TV_ROOTS.values()):
            raise HTTPException(503, 'NovaEmby refresh directories are unavailable')
        return {'ok': True}

    @app.api_route('/{route:path}', methods=['GET', 'HEAD', 'POST'])
    async def relay(request: Request, route: str):
        endpoint = '/' + route
        is_notification = endpoint.casefold() in NOTIFY_PATHS
        connection_headers = {name.strip().casefold() for name in request.headers.get('connection', '').split(',')}
        excluded = HOP_BY_HOP_HEADERS | connection_headers | {'content-length', 'content-encoding'}
        headers = {name: value for name, value in request.headers.items() if name not in excluded}
        # The path is always relative to the fixed NovaEmby upstream.
        if endpoint.startswith('//') or (request.method == 'POST' and not is_notification):
            raise HTTPException(405, 'Only library notifications can write through this endpoint')

        body = None
        converted = unresolved = 0
        try:
            if request.method == 'POST':
                raw = bytearray()
                async for chunk in request.stream():
                    if len(raw) + len(chunk) > MAX_NOTICE_BYTES:
                        raise HTTPException(413, 'Library notification is too large')
                    raw.extend(chunk)
                try:
                    body = json.loads(raw)
                except (UnicodeError, ValueError):
                    raise HTTPException(400, 'Invalid library notification JSON') from None
                key = 'Updates' if isinstance(body, dict) and 'Updates' in body else 'updates'
                updates = body.get(key) if isinstance(body, dict) else None
                if not isinstance(updates, list) or not all(isinstance(item, dict) for item in updates):
                    raise HTTPException(400, 'Library notification requires Updates')
                if any(isinstance(p, str) and tv_root(p.rstrip('/')) for p in (
                    item.get('Path', item.get('path')) for item in updates
                )):
                    auth = {name: value for name, value in headers.items() if name in AUTH_HEADERS}
                    token = headers.get('x-mediabrowser-token') or request.query_params.get('api_key')
                    if token:
                        auth.setdefault('x-emby-token', token)
                    libraries = await app.state.client.get('/api/v1/admin/libraries', headers=auth)
                    if libraries.status_code in (401, 403):
                        raise HTTPException(libraries.status_code, 'NovaEmby rejected the refresh credentials')
                    if not libraries.is_success:
                        raise HTTPException(502, 'NovaEmby libraries could not be verified')
                    library_roots = {
                        root for lib in libraries.json()['items'] if lib.get('type') == 'tvshows'
                        for root in lib.get('paths', []) if isinstance(root, str)
                    }
                    allowed = {name for name in TV_ROOTS.values() if f'/series-index/{name}' in library_roots}
                    ready, converted, unresolved = await asyncio.to_thread(
                        resolve_updates, updates, media, index, managed, allowed)
                    body[key] = ready
                    if not ready and unresolved:
                        raise HTTPException(422, 'TV paths do not correspond to an indexed series')

            params = request.query_params.multi_items()
            response = await app.state.client.request(request.method, endpoint, params=params, headers=headers, json=body)
        except (httpx.HTTPError, AttributeError, KeyError, TypeError, ValueError):
            raise HTTPException(502, 'NovaEmby refresh request could not be completed') from None

        if request.method == 'POST':
            log.info('NovaEmby notification: status=%d tv=%d unresolved=%d', response.status_code, converted, unresolved)
        if unresolved and response.is_success:
            raise HTTPException(422, f'{unresolved} TV refresh path(s) could not be resolved')
        return Response(response.content, response.status_code, media_type=response.headers.get('content-type'))

    return app


if __name__ == '__main__':
    import uvicorn

    logging.basicConfig(level=logging.INFO)
    logging.getLogger('httpx').setLevel(logging.WARNING)
    uvicorn.run(create_app(os.environ['NOVA_UPSTREAM']), host='0.0.0.0', port=8080, access_log=False)
