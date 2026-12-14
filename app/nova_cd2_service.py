"""Managed gRPC-Web adapter & direct-link cache service for NovaEmby's Guangya CD2 playback."""

import asyncio
from contextlib import nullcontext
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import chain
import logging
import sqlite3
import struct
from threading import Lock, Thread
from typing import Literal
import time
from urllib.parse import urlsplit

from google.protobuf.message import DecodeError
import httpx
from pydantic import BaseModel, Field

from . import cd2_pb2 as wire
from .cd2 import cd2_address


RPC = '/clouddrive.CloudDriveFileSrv/'
METHODS = frozenset(('FindFileByPath', 'GetSubFiles', 'GetDownloadUrlPath'))
SOURCE_ROOTS = ('/光鸭云盘/Media/', '/光鸭云盘/test-end/')
GRPC_WEB = frozenset(('application/grpc-web+proto', 'application/grpc-web'))
FRAME = struct.Struct('!BI')
MAX_MESSAGE_BYTES = 64 * 1024
FORWARD_HEADERS = ('Authorization', 'Content-Type', 'Accept', 'User-Agent', 'X-Grpc-Web', 'X-User-Agent',
                   'Grpc-Timeout', 'Grpc-Accept-Encoding')
REPLY_HEADERS = ('Content-Type', 'Grpc-Status', 'Grpc-Message', 'Grpc-Status-Details-Bin', 'Grpc-Encoding',
                 'Grpc-Accept-Encoding', 'WWW-Authenticate')
LINK_LOCKS = tuple(Lock() for _ in range(64))
log = logging.getLogger(__name__)


def normalize_source_roots(roots):
    cleaned = []
    for raw in roots or ():
        if not isinstance(raw, str):
            continue
        val = raw.strip()
        if not val:
            continue
        if any(ord(c) < 32 or c == '\\' for c in val):
            raise ValueError(f'光鸭缓存前缀包含无效字符：{val}')
        parts = [part for part in val.split('/') if part]
        if not parts or any(part in ('.', '..') for part in parts):
            raise ValueError(f'光鸭缓存前缀格式无效：{val}')
        norm = '/' + '/'.join(parts) + '/'
        if norm not in cleaned:
            cleaned.append(norm)
    return tuple(cleaned)


def data_frame(body):
    if len(body) < FRAME.size:
        return None
    flag, size = FRAME.unpack_from(body)
    end = FRAME.size + size
    if flag != 0 or end > len(body):
        return None
    return body[FRAME.size:end], body[end:]


def archive_path(body, source_roots=SOURCE_ROOTS):
    parts = data_frame(body)
    if not parts or parts[1]:
        return None
    try:
        request = wire.GetDownloadUrlPathRequest.FromString(parts[0])
    except DecodeError:
        return None
    path = request.path
    roots = tuple(source_roots) if source_roots is not None else SOURCE_ROOTS
    if (roots and request.get_direct_url and not request.preview and path.startswith(roots)
            and all(part and part not in ('.', '..') for part in path[1:].split('/'))
            and '\\' not in path):
        return path
    return None


def without_advisory_agent(body):
    parts = data_frame(body)
    if not parts:
        return body, None
    message, trailer = parts
    if trailer:
        if len(trailer) < FRAME.size:
            return body, None
        flag, length = FRAME.unpack_from(trailer)
        if flag != 0x80 or len(trailer) != FRAME.size + length:
            return body, None
        status = (line.split(b':', 1)[1].strip() for line in trailer[FRAME.size:].lower().splitlines()
                  if line.startswith(b'grpc-status:'))
        if next(status, b'') != b'0':
            return body, None
    try:
        reply = wire.DownloadUrlPathInfo.FromString(message)
        url = urlsplit(reply.directUrl)
        host = url.hostname or ''
        allowed = (url.scheme == 'https' and url.port in (None, 443) and not url.username and not url.password
                   and not url.fragment and host.endswith('.guangyacdn.com')
                   and not any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in reply.directUrl))
    except (DecodeError, ValueError):
        return body, None
    if not allowed or reply.additionalHeaders:
        return body, None
    if not reply.userAgent:
        return body, host
    reply.ClearField('userAgent')
    message = reply.SerializeToString()
    return FRAME.pack(0, len(message)) + message + trailer, host


def adapt_stream(blocks):
    prefix = bytearray()
    for block in blocks:
        prefix.extend(block)
        if len(prefix) > MAX_MESSAGE_BYTES:
            return chain((bytes(prefix),), blocks), None
    body, host = without_advisory_agent(bytes(prefix))
    if host:
        log.info('Passed Guangya HTTPS direct link to NovaEmby host=%s', host)
    return (body,), host


def is_sample_probe(path, byte_range):
    if byte_range != 'bytes=0-0' or not path.startswith('/') or path.startswith('//'):
        return False
    try:
        url = urlsplit(path)
        return bool(url.query and not (url.scheme or url.netloc or url.fragment))
    except ValueError:
        return False


class CompatHandler(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def _upstream(self):
        return getattr(self.server, 'upstream', '')

    def _source_roots(self):
        return getattr(self.server, 'source_roots', SOURCE_ROOTS)

    def do_GET(self):
        if is_sample_probe(self.path, self.headers.get('Range')):
            upstream = self._upstream()
            if not upstream:
                self.send_error(503)
                return
            self.send_response(307)
            self.send_header('Location', upstream + self.path)
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        if self.path != '/healthz':
            self.send_error(404)
            return
        self.send_response(200)
        self.send_header('Content-Length', '3')
        self.end_headers()
        self.wfile.write(b'ok\n')

    def send_cached(self, body):
        self.send_response(200)
        self.send_header('Content-Type', 'application/grpc-web+proto')
        self.send_header('Grpc-Status', '0')
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Connection', 'close')
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        method = self.path.removeprefix(RPC)
        if not self.path.startswith(RPC) or method not in METHODS:
            self.send_error(404)
            return
        media_type = self.headers.get('Content-Type', '').split(';', 1)[0].strip().lower()
        if media_type not in GRPC_WEB:
            self.send_error(415)
            return
        authorization = self.headers.get('Authorization', '').split()
        if len(authorization) != 2 or authorization[0].lower() != 'bearer':
            self.send_error(401)
            return
        try:
            size = int(self.headers.get('Content-Length', ''))
        except ValueError:
            self.send_error(411)
            return
        if not 0 < size <= MAX_MESSAGE_BYTES:
            self.send_error(413)
            return
        upstream = self._upstream()
        self.connection.settimeout(15)
        started = False
        try:
            body = self.rfile.read(size)
            if len(body) != size:
                self.send_error(400)
                return
            headers = {key: self.headers[key] for key in FORWARD_HEADERS if key in self.headers}
            headers['Accept-Encoding'] = 'identity'
            private = getattr(self.server, 'playback_only', False)
            # Private requests are scoped in PlaybackLinks.resolve against the current roots.
            path = archive_path(body, self._source_roots()) if not private and method == 'GetDownloadUrlPath' else None
            playback = getattr(self.server, 'playback', None)
            if private or (path and playback is not None):
                if method != 'GetDownloadUrlPath':
                    self.send_error(404)
                    return
                status, reply_headers, reply = playback.from_thread(body, headers)
                self.send_response(status)
                if not private or status != 200 or self.close_connection:
                    self.send_header('Connection', 'close')
                self.send_header('Content-Length', str(len(reply)))
                for k in REPLY_HEADERS:
                    if k in reply_headers:
                        self.send_header(k, reply_headers[k])
                self.end_headers()
                self.wfile.write(reply)
                return
            if not upstream:
                self.send_error(503)
                return
            if path:
                headers['Grpc-Accept-Encoding'] = 'identity'
            cache = getattr(self.server, 'link_cache', None) if path else None
            key = (hashlib.sha256(f'{upstream}\0{authorization[1]}\0'.encode() + body).hexdigest()
                   if cache else None)
            lock = LINK_LOCKS[int(key[:2], 16) % len(LINK_LOCKS)] if key else nullcontext()
            with lock:
                generation = None
                ua = self.headers.get('User-Agent', '')
                if cache:
                    try:
                        cached, generation = cache.lookup(key, time.time())
                    except sqlite3.Error as error:
                        log.warning('Guangya direct link cache lookup failed (%s)', type(error).__name__)
                    else:
                        if cached:
                            try:
                                cache.record_event(path, time.time(), cached=True, user_agent=ua)
                            except sqlite3.Error as error:
                                log.warning('Guangya direct link audit write failed (%s)', type(error).__name__)
                            log.info('Reused cached Guangya direct link')
                            started = True
                            self.send_cached(cached)
                            return
                if playback is not None and not playback.admit_proxy(method, body):
                    self.send_error(503)
                    return
                if method == 'GetDownloadUrlPath':
                    log.info('NovaEmby requested a CloudDrive2 URL guangya_archive=%s', bool(path))
                with self.server.client.stream('POST', upstream + self.path,
                                           headers=headers, content=body) as response:
                    blocks = response.iter_bytes(chunk_size=16 * 1024)
                    reply_type = response.headers.get('Content-Type', '').split(';', 1)[0].strip().lower()
                    if (path and response.status_code == 200 and reply_type in GRPC_WEB
                            and response.headers.get('Grpc-Status', '0') == '0'):
                        blocks, host = adapt_stream(blocks)
                        if host and generation is not None:
                            now = time.time()
                            try:
                                cache.save(key, path, blocks[0], generation, now)
                                cache.record_event(path, now, cached=False, user_agent=ua)
                            except sqlite3.Error as error:
                                log.warning('Guangya direct link cache write failed (%s)', type(error).__name__)
                    started = True
                    self.send_response(response.status_code)
                    self.send_header('Connection', 'close')
                    if isinstance(blocks, tuple):
                        self.send_header('Content-Length', str(len(blocks[0])))
                    for header in REPLY_HEADERS:
                        if header in response.headers:
                            self.send_header(header, response.headers[header])
                    self.end_headers()
                    for block in blocks:
                        self.wfile.write(block)
        except httpx.HTTPError as error:
            log.warning('CloudDrive2 %s failed (%s)', method, type(error).__name__)
            if not started:
                self.send_error(502)
        except (BrokenPipeError, ConnectionResetError, TimeoutError):
            self.close_connection = True


class _ReusableThreadingHTTPServer(ThreadingHTTPServer):
    allow_reuse_address = True
    daemon_threads = True


class NovaCD2CompatSettings(BaseModel):
    enabled: bool = Field(default=False, strict=True)
    listen_host: str = Field(default='0.0.0.0', max_length=255)
    listen_port: int = Field(default=19799, ge=1024, le=65535, strict=True)
    upstream_cd2_url: str = Field(default='', max_length=2048)
    auto_sync_organizer_archives: bool = Field(default=True, strict=True)
    source_roots: list[str] = Field(default_factory=list, max_length=50)
    link_provider: Literal['cd2', 'native'] = 'cd2'
    prefetch_next: bool = Field(default=False, strict=True)
    native_client_token: str = Field(default='', max_length=8192, repr=False)
    reset_native_token: bool = Field(default=False, strict=True)


class NovaCD2CompatService:
    def __init__(self, store, organizer, link_cache, dataplane=None, *, cloud=None):
        self.store = store
        self.organizer = organizer
        self.link_cache = link_cache
        self.dataplane = dataplane
        self.playback = None
        if cloud is not None:
            from .playback import PlaybackLinks
            self.playback = PlaybackLinks(self, cloud)
        self._lock = Lock()
        self._server = None
        self._thread = None
        self._client = None
        self._bound = None
        self._config_ver = 1
        self._dp_running = None
        self._dp_instance_id = None
        self._dp_bound_target = None
        self._dp_applied_ver = 0
        self.error = ''

    def config(self):
        defaults = NovaCD2CompatSettings().model_dump(exclude={'native_client_token', 'reset_native_token'})
        saved = self.store.get('nova_cd2_compat', {})
        if not isinstance(saved, dict):
            saved = {}
        return {**defaults, **saved}

    def effective_upstream(self, config=None):
        cfg = config if config is not None else self.config()
        explicit = (cfg.get('upstream_cd2_url') or '').strip()
        if explicit:
            return explicit
        for profile in self.organizer.profiles():
            cfg_p = self.organizer.config(profile['id'])
            addr = (cfg_p.get('cd2_url') or '').strip()
            if addr:
                return addr
        return ''

    def effective_source_roots(self, config=None):
        cfg = config if config is not None else self.config()
        roots = []
        if cfg.get('auto_sync_organizer_archives', True):
            for profile in self.organizer.profiles():
                archive = (profile.get('archive') or '').strip()
                if archive:
                    roots.append(archive)
        roots.extend(cfg.get('source_roots') or [])
        normalized = normalize_source_roots(roots)
        if normalized:
            return normalized
        return normalize_source_roots([self.store.guangya_mount()])

    def validate(self, settings: NovaCD2CompatSettings):
        cfg = settings.model_dump(exclude={'native_client_token', 'reset_native_token'})
        previous = self.config()
        token = settings.native_client_token.strip()
        if token:
            cfg['_native_digest'] = hashlib.sha256(token.encode()).hexdigest()
        elif not settings.reset_native_token and previous.get('_native_digest'):
            cfg['_native_digest'] = previous['_native_digest']
        if cfg['link_provider'] == 'native' and cfg['enabled']:
            if not self.store.get('cloud_token') or not self.store.get('cloud_cache_owner'):
                raise ValueError('请先在光鸭云盘页面登录，再启用原生取链')
            cfg['_native_owner'] = self.store.get('cloud_cache_owner')
        host = cfg['listen_host'].strip() or '0.0.0.0'
        if any(c.isspace() or ord(c) < 32 for c in host):
            raise ValueError('监听地址格式无效')
        cfg['listen_host'] = host
        upstream = cfg['upstream_cd2_url'].strip()
        cfg['upstream_cd2_url'] = cd2_address(upstream) if upstream else ''
        cfg['source_roots'] = list(normalize_source_roots(cfg['source_roots']))
        native_only = cfg['link_provider'] == 'native' and cfg.get('_native_digest') and self.playback
        if cfg['enabled'] and not self.effective_upstream(cfg) and not native_only:
            raise ValueError('请填写上游 CD2 地址，或先在自动整理方案中配置 CD2 地址')
        return cfg

    def save(self, settings: NovaCD2CompatSettings):
        cfg = self.validate(settings)
        self.store.set('nova_cd2_compat', cfg)
        if self.playback:
            self.playback.cancel_prefetch()
        self._config_ver += 1
        self.apply(cfg, config_ver=self._config_ver)
        return self.status()

    def _target_bind(self, cfg):
        return (cfg.get('listen_host') or '0.0.0.0', int(cfg.get('listen_port') or 19799))

    def _build_dataplane_payload(self, cfg, *, config_ver=None):
        host, port = self._target_bind(cfg)
        return {
            'enabled': bool(cfg.get('enabled')),
            'listen_host': host,
            'listen_port': port,
            'upstream_cd2_url': self.effective_upstream(cfg),
            'managed_link_port': self.playback.port if self.playback and cfg.get('enabled') else 0,
            'source_roots': list(self.effective_source_roots(cfg)),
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
            st = self.dataplane.post('/control/cd2-compat', payload)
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

    async def aapply(self, config=None, *, config_ver=None):
        cfg = config if config is not None else self.config()
        ver = self._config_ver if config_ver is None else config_ver
        if self.dataplane is not None and self.dataplane.active:
            if ver < self._config_ver:
                return
            with self._lock:
                self._stop_locked()
            inst = getattr(self.dataplane, 'instance_id', 0)
            target = self._prepare_target_transition(cfg)
            payload = self._build_dataplane_payload(cfg, config_ver=ver)
            try:
                st = await asyncio.to_thread(self.dataplane.post, '/control/cd2-compat', payload)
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
        self.apply(cfg, config_ver=ver)

    async def asave(self, settings: NovaCD2CompatSettings):
        cfg = self.validate(settings)
        self.store.set('nova_cd2_compat', cfg)
        if self.playback:
            self.playback.cancel_prefetch()
        self._config_ver += 1
        ver = self._config_ver
        await self.aapply(cfg, config_ver=ver)
        return await self.astatus()

    def refresh_runtime(self):
        self._config_ver += 1
        ver = self._config_ver
        with self._lock:
            if self.dataplane is not None and self.dataplane.active:
                self._push_dataplane(self.config(), config_ver=ver)
                return
            if self._server is not None:
                cfg = self.config()
                self._server.upstream = self.effective_upstream(cfg)
                self._server.source_roots = self.effective_source_roots(cfg)

    async def arefresh_runtime(self):
        self._config_ver += 1
        ver = self._config_ver
        if self.dataplane is not None and self.dataplane.active:
            await self.aapply(self.config(), config_ver=ver)
            return
        with self._lock:
            if self._server is not None:
                cfg = self.config()
                self._server.upstream = self.effective_upstream(cfg)
                self._server.source_roots = self.effective_source_roots(cfg)

    def apply(self, config=None, *, config_ver=None):
        cfg = config if config is not None else self.config()
        ver = self._config_ver if config_ver is None else config_ver
        with self._lock:
            if self.dataplane is not None and self.dataplane.active:
                self._stop_locked()
                self._push_dataplane(cfg, config_ver=ver)
                return
            if not cfg.get('enabled'):
                self._stop_locked()
                self.error = ''
                return
            upstream = self.effective_upstream(cfg)
            roots = self.effective_source_roots(cfg)
            target_bind = (cfg['listen_host'], int(cfg['listen_port']))
            if self._server is not None and self._bound == target_bind:
                self._server.upstream = upstream
                self._server.source_roots = roots
                self._server.link_cache = self.link_cache
                self._server.playback = self.playback
                self.error = ''
                return
            self._stop_locked()
            try:
                client = httpx.Client(trust_env=False, follow_redirects=False, timeout=httpx.Timeout(14, connect=4))
                server = _ReusableThreadingHTTPServer(target_bind, CompatHandler)
                server.upstream = upstream
                server.source_roots = roots
                server.client = client
                server.link_cache = self.link_cache
                server.playback = self.playback
                thread = Thread(target=server.serve_forever, name='nova-cd2-compat', daemon=True)
                thread.start()
                self._client = client
                self._server = server
                self._thread = thread
                self._bound = (server.server_address[0], server.server_address[1])
                self.error = ''
                log.info('Started built-in NovaEmby CD2 compat service on %s:%s', *self._bound)
            except OSError as exc:
                self.error = f'端口 {target_bind[0]}:{target_bind[1]} 启动失败：{exc.strerror or exc}'
                log.warning('Failed to start built-in NovaEmby CD2 compat service: %s', exc)
                self._stop_locked()

    def _stop_locked(self):
        server, thread, client = self._server, self._thread, self._client
        self._server = self._thread = self._client = self._bound = None
        if server is not None:
            try:
                server.shutdown()
            except Exception:
                pass
            try:
                server.server_close()
            except Exception:
                pass
        if thread is not None and thread.is_alive():
            thread.join(timeout=3)
        if client is not None:
            try:
                client.close()
            except Exception:
                pass

    def stop(self):
        with self._lock:
            self._stop_locked()

    def _format_status(self, cfg, *, remote=None):
        cfg = {**{k: v for k, v in cfg.items() if not k.startswith('_')},
               'native_token_saved': bool(cfg.get('_native_digest')),
               'native_account_changed': bool(cfg.get('_native_owner') and
                                              cfg['_native_owner'] != self.store.get('cloud_cache_owner'))}
        effective_upstream = self.effective_upstream(cfg)
        effective_roots = list(self.effective_source_roots(cfg))
        if remote is not None:
            return {
                **cfg,
                'engine': 'go',
                'running': bool(remote.get('running')),
                'bound_host': remote.get('bound_host', ''),
                'bound_port': int(remote.get('bound_port') or 0),
                'effective_upstream': effective_upstream,
                'effective_source_roots': effective_roots,
                'error': remote.get('error') or self.error,
            }
        running = bool(self._server is not None and self._thread is not None and self._thread.is_alive())
        return {
            **cfg,
            'engine': 'python',
            'running': running,
            'bound_host': self._bound[0] if self._bound else '',
            'bound_port': self._bound[1] if self._bound else 0,
            'effective_upstream': effective_upstream,
            'effective_source_roots': effective_roots,
            'error': self.error,
        }

    def status(self):
        cfg = self.config()
        if self.dataplane is not None and self.dataplane.active:
            try:
                remote = self.dataplane.get('/control/status').get('cd2_compat') or {}
                return self._format_status(cfg, remote=remote)
            except Exception as exc:
                self.error = f'Go 数据面通信失败：{exc}'
        return self._format_status(cfg)

    async def astatus(self):
        cfg = self.config()
        if self.dataplane is not None and self.dataplane.active:
            try:
                data = await asyncio.to_thread(self.dataplane.get, '/control/status')
                remote = data.get('cd2_compat') or {}
                return self._format_status(cfg, remote=remote)
            except Exception as exc:
                self.error = f'Go 数据面通信失败：{exc}'
        return self._format_status(cfg)
