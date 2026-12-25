"""Managed playback only. Cloud OAuth and the STRM index stay on the app loop."""
import asyncio
import hashlib
import hmac
import json
import logging
from pathlib import Path, PurePosixPath
import re
import secrets
import sqlite3
from threading import Thread
import time
from typing import NamedTuple
from urllib.parse import parse_qs, urlsplit

import httpx
from google.protobuf.message import DecodeError

from . import cd2_pb2 as wire
from .attachment_layout import HEAD, SPAN_LIMIT
from .cd2 import CD2, DriveError, cd2_address, cd2_read_lane, guangya_request_queue, wait_guangya_send
from .cd2_link_cache import LINK_CACHE_SECONDS
from .cloud import CloudError
from .nova_cd2_service import (
    CompatHandler, FRAME, GRPC_WEB, MAX_MESSAGE_BYTES, RPC, _ReusableThreadingHTTPServer,
    archive_path, data_frame, without_advisory_agent,
)
from .organizer import VIDEO_EXTENSIONS
from .playback_probes import ROUTER_EVENTS
from .playback_ranges import ByteSpan, ProbeSource
from .playback_simulcast import Simulcast

log = logging.getLogger(__name__)
EPISODE = re.compile(r'(?<![a-z0-9])S(\d{1,3})E(\d{1,4})(?!\d|E\d|[-~]E?\d)', re.I)
TRAILER = b'grpc-status: 0\r\n'
MAX_TTL = 6 * 3600
PROBE_AFTER = 90
PREFETCH_RECHECKS = (1, 2, 4)
EXTERNAL_ID_SECONDS = 15
MAX_EXTERNAL_IDS = 256
PROXY_REQUESTS = {
    'FindFileByPath': wire.FindFileByPathRequest,
    'GetSubFiles': wire.ListSubFileRequest,
    'GetDownloadUrlPath': wire.GetDownloadUrlPathRequest,
}
DIRECT_HEADERS = {'Content-Type': 'application/grpc-web+proto', 'Grpc-Status': '0'}


class LinkError(Exception):
    def __init__(self, reason, status=502):
        self.reason = reason
        self.status = status


class ExternalSource(NamedTuple):
    """An authenticated extra root without a YaMM STRM plan."""
    owner: str
    upstream: str


def framed(message):
    buf = message.SerializeToString()
    return FRAME.pack(0, len(buf)) + buf


def link_ttl(url, now, duration=None):
    """Only explicit expiry or a provider-supplied lifetime is authoritative."""
    query = parse_qs(urlsplit(url).query)
    limits = []
    for k in ('Expires', 'expires', 'exp'):
        value = query.get(k, [''])[0]
        if value.isdecimal() and len(value) in (10, 13):
            limits.append(int(value) / (1000 if len(value) == 13 else 1) - now)
    if str(duration).isdecimal() and len(str(duration)) <= 10:
        issued = query.get('ts', [''])[0]
        start = min(now, int(issued)) if issued.isdecimal() and len(issued) == 10 else now
        limits.append(start + int(duration) - now)
    if not limits:
        return LINK_CACHE_SECONDS
    ttl = min(MAX_TTL, *limits)
    return max(0, ttl - min(60, max(2, ttl * .1)))


def checked_native_link(data):
    url = data.get('signedURL') or data.get('signedUrl') or data.get('downloadURL') or data.get('downloadUrl')
    if not isinstance(url, str) or not url or len(url.encode()) > MAX_MESSAGE_BYTES - 100:
        raise LinkError('光鸭未返回有效直链')
    reply = framed(wire.DownloadUrlPathInfo(directUrl=url)) + FRAME.pack(0x80, len(TRAILER)) + TRAILER
    if not without_advisory_agent(reply)[1]:
        raise LinkError('光鸭直链不符合 HTTPS CDN 规则')
    ttl = link_ttl(url, time.time(), data.get('urlDuration'))
    if not ttl:
        raise LinkError('光鸭签名已到期')
    return reply, ttl


def direct_url(reply):
    data = data_frame(reply)
    return wire.DownloadUrlPathInfo.FromString(data[0]).directUrl if data else ''


def episode_parts(path):
    name = PurePosixPath(path).name
    matches = list(EPISODE.finditer(name))
    if len(matches) != 1:
        return None
    m = matches[0]
    return name[:m.start()].casefold(), int(m[1]), int(m[2]), name[m.end():].casefold()


def next_episode(path, candidates):
    current = episode_parts(path)
    if not current:
        return None
    title, season, number, version = current
    matches = []
    for candidate in candidates:
        if candidate.rpartition('/')[0] != path.rpartition('/')[0]:
            continue
        parts = episode_parts(candidate)
        if parts and parts[:3] == (title, season, number + 1):
            matches.append((candidate, parts[3]))
    if len(matches) > 1:
        matches = [m for m in matches if m[1] == version]
    return matches[0][0] if len(matches) == 1 else None


def duration_seconds(item):
    try:
        data = json.loads(item['probe_result'] or '{}')
        ticks = data.get('ticks')
        if not ticks:
            root = Path(item['output'])
            rel = PurePosixPath(item['source']).relative_to(item['root'])
            file = root / rel.with_name(rel.stem + '-mediainfo.json')
            if file.resolve() != file or not file.is_file() or file.stat().st_size > 2_000_000:
                return 0
            ticks = json.loads(file.read_bytes())[0]['MediaSourceInfo']['RunTimeTicks']
        return int(ticks) // 10_000_000
    except (OSError, ValueError, TypeError, AttributeError, IndexError, KeyError, RuntimeError):
        return 0


class _PlaybackHandler(CompatHandler):
    """Only the local Go bridge uses persistent, length-delimited requests."""
    protocol_version = 'HTTP/1.1'
    disable_nagle_algorithm = True
    timeout = 15

    def _bad_request(self):
        # Send one complete response before closing with unread request bytes.
        # On Windows a separate HTML error body can be lost to a TCP reset.
        self.send_response(400)
        self.send_header('Content-Length', '0')
        self.send_header('Connection', 'close')
        self.end_headers()

    def do_POST(self):
        if 'Transfer-Encoding' in self.headers or len(self.headers.get_all('Content-Length', [])) != 1:
            self._bad_request()
            return
        if self.path.startswith('/internal/startup/'):
            action = self.path.removeprefix('/internal/startup/')
            if action == 'simulcast':
                self.startup_simulcast()
                return
            if action == 'probe':
                self.startup_probe()
                return
            if action == 'block' and self.headers['Content-Length'] == '0':
                self.startup_block()
                return
            if action == 'layout' and self.headers['Content-Length'] == '0':
                cache = self.server.playback.ranges
                signature = self.headers.get('X-YaMM-Signature', '')
                stored = (cache and not self.server.playback.closed and re.fullmatch(r'[0-9a-f]{64}', signature)
                          and cache.remember_layout(signature, self.headers.get('X-YaMM-Layout', ''),
                                                    self.headers.get('ETag', '')))
                self.send_response(204 if stored else 400)
                self.send_header('Content-Length', '0')
                self.end_headers()
                return
            if action not in ('idle', 'warm', 'stream') or self.headers['Content-Length'] != '0':
                self._bad_request()
                return
            allowed = self.server.playback.admit_startup(action)
            self.send_response(204 if allowed else 503)
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        if self.path.startswith('/internal/cd2-slot/'):
            # Loopback only. Keep streaming responses on Go and admit the
            # outbound request here alongside the native and organizer queues.
            method = self.path.removeprefix('/internal/cd2-slot/')
            length = self.headers['Content-Length']
            if (method not in PROXY_REQUESTS or len(length) > len(str(MAX_MESSAGE_BYTES))
                    or not length.isascii() or not length.isdecimal() or not 0 < int(length) <= MAX_MESSAGE_BYTES):
                self._bad_request()
                return
            body = self.rfile.read(int(length))
            if len(body) != int(length) or not self.server.playback.admit_proxy(method, body):
                self.send_error(503)
                return
            self.send_response(204)
            self.end_headers()
            return
        super().do_POST()

    def startup_simulcast(self):
        play = self.server.playback
        names = ('Probe', 'Event', 'Client', 'Item', 'Variant', 'Session', 'Signature')
        values = [self.headers.get_all('X-YaMM-' + n, []) for n in names]
        if self.headers['Content-Length'] != '0' or any(len(v) != 1 for v in values):
            self._bad_request()
            return
        token, event, client, item, variant, session, signature = (v[0] for v in values)
        stream = event == 'stream'
        if (play.closed or not token.isascii() or not hmac.compare_digest(token, play.probe_token)
                or event not in ('stream', 'playing', 'progress', 'stopped')
                or not re.fullmatch('[0-9]{1,20}', item) or not client or not (variant or session)
                or any(not re.fullmatch('[0-9a-f]{16}', v) for v in (client, variant, session) if v)
                or (stream and (not variant or not re.fullmatch('[0-9a-f]{64}', signature)))
                or (not stream and signature)):
            self._bad_request()
            return
        future = asyncio.run_coroutine_threadsafe(
            play.simulcast.request(event, client, item, variant, session, signature), play.loop)
        try:
            body = (future.result(timeout=12 if stream else .8) or '').encode('ascii')
        except Exception:
            future.cancel()
            body = b''
        self.send_response(200 if body else 204)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        self.end_headers()
        if body:
            self.wfile.write(body)

    def startup_probe(self):
        """Bounded, private handoff. Never forward a user's URL or credentials."""
        play = self.server.playback
        kind = self.headers.get('X-YaMM-Event')
        sig = self.headers.get('X-YaMM-Signature', '')
        length = self.headers.get('Content-Length', '')
        token = self.headers.get('X-YaMM-Probe', '')
        if (play.closed or not play.probes or not token.isascii() or not hmac.compare_digest(token, play.probe_token)
                or not re.fullmatch('[0-9a-f]{64}', sig) or kind not in ROUTER_EVENTS
                or not re.fullmatch('[0-9]{1,7}', length) or int(length) > SPAN_LIMIT):
            self.send_error(400)
            return
        bound = play.ranges.probe_binding(sig)
        if not bound:
            self.send_error(404)
            return
        size = bound.size
        data = self.rfile.read(int(length))
        head = self.headers.get('X-YaMM-Head', '0')
        spans = []
        # CD2 path-only redirects cannot by themselves attest to file bytes.
        if (bound.native and data and len(data) == int(length) and self.headers.get('X-YaMM-Size') == str(size)
                and re.fullmatch('[0-9]{1,6}', head) and 0 < int(head) <= min(HEAD, len(data))
                and len(data) <= size and len(data) - int(head) <= SPAN_LIMIT - HEAD):
            tag = self.headers.get('ETag', '')
            split = int(head)
            spans.append(ByteSpan(0, data[:split], tag))
            if split < len(data):
                spans.append(ByteSpan(size - len(data) + split, data[split:], tag))
        play.loop.call_soon_threadsafe(play.probes.offer, kind, bound.source, spans, sig)
        self.send_response(204)
        self.send_header('Content-Length', '0')
        self.end_headers()

    def startup_block(self):
        cache = self.server.playback.ranges
        signature = self.headers.get('X-YaMM-Signature', '')
        span = re.fullmatch(r'(\d{1,19})-(\d{1,19})', self.headers.get('X-YaMM-Range', ''))
        block = hint = None
        if cache and span and re.fullmatch(r'[0-9a-f]{64}', signature) and not self.server.playback.closed:
            start, end = map(int, span.groups())
            if (start == 0 and 'If-Match' not in self.headers and self.headers.get('X-YaMM-P2') == '1'
                    and (plan := cache.p2(signature))):
                # Private protocol. This is an overlay, not a Range of the signed file.
                self.send_response(200)
                self.send_header('Cache-Control', 'no-store')
                self.send_header('X-YaMM-P2', plan.header_value())
                self.send_header('Content-Length', str(len(plan.prefix)))
                self.end_headers()
                self.wfile.write(plan.prefix)
                return
            block = cache.read(signature, start, end-start+1, self.headers.get('If-Match', ''))
            if not block and start == 0 and 'If-Match' not in self.headers:
                hint = cache.layout(signature)
        if not block:
            self.send_response(204)
            if hint:
                self.send_header('Cache-Control', 'no-store')
                self.send_header('X-YaMM-Layout', hint[0])
                if hint[1]:
                    self.send_header('ETag', hint[1])
            self.send_header('Content-Length', '0')
            self.end_headers()
            return
        data, total, tag = block
        self.send_response(206)
        self.send_header('Cache-Control', 'no-store')
        self.send_header('Content-Range', f'bytes {start}-{start+len(data)-1}/{total}')
        self.send_header('Content-Length', str(len(data)))
        if tag:
            self.send_header('ETag', tag)
        self.end_headers()
        self.wfile.write(data)


class _PlaybackServer(_ReusableThreadingHTTPServer):
    # Go can open several connections while the first request is still signing.
    # The default five-slot listen backlog can cost a TCP retry on loopback.
    request_queue_size = 32
    playback_only = True


class PlaybackLinks:
    def __init__(self, service, cloud):
        self.service, self.cloud = service, cloud
        self.path_error = ''
        self.store, self.cache = service.store, service.link_cache
        self.loop = asyncio.get_running_loop()
        self.http = httpx.AsyncClient(trust_env=False, follow_redirects=False, timeout=httpx.Timeout(12, connect=4))
        self.locks = [asyncio.Lock() for _ in range(128)]
        self.pending = {}
        self.last_activity = 0.0
        self.ranges = None
        self.probes = None
        self.probe_token = secrets.token_hex(32)
        self.simulcast = Simulcast(self)
        self.external_ids = {}
        self.external_checks = {}
        self.server = None
        self.port = 0
        self.closed = False
        if self.cache:
            self.cache.enable_reuse()
        if service.dataplane and service.dataplane.configured:
            # Go uses this loopback port for admission and authenticated link resolution.
            self.server = _PlaybackServer(('127.0.0.1', 0), _PlaybackHandler)
            self.server.playback = self
            self.port = self.server.server_port
            Thread(target=self.server.serve_forever, kwargs={'poll_interval': .1}, daemon=True).start()

    async def close(self):
        self.closed = True
        await self.simulcast.close()
        if self.server:
            await asyncio.to_thread(self.server.shutdown)
            self.server.server_close()
        pending = list(self.pending.values())
        self.cancel_prefetch()
        await asyncio.gather(*pending, return_exceptions=True)
        await self.http.aclose()
        if self.cache:
            await asyncio.to_thread(self.cache.close)

    def resolving(self):
        # pending includes next-episode timers that can sleep until near the
        # end of a film. Only an active link resolution holds a per-key lock.
        return any(lock.locked() for lock in self.locks)

    def probe_enabled(self, *, require_prefetch=False):
        config = self.service.config()
        return (not self.closed and config['enabled'] and (not require_prefetch or config.get('prefetch_next'))
                and self.service.is_dataplane_ready())

    def playback_busy(self, quiet):
        return time.monotonic() < self.last_activity + quiet or self.resolving()

    def probe_busy(self, quiet):
        return self.playback_busy(quiet) or self.cloud.busy()

    def cancel_prefetch(self):
        for task in self.pending.values():
            task.cancel()
        self.pending.clear()
        self.external_ids.clear()
        self.external_checks.clear()
        if self.probes:
            self.probes.cancel_next()
        if self.ranges:
            self.ranges.invalidate()

    def from_thread(self, body, headers):
        if self.closed:
            return 503, {}, b''
        task = asyncio.run_coroutine_threadsafe(self.resolve(body, headers), self.loop)
        try:
            return task.result(timeout=14)
        except Exception as exc:
            task.cancel()
            log.warning('Playback request interrupted (%s)', type(exc).__name__)
            return 503, {}, b''

    def admit_startup(self, action):
        if self.closed:
            return False
        future = asyncio.run_coroutine_threadsafe(self.startup_slot(action), self.loop)
        try:
            return future.result(timeout=4)
        except Exception:
            future.cancel()
            return False

    async def startup_slot(self, action):
        self.last_activity = time.monotonic()
        if self.closed or not self.service.config().get('enabled'):
            return False
        if action == 'idle':
            # A speculative HEAD still goes through NovaEmby authentication
            # and the normal signing limiter. Never reserve a second slot here.
            blocker = (self.cloud.detail_blocker()
                       or ('link_inflight' if self.resolving() else None)
                       or guangya_request_queue().detail_blocker())
            if blocker:
                log.info('Startup detail HEAD skipped: %s', blocker)
                return False
            return True
        try:
            async with asyncio.timeout(.45 if action == 'warm' else 3):
                await wait_guangya_send('prefetch' if action == 'warm' else 'playback')
            return True
        except (TimeoutError, DriveError):
            return False

    async def pace_proxy(self, method, body, *, prefetch=False):
        frame = data_frame(body)
        path = ''
        if frame and not frame[1]:
            try:
                path = PROXY_REQUESTS[method].FromString(frame[0]).path
            except DecodeError:
                pass
        # Unrecognised framing is conservatively charged, never sent for free.
        root = self.store.guangya_mount().rstrip('/')
        if (not path.startswith('/') or path.startswith('//') or '\\' in path
                or '..' in path.split('/') or path == root or path.startswith(root + '/')):
            if prefetch:
                async with asyncio.timeout(.45):
                    await wait_guangya_send('prefetch')
            else:
                await wait_guangya_send('playback' if method == 'GetDownloadUrlPath' else 'api')

    def admit_proxy(self, method, body):
        if self.closed:
            return False
        task = asyncio.run_coroutine_threadsafe(self.pace_proxy(method, body), self.loop)
        try:
            task.result(timeout=12)
            return True
        except Exception:
            task.cancel()
            return False

    def indexed(self, path):
        # The primary key (plan_id, source) avoids scanning the STRM library.
        rows = self.store.rows("""SELECT i.plan_id,i.source,i.fingerprint,i.probe_result,i.om_hash,
            json_extract(p.settings,'$.source') AS root,json_extract(p.settings,'$.output') AS output,
            coalesce(json_extract(p.settings,'$.profile_id'),1) AS profile_id
            FROM strm_plans p CROSS JOIN strm_items i
            WHERE i.plan_id=p.id AND i.source=? AND i.state='done'""", (path,))
        valid = [r for r in rows if r['root'] and path.startswith(r['root'].rstrip('/') + '/')]
        if not valid or len({(r['profile_id'], r['fingerprint']) for r in valid}) != 1:
            return None
        return valid[0]

    def external_video(self, config, path):
        # Never use a missing, removed or ambiguous YaMM entry as permission
        # to bypass the index, even if an extra prefix overlaps a plan.
        if not path.startswith(tuple(config.get('source_roots') or ())):
            return False
        if PurePosixPath(path).suffix.lower() not in VIDEO_EXTENSIONS:
            return False
        for profile in self.service.organizer.profiles():
            archive = (profile.get('archive') or '').rstrip('/')
            if archive and path.startswith(archive + '/'):
                return False
        return not self.store.rows("""SELECT 1 FROM strm_plans p
            WHERE instr(?,rtrim(json_extract(p.settings,'$.source'),'/') || '/')=1
            OR EXISTS (SELECT 1 FROM strm_items i WHERE i.plan_id=p.id AND i.source=?)
            LIMIT 1""", (path, path))

    def native_identity(self, config, path, token):
        owner = self.store.get('cloud_cache_owner')
        if not owner or owner != config.get('_native_owner') or not self.store.get('cloud_token'):
            raise LinkError('光鸭账号已变更，请重新确认取链设置', 403)
        item = self.indexed(path)
        if not item and not self.external_video(config, path):
            raise LinkError('缺少唯一的已生成 STRM 记录', 404)
        expected = config.get('_native_digest')
        if not expected:
            if not item:
                raise LinkError('额外目录需配置 NovaEmby 调用令牌', 403)
            profile = self.service.organizer.config(item['profile_id'])
            if not profile.get('cd2_token') or profile.get('cd2_url', '').rstrip('/') != self.service.effective_upstream(config).rstrip('/'):
                raise LinkError('请指定 NovaEmby 调用令牌', 403)
            expected = hashlib.sha256(profile['cd2_token'].encode()).hexdigest()
        if not hmac.compare_digest(hashlib.sha256(token.encode()).hexdigest(), expected):
            raise LinkError('NovaEmby 调用令牌不匹配', 403)
        if not item:
            upstream = self.service.effective_upstream(config)
            if not upstream:
                raise LinkError('额外目录需配置 CD2 地址以查询文件 ID', 503)
            return ExternalSource(owner, upstream)
        try:
            file_id, size, _ = json.loads(item['fingerprint'])
            if not isinstance(file_id, str) or not file_id.isascii() or not file_id.isdigit() or int(size) <= 0:
                raise ValueError
        except (TypeError, ValueError):
            raise LinkError('STRM 文件 ID 无效', 404) from None
        return owner, file_id, item['fingerprint']

    async def external_identity(self, source, path, token, key, verify, *, prefetch=False):
        # Called under the request lock. Share a short burst of player requests
        # without persisting a synthetic STRM record or a plaintext credential.
        verify()
        cached = self.external_ids.get(key)
        if cached and cached[0] > time.monotonic():
            return cached[1]
        try:
            async with CD2(source.upstream, token, guangya_mount=self.store.guangya_mount()) as drive:
                with cd2_read_lane('prefetch' if prefetch else 'playback'):
                    row = await drive.unary('FindFileByPath', wire.FindFileByPathRequest(path=path),
                                            wire.CloudDriveFile, timeout=5, paths=(path,), before_send=verify)
        except DriveError as exc:
            if exc.grpc_code in ('UNAUTHENTICATED', 'PERMISSION_DENIED'):
                self.path_error = ('CD2 路径查询身份认证失败（UNAUTHENTICATED）'
                                         if exc.grpc_code == 'UNAUTHENTICATED' else
                                         'CD2 拒绝路径查询（PERMISSION_DENIED）')
                raise LinkError(self.path_error, 403) from None
            raise LinkError('CD2 查询额外目录文件 ID 失败', 502) from None
        verify()
        if row is None:
            raise LinkError('CD2 未找到额外目录中的视频', 404)
        if (row.fullPathName != path or row.name != PurePosixPath(path).name or row.isForbidden
                or row.isDirectory or row.fileType != wire.CloudDriveFile.File or row.size <= 0
                or not row.id.isascii() or not row.id.isdigit() or not row.id.strip('0')
                or row.CloudAPI.name.strip().casefold() not in ('光鸭云盘', 'guangyapan')):
            raise LinkError('CD2 返回的光鸭路径或文件身份不匹配', 409)
        self.path_error = ''
        modified = row.writeTime.ToJsonString() if row.HasField('writeTime') else ''
        identity = source.owner, row.id, json.dumps([row.id, row.size, modified])
        if len(self.external_ids) >= MAX_EXTERNAL_IDS:
            self.external_ids.pop(next(iter(self.external_ids)))
        self.external_ids[key] = time.monotonic() + EXTERNAL_ID_SECONDS, identity, CD2.entry(row, path).optical_hash
        return identity

    def bind_ranges(self, path, response, identity, external_hash):
        try:
            source = None
            if external_hash:
                size = json.loads(identity[2])[1]
                optical_hash = external_hash
            else:
                item = self.indexed(path)
                if not item or not item['om_hash'] or (identity and identity[2] != item['fingerprint']):
                    return
                size = json.loads(item['fingerprint'])[1]
                optical_hash = json.loads(item['om_hash'])
                source = ProbeSource.from_item(item)
            self.ranges.bind(direct_url(response[2]), optical_hash, size, native=identity is not None, source=source)
        except (TypeError, ValueError, IndexError, DecodeError, sqlite3.Error):
            pass  # Optional local cache must never block a verified link.

    async def probe_link(self, drive, entry):
        """Only fresh CD2 entries on the bound mount may use the local signer."""
        cfg = self.service.config()
        owner = cfg.get('_native_owner')
        if (self.closed or not cfg.get('enabled') or cfg.get('link_provider') != 'native'
                or not owner or owner != self.store.get('cloud_cache_owner')
                or not entry.optical_hash or not entry.id.isascii() or not entry.id.isdigit()
                or not entry.path.startswith(self.store.guangya_mount().rstrip('/') + '/')
                or not self.service.effective_upstream(cfg)
                or drive.address != cd2_address(self.service.effective_upstream(cfg))):
            return None

        def check():
            if (self.closed or self.service.config() != cfg or self.store.get('cloud_cache_owner') != owner
                    or self.resolving()):
                raise LinkError('后台取链已让路或绑定已变化')

        try:
            check()
            response, _ = await self.native_fetch((owner, entry.id, entry.fingerprint), check, False, probe=True)
            if self.service.config() != cfg or self.store.get('cloud_cache_owner') != owner:
                return None
            return wire.DownloadUrlPathInfo(directUrl=direct_url(response[2]))
        except (CloudError, LinkError, httpx.HTTPError, TimeoutError, DriveError, ValueError) as exc:
            log.info('OneMedia native link unavailable (%s), trying CD2', type(exc).__name__)
            return None

    async def replica_url(self, owner, replica, verify):
        response, ttl = await self.native_fetch((owner, replica, None), verify, False)
        return direct_url(response[2]), ttl

    async def native_fetch(self, identity, before_send, prefetch, *, probe=False):
        owner, file_id, _ = identity
        options = {'probe': True} if probe else {}
        data = await self.cloud.download_link(file_id, owner, before_send, prefetch, **options)
        reply, ttl = checked_native_link(data)
        return (200, DIRECT_HEADERS, reply), ttl

    async def cd2_fetch(self, upstream, body, headers, *, prefetch=False):
        headers = {**headers, 'Accept-Encoding': 'identity', 'Grpc-Accept-Encoding': 'identity'}
        await self.pace_proxy('GetDownloadUrlPath', body, prefetch=prefetch)
        async with self.http.stream('POST', upstream.rstrip('/') + RPC + 'GetDownloadUrlPath',
                                    headers=headers, content=body) as resp:
            raw = bytearray()
            async for data in resp.aiter_bytes():
                raw.extend(data)
                if len(raw) > MAX_MESSAGE_BYTES:
                    raise LinkError('CD2 取链响应过大')
            reply = bytes(raw)
            typ = resp.headers.get('Content-Type', '').split(';')[0].lower().strip()
            ttl = 0
            if resp.status_code == 200 and typ in GRPC_WEB and resp.headers.get('Grpc-Status', '0') == '0':
                reply, host = without_advisory_agent(reply)
                if host:
                    ttl = link_ttl(direct_url(reply), time.time())
                    if not ttl:
                        raise LinkError('CD2 返回的直链签名已到期')
            return (resp.status_code, resp.headers, reply), ttl

    async def stale(self, row):
        if time.time() - row['last_used'] < PROBE_AFTER:
            return False
        try:
            reply, host = without_advisory_agent(row['response'])
            if not host:
                return True
            # After a 302 the player talks to the CDN directly. On later reuse
            # check one byte, never follow a redirect or read a full media body.
            await wait_guangya_send('playback')
            async with self.http.stream('GET', direct_url(reply), headers={'Range': 'bytes=0-0'},
                                        timeout=2) as resp:
                return resp.status_code in (401, 403, 404, 410)
        except (httpx.HTTPError, DriveError):
            return False

    async def wait_prefetch_slot(self):
        # Do not enqueue a speculative request behind real work or wait out a
        # provider cooldown. Only recheck readiness locally.
        if self.cloud.signing_ready_at > time.monotonic() + sum(PREFETCH_RECHECKS):
            return False
        for delay in PREFETCH_RECHECKS:
            if not self.cloud.busy():
                return True
            await asyncio.sleep(delay)
        return not self.cloud.busy()

    async def cached_link(self, key, row, path, provider, user_agent, start):
        if await self.stale(row):
            await asyncio.to_thread(self.cache.discard, key, row['created'])
            return 'stale'
        used = await asyncio.to_thread(self.cache.attempt, path, provider, False, 'hit',
                                       round(1000 * (time.monotonic() - start)), '', user_agent,
                                       hit=(key, row['created']))
        return 'hit' if used else 'miss'

    async def resolve(self, body, headers, *, prefetch=False, expected_generation=None, expected_file=None):
        self.last_activity = time.monotonic()
        cfg = self.service.config()
        path = archive_path(body, self.service.effective_source_roots(cfg))
        if not cfg['enabled'] or not path:
            return 403, {}, b''
        auth = headers.get('Authorization', '').split()
        if len(auth) != 2 or auth[0].lower() != 'bearer':
            return 401, {}, b''
        token = auth[1]
        guangya = path.startswith(self.store.guangya_mount().rstrip('/') + '/')
        native = cfg['link_provider'] == 'native' and guangya
        provider = 'native' if native else 'cd2'
        start = time.monotonic()
        user_agent = headers.get('User-Agent', '')
        result, reason = 'error', ''
        try:
            async with asyncio.timeout(13):
                proof = self.native_identity(cfg, path, token) if native else None
                version = self.service._config_ver
                upstream = self.service.effective_upstream(cfg)
                if not native and not upstream:
                    raise LinkError('未配置 CD2 地址', 503)
                # Different clients can serialize the same request fields in different orders.
                canonical = wire.GetDownloadUrlPathRequest.FromString(data_frame(body)[0]).SerializeToString()

                def request_key(identity):
                    scope = json.dumps([provider, upstream, identity, token], separators=(',', ':')).encode()
                    return hashlib.sha256(scope + b'\0' + canonical).hexdigest()

                def verify():
                    if version != self.service._config_ver or (native and self.native_identity(cfg, path, token) != proof):
                        raise LinkError('取链期间账号、文件或配置发生变化', 409)

                key = request_key(proof)
                async with self.locks[int(key[:2], 16) % len(self.locks)]:
                    identity = proof
                    external_hash = None
                    if isinstance(proof, ExternalSource):
                        if prefetch and (not expected_file or await asyncio.to_thread(self.cache.generation) != expected_generation):
                            result = 'skip'
                            return 409, {}, b''
                        identity = await self.external_identity(proof, path, token, key, verify, prefetch=prefetch)
                        external_hash = self.external_ids[key][2]
                        if prefetch and json.loads(identity[2]) != list(expected_file):
                            result = 'skip'
                            return 409, {}, b''
                        key = request_key(identity)
                    cache_state = 'miss'
                    row = None
                    if self.cache:
                        try:
                            row = await asyncio.to_thread(self.cache.peek, key, time.time())
                        except sqlite3.Error:
                            reason = '缓存不可用'
                    if prefetch and (not row or row['value'] != expected_generation):
                        result = 'skip'
                        return 409, {}, b''
                    if row and row['response']:
                        if prefetch:
                            result = 'skip'
                            self._offer_prefetched(path, expected_file)
                            return 200, {}, b''
                        try:
                            cache_state = await self.cached_link(key, row, path, provider, user_agent, start)
                        except sqlite3.Error:
                            reason = '缓存不可用'
                    if cache_state == 'hit':
                        result = 'hit'
                        response = (200, DIRECT_HEADERS, row['response'])
                    else:
                        if version != self.service._config_ver:
                            raise LinkError('配置已变更', 409)
                        if native:
                            if prefetch and (self.cloud.busy() or
                                             self.store.get('cloud_token')['expires_at'] < time.time() + 60):
                                result = 'skip'
                                return 409, {}, b''
                            if self.cloud.signing_ready_at > time.monotonic() + 13:
                                raise LinkError('光鸭接口退避中，请稍后重试', 503)

                            try:
                                response, ttl = await self.native_fetch(identity, verify, prefetch)
                            except CloudError as exc:
                                if not exc.login or prefetch or not upstream:
                                    raise
                                verify()
                                # Same caller and exact allowed path only. No native cache or P2 binding.
                                provider = 'cd2'
                                response, ttl = await self.cd2_fetch(upstream, body, headers)
                                verify()
                                if not ttl:
                                    raise LinkError('光鸭登录过期，CD2 回退未取得有效直链')
                                result, reason = 'fetch', '光鸭登录过期，已回退 CD2'
                                return response
                        else:
                            response, ttl = await self.cd2_fetch(upstream, body, headers, prefetch=prefetch)
                        if not ttl:
                            status = response[1].get('Grpc-Status', '0')
                            if response[0] == 200 and status == '0' and data_frame(response[2]):
                                result, reason = 'pass', 'CD2 响应原样转发，未缓存'
                            else:
                                reason = f'CD2 HTTP {response[0]}，未获得可用的光鸭直链'
                            return response
                        result = 'refresh' if cache_state == 'stale' else 'fetch'
                    verify()
                    if guangya and self.ranges and not prefetch:
                        self.bind_ranges(path, response, identity, external_hash)
                    if row and result != 'hit':
                        try:
                            await asyncio.to_thread(self.cache.save, key, path, response[2], row['value'], time.time(), ttl)
                        except sqlite3.Error:
                            reason = '缓存写入失败'
                    if prefetch:
                        self._offer_prefetched(path, expected_file)
                    elif guangya and cfg['prefetch_next'] and row and episode_parts(path):
                        external = isinstance(proof, ExternalSource) or (not native and self.external_video(cfg, path))
                        self.schedule(key, path, body, headers, native, version, row['value'],
                                      external=external, identity=identity)
                    return response
        except asyncio.CancelledError:
            result = 'skip'
            raise
        except LinkError as exc:
            result, reason = 'error', exc.reason
            return exc.status, {}, b''
        except (TimeoutError, httpx.TimeoutException):
            result, reason = 'error', '取链等待超时'
            return 504, {}, b''
        except CloudError as exc:
            result = 'error'
            reason = '光鸭登录过期' if exc.login else ('光鸭限流或服务繁忙' if exc.retryable else '光鸭接口拒绝请求')
            return 503 if exc.retryable else 502, {}, b''
        except Exception as exc:
            result, reason = 'error', '取链异常 ' + type(exc).__name__
            return 502, {}, b''
        finally:
            if self.cache and result not in ('skip', 'hit'):
                ms = round(1000 * (time.monotonic() - start))
                try:
                    await asyncio.to_thread(self.cache.attempt, path, provider, prefetch, result, ms, reason, user_agent)
                except sqlite3.Error:
                    log.warning('Unable to save link timing')

    def schedule(self, key, path, body, headers, native, version, generation, *, external=False, identity=None):
        if key in self.pending or len(self.pending) >= 32:
            return
        if external:
            stamp = key, version, generation
            if self.external_checks.get(stamp, 0) > time.monotonic():
                return
            work = self.prefetch_external(stamp, path, body, headers, native, identity)
        else:
            work = self.prefetch(path, body, headers, native, version, generation)
        task = asyncio.create_task(work)
        self.pending[key] = task
        task.add_done_callback(lambda done: self.pending.pop(key) if self.pending.get(key) is done else None)

    async def prefetch_external(self, stamp, path, body, headers, native, identity):
        _, version, generation = stamp
        token = headers['Authorization'].split()[1]
        try:
            await asyncio.sleep(3)
            if native and not await self.wait_prefetch_slot():
                return
            cfg = self.service.config()
            upstream = self.service.effective_upstream(cfg)

            def current():
                return (not self.closed and version == self.service._config_ver and cfg['prefetch_next']
                        and self.external_video(cfg, path)
                        and (not native or isinstance(self.native_identity(cfg, path, token), ExternalSource)))

            if (not upstream or await asyncio.to_thread(self.cache.generation) != generation or not current()
                    or (native and self.store.get('cloud_token')['expires_at'] < time.time() + 60)):
                return
            # One bounded, cache-friendly listing, shared across player seeks. Never
            # invent an STRM entry or sign a file ID taken from the listing alone.
            if len(self.external_checks) >= MAX_EXTERNAL_IDS:
                self.external_checks.pop(next(iter(self.external_checks)))
            self.external_checks[stamp] = time.monotonic() + 180
            async with asyncio.timeout(3), CD2(upstream, token, guangya_mount=self.store.guangya_mount()) as drive:
                with cd2_read_lane('prefetch'):
                    entries = await drive.children(path.rpartition('/')[0], limit=2000)
            videos = [e for e in entries if not e.directory and e.size > 0
                      and PurePosixPath(e.path).suffix.lower() in VIDEO_EXTENSIONS]
            playing = [e for e in videos if e.path == path]
            if len(playing) != 1 or (native and list(playing[0].fingerprint) != json.loads(identity[2])):
                return
            target = next_episode(path, (e.path for e in videos))
            if (not target or await asyncio.to_thread(self.cache.generation) != generation
                    or not current() or not self.external_video(cfg, target)):
                return
            candidate = next(e for e in videos if e.path == target)
            if candidate.id == playing[0].id or candidate.account != playing[0].account:
                return
            await self.prefetch_target(target, body, headers, generation, candidate.fingerprint)
        except Exception as exc:
            log.warning('External episode prefetch skipped (%s)', type(exc).__name__)

    def _offer_prefetched(self, target, fingerprint):
        # Only verified links and existing cache hits reach this point. An HTTP
        # 200 response from CD2 can still carry a failed gRPC status or trailer.
        if self.probes and fingerprint is None and (item := self.indexed(target)):
            self.probes.offer('next', ProbeSource.from_item(item))

    async def prefetch_target(self, target, body, headers, generation, fingerprint=None):
        request = wire.GetDownloadUrlPathRequest.FromString(data_frame(body)[0])
        request.path = target
        forward = {k: v for k, v in headers.items() if k.lower() != 'grpc-timeout'}
        await self.resolve(framed(request), forward, prefetch=True, expected_generation=generation,
                           expected_file=fingerprint)

    async def prefetch(self, path, body, headers, native, version, generation):
        try:
            item = self.indexed(path)
            if not item:
                return
            # CD2 does not supply a lifetime. Schedule its short-lived link near
            # the estimated end, using only existing local media information.
            duration = 0 if native else await asyncio.to_thread(duration_seconds, item)
            if not native and not 0 < duration <= 4 * 3600:
                return
            await asyncio.sleep(max(3, duration - 180))
            if native and not await self.wait_prefetch_slot():
                return
            current = self.indexed(path)
            # A successful media refresh does not change the source identity.
            if (version != self.service._config_ver or not current
                    or any(current[k] != v for k, v in item.items() if k != 'probe_result')):
                return
            parent = str(PurePosixPath(path).parent)
            rows = self.store.rows("""SELECT source FROM strm_items WHERE plan_id=?
                AND source>=? AND source<? AND state='done' LIMIT 2001""",
                (item['plan_id'], parent + '/', parent + '0'))
            if len(rows) > 2000:
                return
            target = next_episode(path, (r['source'] for r in rows))
            if not target:
                return
            await self.prefetch_target(target, body, headers, generation)
        except Exception as exc:
            log.warning('Episode prefetch skipped (%s)', type(exc).__name__)
