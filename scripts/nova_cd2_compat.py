"""Loopback gRPC-Web adapter for NovaEmby's Guangya CD2 playback."""

import argparse
from contextlib import nullcontext
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from itertools import chain
import logging
import sqlite3
import struct
from threading import Lock
import time
from urllib.parse import urlsplit

from google.protobuf.message import DecodeError
import httpx

from app import cd2_pb2 as wire
from app.cd2 import cd2_address
from app.cd2_link_cache import CD2LinkCache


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


def data_frame(body):
    if len(body) < FRAME.size:
        return None
    flag, size = FRAME.unpack_from(body)
    end = FRAME.size + size
    if flag != 0 or end > len(body):
        return None
    return body[FRAME.size:end], body[end:]


def archive_path(body):
    parts = data_frame(body)
    if not parts or parts[1]:
        return None
    try:
        request = wire.GetDownloadUrlPathRequest.FromString(parts[0])
    except DecodeError:
        return None
    path = request.path
    if (request.get_direct_url and not request.preview and path.startswith(SOURCE_ROOTS)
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

    def do_GET(self):
        if is_sample_probe(self.path, self.headers.get('Range')):
            # NovaEmby's sample verification reads one byte from CD2's signed local URL.
            self.send_response(307)
            self.send_header('Location', self.server.upstream + self.path)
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
        self.connection.settimeout(15)
        started = False
        try:
            body = self.rfile.read(size)
            if len(body) != size:
                self.send_error(400)
                return
            headers = {key: self.headers[key] for key in FORWARD_HEADERS if key in self.headers}
            headers['Accept-Encoding'] = 'identity'
            path = archive_path(body) if method == 'GetDownloadUrlPath' else None
            if path:
                # NovaEmby advertises gzip for gRPC messages. Request plain protobuf for this rewrite.
                headers['Grpc-Accept-Encoding'] = 'identity'
            cache = getattr(self.server, 'link_cache', None) if path else None
            key = (hashlib.sha256(f'{self.server.upstream}\0{authorization[1]}\0'.encode() + body).hexdigest()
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
                if method == 'GetDownloadUrlPath':
                    log.info('NovaEmby requested a CloudDrive2 URL guangya_archive=%s', bool(path))
                with self.server.client.stream('POST', self.server.upstream + self.path,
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('upstream', type=cd2_address)
    parser.add_argument('--cache-path')
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    cache = None
    if args.cache_path:
        try:
            cache = CD2LinkCache(args.cache_path)
        except (OSError, sqlite3.Error) as error:
            log.warning('Guangya direct link cache is unavailable (%s)', type(error).__name__)
    with httpx.Client(trust_env=False, follow_redirects=False, timeout=httpx.Timeout(14, connect=4)) as client:
        with ThreadingHTTPServer(('127.0.0.1', 19799), CompatHandler) as server:
            server.upstream = args.upstream
            server.client = client
            server.link_cache = cache
            server.serve_forever()


if __name__ == '__main__':
    main()
