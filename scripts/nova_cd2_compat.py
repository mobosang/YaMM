"""Loopback gRPC-Web adapter for NovaEmby's Guangya CD2 playback."""

import argparse
from http.server import ThreadingHTTPServer
import logging
import sqlite3

import httpx

from app.cd2 import cd2_address
from app.cd2_link_cache import CD2LinkCache
from app.nova_cd2_service import (
    CompatHandler,
    FORWARD_HEADERS,
    FRAME,
    GRPC_WEB,
    LINK_LOCKS,
    MAX_MESSAGE_BYTES,
    METHODS,
    REPLY_HEADERS,
    RPC,
    SOURCE_ROOTS,
    adapt_stream,
    archive_path,
    data_frame,
    is_sample_probe,
    normalize_source_roots,
    without_advisory_agent,
)

log = logging.getLogger(__name__)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('upstream', type=cd2_address)
    parser.add_argument('--cache-path')
    parser.add_argument('--listen-host', default='127.0.0.1')
    parser.add_argument('--listen-port', type=int, default=19799)
    parser.add_argument('--source-root', action='append', default=[])
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
    cache = None
    if args.cache_path:
        try:
            cache = CD2LinkCache(args.cache_path)
        except (OSError, sqlite3.Error) as error:
            log.warning('Guangya direct link cache is unavailable (%s)', type(error).__name__)
    roots = normalize_source_roots(args.source_root) if args.source_root else SOURCE_ROOTS
    with httpx.Client(trust_env=False, follow_redirects=False, timeout=httpx.Timeout(14, connect=4)) as client:
        with ThreadingHTTPServer((args.listen_host, args.listen_port), CompatHandler) as server:
            server.upstream = args.upstream
            server.client = client
            server.link_cache = cache
            server.source_roots = roots
            server.serve_forever()


if __name__ == '__main__':
    main()
