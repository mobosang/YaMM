"""Isolated A/B for the Go playback path. Run as python -m scripts.benchmark_playback_handoff OLD NEW."""
import argparse
import json
import math
import tempfile
import threading
import time
from contextlib import ExitStack
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from app.dataplane_client import GoDataplaneClient, _pick_loopback_port

HEAD = b'abcd' * 65536
STREAM = '/emby/Videos/42/original?MediaSourceId=version1'
AUTH = {'X-Emby-Token': 'fixture'}


class Fixture(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def handle(self):
        try:
            super().handle()
        except ConnectionResetError:
            # Terminating the test process also closes idle keep-alives on Windows.
            if not self.server.release.is_set():
                raise

    def reply(self, status, body=b'', **headers):
        self.send_response(status)
        for key, value in headers.items():
            self.send_header(key, value)
        self.send_header('Content-Length', str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.startswith('/emby/Items?'):
            item = dict(Id='42', Path='/gy/movie', MediaSources=[dict(Id='version1', Size=1 << 24)])
            self.reply(200, json.dumps(dict(Items=[item])).encode())
        elif self.path.startswith('/emby/Videos/42/'):
            self.reply(302, Location='https://edge.guangyacdn.com/movie?signature=fixture')
        else:
            self.reply(404)

    def do_POST(self):
        payload = self.rfile.read(int(self.headers['Content-Length']))
        if self.path == '/internal/startup/block':
            self.reply(206, HEAD, **{'Content-Range':'bytes 0-262143/16777216', 'ETag':'"fixture"'})
        elif self.path == '/internal/startup/probe':
            assert payload == HEAD and self.headers['X-YaMM-Event'] == 'progress'
            self.server.started.set()
            self.server.release.wait(1.5)
            self.server.finished.set()
            self.reply(204)
        elif self.path.startswith('/emby/Sessions/Playing'):
            self.reply(204)
        else:
            self.reply(404)


def download(client):
    start = time.perf_counter_ns()
    client.request('GET', STREAM, headers={**AUTH, 'Range':'bytes=0-262143'})
    resp = client.getresponse()
    first = resp.read(1)
    ttfb = time.perf_counter_ns() - start
    content = first + resp.read()
    elapsed = time.perf_counter_ns() - start
    assert resp.status == 206 and content == HEAD, resp.status
    return ttfb / 1e6, elapsed / 1e6


def stats(rows):
    def percentile(values, fraction):
        return round(sorted(values)[math.ceil(fraction * len(values)) - 1], 4)
    return {name: [percentile(v, .50), percentile(v, .95)]
            for name, v in zip(('first_ms', '256KiB_ms'), zip(*rows))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('before', type=Path)
    parser.add_argument('after', type=Path)
    parser.add_argument('--pairs', type=int, default=500)
    args = parser.parse_args()
    with ExitStack() as stack:
        root = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        server = stack.enter_context(ThreadingHTTPServer(('127.0.0.1', 0), Fixture))
        server.started, server.release, server.finished = (threading.Event() for _ in range(3))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        stack.callback(server.shutdown)
        base = f'http://127.0.0.1:{server.server_port}'
        clients = {}
        for label, exe in [('before', args.before), ('after', args.after)]:
            dp = GoDataplaneClient(root / (label+'.db'), binary_path=str(exe.resolve()))
            stack.callback(dp.stop)
            assert dp.start()
            port = _pick_loopback_port()
            cfg = dict(enabled=True, listen_host='127.0.0.1', listen_port=port, startup_port=server.server_port,
                       direct_upstream=base, default_upstream=base, direct_prefixes=['/gy'], config_version=1)
            if label == 'after':
                cfg['probe_token'] = 'local'
            dp.post('/control/play-router', cfg)
            client = clients[label] = HTTPConnection('127.0.0.1', port, timeout=4)
            stack.callback(client.close)
            for _ in range(20):
                download(client)
        rows = {k: [] for k in clients}
        for i in range(args.pairs):
            for label in clients if i % 2 else reversed(clients):
                rows[label].append(download(clients[label]))
        stack.callback(server.release.set)
        client = clients['after']
        report = json.dumps(dict(ItemId='42', MediaSourceId='version1', PositionTicks=10000000))
        for suffix in ('', '/Progress'):
            client.request('POST', '/emby/Sessions/Playing'+suffix, report, AUTH)
            resp = client.getresponse()
            assert resp.status == 204
            resp.read()
        assert server.started.wait(1), 'no progress handoff'
        overlap = [download(client) for _ in range(50)]
        assert not server.finished.is_set(), 'the foreground waited for the handoff'
        server.release.set()
        print(json.dumps(dict(pairs=args.pairs, **{k: stats(v) for k, v in rows.items()},
                              blocked_requests=len(overlap), blocked=stats(overlap)), indent=2))


if __name__ == '__main__':
    main()
