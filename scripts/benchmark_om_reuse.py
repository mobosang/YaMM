"""Compare two real OneMedia workers against the same local HTTP Range origin."""
import argparse
import base64
import json
import math
import re
import statistics
import subprocess
import threading
import time
from collections import Counter
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


class Origin(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'
    disable_nagle_algorithm = True

    def log_message(self, *args):
        pass

    def do_GET(self):
        data = self.server.video
        start, end = map(int, re.fullmatch(r'bytes=(\d+)-(\d+)', self.headers['Range']).groups())
        assert 0 <= start <= end < len(data)
        self.server.requests.append((start, end + 1))
        time.sleep(self.server.delay)
        self.send_response(206)
        self.send_header('ETag', '"fixture"')
        self.send_header('Content-Range', f'bytes {start}-{end}/{len(data)}')
        self.send_header('Content-Length', str(end - start + 1))
        self.end_headers()
        self.wfile.write(data[start:end + 1])


def measure(process, server, cached):
    data = server.video
    req = dict(Url=f'http://127.0.0.1:{server.server_port}/sample', Headers={}, Size=len(data),
               Budget=5 << 20, ExportRanges=True, AnalyzeLayout=True)
    server.requests = []
    start = time.perf_counter()
    if cached:
        req.update(Seed=[dict(Start=0, Data=base64.b64encode(data[:cached]).decode())], SeedTag='"fixture"')
    process.stdin.write(json.dumps(req).encode() + b'\n')
    process.stdin.flush()
    while True:
        result = json.loads(process.stdout.readline())
        if 'packet' not in result:
            break
        assert result['packet'] in ('complete', 'range')
        size = result['length']
        assert len(process.stdout.read(size)) == size
    elapsed = (time.perf_counter() - start) * 1000
    reads = server.requests
    assert result['state'] == 'ok' and result['bytes'] == sum(b - a for a, b in reads), result
    if cached:
        assert all(a >= cached for a, _ in reads), reads
    return dict(ms=round(elapsed, 3), requests=len(reads), bytes=result['bytes']), {
        k: result.get(k) for k in ('container', 'ticks', 'tracks', 'chapters', 'mkvLayout')}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('before', type=Path)
    parser.add_argument('after', type=Path)
    parser.add_argument('samples', nargs='+', type=Path)
    parser.add_argument('--rounds', type=int, default=5)
    parser.add_argument('--delay-ms', type=int, default=20)
    args = parser.parse_args()
    results = []
    with ExitStack() as stack:
        server = stack.enter_context(ThreadingHTTPServer(('127.0.0.1', 0), Origin))
        server.delay = args.delay_ms / 1000
        threading.Thread(target=server.serve_forever, daemon=True).start()
        stack.callback(server.shutdown)
        workers = []
        for dll in (args.before, args.after):
            process = stack.enter_context(subprocess.Popen(['dotnet', str(dll)], stdin=subprocess.PIPE,
                                                           stdout=subprocess.PIPE))
            stack.callback(process.stdin.close)
            workers.append(process)
        for sample in args.samples:
            server.video = sample.read_bytes()
            variants = {'before': (0, 0), 'cold': (1, 0), 'head': (1, min(len(server.video), 256 << 10))}
            reference = None
            for i in range(args.rounds + 1):
                order = list(variants) if i % 2 else reversed(variants)
                for name in order:
                    worker, head = variants[name]
                    metrics, metadata = measure(workers[worker], server, head)
                    reference = reference or metadata
                    assert metadata == reference, (sample.name, name, 'different media metadata')
                    if i:
                        results.append(dict(file=sample.name, size=len(server.video), mode=name, round=i, **metrics))
    summary = {}
    for mode in variants:
        batch = [r for r in results if r['mode'] == mode]
        summary[mode] = dict(reads=sum(r['requests'] for r in batch), bytes=sum(r['bytes'] for r in batch),
                             no_reads=Counter(r['requests'] for r in batch)[0],
                             mean_ms=round(statistics.mean(r['ms'] for r in batch), 3),
                             median_ms=statistics.median(r['ms'] for r in batch),
                             p95_ms=sorted(r['ms'] for r in batch)[math.ceil(len(batch)*.95)-1])
    print(json.dumps(dict(summary=summary, rows=results), indent=2))


if __name__ == '__main__':
    main()
