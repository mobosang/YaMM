"""Offline replay of an anonymized, checkpoint-bound directory sample.

Input is a JSON array of [directory, children or null]. Child rows contain
[kind, name, size, modified, hash_type, anonymized_digest]. No network or credentials.
"""
import argparse
import asyncio
import json
import tempfile
import time
from collections import Counter
from contextlib import closing
from pathlib import Path
from posixpath import basename

from app.cd2 import Entry, IncompleteDirectory
from app.organizer import CachedDrive, Organizer, ScanContext, ScanCursor, ScanRun
from app.organizer_rules import Rules
from app.organizer_directories import OrganizerDirectories
from app.organizer_lookup import TMDB
from app.store import Store
from tests.organizer_fixtures import ARCHIVE, SOURCE, CountingFakeDrive, configure_pipeline


class Replay:
    def __init__(self, sample):
        self.source = Entry(SOURCE, '1', True, account='acc1')
        self.archive = Entry(ARCHIVE, '2', True, account='acc1')
        self.folders = {}
        self.contents = {}
        self.calls = Counter()
        for i, (directory, children) in enumerate(sample, 100):
            path = f'{SOURCE}/{i}-{basename(directory)}'
            self.folders[path] = Entry(path, str(i), True, account='acc1', read_only=True)
            if children is not None:
                self.contents[path] = [
                    (str(i * 100000 + n), name, kind == 'directory',
                     {'fileSize': size, 'ctime': 1704067200, 'gcid': digest})
                    for n, (kind, name, size, _, _, digest) in enumerate(children)]

    def key(self, drive, path):
        return 'offline', 'local', path

    async def native_rows(self, drive, key, folder):
        self.calls['native_directories'] += 1
        items = self.contents.get(folder.path)
        self.calls['native_pages'] += max(1, (len(items or []) + 99) // 100)
        if items is None:
            raise IncompleteDirectory('样本无完整清单')
        return items

    async def run(self, org, drive, rid):
        self.calls.clear()
        state = ScanRun(rid, 1)
        state.cursor = ScanCursor(list(self.folders), {e.id for e in self.folders.values()},
                                  pending_directory_ids={p: e.id for p, e in self.folders.items()})
        # Both versions start after the same ancestor binding. The sample
        # contains no descendants of the 3,447 children or live CD2 receipts.
        writer = CachedDrive(drive)
        dirs = OrganizerDirectories(drive, self, self.source, self.archive, state)
        dirs.branches[SOURCE] = self.folders
        writer.directories = dirs
        cfg = org.config()
        rules = Rules([], '', '')
        lookup = TMDB(org.http, cfg, rules, store=org.store, profile_id=1, run_id=rid)
        ctx = ScanContext(drive, writer, self.source, lookup, rules, cfg, 'sample', state)
        drive.stat_calls.clear()
        started = time.perf_counter()
        await org.scan_pipeline(ctx, only_paths=None, finish_stability=False)
        elapsed = time.perf_counter() - started
        assert not drive.move_calls and not drive.rename_calls
        assert not org.store.rows('SELECT id FROM organizer_files')
        assert not org.store.rows('SELECT id FROM organizer_lookup_calls')
        if state.index_counts['previewed']:
            self.calls['actions'] = {r['action']: r['n'] for r in org.store.rows(
                """SELECT json_extract(preview,'$.action') AS action, count(*) AS n
                   FROM organizer_index_ready WHERE preview!='' GROUP BY action""")}
        if org.store.rows("SELECT 1 FROM sqlite_master WHERE name='organizer_directory_rechecks'"):
            self.calls['queued'] = {r['reason']: r['n'] for r in org.store.rows(
                'SELECT reason,count(*) AS n FROM organizer_directory_rechecks GROUP BY reason')}
        return dict(self.calls, seconds=round(elapsed, 4), cd2_stat=len(drive.stat_calls),
                    discovered=state.scanned, checkpoint=len(state.cursor.pending),
                    waiting=state.index_counts['identity_pending'],
                    previews=state.index_counts['previewed'], queued_children=state.index_counts['queued_children'])


async def replay(sample, pending_transfer=False):
    fixture = Replay(sample)
    with tempfile.TemporaryDirectory() as tmp, closing((store := Store(tmp)).db):
        org = Organizer(store, asyncio.Lock())
        try:
            drive = CountingFakeDrive({SOURCE: [], ARCHIVE: []})
            configure_pipeline(org, drive, SOURCE, ARCHIVE, 0)
            del org.identify_candidate
            org.save({'organizer_strategy': 'local_index'})
            if pending_transfer:
                with store.db:
                    org.triggers.enqueue(1, SOURCE + '/new.mkv', 'transfer', time.time()-120)
            for rid in ((1,) if pending_transfer else (1, 2)):
                print(json.dumps(await fixture.run(org, drive, rid)))
            if pending_transfer:
                assert len(store.rows("SELECT path FROM organizer_changes WHERE reason='transfer'")) == 1
        finally:
            await org.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('snapshot', type=Path)
    parser.add_argument('--pending-transfer', action='store_true',
                        help='Measure work ahead of a queued transfer, without running the transfer itself')
    args = parser.parse_args()
    asyncio.run(replay(json.loads(args.snapshot.read_text(encoding='utf-8')), args.pending_transfer))
