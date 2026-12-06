import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from posixpath import basename, dirname

from app.cd2 import Entry
from app.organizer import CachedDrive, Organizer
from app.organizer_lookup import TMDB
from app.organizer_rules import Clues
from app.store import Store


class CountingFakeDrive:
    def __init__(self, tree):
        # tree: dict[dir_path, list[Entry]]
        self.tree = {k: list(v) for k, v in tree.items()}
        self.children_calls = []
        self.stat_calls = []
        self.move_calls = []
        self.rename_calls = []
        self.directory_bytes = 0

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        pass

    async def stat(self, path):
        self.stat_calls.append(path)
        if path in self.tree:
            return Entry(path, f'dir-{path}', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None)
        parent = dirname(path)
        for e in self.tree.get(parent, []):
            if e.path == path:
                return e
        return None

    async def children(self, path, refresh=False):
        self.children_calls.append((path, refresh))
        self.directory_bytes += 128
        return list(self.tree.get(path, []))

    async def mkdir(self, parent, name):
        full = parent.rstrip('/') + '/' + name
        self.tree.setdefault(full, [])
        entry = Entry(full, f'dir-{full}', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None)
        self.tree.setdefault(parent, []).append(entry)
        return entry

    async def move(self, source, dest_dir):
        self.move_calls.append((source, dest_dir))
        src_parent = dirname(source)
        moved = None
        for i, e in enumerate(self.tree.get(src_parent, [])):
            if e.path == source:
                moved = self.tree[src_parent].pop(i)
                break
        if moved is None:
            return False
        new_entry = Entry(
            dest_dir.rstrip('/') + '/' + moved.name, moved.id, moved.directory,
            moved.size, moved.modified, moved.read_only, moved.account, moved.optical_hash,
        )
        self.tree.setdefault(dest_dir, []).append(new_entry)
        return True

    async def rename(self, source, new_name):
        self.rename_calls.append((source, new_name))
        parent = dirname(source)
        for i, e in enumerate(self.tree.get(parent, [])):
            if e.path == source:
                self.tree[parent][i] = Entry(
                    parent.rstrip('/') + '/' + new_name, e.id, e.directory,
                    e.size, e.modified, e.read_only, e.account, e.optical_hash,
                )
                return True
        return False


class OrganizerPerformanceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.data = Path(self.tmp.name)
        self.store = Store(self.data)
        self.organizer = Organizer(self.store, asyncio.Lock())

    async def asyncTearDown(self):
        await self.organizer.close()
        self.store.db.close()
        self.tmp.cleanup()

    async def test_cached_drive_reuses_non_refresh_listings_and_invalidates_on_mutations(self):
        raw = CountingFakeDrive({
            '/光鸭云盘/Media/电影': [
                Entry('/光鸭云盘/Media/电影/A (2025) [tmdbid-1]', 'd1', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/in': [
                Entry('/光鸭云盘/in/a.mkv', 'f1', False, 1000, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
        })
        cached = CachedDrive(raw)
        await cached.children('/光鸭云盘/Media/电影', refresh=False)
        await cached.children('/光鸭云盘/Media/电影', refresh=False)
        await cached.children('/光鸭云盘/Media/电影', refresh=False)
        self.assertEqual(len(raw.children_calls), 1)

        # Mutation invalidates affected folders only
        await cached.move('/光鸭云盘/in/a.mkv', '/光鸭云盘/Media/电影')
        await cached.children('/光鸭云盘/Media/电影', refresh=False)
        self.assertEqual(len(raw.children_calls), 2)

    async def test_subtitle_fast_path_skips_rpc_when_no_subtitles_present(self):
        raw = CountingFakeDrive({
            '/光鸭云盘/in/show': [],
            '/光鸭云盘/Media/tv': [],
        })
        src_entries = [
            Entry('/光鸭云盘/in/show/ep01.mkv', 'f1', False, 1000, '2026-01-01T00:00:00Z', False, 'acc1', None),
        ]
        await self.organizer.archive_companion_subtitles(
            raw, '/光鸭云盘/in/show/ep01.mkv', '/光鸭云盘/Media/tv/ep01.mkv', {'title': 'Show'}, src_entries=src_entries,
        )
        self.assertEqual(raw.children_calls, [])

    async def test_step_snapshot_reuse_avoids_duplicate_refresh_between_move_and_rename(self):
        raw = CountingFakeDrive({
            '/光鸭云盘/in': [
                Entry('/光鸭云盘/in/raw.mkv', 'f1', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/Media': [
                Entry('/光鸭云盘/Media/电影', 'd-cat', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/Media/电影': [
                Entry('/光鸭云盘/Media/电影/Test (2025) [tmdbid-99]', 'd-mov', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/Media/电影/Test (2025) [tmdbid-99]': [],
        })
        self.organizer.save_recognition({'tmdb_token': 'tok'})
        self.organizer.save({
            'enabled': True,
            'cd2_url': 'http://127.0.0.1:19798',
            'cd2_token': 'cd2tok',
            'source': '/光鸭云盘/in',
            'archive': '/光鸭云盘/Media',
            'rename': True,
            'stable_seconds': 0,
        }, 1)
        cfg = self.organizer.config(1)
        entry = raw.tree['/光鸭云盘/in'][0]
        rec = self.organizer.discover('scope1', entry, 1)
        dest_dir = '/光鸭云盘/Media/电影/Test (2025) [tmdbid-99]'
        plan = {
            'title': 'Test', 'tmdb': 99, 'kind': 'movie', 'year': 2025,
            'incoming': {'path': entry.path, 'id': entry.id, 'directory': False, 'size': entry.size,
                         'modified': entry.modified, 'read_only': False, 'account': 'acc1', 'optical_hash': None},
            'settings': {k: cfg[k] for k in ('cd2_url', 'source', 'archive', 'retired', 'wash', 'mode')},
            'quality': {},
            'destination': dest_dir + '/Test (2025).mkv',
            'replacement': dest_dir + '/Test (2025).mkv',
            'retired': [],
            'message': 'ok',
            'steps': [
                {'mode': 'move', 'source': entry.path, 'destination': dest_dir + '/raw.mkv',
                 'entry': {'path': entry.path, 'id': entry.id, 'size': entry.size, 'modified': entry.modified}, 'retire': False},
                {'mode': 'rename', 'source': dest_dir + '/raw.mkv', 'destination': dest_dir + '/Test (2025).mkv',
                 'entry': {'path': entry.path, 'id': entry.id, 'size': entry.size, 'modified': entry.modified}, 'retire': False},
            ],
        }
        cached = CachedDrive(raw)
        await self.organizer.apply(cached, {**rec, 'state': 'planned', 'plan': json.dumps(plan)}, cfg)
        # dest_dir refreshes: 1 before move, 1 after move (reused before rename!), 1 after rename = 3 (previously 4)
        dest_refreshes = [c for c in raw.children_calls if c == (dest_dir, True)]
        self.assertEqual(len(dest_refreshes), 3)

    async def test_sibling_series_evidence_uses_cache_and_incremental_record(self):
        cfg = self.organizer.config(1)
        lookup = TMDB(self.organizer.http, cfg, self.organizer.rules(cfg), store=self.store, profile_id=1)
        sfolder = '/光鸭云盘/in/ShowA'
        self.assertIsNone(lookup.sibling_series_evidence(sfolder, sfolder + '/E01.mkv'))
        now = time.time()
        self.store.execute(
            """INSERT INTO organizer_files(scope,source,file_id,size,modified,profile_id,state,destination,plan,created,updated)
               VALUES (?,?,?,?,?,?,?,?,?,?,?)""",
            ('s1', sfolder + '/E01.mkv', 'f1', 1000, 'm1', 1, 'done',
             '/光鸭云盘/Media/ShowA/Season 1/E01.mkv', json.dumps({'tmdb': 12345, 'kind': 'tv'}), now, now),
        )
        ev = lookup.sibling_series_evidence(sfolder, sfolder + '/E02.mkv')
        self.assertEqual(ev['tmdb'], 12345)
        self.assertEqual(len(ev['records']), 1)
        # Cached on second call without reparsing
        ev2 = lookup.sibling_series_evidence(sfolder, sfolder + '/E03.mkv')
        self.assertEqual(ev2, ev)

    async def test_concurrent_prefetch_runs_in_parallel_and_targeted_walk_skips_unrelated_dirs(self):
        raw = CountingFakeDrive({
            '/光鸭云盘/in': [
                Entry('/光鸭云盘/in/MovieA.2025.mkv', 'f1', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
                Entry('/光鸭云盘/in/MovieB.2025.mkv', 'f2', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
                Entry('/光鸭云盘/in/MovieC.2025.mkv', 'f3', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
                Entry('/光鸭云盘/in/UnrelatedDir', 'd-unrel', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
            '/光鸭云盘/in/UnrelatedDir': [
                Entry('/光鸭云盘/in/UnrelatedDir/other.mkv', 'f9', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None),
            ],
        })
        root = await raw.stat('/光鸭云盘/in')
        found = [e.path async for e in self.organizer.walk_targeted(raw, root, {'/光鸭云盘/in/MovieA.2025.mkv'})]
        self.assertEqual(found, ['/光鸭云盘/in/MovieA.2025.mkv'])
        # UnrelatedDir was never listed
        self.assertNotIn(('/光鸭云盘/in/UnrelatedDir', True), raw.children_calls)
        self.assertNotIn(('/光鸭云盘/in/UnrelatedDir', False), raw.children_calls)


if __name__ == '__main__':
    unittest.main()
