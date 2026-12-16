import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from posixpath import basename, dirname
from types import SimpleNamespace
from unittest.mock import patch

from app.cd2 import Entry
from app.organizer import PLAN_SETTINGS, CachedDrive, Organizer, find_exact
from app.organizer_lookup import TMDB
from app.organizer_rules import Clues, Review, parse_name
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

    async def move(self, source, dest_dir, *, before_send=None):
        if before_send is not None:
            before_send()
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

    async def rename(self, source, new_name, *, before_send=None):
        if before_send is not None:
            before_send()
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

    async def test_directory_lookups_reuse_one_snapshot_until_refreshed(self):
        show = '/tv/原名 [tmdbid-123]'
        raw = CountingFakeDrive({
            '/tv': [Entry(show, 'show', True), Entry('/tv/其他 [tmdbid-1]', 'other', True)],
            show: [Entry(show + '/S01', 's1', True)],
        })
        drive = CachedDrive(raw)
        clues = SimpleNamespace(kind='tv', tmdb=123, season=1)

        async def lookup():
            return await self.organizer.archive_path(drive, '/tv', '新名 [tmdbid-123]/Season 01', clues)

        with patch('app.cd2.basename', wraps=basename) as names:
            for _ in range(20):
                self.assertEqual(await lookup(), show + '/S01')
                self.assertEqual(find_exact(await drive.children('/tv'), '其他 [tmdbid-1]').id, 'other')
            self.assertLess(names.call_count, 30)
        self.assertEqual(raw.children_calls, [('/tv', False), (show, False)])
        raw.tree[show].append(Entry(show + '/Season 1', 'duplicate', True))
        await drive.children(show, refresh=True)
        with self.assertRaisesRegex(Review, '多个同季'):
            await lookup()
        raw.tree['/tv'].append(Entry('/tv/另一个 {tmdb-123}', 'duplicate', True))
        await drive.children('/tv', refresh=True)
        with self.assertRaisesRegex(Review, '多个同 TMDB'):
            await lookup()
        await drive.rename('/tv/另一个 {tmdb-123}', '另一个 [tmdbid-456]')
        await drive.rename(show + '/Season 1', 'Season 2')
        self.assertEqual(await lookup(), show + '/S01')
        self.assertIsNone(find_exact(await drive.children('/tv'), '另一个 {tmdb-123}'))
        await drive.mkdir(show, '第一季')
        with self.assertRaisesRegex(Review, '多个同季'):
            await lookup()

    async def test_source_snapshot_does_not_retain_a_moved_video_after_refresh(self):
        source = Entry('/in', 'root', True)
        episode = Entry('/in/Season 1/ep.mkv', 'one', size=10)
        parent = dirname(episode.path)
        raw = CountingFakeDrive({parent: [episode], '/out': []})
        drive = CachedDrive(raw)
        refreshed = {}
        for _ in range(2):
            self.assertEqual(await self.organizer.source_snapshot(raw, source, episode, refreshed), episode)
        self.assertEqual(raw.children_calls, [(parent, True)])
        self.assertIsNone(find_exact(await drive.children('/out'), episode.name))
        await drive.move(episode.path, '/out')
        step = {'source': episode.path, 'destination': '/out/ep.mkv'}
        current, target, receipts = await self.organizer.applying_entries_fresh(drive, step)
        self.assertIsNone(current)
        self.assertEqual(target.id, episode.id)
        refreshed[parent] = receipts[parent]
        self.assertIsNone(await self.organizer.source_snapshot(raw, source, episode, refreshed))
        self.assertEqual(raw.children_calls, [(parent, True), ('/out', False), (parent, True), ('/out', True)])

    async def test_index_preserves_collisions_and_exact_tmdb_tags(self):
        raw = CountingFakeDrive({'/tv': [
            Entry('/tv/Straße', 'de', True), Entry('/tv/STRASSE', 'upper', True),
            Entry('/tv/Exact', 'one', True), Entry('/tv/Exact', 'two', True),
            Entry('/tv/Single', 'single', True), Entry('/tv/A {tmdb-12} [tmdbid-12]', 'multi', True),
            Entry('/tv/B [tmdbid-12].mkv', 'file'), Entry('/tv/C [tmdbid-012]', 'padded', True),
        ]})
        drive = CachedDrive(raw)
        entries = await drive.children('/tv')
        for name in ('Straße', 'Exact', 'single'):
            with self.assertRaisesRegex(Review, '重名或大小写冲突'):
                find_exact(entries, name)
        self.assertIsNone(find_exact(entries, 'absent'))
        self.assertEqual(find_exact(entries, 'Single').id, 'single')
        clues = SimpleNamespace(kind='movie', tmdb=12)
        self.assertEqual(await self.organizer.archive_path(drive, '/tv', '新 [tmdbid-12]', clues),
                         '/tv/新 [tmdbid-12]')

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

    async def test_concurrent_walk_respects_scan_concurrency_and_cancels_on_stop(self):
        from app.organizer import OrganizerSettings, ScanRun, ScanStopped

        # Default scan_concurrency is 4, configurable 1..16
        self.assertEqual(OrganizerSettings().scan_concurrency, 4)
        self.organizer.save({'scan_concurrency': 6}, 1)
        self.assertEqual(self.organizer.config(1)['scan_concurrency'], 6)

        inflight = 0
        peak = 0
        sub_dirs = [Entry(f'/光鸭云盘/in/Dir{i}', f'd{i}', True, 0, '2026-01-01T00:00:00Z', False, 'acc1', None) for i in range(8)]
        tree = {'/光鸭云盘/in': sub_dirs}
        for i in range(8):
            tree[f'/光鸭云盘/in/Dir{i}'] = [
                Entry(f'/光鸭云盘/in/Dir{i}/Movie{i}.2025.mkv', f'f{i}', False, 5000, '2026-01-01T00:00:00Z', False, 'acc1', None)
            ]

        class SlowFakeDrive(CountingFakeDrive):
            async def children(self, path, refresh=False):
                nonlocal inflight, peak
                inflight += 1
                peak = max(peak, inflight)
                try:
                    await asyncio.sleep(0.04)
                    return await super().children(path, refresh=refresh)
                finally:
                    inflight -= 1

        drive = SlowFakeDrive(tree)
        root = await drive.stat('/光鸭云盘/in')
        serial_order = [e.path async for e in self.organizer.walk(drive, root, concurrency=1)]
        concurrent_order = [e.path async for e in self.organizer.walk(drive, root, concurrency=4)]
        self.assertEqual(concurrent_order, serial_order)
        self.assertEqual(len(concurrent_order), 8)
        self.assertGreater(peak, 1)
        self.assertLessEqual(peak, 4)

        # Even when an earlier DFS directory responds much slower than a later directory,
        # concurrent walk MUST preserve exact DFS yield order (so wash/max_versions never flips!).
        class SkewedLatencyDrive(CountingFakeDrive):
            async def children(self, path, refresh=False):
                if path.endswith('/Dir7'):
                    await asyncio.sleep(0.08)
                elif path.endswith('/Dir6'):
                    await asyncio.sleep(0.005)
                return await super().children(path, refresh=refresh)

        skewed = SkewedLatencyDrive(tree)
        skewed_order = [e.path async for e in self.organizer.walk(skewed, root, concurrency=4)]
        self.assertEqual(skewed_order, serial_order)

        # Verify ScanStopped cancels in-flight walk tasks cleanly
        run = ScanRun(id=99, profile_id=1)
        seen = []
        with self.assertRaises(ScanStopped):
            async for entry in self.organizer.walk(drive, root, run=run, concurrency=4):
                seen.append(entry.path)
                run.stop.set()
        self.assertEqual(inflight, 0)

        # Verify asyncio.CancelledError on walk() ALSO cancels and awaits the active current_task!
        entered = asyncio.Event()
        gate = asyncio.Event()
        active_children = 0

        class HangingRootDrive(CountingFakeDrive):
            async def children(self, path, refresh=False):
                nonlocal active_children
                active_children += 1
                entered.set()
                try:
                    await gate.wait()
                    return []
                finally:
                    active_children -= 1

        hang_drive = HangingRootDrive(tree)

        async def _consume():
            async for _ in self.organizer.walk(hang_drive, root, concurrency=4):
                pass

        walk_task = asyncio.create_task(_consume())
        await asyncio.wait_for(entered.wait(), timeout=2.0)
        walk_task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await walk_task
        self.assertEqual(active_children, 0)

    async def test_scan_archives_first_video_before_next_directory_finishes(self):
        source = '/光鸭云盘/in'
        archive = '/光鸭云盘/Media'
        first_dir = source + '/DirA'
        next_dir = source + '/DirB'
        first = first_dir + '/ShowA.S01E01.mkv'
        second = next_dir + '/ShowB.S01E01.mkv'
        stamp = '2026-01-01T00:00:00Z'
        first_archived = asyncio.Event()
        events = []

        class BlockingNextDirectoryDrive(CountingFakeDrive):
            async def children(self, path, refresh=False):
                if path == next_dir and not refresh:
                    await asyncio.wait_for(first_archived.wait(), timeout=2)
                return await super().children(path, refresh=refresh)

        drive = BlockingNextDirectoryDrive({
            source: [
                Entry(next_dir, 'db', True, 0, stamp, False, 'acc1', None),
                Entry(first_dir, 'da', True, 0, stamp, False, 'acc1', None),
            ],
            first_dir: [Entry(first, 'fa', False, 5000, stamp, False, 'acc1', None)],
            next_dir: [Entry(second, 'fb', False, 5000, stamp, False, 'acc1', None)],
            archive: [],
        })
        self.organizer.save_recognition({'tmdb_token': 'tmdb-tok'})
        self.organizer.save({
            'enabled': True, 'stable_seconds': 0, 'scan_concurrency': 2,
            'cd2_url': 'http://127.0.0.1:19798', 'cd2_token': 'tok',
            'source': source, 'archive': archive,
        }, 1)
        self.organizer.drive = lambda addr, tok: drive
        self.organizer.rules = lambda cfg: SimpleNamespace(naming={'standard': {}})

        async def identify(lookup, rules, cfg, entry):
            return SimpleNamespace(clues=Clues(entry.name, None, 'movie', None, None, ()))

        async def fake_plan(drv, lookup, rules, cfg, entry, scope, *, identified=None, fresh_dirs=None):
            events.append(('plan', entry.path))
            return {
                'title': 'Show', 'tmdb': 1, 'kind': 'tv', 'destination': f'{archive}/{entry.name}',
                'retired': [], 'message': 'ok', 'steps': [],
            }

        async def fake_apply(drv, rec, cfg, run=None, lookup=None, refreshed_parents=None, *, prepare=None, batch=None, recovery_receipts=None):
            await prepare({})
            events.append(('apply', rec['source']))
            if rec['source'] == first:
                first_archived.set()

        self.organizer.plan = fake_plan
        self.organizer.identify_candidate = identify
        self.organizer.apply = fake_apply
        await self.organizer.scan(preview=False, profile_id=1)

        self.assertEqual(events, [('plan', first), ('apply', first), ('plan', second), ('apply', second)])

    def configure_pipeline(self, drive, source, archive, stable_seconds):
        self.organizer.save_recognition({'tmdb_token': 'tmdb-tok'})
        self.organizer.save({
            'enabled': True, 'stable_seconds': stable_seconds,
            'cd2_url': 'http://127.0.0.1:19798', 'cd2_token': 'tok', 'source': source, 'archive': archive,
        })
        self.organizer.drive = lambda addr, tok: drive
        self.organizer.rules = lambda cfg: SimpleNamespace(naming={'standard': {}})

        async def identify(lookup, rules, config, entry):
            return SimpleNamespace(clues=Clues(entry.name, None, 'movie', None, None, ()))

        async def plan(drv, lookup, rules, config, entry, scope, *, identified=None, fresh_dirs=None):
            destination = f'{archive}/{entry.name}'
            item = {'path': entry.path, 'id': entry.id, 'size': entry.size, 'modified': entry.modified}
            step = {'mode': 'move', 'source': entry.path, 'destination': destination, 'entry': item, 'retire': False}
            return {
                'title': entry.name, 'tmdb': None, 'destination': destination, 'retired': [], 'message': 'ok',
                'settings': {key: config[key] for key in PLAN_SETTINGS}, 'incoming': item, 'steps': [step],
            }

        self.organizer.plan = plan
        self.organizer.identify_candidate = identify

    async def test_registered_videos_keep_feeding_moves_while_discovery_continues(self):
        source, archive = '/光鸭云盘/in', '/光鸭云盘/Media'
        first, second = f'{source}/A', f'{source}/B'
        new_path = f'{source}/新发现.mkv'
        registered = {
            folder: [Entry(f'{folder}/Movie-{number}.mkv', f'{folder}-{number}', size=5000, modified='1')
                     for number in range(start, start + 34)]
            for folder, start in ((first, 0), (second, 34))
        }
        allow_discovery = asyncio.Event()
        new_archived = asyncio.Event()
        all_archived = asyncio.Event()

        class BlockedDiscoveryDrive(CountingFakeDrive):
            blocking = False

            async def children(self, path, refresh=False):
                if self.blocking and path in registered and not refresh:
                    await allow_discovery.wait()
                if self.blocking and path == second and refresh:
                    await new_archived.wait()
                return await super().children(path, refresh=refresh)

            async def move(self, path, destination, *, before_send=None):
                moved = await super().move(path, destination, before_send=before_send)
                if path == new_path:
                    new_archived.set()
                return moved

        drive = BlockedDiscoveryDrive({source: [Entry(d, d, directory=True) for d in registered], archive: [], **registered})
        self.configure_pipeline(drive, source, archive, 300)
        await self.organizer.scan()
        self.assertEqual(self.store.rows('SELECT COUNT(*) AS n FROM organizer_files')[0]['n'], 68)
        self.organizer.save({'stable_seconds': 0})
        drive.blocking = True
        drive.tree[source].append(Entry(new_path, 'new', size=5000, modified='1'))
        batches = []
        original_walk = self.organizer.walk_targeted

        def record_batch(drive, root, paths, *args, **kwargs):
            batches.append({dirname(path) for path in paths})
            return original_walk(drive, root, paths, *args, **kwargs)

        original_log = self.organizer.log_result

        def record_result(run, job_id):
            original_log(run, job_id)
            if run and list(run.results.values()).count('done') == 69:
                all_archived.set()

        self.organizer.walk_targeted = record_batch
        self.organizer.log_result = record_result
        self.organizer.start(1)
        task = asyncio.create_task(self.organizer.execute_run(self.organizer.ready_run()))
        try:
            try:
                await asyncio.wait_for(all_archived.wait(), 20)
            except TimeoutError:
                self.fail(f'后台遍历仍被阻塞时，只入库了 {len(drive.move_calls)} 个文件，已核对的目录批次为 {batches}')
            self.assertEqual(batches, [{first}, {second}])
        finally:
            allow_discovery.set()
            new_archived.set()
            await asyncio.wait_for(task, 3)
        self.assertEqual(len(drive.move_calls), 69)
        self.assertEqual(self.store.rows("SELECT COUNT(*) AS n FROM organizer_files WHERE state='done'")[0]['n'], 69)

    async def test_waits_for_series_evidence_only_when_identification_can_use_it(self):
        source, archive = '/光鸭云盘/in', '/光鸭云盘/Media'
        folder = f'{source}/合集'
        first = f'{folder}/Sample.S01E01.[tmdbid-1].mkv'
        movie = f'{folder}/Movie (2025).mkv'
        tagged = f'{folder}/Sample.S01E02.[tmdbid-1].mkv'
        untagged = f'{folder}/Sample.S01E03.mkv'
        order = [first, movie, tagged, untagged]
        moving = {path: asyncio.Event() for path in (first, tagged)}
        release = {path: asyncio.Event() for path in moving}
        identified = []

        class BlockingMoveDrive(CountingFakeDrive):
            async def move(self, path, destination, *, before_send=None):
                if path in moving:
                    moving[path].set()
                    await release[path].wait()
                return await super().move(path, destination, before_send=before_send)

        raw = BlockingMoveDrive({
            source: [Entry(folder, 'folder', directory=True)], archive: [],
            folder: [Entry(path, path, size=5000, modified='1') for path in order],
        })
        self.configure_pipeline(raw, source, archive, 0)
        self.organizer.rules = lambda cfg: SimpleNamespace(naming={'standard': {}}, name_rules=parse_name)

        async def identify(lookup, rules, config, entry):
            identified.append(entry.path)
            return SimpleNamespace(clues=rules.name_rules(entry.name.removesuffix('.mkv'), basename(folder), basename(source)))

        async def wait_for_series():
            while True:
                pipeline = self.organizer.live_status()['running']['pipeline']
                if pipeline['checking_action'] == '等待同剧前一项确认':
                    return pipeline
                await asyncio.sleep(.01)

        self.organizer.identify_candidate = identify
        self.organizer.start(1)
        task = asyncio.create_task(self.organizer.execute_run(self.organizer.ready_run()))
        try:
            await asyncio.wait_for(moving[first].wait(), 2)
            pipeline = await asyncio.wait_for(wait_for_series(), 2)
            self.assertEqual(pipeline['check_capacity'], 64)
            self.assertEqual(pipeline['checking_file'], basename(untagged))
            self.assertEqual(identified, order[:3])
            self.assertEqual(pipeline['waiting_move'], 2)
            release[first].set()
            await asyncio.wait_for(moving[tagged].wait(), 2)
            self.assertEqual(identified, order[:3])
            release[tagged].set()
            await asyncio.wait_for(task, 2)
        finally:
            for gate in release.values():
                gate.set()
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

        self.assertEqual(identified, order)
        self.assertEqual([path for path, _ in raw.move_calls], order)

    async def test_stable_file_enters_library_while_another_directory_is_waiting(self):
        source, archive = '/光鸭云盘/in', '/光鸭云盘/Media'
        slow = source + '/slow'
        first = source + '/first.mkv'
        waiting, release = asyncio.Event(), asyncio.Event()

        class BlockingDirectory(CountingFakeDrive):
            async def children(self, path, refresh=False):
                if path == slow:
                    waiting.set()
                    await release.wait()
                return await super().children(path, refresh)

        drive = BlockingDirectory({
            source: [Entry(first, 'first', size=5000, modified='1'), Entry(slow, 'slow', directory=True)],
            archive: [], slow: [],
        })
        self.assertEqual(self.organizer.config()['stable_seconds'], 5)
        self.configure_pipeline(drive, source, archive, 1)
        run_id = self.organizer.start(1)
        task = asyncio.create_task(self.organizer.execute_run(self.organizer.ready_run()))

        async def first_is_done():
            while not self.store.rows("SELECT id FROM organizer_files WHERE source=? AND state='done'", (first,)):
                await asyncio.sleep(.01)

        try:
            await asyncio.wait_for(waiting.wait(), 2)
            self.assertFalse(drive.move_calls)
            await asyncio.wait_for(first_is_done(), 3)
            self.assertFalse(task.done())
            self.assertEqual(drive.move_calls, [(first, archive)])
            status = self.organizer.live_status()['running']
            self.assertIn(slow, status['pipeline']['directory_action'])
        finally:
            release.set()
            await asyncio.wait_for(task, 3)
        self.assertEqual(self.organizer.logs(1, 1, run_id, 1)['run']['state'], 'done')

    async def test_paused_run_resumes_from_saved_directory_after_reopening(self):
        source, archive = '/光鸭云盘/in', '/光鸭云盘/Media'
        next_dir = source + '/next'
        first, second = source + '/first.mkv', next_dir + '/second.mkv'
        entered, release = asyncio.Event(), asyncio.Event()

        class PausableDirectory(CountingFakeDrive):
            async def children(self, path, refresh=False):
                if path == next_dir:
                    entered.set()
                    await release.wait()
                return await super().children(path, refresh)

        drive = PausableDirectory({
            source: [Entry(first, 'first', size=5000, modified='1'), Entry(next_dir, 'next', directory=True)],
            archive: [], next_dir: [Entry(second, 'second', size=5000, modified='1')],
        })
        self.configure_pipeline(drive, source, archive, 0)
        run_id = self.organizer.start(1, 'scheduled')
        task = asyncio.create_task(self.organizer.execute_run(self.organizer.ready_run()))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            async def first_confirmed():
                while not self.store.rows("SELECT id FROM organizer_files WHERE source=? AND state='done'", (first,)):
                    await asyncio.sleep(.01)

            await asyncio.wait_for(first_confirmed(), 2)
            self.organizer.stop(1, pause=True)
            await asyncio.wait_for(task, 2)
        finally:
            release.set()
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        self.assertEqual(self.organizer.live_status()['resumable'][0]['scanned'], 1)
        self.assertIsNone(self.organizer.profile(1)['next_scan'])
        await self.organizer.close()
        self.organizer = Organizer(self.store, asyncio.Lock())
        self.configure_pipeline(drive, source, archive, 0)
        before = drive.children_calls.count((source, True))
        self.assertEqual(self.organizer.start(1), run_id)
        self.assertEqual(self.organizer.ready_run()['trigger'], 'manual')
        await self.organizer.execute_run(self.organizer.ready_run())
        self.assertEqual(drive.children_calls.count((source, True)), before)
        self.assertEqual(drive.move_calls, [(first, archive), (second, archive)])
        self.assertEqual(self.organizer.live_status()['resumable'], [])
        self.assertEqual(self.organizer.logs(1, 1, run_id, 1)['run']['state'], 'done')

    async def test_pipeline_keeps_discovery_and_checks_moving_and_saves_buffered_work_on_pause(self):
        source, archive = '/光鸭云盘/in', '/光鸭云盘/Media'
        first, second = source + '/first.mkv', source + '/second.mkv'
        checking, allow_check = asyncio.Event(), asyncio.Event()
        moving, allow_move = asyncio.Event(), asyncio.Event()

        class SlowMoveDrive(CountingFakeDrive):
            async def move(self, path, destination, *, before_send=None):
                if before_send is not None:
                    before_send()
                if path == first:
                    moving.set()
                    await allow_move.wait()
                return await super().move(path, destination)

        drive = SlowMoveDrive({
            source: [Entry(first, first, size=5000, modified='1')], archive: [],
        })
        self.configure_pipeline(drive, source, archive, 1)
        await self.organizer.scan()
        self.store.execute('UPDATE organizer_files SET created=0 WHERE source=?', (first,))
        drive.tree[source].append(Entry(second, second, size=5000, modified='1'))

        async def identify(lookup, rules, config, entry):
            if entry.path == first:
                checking.set()
                await allow_check.wait()
            return ()

        self.organizer.identify_candidate = identify
        run_id = self.organizer.start(1)
        task = asyncio.create_task(self.organizer.execute_run(self.organizer.ready_run()))

        async def wait_for_progress(predicate):
            while not predicate(self.organizer.live_status()['running']):
                await asyncio.sleep(.01)

        try:
            await asyncio.wait_for(checking.wait(), 2)
            await asyncio.wait_for(wait_for_progress(lambda run: run['scanned'] == 2), 2)
            self.assertFalse(drive.move_calls)
            allow_check.set()
            await asyncio.wait_for(moving.wait(), 2)
            await asyncio.wait_for(wait_for_progress(lambda run: run['pipeline']['waiting_move'] == 1), 3)
            self.organizer.stop(1, pause=True)
            await asyncio.sleep(0)
            self.assertFalse(task.done())
            allow_move.set()
            await asyncio.wait_for(task, 2)
        finally:
            allow_check.set()
            allow_move.set()
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

        self.assertEqual(drive.move_calls, [(first, archive)])
        saved = self.store.rows('SELECT payload FROM organizer_scan_checkpoints WHERE run_id=?', (run_id,))[0]
        checkpoint = json.loads(saved['payload'])
        self.assertEqual([entry['path'] for entry in checkpoint['pending_entries']], [second])
        await self.organizer.close()
        self.organizer = Organizer(self.store, asyncio.Lock())
        self.configure_pipeline(drive, source, archive, 1)
        self.assertEqual(self.organizer.start(1), run_id)
        await self.organizer.execute_run(self.organizer.ready_run())
        self.assertEqual(drive.move_calls, [(first, archive), (second, archive)])
        self.assertEqual(self.organizer.logs(1, 1, run_id, 1)['run']['state'], 'done')


if __name__ == '__main__':
    unittest.main()
