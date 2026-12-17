"""Offline drives and deterministic plans shared by organizer tests and benchmarks."""
import asyncio
from posixpath import dirname
from types import SimpleNamespace

from app.cd2 import DriveError, Entry
from app.organizer import IdentifiedCandidate, PLAN_SETTINGS
from app.organizer_rules import Clues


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


def configure_pipeline(organizer, drive, source, archive, stable_seconds):
    organizer.save_recognition({'tmdb_token': 'tmdb-tok'})
    organizer.save({
        'enabled': True, 'stable_seconds': stable_seconds,
        'cd2_url': 'http://127.0.0.1:19798', 'cd2_token': 'tok', 'source': source, 'archive': archive,
    })
    organizer.drive = lambda addr, tok: drive
    organizer.rules = lambda cfg: SimpleNamespace(naming={'standard': {}})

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

    organizer.plan = plan
    organizer.identify_candidate = identify


SOURCE = '/光鸭云盘/in'
ARCHIVE = '/光鸭云盘/Media'
TARGET = ARCHIVE + '/Season 01'


class EpisodeDrive(CountingFakeDrive):
    def __init__(self, count):
        episodes = [Entry(f'{SOURCE}/Show.S01E{i:02}.mkv', str(i), size=100 + i, modified='1')
                    for i in range(1, count + 1)]
        super().__init__({SOURCE: episodes, ARCHIVE: [Entry(TARGET, 'season', directory=True)], TARGET: []})
        self.batches = []
        self.count = count
        self.ready = asyncio.Event()
        self.limit = count
        self.timeout = False
        self.before = None
        self.after = None

    async def children(self, path, refresh=False):
        if path == ARCHIVE:
            # Model an in-flight archive listing while the checker fills the FIFO.
            await asyncio.wait_for(self.ready.wait(), 3)
        return await super().children(path, refresh)

    async def move_many(self, sources, dest_dir, *, before_send=None):
        if self.before:
            self.before()
        if before_send is not None:
            before_send()
        self.batches.append(list(sources))
        for path in sources[:self.limit]:
            await super().move(path, dest_dir)
        if self.after:
            self.after()
        if self.timeout:
            raise DriveError('deadline')
        return self.limit >= len(sources)


def configure(organizer, drive, rename=False, overlap=False):
    organizer.save_recognition({'tmdb_token': 'fixture'})
    organizer.save({'enabled': True, 'stable_seconds': 0, 'rename': rename,
                    'cd2_url': 'http://127.0.0.1:19798', 'cd2_token': 'fixture',
                    'source': SOURCE, 'archive': ARCHIVE})
    organizer.drive = lambda *_: drive
    organizer.rules = lambda _: SimpleNamespace(naming={'standard': {}}, name_rules=lambda *_: Clues(tmdb=1))

    async def identify(lookup, rules, config, entry):
        n = int(entry.id)
        if n == drive.count:
            drive.ready.set()
        clues = Clues('Show', 2020, 'tv', 1, 1, (1 if overlap else n,))
        name = 'Final.' + entry.name if rename else entry.name
        return IdentifiedCandidate(clues, {'title': 'Show'}, 'Season 01', name, 'TV', {})

    organizer.identify_candidate = identify
