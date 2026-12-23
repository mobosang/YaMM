"""Offline multi-version show with a real organizer, rules, TMDB parser and receipt queue."""
import asyncio
from collections import Counter
from dataclasses import replace
from unittest.mock import AsyncMock

import httpx

from app.cd2 import Entry
from app.cloud import Cloud
from app.directory_clear import DirectoryClear
from app.organizer import Organizer, ScanRun
from app.store import Store
from tests.organizer_fixtures import ARCHIVE, SOURCE, EpisodeDrive

SHOW = SOURCE + '/SampleShow'
SERIES = ARCHIVE + '/电视剧/SampleShow (2024) [tmdbid-241]'
DEST = SERIES + '/Season 01'

RULES = """
naming:
  - id: standard
    tv:
      folder: "{{title}} ({{year}}) [tmdbid-{{tmdbid}}]/Season {{season02}}"
      file: "{{title}} - {{seasonEpisode}}.{{resolution}}.{{fileExt}}"
    movie:
      folder: "{{title}} ({{year}}) [tmdbid-{{tmdbid}}]"
      file: "{{title}} ({{year}}).{{fileExt}}"
quality:
  - id: balanced
    scoring:
      resolution: {enabled: true, weight: 10, priority: [2160p, 1080p, 720p]}
"""


class PackDrive(EpisodeDrive):
    def __init__(self):
        super().__init__(0)
        self.limit = 1000
        self.ready.set()
        self.tree = {SOURCE: [Entry(SHOW, 'show', directory=True)], SHOW: [],
                     ARCHIVE: [Entry(ARCHIVE + '/电视剧', 'tv', directory=True)],
                     ARCHIVE + '/电视剧': [Entry(SERIES, 'series', directory=True)],
                     SERIES: [Entry(DEST, 'season', directory=True)], DEST: []}

    def add(self, episode, resolution, tag=''):
        n = episode * 10000 + resolution
        path = f'{SHOW}/SampleShow.S01E{episode:02}.{resolution}p{tag}.mkv'
        entry = Entry(path, str(n), size=n * 1024, modified='stamp', optical_hash=(3, f'{n:040x}'))
        self.tree[SHOW].append(entry)
        return entry

    def change_hash(self, path, file_id):
        self.tree[path] = [replace(e, optical_hash=(3, 'b' * 40)) if e.id == file_id else e
                           for e in self.tree[path]]

    def interleave(self, count):
        """One physical source folder, four alternating target seasons."""
        expected = {}
        for i in range(count):
            season, episode = i % 4 + 1, i // 4 + 1
            folder = f'{SERIES}/Season {season:02}'
            if folder not in self.tree:
                self.tree[SERIES].append(Entry(folder, f'season-{season}', directory=True))
                self.tree[folder] = []
            e = self.add(i + 1, 2160, ' [tmdbid-241]')
            code = f'S{season:02}E{episode:02}'
            path = e.path.replace(f'S01E{i + 1:02}', code)
            self.tree[SHOW][-1] = replace(e, path=path)
            expected[e.id] = (folder, code)
        return expected


class Pack:
    def __init__(self, root, strategy='local_index'):
        self.drive = PackDrive()
        self.store = Store(root)
        self.store.set('cloud_cache_owner', 'owner')
        self.store.set('organizer_remote_rules', {'texts': [RULES], 'at': 1})
        self.requests = Counter()
        self.http = httpx.AsyncClient(transport=httpx.MockTransport(self.tmdb))
        self.org = Organizer(self.store, asyncio.Lock(), drive=lambda *_: self.drive, http=self.http)
        self.org.save({'enabled': True, 'stable_seconds': 0, 'rename': True, 'wash': True,
                       'cd2_url': 'http://127.0.0.1:19798', 'cd2_token': 'fixture', 'tmdb_token': 'fixture',
                       'source': SOURCE, 'archive': ARCHIVE, 'organizer_strategy': strategy})
        self.cloud = Cloud(self.store)
        self.cloud.operation_lock = self.org.operation_lock
        self.org.directory_clear = DirectoryClear(self.store, self.cloud)
        self.cloud.pages = AsyncMock(side_effect=self.listing)
        self.cloud.delete_cleanup_targets = AsyncMock(side_effect=self.recycle)
        self.cloud.task = AsyncMock(return_value=True)
        self.deleted = []

    def tmdb(self, request):
        path = request.url.path
        self.requests[path] += 1
        detail = {'id': 241, 'name': 'SampleShow', 'first_air_date': '2024-01-01'}
        if path == '/3/movie/242':
            return httpx.Response(200, json={'id': 242, 'title': 'SampleFilm', 'release_date': '2024-02-02'})
        if path == '/3/search/tv':
            return httpx.Response(200, json={'results': [detail]})
        if path == '/3/tv/241':
            return httpx.Response(200, json=detail)
        if path in {f'/3/tv/241/season/{s}' for s in range(1, 5)}:
            return httpx.Response(200, json={'episodes': [{'episode_number': i} for i in range(1, 101)]})
        return httpx.Response(404)

    async def listing(self, url, payload):
        folder = next(e.path for entries in self.drive.tree.values() for e in entries if e.id == payload['parentId'])
        return [{'fileId': e.id, 'fileName': e.name, 'fileSize': e.size, 'resType': 1}
                for e in self.drive.tree[folder]]

    async def recycle(self, ids, *, expected_owner):
        assert expected_owner == 'owner'
        ids = set(ids)
        self.deleted.append(ids)
        for folder in (SHOW, DEST):
            self.drive.tree[folder] = [e for e in self.drive.tree[folder] if e.id not in ids]
        return f'task-{len(self.deleted)}'

    async def run(self):
        run = ScanRun(0, 1)
        await self.org.scan(run=run)
        return run

    def rows(self):
        return {r['file_id']: r for r in self.store.rows('SELECT * FROM organizer_files')}

    async def close(self):
        await self.org.close()
        await self.http.aclose()
        await self.cloud.http.aclose()
        self.store.db.close()
