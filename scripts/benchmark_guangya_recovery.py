"""Offline replay. Use PYTHONPATH to select the YaMM checkout being measured.

Optional --sample is JSON [[relative filename, size, selected], ...]. No cloud
IDs, credentials, media or database required. Transport and elapsed time are
simulated, the parser, planner, send pacing and receipt journal are real.
"""
import argparse
import asyncio
import json
import re
import tempfile
import time
from collections import Counter
from contextlib import AsyncExitStack
from dataclasses import asdict, replace
from pathlib import Path
from posixpath import basename, dirname
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from app.cd2 import Entry, GUANGYA_LANES, SECOND_NS, _GuangyaSendClock, guangya_status, wait_guangya_send
from app.cloud import API, DOWNLOAD_API, Cloud
from app.organizer import Organizer, ScanRun, organizer_scope
from app.organizer_lookup import TMDB
from app.organizer_recovery import recover_granted
from app.organizer_rules import Clues, Review, Rules
from app.store import Store
from tests.test_organizer import RULES


TITLE = '王者？别闹！'
EP = re.compile(r'第(\d+)话')
CATEGORY = '电视剧/动漫/国产动漫'


def sample():
    # Same number and positions of unnumbered specials as the incident.
    episode = 0
    for i in range(1, 97):
        if i in (14, 15, 32, 43, 93, 94):
            caption = '虎年特别篇' if i == 43 else '番外'
        else:
            episode += 1
            caption = f'第{episode}话 ' + ('新年特别篇' if episode in (49, 62, 72, 83) else '标题')
        part = '001-050/' if i <= 50 else ''
        selected = i <= 12 or i in (19, 21) or 27 <= i <= 29 or 32 <= i <= 68
        yield f'{part}{i:02}-{caption}-1080P 高码率-HEVC.mp4', 100000000+i, selected


class Replay:
    def __init__(self):
        self.clock = _GuangyaSendClock()
        self.now = self.next_status = 0
        self.stats = Counter()
        self.batch = []
        self.entries = {}
        self.source = self.folder('11', '/光鸭云盘/源')
        self.archive = self.folder('12', '/光鸭云盘/目标')
        parent = self.folder('13', self.source.path + '/【W】⺩Zhě？另刂 Nào！-1223')
        self.folder('14', parent.path + '/001-050')
        category = self.archive
        for fid, part in enumerate(CATEGORY.split('/'), 15):
            category = self.folder(str(fid), category.path + '/' + part)
        self.show = self.folder('18', category.path + f'/{TITLE} (2017) [tmdbid-240193]')

    def folder(self, fid, path):
        entry = Entry(path, fid, True, account='g')
        self.entries[fid] = entry
        return entry

    def monotonic(self):
        return self.now / SECOND_NS

    async def sleep(self, delay):
        self.now += round(delay * SECOND_NS)

    async def admit(self, lane='api'):
        self.now = max(self.now, self.clock.available_at())
        self.clock.admit(self.now)

    async def stat(self, path):
        self.stats['cd2'] += 1
        self.now = max(self.now, self.next_status)
        await self.admit()
        self.next_status = self.now + SECOND_NS
        await self.sleep(.02)
        return {self.source.path: self.source, self.archive.path: self.archive}.get(path)

    def info(self, entry):
        parents = []
        path = dirname(entry.path)
        while path != '/光鸭云盘':
            parents.insert(0, next(e.id for e in self.entries.values() if e.path == path))
            path = dirname(path)
        return dict(fileId=entry.id, fileName=entry.name, parentId=parents[-1] if parents else '',
                    fullParentIds='/'.join(parents)+'/', resType=2 if entry.directory else 1,
                    fileSize=entry.size, ctime=1704067200, gcid=entry.optical_hash[1] if entry.optical_hash else '')

    async def rpc(self, url, data, token):
        op = basename(url)
        self.stats[op] += 1
        await self.sleep(.1)
        if op == 'get_file_list':
            parent = self.entries[data['parentId']]
            items = [self.info(e) for e in self.entries.values() if dirname(e.path) == parent.path]
            result = {'total': len(items), 'list': items} if items else {}
        elif op == 'get_file_detail':
            entry = self.entries[data['fileId']]
            result = dict(location=entry.path.split('/', 2)[2], fileInfo=self.info(entry))
        elif op == 'create_dir':
            assert data == dict(parentId=self.show.id, dirName='Season 01', failIfNameExist=True)
            assert '19' not in self.entries
            result = self.info(self.folder('19', self.show.path + '/Season 01'))
        elif op == 'move_file':
            self.batch.append(len(data['fileIds']))
            for fid in data['fileIds']:
                entry = self.entries[fid]
                assert entry.path.startswith(self.source.path+'/')
                self.write(entry, self.entries[data['parentId']].path + '/' + entry.name)
            result = {'taskId': str(len(self.batch))}
        elif op == 'get_task_status':
            result = {'status': 2}
        elif op == 'rename':
            entry = self.entries[data['fileId']]
            self.write(entry, dirname(entry.path) + '/' + data['newName'])
            result = {}
        else:
            raise AssertionError(op)
        return {'data': result}

    def write(self, entry, path):
        assert path.startswith(self.archive.path + '/')
        assert not any(e.path.casefold() == path.casefold() for e in self.entries.values())
        self.entries[entry.id] = replace(entry, path=path)


def metadata(config, rules, store):
    lookup = TMDB(None, config, rules, store=store)
    lookup.match = AsyncMock(return_value=('tv', 240193))
    lookup.detail = AsyncMock(return_value=dict(id=240193, name=TITLE, first_air_date='2017-06-03'))
    lookup.request = AsyncMock(return_value=dict(season_number=1, episodes=[
        dict(episode_number=i, air_date=f'{2017+i%10}-01-01') for i in range(1, 97)]))
    lookup.has_ai = lambda: True
    # Adversarial response: assign the sort number to anything sent for inference.
    lookup.ai = AsyncMock(side_effect=lambda name, *a, **kw: Clues(title=TITLE, kind='tv', season=1,
                                                                  episodes=(int(name.split('-')[0]),)))
    return lookup


async def replay(rows, include_specials):
    sim = Replay()
    async with AsyncExitStack() as stack:
        store = Store(stack.enter_context(tempfile.TemporaryDirectory()))
        stack.callback(store.db.close)
        store.set('cloud_cache_owner', 'fixture')
        cloud = Cloud(store)
        stack.push_async_callback(cloud.http.aclose)
        cloud.token = AsyncMock(return_value='fixture')
        cloud._raw = sim.rpc
        org = Organizer(store, asyncio.Lock(), directory_clear=SimpleNamespace(cloud=cloud))
        stack.push_async_callback(org.http.aclose)
        org.note = Mock()
        config = dict(enabled=True, mode='builtin', cd2_url='http://cd2', source=sim.source.path,
                      archive=sim.archive.path, retired='', wash=True, quality='balanced', rename=True, naming='standard')
        org.config = lambda *_: config
        rules = Rules([RULES], '', f'tv:\n  {CATEGORY}: {{}}')
        scope = organizer_scope(config, sim.source, 1)
        run = ScanRun(99, 1, resumed=True, scan_identity=[scope, sim.archive.id, 'g'])
        drive = SimpleNamespace(address='cd2', stat=sim.stat, uses_guangya=lambda *_: True)
        context = SimpleNamespace(scope=scope, source=sim.source, run=run, config=config, rules=rules,
                                  lookup=metadata(config, rules, store), read_drive=drive,
                                  write_drive=SimpleNamespace(directories=True))
        members = []
        results = Counter()
        lookup = metadata(config, rules, store)
        for i, (name, size, selected) in enumerate(rows, 1):
            file = Entry(sim.entries['13'].path+'/'+name, str(100+i), size=size, account='g',
                         modified='2024-01-01T00:00:00Z', optical_hash=(3, f'{i:040x}'))
            sim.entries[file.id] = file
            match = EP.search(file.name)
            try:
                clues, _ = await lookup.recognize(file)
                results['correct' if match and clues.season == 1 and clues.episodes == (int(match[1]),)
                        else 'wrong' if match else 'special_as_regular'] += 1
            except Review:
                results['regular_review' if match else 'special_review'] += 1
            if selected and (match or include_specials):
                row = org.discover(scope, file)
                # This one was already planned before CD2 lost sight of the season.
                prior = 'waiting'
                if file.name.startswith('51-') and match and match[1] == '47':
                    prior = 'planned'
                    destination = sim.show.path + f'/Season 01/{TITLE} - S01E47.mp4'
                    org.update(row['id'], state=prior, destination=destination,
                               plan=json.dumps(dict(tmdb=240193, destination=destination)))
                members.append(dict(jid=row['id'], parent_id='14' if '/' in name else '13',
                                    entry=asdict(file), prior=prior))
                run.pending_entries[file.path] = file
        print('Recognition', dict(results), 'AI stub calls', lookup.ai.await_count)
        policy = dict(run=99, profile=1, identity=run.scan_identity, owner='fixture', root_id=sim.source.id,
                      source=sim.source.path, archive=sim.archive.path, members=members, seal='fixture')
        with (patch('app.organizer_recovery.grant', return_value=policy),
              patch('app.cloud.wait_guangya_send', sim.admit), patch('app.cloud.time', sim),
              patch('app.cloud.asyncio', SimpleNamespace(Event=asyncio.Event, sleep=sim.sleep))):
            await recover_granted(org, context)
        items = store.rows('SELECT state,source,destination,message FROM organizer_files')
        done = [r for r in items if r['state'] == 'done']
        wrong = []
        for item in done:
            match = EP.search(basename(item['source']))
            if not match or not re.search(rf'S01E{int(match[1]):02d}(?!\d)', basename(item['destination'])):
                wrong.append(basename(item['source'])[:2])
        print('End-to-end', Counter(r['state'] for r in items), 'wrong', wrong, 'AI stub calls', context.lookup.ai.await_count,
              'reason', Counter(r['message'] for r in items if r['state'] != 'done').most_common(3))
        stats = sim.clock.status(sim.now)
        assert stats['requests'] == sim.stats.total() and stats['peak'] <= 5
        print(dict(sim.stats), 'batches', dict(Counter(sim.batch)), stats)
        if done:
            print('Seconds %.2f, hourly %.2f, per 100 %.2f, correct hourly %.2f' %
                  (sim.monotonic(), len(done)*3600/sim.monotonic(), stats['requests']*100/len(done),
                   (len(done)-len(wrong))*3600/sim.monotonic()))


async def contention():
    """Use the real, shared scheduler and wall clock, with no network transport."""
    with tempfile.TemporaryDirectory() as directory:
        store = Store(directory)
        cloud = Cloud(store)
        calls = []
        started = time.monotonic()

        async def send(url, payload, token):
            calls.append(('playback' if url == DOWNLOAD_API else basename(url), time.monotonic() - started))
            return {}

        cloud._raw = send
        try:
            # Occupy the first slot. The background receipt will be waiting
            # for admission when the player arrives.
            await wait_guangya_send('status')
            async with asyncio.timeout(15), asyncio.TaskGroup() as group:
                group.create_task(cloud.raw(API + '/get_task_status', {}, probe=True))
                await asyncio.sleep(.02)
                group.create_task(cloud.raw(API + '/file/get_file_list', {}, probe=True))
                group.create_task(cloud.raw(DOWNLOAD_API, {}))
                for _ in range(7):
                    for lane in GUANGYA_LANES:
                        group.create_task(wait_guangya_send(lane))
            status = guangya_status()
            print('Shared clock', status, 'native seconds', [(op, round(t, 3)) for op, t in calls])
            assert [op for op, _ in calls] == ['playback', 'get_task_status', 'get_file_list']
            assert all(b[1] - a[1] >= 2 for a, b in zip(calls, calls[1:]))
            assert status['peak'] <= status['limit'] == 5
        finally:
            await cloud.http.aclose()
            store.db.close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--sample', type=Path)
    parser.add_argument('--include-specials', action='store_true')
    parser.add_argument('--contention', action='store_true', help='Exercise real pacing with simultaneous CD2 and playback demand')
    args = parser.parse_args()
    if args.contention:
        asyncio.run(contention())
    else:
        asyncio.run(replay(json.loads(args.sample.read_text('utf-8')) if args.sample else sample(), args.include_specials))
