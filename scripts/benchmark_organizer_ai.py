"""Offline WMSC replay. Can also run unchanged against the 6669617 baseline.

Use python -m scripts.benchmark_organizer_ai. Only the fixture transport sees
requests. Timeouts advance the wall clock, never sleep or read the media.
"""
import asyncio
from collections import Counter
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from unittest.mock import patch

import httpx

from app.organizer import Organizer
from app.store import Store
from tests.test_organizer import ARCHIVE, FakeDrive, RULES, SOURCE


RELEASE = 'WMSC.2025.EP{}.HD1080P.X264.AAC.Mandarin.CHS.XLYS'
PROVIDERS = [
    {'url': 'https://primary.invalid/v1/chat/completions', 'model': 'basalt/Qwen4-35B-A3B-NVFP4'},
    {'url': 'https://backup.invalid/v1/chat/completions', 'model': 'zai/glm-5.3-flash'},
]


def add_release(drive, copies=3, episodes=28):
    for copy in range(copies):
        parent = SOURCE + '/' + RELEASE.format('01-28') + (f'({copy})' if copy else '')
        drive.add_folder(parent)
        for episode in range(1, episodes + 1):
            drive.add(parent + '/' + RELEASE.format(f'{episode:02}') + '.mkv', f'copy-{copy}-{episode}')


async def replay():
    clock = time.time()
    calls = []

    def service(request):
        nonlocal clock
        if request.method == 'GET':
            assert '/search/' in request.url.path
            return httpx.Response(200, json={'results': []})
        body = json.loads(request.content)
        filename = json.loads(body['messages'][1]['content'])['filename']
        episode = int(filename.split('.EP')[1][:2])
        if request.url.host == 'backup.invalid' and episode == limited_episode:
            calls.append((episode, '429'))
            return httpx.Response(429)
        calls.append((episode, 'timeout'))
        clock += 40
        raise httpx.ReadTimeout('offline timeout', request=request)

    drive = FakeDrive()
    add_release(drive)
    with TemporaryDirectory() as work, patch('time.time', side_effect=lambda: clock):
        store = Store(Path(work))
        client = httpx.AsyncClient(transport=httpx.MockTransport(service))
        organizer = Organizer(store, asyncio.Lock(), drive=lambda *_: drive, http=client)
        try:
            store.set('organizer_remote_rules', {'texts': [RULES], 'at': 1})
            organizer.save({'enabled': True, 'cd2_url': 'http://cd2.invalid', 'cd2_token': 'fixture',
                            'tmdb_token': 'fixture', 'source': SOURCE, 'archive': ARCHIVE, 'retired': '',
                            'stable_seconds': 0, 'wash': False, 'full_scan': False,
                            'organizer_strategy': 'local_index'})
            organizer.save_recognition({'ai_timeout': 40, 'ai_providers': PROVIDERS})
            # In the two observed windows the backup was rate-limited on
            # episodes 7 and 13. Suppressed calls consume no simulated time.
            for limited_episode in (7, 13):
                calls.clear()
                started = clock
                if not organizer.schedule_due(clock):
                    organizer.start(1)
                queued = organizer.ready_run()
                await organizer.execute_run(queued)
                result = store.rows('SELECT state,trigger FROM organizer_runs WHERE id=?', (queued['id'],))[0]
                deferred = store.rows("SELECT COUNT(*) AS n FROM organizer_files WHERE state='review'")[0]['n']
                print(json.dumps(dict(**result, limited_episode=limited_episode, requests=len(calls),
                                      outcomes=Counter(outcome for _, outcome in calls),
                                      episodes=sorted({ep for ep, _ in calls}), deferred=deferred,
                                      simulated_wait_seconds=round(clock - started))))
                clock += 6302  # gap between the two recorded attempts
            assert not drive.writes
        finally:
            await organizer.close()
            store.db.close()


if __name__ == '__main__':
    asyncio.run(replay())
