"""Offline CD2 + Guangya fakes. Replay the six observed batch sizes, never a real task ID."""
import asyncio
import json
import time
from collections import Counter
from unittest.mock import AsyncMock

from app.cloud import Cloud
from app.organizer import organizer_scope
from tests.test_organizer import OrganizerTests, SOURCE

SIZES = (32, 32, 32, 18, 22, 19)


EXTENDED = SIZES + (32, 32, 18, 32, 32, 32, 32, 32, 32, 32, 25, 16, 32, 21, 32, 32, 32, 32, 32, 32, 32, 32)


async def replay(pending=False, scattered=False, drift=False, sizes=SIZES):
    case = OrganizerTests()
    await case.asyncSetUp()
    org, drive, store = case.scan, case.drive, case.store
    cloud = case.native_cloud()
    calls = Counter()
    org.save({'stable_seconds': 0})
    scope = organizer_scope(org.config(), drive.entries[SOURCE], 1)
    listing = drive.children

    async def children(*args, **kwargs):
        calls['cd2'] += 1
        return await listing(*args, **kwargs)

    async def page(url, payload):
        assert url == '/file/get_file_list'
        calls['pages'] += 1
        start = payload['page'] * payload['pageSize']
        return {'list': rows[start:start + 100], 'total': len(rows)}

    async def delete(ids, **kw):
        calls['delete'] += 1
        assert kw == {'expected_owner': 'owner'} and set(ids) == current
        if not pending:
            rows[:] = [r for r in rows if r['fileId'] not in current]
            for path, e in list(drive.entries.items()):
                if e.id in current:
                    del drive.entries[path]
        return f"task-{calls['delete']}"

    async def status(task):
        calls['poll'] += 1
        return not pending

    drive.children = children
    cloud.pages = Cloud.pages.__get__(cloud)
    cloud.call = page
    cloud.delete_cleanup_targets = AsyncMock(side_effect=delete)
    cloud.task = AsyncMock(side_effect=status)
    rows = [dict(fileId=str(i), fileName=f'file-{i}.mp4', fileSize=9000, resType=1)
            for i in range(3312)]
    indices = [(i * 211 % 3312 if scattered else 1450 + i) for i in range(sum(sizes))]
    pages = []
    try:
        for count in sizes:
            if drift and len(pages) == 2:
                rows.reverse()  # Same count, different page order before batch 3.
            current = set()
            ids = []
            for _ in range(count):
                i = indices.pop(0)
                path = SOURCE + f'/file-{i}.mp4'
                drive.add(path, str(i))
                entry = drive.entries[path]
                current.add(entry.id)
                next(r for r in rows if r['fileId'] == entry.id)['fileSize'] = entry.size
                row = org.discover(scope, entry)
                org.update(row['id'], state='review')
                ids.append(row['id'])
            await org.batch_review_action(1, 'remove', ids)
            old = calls['pages']
            org.start(1)
            await org.execute_run(org.ready_run())
            pages.append(calls['pages'] - old)
            if pending:
                # Reproduce a long scan without foreground recovery of previous batches.
                store.execute("UPDATE organizer_files SET retry_at=? WHERE state='uncertain'", (time.time()+3600,))
                for path, e in list(drive.entries.items()):
                    if e.id in current:
                        del drive.entries[path]
        before = dict(calls)
        if pending and hasattr(org, 'receipts'):
            pending = False
            store.execute("UPDATE directory_clear_parts SET next_at=0")
            for _ in sizes:
                await org.receipts.step()
        states = {r['state']: r['n'] for r in store.rows('SELECT state,count(*) n FROM organizer_files GROUP BY state')}
        assert calls['delete'] == len(sizes) and states == {('uncertain' if pending else 'retired'): sum(sizes)}, (calls, states)
        return dict(pages=pages, before=before, final=dict(calls), states=states)
    finally:
        await cloud.http.aclose()
        await org.close()
        await case.tmdb.aclose()
        store.db.close()
        case.directory.cleanup()


if __name__ == '__main__':
    for args in ({}, {'scattered': True}, {'drift': True}, {'pending': True},
                 {'pending': True, 'sizes': EXTENDED}):
        print(args, json.dumps(asyncio.run(replay(**args))))
