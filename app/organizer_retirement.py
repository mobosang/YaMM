import asyncio
from collections import defaultdict
from datetime import datetime, timedelta
import json
import logging
from posixpath import basename, dirname
import time

from .cloud import CloudError
from .directory_clear import cloud_folder_at, retired_file_spec
from .store import TRANSFER_DAY_TIMEZONE


logger = logging.getLogger(__name__)
GUANGYA = '/光鸭云盘'


def next_retirement_cleanup(now, when):
    timestamp = datetime.fromtimestamp(now, TRANSFER_DAY_TIMEZONE)
    hour, minute = map(int, when.split(':'))
    due = timestamp.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if due <= timestamp:
        due += timedelta(days=1)
    return due.timestamp()


def retirement_status(store, profile_id):
    runs = store.rows('''SELECT id,created,state,message FROM organizer_retirement_runs
        WHERE profile_id=? ORDER BY id DESC LIMIT 1''', (profile_id,))
    if not runs:
        return None
    run = runs[0]
    clears = store.rows('SELECT state,error FROM directory_clears WHERE retirement_run_id=?', (run['id'],))
    if clears:
        states = {row['state'] for row in clears}
        if 'uncertain' in states:
            run['state'] = 'uncertain'
        elif states & {'queued', 'running'}:
            run['state'] = 'running'
        elif 'blocked' in states:
            run['state'] = 'blocked'
        else:
            run['state'] = 'done'
        errors = list(dict.fromkeys(row['error'] for row in clears if row['error']))
        if errors:
            run['message'] = ' · '.join(errors)
    parts = store.rows('''SELECT p.state,p.ids FROM directory_clear_parts p JOIN directory_clears c ON c.id=p.clear_id
        WHERE c.retirement_run_id=?''', (run['id'],))
    run['total'] = sum(len(json.loads(part['ids'])) for part in parts)
    run['done'] = sum(len(json.loads(part['ids'])) for part in parts if part['state'] == 'done')
    return run


class OrganizerRetirement:
    def __init__(self, store, cloud, organizer, clear):
        self.store, self.cloud, self.organizer, self.clear = store, cloud, organizer, clear

    def expired(self, profile_id, root, cutoff):
        paths = defaultdict(dict)
        claimed = {row['file_id'] for row in self.store.rows('SELECT file_id FROM directory_clear_claims')}
        for row in self.store.rows('''SELECT plan,cursor FROM organizer_files
            WHERE profile_id=? AND cursor>0 AND updated<=? AND plan!='' ''', (profile_id, cutoff)):
            plan = json.loads(row['plan'])
            if plan['settings'].get('retired') != root:
                continue
            for step in plan['steps'][:row['cursor']]:
                dest, entry = step['destination'], step['entry']
                if step['retire'] and step['mode'] == 'move' and dest.startswith(root + '/') and entry['id'] not in claimed:
                    path = dest.removeprefix(self.store.guangya_mount())
                    paths[dirname(path)][entry['id']] = (basename(path), entry['size'])
        return paths

    async def snapshots(self, paths):
        folders = {}
        for path, candidates in paths.items():
            parent = await cloud_folder_at(self.cloud, path, folders)
            if not parent:
                continue
            matches = []
            for row in await self.cloud.pages('/file/get_file_list', {'parentId': parent}):
                item = retired_file_spec(row)
                if item['kind'] == 1 and candidates.get(item['id']) == (item['name'], item['size']):
                    matches.append(item)
            if matches:
                yield parent, path, matches

    async def tick(self, now=None):
        now = time.time() if now is None else now
        owner = self.store.get('cloud_cache_owner')
        if not owner or not self.store.get('cloud_token') or self.clear.busy():
            return
        due = self.store.rows('SELECT profile_id FROM organizer_retirement_schedule WHERE next_at<=? ORDER BY next_at,profile_id LIMIT 1', (now,))
        if not due:
            return
        profile_id = due[0]['profile_id']
        config = self.organizer.config(profile_id)
        root = config['retired']
        if not config['retired_cleanup'] or not root.startswith(self.store.guangya_mount() + '/'):
            self.store.execute('DELETE FROM organizer_retirement_schedule WHERE profile_id=?', (profile_id,))
            return
        async with self.cloud.operation_lock:
            paths = self.expired(profile_id, root, now - config['retired_keep_days'] * 86400)
            batches = []
            state, message = 'empty', '没有已到保留期的淘汰文件'
            if paths:
                try:
                    batches = [batch async for batch in self.snapshots(paths)]
                    state = 'queued' if batches else 'blocked'
                    found = sum(len(items) for _, _, items in batches)
                    missing = sum(len(items) for items in paths.values()) - found
                    message = f'已核实 {found} 个到期文件'
                    if missing:
                        message += f' · {missing} 个文件需另行核对'
                except (CloudError, ValueError, TimeoutError):
                    state, message = 'blocked', '光鸭淘汰目录读取或核对失败，等待下次计划'
            current = self.organizer.config(profile_id)
            if (any(current[k] != config[k] for k in ('retired', 'retired_cleanup', 'retired_keep_days', 'retired_cleanup_time'))
                    or owner != self.store.get('cloud_cache_owner')):
                return
            with self.store.db:
                run_id = self.store.db.execute('''INSERT INTO organizer_retirement_runs
                    (profile_id,retired_root,cloud_owner,created,state,message,keep_days,scheduled_time) VALUES (?,?,?,?,?,?,?,?)''',
                    (profile_id, root, owner, now, state, message, config['retired_keep_days'], config['retired_cleanup_time'])).lastrowid
                for parent, path, items in batches:
                    self.clear.queue_retirement(run_id, parent, path, items)
                due_at = next_retirement_cleanup(now, config['retired_cleanup_time'])
                self.store.db.execute('UPDATE organizer_retirement_schedule SET next_at=? WHERE profile_id=?', (due_at, profile_id))

    async def run(self):
        while True:
            try:
                await self.tick()
            except Exception:
                logger.exception('Scheduled retirement cleanup failed before submission')
            await asyncio.sleep(30)
