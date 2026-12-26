"""Persist cloud recycle requests and verify their receipts."""
import asyncio
import json
import time
import uuid
from collections import Counter
from posixpath import basename, dirname

import httpx

from .cd2 import Entry, cd2_read_lane
from .cloud import CloudError, TaskFailed
from .cleanup import file_spec
from .organizer_metrics import detail_work
from .organizer_native import NativePages


_EMPTY_STALE_BATCH = 128
_EMPTY_SCAN_CAN_SUBMIT = """r.state IN ('running','done') AND NOT EXISTS (
    SELECT 1 FROM organizer_runs held WHERE held.profile_id=r.profile_id AND (
        held.state='stopping' OR (held.state='paused' AND EXISTS (
            SELECT 1 FROM organizer_scan_checkpoints c WHERE c.run_id=held.id AND c.paused=1
        ))
    )
)"""


def retired_file_spec(row):
    spec = file_spec(row)
    spec['updated'] = row.get('utime') or row.get('updateTime') or row.get('modifyTime')
    return spec


async def cloud_folder_at(cloud, path, cache):
    current, prefix = '', ''
    for part in path.strip('/').split('/'):
        prefix += '/' + part
        if prefix not in cache:
            matches = [folder['id'] for folder in await cloud.folders(current) if folder['name'] == part]
            cache[prefix] = matches[0] if len(matches) == 1 and matches[0] else None
        current = cache[prefix]
        if current is None:
            break
    return current


class DirectoryClear:
    def __init__(self, store, cloud):
        self.store, self.cloud = store, cloud
        self.native_pages = NativePages()
        self._polls = {}
        self.store.execute("""CREATE INDEX IF NOT EXISTS cleanup_by_parent ON jobs(target_id)
            WHERE status='success' AND cleanup_state IN ('pending','blocked') AND cleanup_task=''""")
        self.reconcile_completed()

    def reconcile_completed(self, parent=None, changed=None):
        """On receipt, only reconcile affected jobs. On startup repair all interrupted updates."""
        query = """SELECT id,target_id,cleanup_targets,cleanup_folder FROM jobs
            WHERE status='success' AND cleanup_state IN ('pending','blocked') AND cleanup_task=''"""
        if parent is not None:
            query += ' AND target_id=?'
        for job in self.store.rows(query, (parent,) if parent is not None else ()):
            try:
                ids = {x['id'] for x in json.loads(job['cleanup_targets'])} if job['cleanup_targets'] else {job['cleanup_folder']}
            except (ValueError, KeyError, TypeError):
                continue
            if not ids or '' in ids or (changed is not None and ids.isdisjoint(changed)):
                continue
            # A claim alone does not prove success. Match each ID to its specific completed part,
            # including parts confirmed by a previous task and other batches in this task.
            confirmed = self.store.rows("""SELECT DISTINCT claim.file_id FROM json_each(?) wanted
                JOIN directory_clear_claims claim ON claim.file_id=wanted.value
                JOIN directory_clears c ON c.id=claim.clear_id
                JOIN directory_clear_parts p ON p.clear_id=c.id
                JOIN json_each(p.ids) actual ON actual.value=claim.file_id
                WHERE c.parent_id=? AND p.state='done'""", (json.dumps(list(ids)), job['target_id']))
            if len(confirmed) == len(ids):
                self.store.update_job(job['id'], cleanup_state='done', cleanup_error='已核实资源移入回收站',
                                      cleanup_completed_at=time.time())

    def targets(self):
        default = self.store.get('target', {'id': '', 'name': '/'})
        targets = {default['id']: default['name']}
        for row in self.store.rows('SELECT target_id,target_name FROM sources WHERE target_id IS NOT NULL UNION SELECT target_id,target_name FROM jobs'):
            targets.setdefault(row['target_id'], row['target_name'])
        return [{'id': key, 'name': value} for key, value in targets.items() if key]

    def busy(self):
        return bool(self.cloud.operation_lock.locked() or self.store.rows("SELECT id FROM jobs WHERE status IN ('preparing','submitting','submitted') OR cleanup_state IN ('deleting','submitted') LIMIT 1")
                    or self.store.rows("SELECT id FROM directory_clears WHERE state IN ('queued','running') LIMIT 1"))

    def pending_cleanup(self, ids):
        return bool(self.store.rows("""SELECT 1 FROM json_each(?) wanted
            JOIN cleanup_claims claim ON claim.file_id=wanted.value
            JOIN jobs j ON j.id=claim.job_id
            WHERE j.cleanup_state IN ('deleting','submitted','uncertain') LIMIT 1""", (json.dumps(ids),)))

    async def preview(self, parent):
        target = next((x for x in self.targets() if x['id'] == parent), None)
        if not target or not parent:
            raise ValueError('请选择已配置的转存目录；不支持清空云盘根目录')
        if self.busy():
            raise ValueError('有云端任务正在处理，请完成后再清空目录')
        try:
            rows = await asyncio.wait_for(
                self.cloud.pages('/file/get_file_list', {'parentId': parent}), timeout=45)
        except TimeoutError:
            raise ValueError('读取目录超时，可能正在等待云盘限流或网络响应；未提交删除，请稍后重新预览') from None
        items = [file_spec(x) for x in rows]
        if any(not x['id'] or x['id'] == parent or x['kind'] not in (1, 2) for x in items):
            raise ValueError('目录内容无法完整识别，已停止')
        claimed = {x['file_id'] for x in self.store.rows('SELECT file_id FROM directory_clear_claims')}
        if any(x['id'] in claimed for x in items):
            raise ValueError('目录中有已经提交过清空的目标，请先核对原任务和回收站；不会重复删除')
        if self.pending_cleanup([x['id'] for x in items]):
            raise ValueError('自动清理回执待核对，不能重复删除')
        if self.busy():
            raise ValueError('读取期间有任务开始处理，请稍后重新预览')
        token = uuid.uuid4().hex
        self.store.execute('INSERT INTO directory_clears(id,parent_id,parent_name,items,state,created) VALUES (?,?,?,?,?,?)',
                           (token,parent,target['name'],json.dumps(items,ensure_ascii=False),'draft',time.time()))
        return {'id':token,'name':target['name'],'items':items,'count':len(items),
                'folders':sum(x['kind']==2 for x in items),'files':sum(x['kind']==1 for x in items)}

    def confirm(self, token):
        rows = self.store.rows('SELECT * FROM directory_clears WHERE id=?',(token,))
        if not rows:
            raise ValueError('预览不存在，请重新预览')
        job = rows[0]
        if job['state'] != 'draft':
            return  # Duplicate clicks must never create new deletion requests.
        if time.time()-job['created'] > 300:
            raise ValueError('预览已超过五分钟，请重新核对目录')
        if self.busy():
            raise ValueError('有云端任务正在处理，请稍后重新预览')
        ids = [x['id'] for x in json.loads(job['items'])]
        if self.pending_cleanup(ids):
            raise ValueError('自动清理回执待核对，不能重复删除')
        with self.store.db:
            self.queue_parts(token, ids)

    def queue_parts(self, token, ids, *, state='queued'):
        for index in range(0,len(ids),100):
            self.store.db.execute('INSERT INTO directory_clear_parts(clear_id,part,ids,state) VALUES (?,?,?,?)',
                                  (token,index//100,json.dumps(ids[index:index+100]),'queued'))
        self.store.db.execute('UPDATE directory_clears SET state=? WHERE id=?',(state if ids else 'done',token))

    def queue_retirement(self, run_id, parent, path, items):
        token = uuid.uuid4().hex
        self.store.db.execute('''INSERT INTO directory_clears(id,parent_id,parent_name,items,state,created,retirement_run_id)
            VALUES (?,?,?,?,'queued',?,?)''', (token, parent, path, json.dumps(items, ensure_ascii=False), time.time(), run_id))
        self.queue_parts(token, [item['id'] for item in items])

    def queue_files(self, token, parent, path, items, run_id):
        """Persist the batch in the caller's transaction with the organizer intent."""
        ids = [item['id'] for item in items]
        self.store.db.execute("""INSERT INTO directory_clears
            (id,parent_id,parent_name,items,state,created,organizer_run_id)
            VALUES (?,?,?,?,'organizer_files',?,?)""",
            (token, parent, path, json.dumps(items, ensure_ascii=False), time.time(), run_id))
        self.queue_parts(token, ids, state='organizer_files')

    def unsent_files(self, token):
        # Claims and 'deleting' are committed together before any delete request.
        if not token:
            return False
        rows = self.store.rows("""SELECT c.state, p.state AS part, p.task FROM directory_clears c
            LEFT JOIN directory_clear_parts p ON p.clear_id=c.id WHERE c.id=?""", (token,))
        if any(r['state'] != 'organizer_files' or r['part'] != 'queued' or r['task'] for r in rows):
            return False
        return not self.store.rows('SELECT 1 FROM directory_clear_claims WHERE clear_id=? LIMIT 1', (token,))

    async def stop_polls(self):
        polls = list(self._polls.values())
        for poll in polls:
            poll.cancel()
        await asyncio.gather(*polls, return_exceptions=True)

    async def file_receipt(self, token, owner):
        # Foreground recovery and the independent poller can see the same batch.
        key = (token, owner)
        if key not in self._polls:
            def finished(task):
                self._polls.pop(key, None)
                if not task.cancelled():
                    task.exception()  # Both waiters may have stopped.

            poll = asyncio.create_task(self._file_receipt(token, owner))
            self._polls[key] = poll
            poll.add_done_callback(finished)
        return await asyncio.shield(self._polls[key])

    async def _file_receipt(self, token, owner):
        parts = self.store.rows('SELECT state,task FROM directory_clear_parts WHERE clear_id=?', (token,))
        if not parts or not owner or owner != self.store.get('cloud_cache_owner'):
            return False
        part = parts[0]
        if part['state'] == 'done':
            return True
        if part['state'] == 'blocked':
            raise TaskFailed('光鸭原生回收失败，不重发')
        if part['state'] != 'submitted' or not part['task']:
            return False
        try:
            if not await self.cloud.task(part['task'], owner=owner):
                return False
        except TaskFailed:
            if owner != self.store.get('cloud_cache_owner'):
                return False
            with self.store.db as db:
                if not db.execute("UPDATE directory_clear_parts SET state='blocked' WHERE clear_id=? "
                                  "AND state='submitted' AND task=?", (token, part['task'])).rowcount:
                    return False
                db.execute("UPDATE directory_clears SET state='blocked',error='光鸭原生回收失败，不重发' WHERE id=?", (token,))
            raise
        except Exception:
            return False
        if owner != self.store.get('cloud_cache_owner'):
            return False
        with self.store.db:
            if not self.store.db.execute("UPDATE directory_clear_parts SET state='done' WHERE clear_id=? "
                                         "AND state='submitted' AND task=?", (token, part['task'])).rowcount:
                return False
            self.store.db.execute("UPDATE directory_clears SET state='done' WHERE id=?", (token,))
        receipt, = self.store.rows("""SELECT parent_id,ids FROM directory_clears c
            JOIN directory_clear_parts p ON p.clear_id=c.id WHERE c.id=?""", (token,))
        self.native_pages.confirmed(owner, receipt['parent_id'], json.loads(receipt['ids']))
        self.reconcile_completed(receipt['parent_id'], json.loads(receipt['ids']))
        self.cloud.history_cache.clear()
        return True

    def queue_organizer_empty(self, run_id, path, folder_id, source, scope, cd2_url, *,
                              after_organizing=False, residue=None, native=False):
        owner = self.store.get('cloud_cache_owner')
        mount = self.store.guangya_mount()
        if not owner or not folder_id or not path.startswith(source.path + '/') or not source.path.startswith(mount + '/'):
            return
        ids = [folder_id]
        with self.store.db:
            if self.store.rows('''SELECT 1 FROM directory_clear_claims WHERE file_id=?
                UNION ALL
                SELECT 1 FROM directory_clears c JOIN directory_clear_parts p ON p.clear_id=c.id
                JOIN organizer_runs r ON r.id=c.organizer_run_id
                WHERE c.state='organizer_empty' AND p.ids=?
                  AND (p.state!='queued' OR p.task!='' OR
                       ((c.organizer_run_id=? OR r.state IN ('running','done'))
                        AND (json_type(c.items,'$[0].native_account') IS NOT NULL)=?
                        AND json_extract(c.items,'$[0].scope')=?
                        AND json_extract(c.items,'$[0].owner')=?)) LIMIT 1''',
                               (folder_id, json.dumps(ids), run_id, native, scope, owner)):
                return True
            token = uuid.uuid4().hex
            item = {'id': folder_id, 'path': path, 'source': source.path, 'source_id': source.id,
                    'scope': scope, 'cd2_url': cd2_url, 'owner': owner, 'after_organizing': after_organizing}
            if native:
                item['native_account'] = source.account
            if residue:
                item['residue'] = sorted(residue)
            # Older workers ignore this state, including after rolling back the container.
            self.store.db.execute('''INSERT INTO directory_clears
                (id,parent_id,parent_name,items,state,created,organizer_run_id) VALUES (?,'',?,?,'organizer_empty',?,?)''',
                                  (token, dirname(path[len(mount):]), json.dumps([item], ensure_ascii=False), time.time(), run_id))
            self.queue_parts(token, ids, state='organizer_empty')
        return True

    def organizer_empty_config(self, organizer, job, item):
        try:
            config = organizer.config(job['profile_id'])
        except ValueError:
            return None
        source = item['source']
        mount = self.store.guangya_mount()
        if (config['enabled'] and config['mode'] != 'external'
                and config['source'] == source
                and bool(config.get('guangya_native')) == ('native_account' in item)
                and (config.get('native_account') == item['native_account'] if 'native_account' in item
                     else config['cd2_url'] == item['cd2_url'])
                and source.startswith(mount + '/') and item['path'].startswith(source + '/')
                and dirname(item['path'][len(mount):]) == job['parent_name']
                and item['owner'] == self.store.get('cloud_cache_owner')):
            return config
        return None

    def finish_organizer_empty(self, organizer, job, item, state, message, level='warning'):
        # During read-only preflight a profile can be removed and its run ID reused.
        if self.store.rows("SELECT 1 FROM directory_clears WHERE id=? AND state='blocked'", (job['id'],)):
            return
        self.stop(job['id'], state, message if level == 'warning' else '')
        run_id = job['organizer_run_id']
        message = f'{message}：{item["path"]}'
        run = organizer.active_run
        if run and run.id == run_id:
            organizer.note(run, message, level)
        else:
            self.store.execute('INSERT INTO organizer_events(run_id,created,level,message) VALUES (?,?,?,?)',
                               (run_id, time.time(), level, message))

    def _isolate_old_empty(self, now):
        """Retain the journal. Never translate a CD2 deletion into native authority or vice versa."""
        reason = '整理模式已切换，隔离旧空目录候选，保留原目录'
        with self.store.db as db:
            stale = db.execute(f"""
                UPDATE directory_clears SET state='blocked',error=? WHERE id IN (
                    SELECT c.id FROM directory_clears c
                    JOIN organizer_runs r ON r.id=c.organizer_run_id
                    JOIN organizer_profiles cfg ON cfg.id=r.profile_id
                    JOIN directory_clear_parts p ON p.clear_id=c.id AND p.part=0
                    WHERE c.state='organizer_empty' AND r.state='done' AND {_EMPTY_SCAN_CAN_SUBMIT}
                      AND p.state='queued' AND p.task='' AND p.next_at<=?
                      AND (json_type(c.items,'$[0].native_account') IS NOT NULL)
                           != COALESCE(json_extract(cfg.settings,'$.guangya_native'),0)
                      AND NOT EXISTS (SELECT 1 FROM directory_clear_claims
                                      WHERE file_id=json_extract(c.items,'$[0].id'))
                    LIMIT ?
                ) RETURNING organizer_run_id""", (reason, now, _EMPTY_STALE_BATCH))
            counts = Counter(row[0] for row in stale)
            db.executemany("INSERT INTO organizer_events(run_id,created,level,message) VALUES (?,?,'warning',?)",
                           [(run_id, now, f'{reason} · {count} 个') for run_id, count in counts.items()])

    async def step_organizer_empty(self, organizer):
        now = time.time()
        self._isolate_old_empty(now)
        # Receipts always win, then the running scan, then completed scans.
        rows = self.store.rows(f'''SELECT c.*,p.part,p.state AS part_state,p.task,r.profile_id
            FROM directory_clears c JOIN directory_clear_parts p ON p.clear_id=c.id
            JOIN organizer_runs r ON r.id=c.organizer_run_id
            WHERE c.state='organizer_empty' AND p.next_at<=?
              AND (p.state IN ('submitted','done') OR (p.state='queued' AND p.task='' AND {_EMPTY_SCAN_CAN_SUBMIT}))
            ORDER BY p.state='queued',r.state!='running',r.id DESC,c.created LIMIT 1''', (now,))
        if not rows:
            return
        job = rows[0]
        item, = json.loads(job['items'])
        if job['part_state'] in ('submitted', 'done'):
            await self.organizer_empty_receipt(organizer, job, item)
            return

        token = job['id']
        folder_id = item['id']
        path = item['path']
        config = self.organizer_empty_config(organizer, job, item)
        if not config:
            self.finish_organizer_empty(organizer, job, item, 'blocked', '整理方案或光鸭账号已变化，保留原目录')
            return

        def occupied():
            return (organizer.is_transfer_destination(path) or organizer.active_deletion(path + '/_')
                    or organizer.has_unfinished_files(item['scope'], path)
                    or self.store.rows('SELECT 1 FROM directory_clear_claims WHERE file_id=?', (folder_id,)))

        if self.cloud.operation_lock.locked():
            return
        if occupied():
            self.stop(token, 'blocked', '原目录仍被待处理任务使用')
            return
        if 'native_account' in item:
            await self._native_empty(organizer, config, job, item)
            return
        folders = {}
        try:
            parent = await cloud_folder_at(self.cloud, job['parent_name'], folders)
        except Exception:
            parent = None
        relative_source = config['source'].removeprefix(self.store.guangya_mount())
        if not parent or folders.get(relative_source) != item['source_id']:
            self.finish_organizer_empty(organizer, job, item, 'blocked', '无法核对源目录 ID，保留原目录')
            return
        async with self.cloud.operation_lock:
            if occupied():
                self.stop(token, 'blocked', '原目录仍被待处理任务使用')
                return
            try:
                manifest = await self.cloud.folders(parent)
                ids = [folder['id'] for folder in manifest if folder['name'] == basename(path)]
                verified = ids == [folder_id]
                if verified and item.get('residue'):
                    manifest = await self.cloud.cleanup_manifest(parent, folder_id, basename(path), root_verified=True)
                    current = sorted([pid, fid, kind, name, size if kind == 1 else 0]
                                     for pid, fid, kind, name, size, *_ in json.loads(manifest))
                    verified = current == item['residue']
                elif verified:
                    verified = await self.cloud.directory_is_empty(folder_id)
            except Exception:
                verified = False
            if not verified:
                self.finish_organizer_empty(organizer, job, item, 'blocked', '目录内容已变化或无法核实，保留原目录')
                return
            if not self.organizer_empty_config(organizer, job, item):
                self.finish_organizer_empty(organizer, job, item, 'blocked', '整理方案或光鸭账号已变化，保留原目录')
                return
            if not self.store.rows(f"""SELECT 1 FROM organizer_runs r JOIN directory_clears c
                    ON c.organizer_run_id=r.id WHERE c.id=? AND c.state='organizer_empty'
                    AND {_EMPTY_SCAN_CAN_SUBMIT}""", (token,)):
                return
            self.store.execute('UPDATE directory_clears SET parent_id=? WHERE id=?', (parent, token))
            if not await self.submit_part(job, job['part'], [folder_id], organizer_owner=item['owner']):
                self.finish_organizer_empty(organizer, job, item, 'uncertain', '原生回收提交结果不明，请核对回收站')

    @detail_work('empty')
    async def _native_empty(self, organizer, config, job, item):
        """A confirmed departure queues a candidate, never permission to recycle."""
        from .organizer import organizer_scope
        from .organizer_guangya import NativeDrive
        from .organizer_recovery import named

        path, token = item['path'], job['id']
        def eligible():
            return (self.organizer_empty_config(organizer, job, item)
                    and not organizer.is_transfer_destination(path) and not organizer.active_deletion(path + '/_')
                    and not organizer.has_unfinished_files(item['scope'], path)
                    and self.store.rows(f"""SELECT 1 FROM organizer_runs r JOIN directory_clears c
                        ON c.organizer_run_id=r.id WHERE c.id=? AND c.state='organizer_empty'
                        AND {_EMPTY_SCAN_CAN_SUBMIT}""", (token,)))

        def verify():
            view.check()
            if time.monotonic() - verified_at >= 10:
                raise ValueError('空目录复核已过期，保留原目录')
            if not eligible():
                raise ValueError('目录仍被占用或整理已暂停')

        try:
            view = NativeDrive(organizer.directory_guard, config)
            root = Entry(item['source'], item['source_id'], True, account=view.account)
            folder = Entry(path, item['id'], True, account=view.account)
            if (not root.id.isdecimal() or folder.id == root.id or item.get('residue')
                    or organizer_scope(config, root, job['profile_id']) != item['scope']):
                raise ValueError('源目录身份变化')
            parent_id = await view.attest(folder, root)
            # A parent with another file, subtitle or sibling is not empty.
            # Stop before spending requests listing its own parent.
            if not await self._native_empty_page(view, folder):
                self.stop(token, 'blocked', '目录仍有内容，保留原目录')
                return
            parent = Entry(dirname(path), parent_id, True, account=view.account)
            await view.attest(parent, root)
            member = named(await view.listing(parent), folder.name)
            if not member or not member.directory or member.id != folder.id:
                raise ValueError('父目录清单与目录详情不符')
        except Exception:
            self.finish_organizer_empty(organizer, job, item, 'blocked', '无法核实光鸭目录身份，保留原目录')
            return
        async with self.cloud.operation_lock:
            if not eligible():
                return
            try:
                await view.attest(folder, root, parent.id)
                if not await self._native_empty_page(view, folder):
                    raise ValueError('目录已变化')
                verified_at = time.monotonic()
                verify()
            except Exception:
                self.finish_organizer_empty(organizer, job, item, 'blocked', '空目录复核失败，保留原目录')
                return
            self.store.execute('UPDATE directory_clears SET parent_id=? WHERE id=?', (parent.id, token))
            if not await self.submit_part(job, job['part'], [folder.id], organizer_owner=item['owner'],
                                          before_send=verify):
                self.finish_organizer_empty(organizer, job, item, 'uncertain', '回收未确认，不重复提交')

    @staticmethod
    @detail_work('empty')
    async def native_empty_page(view, folder):
        await view.attest(folder, view.source)
        return await DirectoryClear._native_empty_page(view, folder)

    @staticmethod
    async def _native_empty_page(view, folder):
        # Only after a live detail check. Guangya returns {} for an empty folder.
        data = await view.read('/file/get_file_list', parentId=folder.id, page=0, pageSize=100)
        if data == {}:
            return True
        # A zero counter alone must not override an unrecognized collection,
        # a continuation token or a contradictory second listing field.
        return (isinstance(data, dict) and data.keys() <= {'total', 'hasMore', 'files', 'list'}
                and type(data.get('total')) in (int, str) and data.get('total') in (0, '0')
                and data.get('hasMore', False) is False
                and all(data.get(k) in (None, []) for k in ('files', 'list')))

    async def organizer_empty_receipt(self, organizer, job, item):
        token = job['id']
        if job['part_state'] == 'submitted':
            if item['owner'] != self.store.get('cloud_cache_owner'):
                self.finish_organizer_empty(organizer, job, item, 'uncertain', '光鸭账号已切换，原生回收回执需核对')
                return
            try:
                done = await self.cloud.task(job['task'], owner=item['owner'])
            except TaskFailed:
                self.finish_organizer_empty(organizer, job, item, 'blocked', '光鸭原生回收失败，保留原任务回执')
                return
            except Exception:
                done = False
            if not done:
                self.store.execute('UPDATE directory_clear_parts SET next_at=? WHERE clear_id=?', (time.time()+60, token))
                return
            self.store.execute("UPDATE directory_clear_parts SET state='done' WHERE clear_id=?", (token,))
            self.reconcile_completed(job['parent_id'], [item['id']])
            self.cloud.history_cache.clear()
        self.store.forget_organizer_directory(job['profile_id'], item['scope'], item['path'], item['id'])
        config = self.organizer_empty_config(organizer, job, item)
        if config and 'native_account' in item:
            # Only a successful task unlocks the next level. The same scope
            # check and new live proofs apply at every level, excluding root.
            parent = dirname(item['path'])
            if parent.startswith(item['source'] + '/'):
                root = Entry(item['source'], item['source_id'], True, account=item['native_account'])
                self.queue_organizer_empty(job['organizer_run_id'], parent, job['parent_id'], root,
                                           item['scope'], item['cd2_url'], native=True, after_organizing=True)
        elif config:
            run = organizer.active_run
            rate = run.request_rate if run and run.profile_id == job['profile_id'] else None
            try:
                async with organizer.scan_drive(config, None, request_rate=rate) as drive:
                    with cd2_read_lane('receipt'):
                        await drive.children(dirname(item['path']), refresh=True)
            except Exception:
                self.finish_organizer_empty(organizer, job, item, 'done', '已移入光鸭原生回收站，CD2 父目录刷新失败')
                return
        label = '残留目录' if item.get('residue') else '空目录'
        self.finish_organizer_empty(organizer, job, item, 'done', label + '已移入光鸭原生回收站', 'info')

    def retirement_valid(self, job):
        if job['retirement_run_id'] is None:
            return True
        rows = self.store.rows('''SELECT p.settings,r.retired_root,r.cloud_owner,r.keep_days,r.scheduled_time
            FROM organizer_retirement_runs r JOIN organizer_profiles p ON p.id=r.profile_id WHERE r.id=?''',
                               (job['retirement_run_id'],))
        if not rows:
            return False
        record = rows[0]
        config = json.loads(record['settings'])
        mount = self.store.guangya_mount()
        root = record['retired_root']
        relative = root.removeprefix(mount)
        return (config.get('retired_cleanup') is True and config.get('retired') == root
                and config.get('retired_keep_days') == record['keep_days']
                and config.get('retired_cleanup_time') == record['scheduled_time']
                and record['cloud_owner'] == self.store.get('cloud_cache_owner')
                and root.startswith(mount + '/')
                and (job['parent_name'] == relative or job['parent_name'].startswith(relative + '/')))

    def latest(self):
        rows = self.store.rows("""SELECT id,parent_name,state,error,created FROM directory_clears
            WHERE state!='draft' AND retirement_run_id IS NULL AND organizer_run_id IS NULL ORDER BY created DESC LIMIT 1""")
        if not rows:
            return None
        job = rows[0]
        parts = self.store.rows('SELECT state,COUNT(*) n FROM directory_clear_parts WHERE clear_id=? GROUP BY state',(job['id'],))
        job['done'] = sum(x['n'] for x in parts if x['state']=='done')
        job['total'] = sum(x['n'] for x in parts)
        return job

    def stop(self, token, state, error):
        self.store.execute('UPDATE directory_clears SET state=?,error=? WHERE id=?',(state,error,token))

    async def detached_file_receipt(self):
        """A changed profile cannot consume the old plan. Only poll its persisted task."""
        rows = self.store.rows("""SELECT f.id, f.plan, f.cursor, c.id AS token, p.state
            FROM organizer_files f JOIN organizer_profiles a ON a.id=f.profile_id
            JOIN directory_clears c ON c.id=json_extract(f.plan,'$.steps['||f.cursor||'].clear_id')
            JOIN directory_clear_parts p ON p.clear_id=c.id AND p.part=0
            WHERE f.state IN ('moving','uncertain') AND json_valid(f.plan)
              AND p.state IN ('submitted','done','blocked') AND p.next_at<=?
              AND json_extract(f.plan,'$.steps['||f.cursor||'].owner')=?
              AND (json_extract(a.settings,'$.enabled')=0 OR EXISTS (
                  SELECT 1 FROM json_each(f.plan,'$.settings') s
                  WHERE s.value IS NOT json_extract(a.settings,'$.'||s.key)))
            ORDER BY p.next_at,f.id LIMIT 1""", (time.time(), self.store.get('cloud_cache_owner')))
        if not rows:
            return False
        row = rows[0]
        token, cursor = row['token'], row['cursor']
        plan = json.loads(row['plan'])
        try:
            success = row['state'] != 'blocked' and await self.file_receipt(token, plan['steps'][cursor]['owner'])
            if not success and row['state'] == 'submitted':
                self.store.execute("""UPDATE directory_clear_parts SET next_at=?
                    WHERE clear_id=? AND state='submitted'""", (time.time() + 60, token))
                return True
        except TaskFailed:
            success = False
        # Never execute further writes from a detached plan against the new profile.
        finished = success and cursor + 1 == len(plan['steps']) and (
            plan.get('manual_remove') or plan.get('wash_rejection'))
        message = '原方案回收已确认，配置已变更，请核对剩余步骤' if success else '原方案回收失败，请核对原任务'
        self.store.execute("""UPDATE organizer_files SET state=?,cursor=?,message=?,updated=?,retry_count=0,retry_at=0
            WHERE id=? AND cursor=? AND plan=? AND state IN ('moving','uncertain')""",
            ('retired' if finished else 'review', cursor + int(success), plan['message'] if finished else message,
             time.time(), row['id'], cursor, row['plan']))
        return True

    async def step(self):
        if await self.detached_file_receipt():
            return True
        jobs = self.store.rows("SELECT * FROM directory_clears WHERE state IN ('queued','running') ORDER BY created LIMIT 1")
        if not jobs:
            return False
        job = jobs[0]
        token = job['id']
        parts = self.store.rows("SELECT * FROM directory_clear_parts WHERE clear_id=? AND state!='done' ORDER BY part LIMIT 1",(token,))
        if not parts:
            self.stop(token,'done','')
            self.cloud.history_cache.clear()
            return True
        part = parts[0]
        if part['state'] == 'submitted':
            if job['retirement_run_id'] is not None:
                owner = self.store.rows('SELECT cloud_owner FROM organizer_retirement_runs WHERE id=?', (job['retirement_run_id'],))
                if not owner or owner[0]['cloud_owner'] != self.store.get('cloud_cache_owner'):
                    self.stop(token,'uncertain','光鸭账号已切换，原清理回执需核对')
                    return True
            if time.time() < part['next_at']:
                return True
            try:
                if await self.cloud.task(part['task']):
                    self.store.execute("UPDATE directory_clear_parts SET state='done' WHERE clear_id=? AND part=?",(token,part['part']))
                    self.reconcile_completed(job['parent_id'], json.loads(part['ids']))
                else:
                    self.store.execute('UPDATE directory_clear_parts SET next_at=? WHERE clear_id=? AND part=?',(time.time()+60,token,part['part']))
            except TaskFailed:
                self.stop(token,'blocked','云端删除失败，可能部分完成，请核对；不会重发')
            except Exception:
                self.store.execute('UPDATE directory_clear_parts SET next_at=? WHERE clear_id=? AND part=?',(time.time()+60,token,part['part']))
            return True
        if part['state'] != 'queued':
            self.stop(token,'uncertain','提交状态不明，请核对；不会重发')
            return True
        if not self.retirement_valid(job):
            self.stop(token,'blocked','淘汰清理设置或光鸭账号已变化，暂停后续删除')
            return True
        ids = json.loads(part['ids'])
        claimed = {x['file_id'] for x in self.store.rows('SELECT file_id FROM directory_clear_claims')}
        if set(ids) & claimed:
            self.stop(token,'blocked','部分目标已提交过删除，停止重复删除，请核对原任务')
            return True
        try:
            if job['retirement_run_id'] is not None and await cloud_folder_at(self.cloud, job['parent_name'], {}) != job['parent_id']:
                raise ValueError('淘汰目录已移动')
            rows = await self.cloud.pages('/file/get_file_list',{'parentId':job['parent_id']})
            snapshot = retired_file_spec if job['retirement_run_id'] is not None else file_spec
            live = {x['id']:x for x in map(snapshot,rows)}
            expected = {x['id']:x for x in json.loads(job['items'])}
            if any(fid not in live or live[fid] != expected[fid] for fid in ids):
                raise ValueError('changed')
        except Exception:
            self.stop(token,'blocked','目录已变化或无法核对，已停止后续删除；请重新预览')
            return True
        if not self.retirement_valid(job):
            self.stop(token,'blocked','淘汰清理设置或光鸭账号已变化，暂停后续删除')
            return True
        await self.submit_part(job, part['part'], ids)
        return True

    def _reserve_part(self, job, part, ids, organizer_owner, stage):
        token = job['id']
        # Persist before the destructive call. Suspend overlapping automatic cleanup.
        with self.store.db:
            self.store.db.execute('BEGIN IMMEDIATE')
            if self.pending_cleanup(ids):
                if stage:
                    raise ValueError('自动清理回执待核对，不能重复删除')
                self.store.db.execute("UPDATE directory_clears SET state='blocked',error='自动清理回执待核对，不能重复删除' WHERE id=?", (token,))
                return False
            if stage:
                stage()
            if not self.store.db.execute("""UPDATE directory_clear_parts SET state='deleting'
                    WHERE clear_id=? AND part=? AND state='queued' AND task=''""", (token, part)).rowcount:
                raise ValueError('该清理批次已处理，不能重复提交')
            if organizer_owner is not None:
                marks = ','.join('?' for _ in ids)
                self.store.db.execute(f"""UPDATE jobs SET cleanup_state='blocked',cleanup_error='该资源已进入光鸭原生回收流程'
                    WHERE cleanup_state='pending' AND id IN (SELECT job_id FROM cleanup_claims WHERE file_id IN ({marks}))""", ids)
            elif job['retirement_run_id'] is not None:
                marks = ','.join('?' for _ in ids)
                self.store.db.execute(f"""UPDATE jobs SET cleanup_state='blocked',cleanup_error='淘汰计划清理正在处理此文件'
                    WHERE cleanup_state='pending' AND id IN (SELECT job_id FROM cleanup_claims WHERE file_id IN ({marks}))""", ids)
            else:
                self.store.db.execute("UPDATE jobs SET cleanup_state='blocked',cleanup_error='该目录已执行一键清空，请核对资源' WHERE target_id=? AND cleanup_state='pending'",(job['parent_id'],))
            self.store.db.executemany('INSERT INTO directory_clear_claims VALUES (?,?)',[(fid,token) for fid in ids])
            self.store.db.executemany('INSERT OR REPLACE INTO cleanup_claims VALUES (?,-1)',[(fid,) for fid in ids])
            if organizer_owner is None:
                self.store.db.execute("UPDATE directory_clears SET state='running' WHERE id=?",(token,))
        return True

    async def submit_part(self, job, part, ids, *, organizer_owner=None, stage=None, before_send=None,
                          reserve_on_send=False):
        token = job['id']
        reserved = False

        def reserve():
            nonlocal reserved
            if reserved:
                raise ValueError('回收意图已提交，不能重复删除')
            reserved = self._reserve_part(job, part, ids, organizer_owner, stage)

        if reserve_on_send:
            if not organizer_owner or not stage or before_send:
                raise ValueError('缺少发送前回收授权检查')
            before_send = reserve
        else:
            reserve()
            if not reserved:
                return False
        try:
            kwargs = {'expected_owner': organizer_owner} if organizer_owner is not None else {}
            if before_send:
                kwargs['before_send'] = before_send
            task = await self.cloud.delete_cleanup_targets(ids, **kwargs)
        except Exception as error:
            # A veto before the transaction committed leaves no claim and no
            # unknown receipt. A lost reply after commit must never be retried.
            if not reserved:
                if isinstance(error, (CloudError, OSError, httpx.HTTPError)):
                    raise ValueError('光鸭回收授权核验未完成，未提交删除') from error
                raise
            self.stop(token,'uncertain','删除结果不明，请核对回收站；不会重发')
            return False
        if not reserved:
            raise ValueError('回收发送前未登记删除意图，请核对')
        wait = 2 if organizer_owner is not None else 60
        self.store.execute("UPDATE directory_clear_parts SET state='submitted',task=?,next_at=? WHERE clear_id=? AND part=?",(task,time.time()+wait,token,part))
        return True
