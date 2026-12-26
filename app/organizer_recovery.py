"""Opt-in recovery for one sealed checkpoint. No delete, overwrite or broad CD2 fallback."""
import asyncio
import hashlib
import json
import os
import time
import unicodedata
from contextlib import nullcontext
from dataclasses import replace
from posixpath import basename, dirname, splitext

import httpx

from . import strm_queue
from .cd2 import DriveError, Entry, IncompleteDirectory, drive_path, path_segment
from .cloud import CloudError
from .organizer_directories import agrees, native_entry, native_modified
from .organizer_discovery import checkpoint_entry, video
from .organizer_lookup import LookupError
from .organizer_metrics import detail_subject
from .organizer_rules import Review, SEASON_EPISODE, check_special


MOVE_LIMIT = 4
MOVE_PROOF_SECONDS = 10
RECOVERY_ERRORS = (Review, DriveError, LookupError, CloudError, httpx.HTTPError, ValueError)


class ExpiredMove(IncompleteDirectory):
    """The final send callback rejected the move before any intent or RPC."""


def require(condition, message):
    if not condition:
        raise IncompleteDirectory('光鸭限定补录 · ' + message)


def grant(store):
    seal = os.environ.get('YAMM_RECOVERY_SHA256')
    if not seal:
        return None
    filename = os.environ.get('YAMM_RECOVERY_FILE')
    require(filename and filename.strip(), '未配置授权文件')
    path = store.path.parent / filename
    try:
        require(path.parent == store.path.parent and not path.is_symlink() and path.is_file(), '授权文件路径异常')
        raw = path.read_bytes()
    except OSError:
        raise IncompleteDirectory('光鸭限定补录 · 无法读取授权文件') from None
    require(hashlib.sha256(raw).hexdigest() == seal, '授权快照已变化')
    try:
        policy = json.loads(raw)
    except ValueError:
        raise IncompleteDirectory('光鸭限定补录 · 授权文件格式异常') from None
    require(isinstance(policy, dict) and {'run', 'profile', 'owner', 'root_id', 'source', 'archive'} <= policy.keys()
            and isinstance(policy.get('identity'), list) and len(policy['identity']) == 3
            and isinstance(policy.get('members'), list), '授权文件格式异常')
    policy['seal'] = seal
    members = policy['members']
    require(0 < len(members) <= 154 and all(
        isinstance(m, dict) and type(m.get('jid')) is int and 'prior' in m and isinstance(m.get('parent_id'), str)
        and isinstance(m.get('entry'), dict) and isinstance(m['entry'].get('id'), str)
        and isinstance(m['entry'].get('path'), str) for m in members), '授权清单格式异常')
    require(len({m['jid'] for m in members}) == len(members)
            and len({m['entry']['id'] for m in members}) == len(members), '授权清单不唯一')
    return policy


def name_key(name):
    return unicodedata.normalize('NFKC', path_segment(name)).casefold().rstrip(' .')


def named(entries, name):
    matches = [e for e in entries if name_key(e.name) == name_key(name)]
    require(len(matches) <= 1 and (not matches or matches[0].name == name), '存在同名或近似名称')
    return matches[0] if matches else None


def validate_steps(entry, plan, archive):
    end = plan['destination']
    require(end.startswith(archive + '/') and drive_path(end) == end and
            not plan.get('retired') and not plan.get('wash_rejection') and not plan.get('manual_remove')
            and not plan.get('local_winner') and not plan.get('batch_move') and plan.get('tmdb')
            and checkpoint_entry(plan['incoming']) == entry, '仅允许单文件正常归档')
    landed = dirname(end) + '/' + entry.name
    expected = [('move', entry.path, landed)]
    if landed != end:
        expected.append(('rename', landed, end))
    require([(s['mode'], s['source'], s['destination']) for s in plan['steps']] == expected
            and all(s['retire'] is False and checkpoint_entry(s['entry']) == entry for s in plan['steps']),
            '计划含改写其他资源或重名冲突，保留原文件')


class VerifiedView:
    """Listings guide planning only. Mutations require fresh bilateral proofs."""
    def detail_origin(self, root):
        return 'recovery'

    def __init__(self, drive, guard, policy):
        self.drive, self.guard, self.policy = drive, guard, policy
        self.owner = policy['owner']
        self.cloud = guard.cloud
        _, archive_id, account = policy['identity']
        self.source = Entry(policy['source'], policy['root_id'], True, account=account)
        self.archive = Entry(policy['archive'], archive_id, True, account=account)
        self.cache = {}
        # Per recovery pass. A shared task may fail or time out, too. That
        # should cause one poll sequence, not four back-to-back sequences.
        self.move_receipts = {}
        self.binding = guard.key(drive, self.archive.path)[:2]
        self.check()

    def check(self):
        require(self.owner and self.cloud and self.owner == self.binding[0]
                and self.guard.key(self.drive, self.archive.path)[:2] == self.binding
                and self.drive.uses_guangya(self.source.path) and self.drive.uses_guangya(self.archive.path),
                '账号或挂载已变化')

    async def read(self, endpoint, **args):
        result = await self.cloud.background_read(endpoint, args, self.owner, before_send=self.check)
        require(isinstance(result, dict), '接口响应异常')
        return result

    def check_ancestor(self, path, fid):
        parent = dirname(path)
        if parent in self.cache:
            known = named(self.cache[parent], basename(path))
            require(known and known.id == fid and known.directory, '分页与详情的祖先目录冲突')

    async def lineage(self, item, root, parent_id=None):
        """Prove the provider path and all known ancestor IDs, including a configured root."""
        require((item.path.startswith(root.path + '/') or (item.directory and item.path == root.path
                and item.id == root.id)) and item.id.isdecimal()
                and root.path.count('/') >= 2, '对象超出授权根目录')
        with detail_subject(self.detail_origin(root), item.directory):
            data = await self.read('/file/get_file_detail', fileId=item.id)
        info = data.get('fileInfo') or {}
        name = item.path.split('/', 2)[2]
        require(isinstance(info, dict) and isinstance(info.get('fullParentIds', ''), str), '详情格式异常')
        ancestry = info.get('fullParentIds', '').strip('/')
        ids = ancestry.split('/') if ancestry else []
        actual_parent = str(info.get('parentId', ''))
        require(data.get('location') == name and info.get('fileName') == item.name
                and len(ids) == name.count('/') and all(i.isdecimal() for i in ids)
                and len(set(ids)) == len(ids) and item.id not in ids
                and (ids[-1] == actual_parent if ids else actual_parent in ('', '0'))
                and (not parent_id or parent_id == actual_parent)
                and (item.path == root.path or ids[root.path.count('/')-2] == root.id)
                and str(info.get('fileId')) == item.id and info.get('resType') == (2 if item.directory else 1)
                and not info.get('isForbidden'), '路径、父级或对象 ID 不符')
        ancestor = dirname(item.path)
        for fid in reversed(ids):
            self.check_ancestor(ancestor, fid)
            ancestor = dirname(ancestor)
        if not item.directory:
            require(item.optical_hash and item.optical_hash[0] == 3
                    and isinstance(info.get('gcid'), str) and info['gcid'].lower() == item.optical_hash[1]
                    and type(info.get('fileSize')) is int
                    and info.get('fileSize') == item.size, '文件指纹或大小变化')
        return ids, actual_parent, native_modified(info)

    async def attest(self, item, root, parent_id=None):
        """The sealed recovery exception still requires a visible CD2 ancestor."""
        require(item.path.startswith(root.path + '/'), '对象超出授权根目录')
        ids, actual_parent, _ = await self.lineage(item, root, parent_id)
        # The native list and detail do not count as two independent clouds.
        # A positive but contradictory CD2 answer always vetoes this exception.
        path = item.path if item.directory else dirname(item.path)
        expected = ids + ([item.id] if item.directory else [])
        while True:
            actual = await self.drive.stat(path)
            self.check()
            if actual:
                require(actual.path == path and actual.directory and not actual.read_only
                        and actual.id == expected[-1] and actual.account == root.account, 'CD2 可见祖先身份冲突')
                break
            require(path != root.path, 'CD2 根目录无法核实')
            path = dirname(path)
            expected.pop()
        return actual_parent

    async def listing(self, folder, *, verified=False, on_partial=None):
        self.check()
        def decode(rows):
            entries = [native_entry(folder, *row) for row in rows]
            require(len({name_key(e.name) for e in entries}) == len(entries), '目录存在重名')
            return entries

        options = {'on_partial': lambda page: on_partial(decode(page))} if on_partial else {}
        rows = await self.guard.native_rows(self.drive, (*self.binding, folder.path), folder,
                                             confirmed_empty_parent=folder.id if verified else None, **options)
        return decode(rows)

    async def locate(self, path):
        require(path == self.archive.path or path.startswith(self.archive.path + '/'), '目标路径越界')
        folder = self.archive
        if path != folder.path:
            for segment in path[len(folder.path)+1:].split('/'):
                children = await self.children(folder.path)
                folder = named(children, segment)
                if not folder:
                    return None
                require(folder.directory, '目标路径被文件占用')
        return folder

    async def children(self, path, refresh=False):
        if not refresh and path in self.cache:
            return self.cache[path]
        folder = await self.locate(path)
        require(folder, '无法定位归档目录')
        if folder != self.archive:
            await self.attest(folder, self.archive)
        else:
            actual = await self.drive.stat(path)
            require(agrees(actual, folder) and not actual.read_only, 'CD2 归档根目录已变化')
        entries = await self.listing(folder, verified=folder != self.archive)
        self.cache[path] = entries
        return entries

    async def file_detail(self, entry, parent, root):
        await self.attest(entry, root, parent.id)
        direct = await self.drive.stat(entry.path)
        self.check()
        require(not direct or (agrees(direct, entry) and not direct.read_only), 'CD2 文件身份冲突')

    @staticmethod
    def listed_file(items, entry):
        current = named(items, entry.name)
        require(agrees(current, entry), '文件详情与分页清单不一致')
        return replace(current, read_only=False)

    async def file(self, entry, parent, root, *, before_rename=False):
        modified = await self.file_detail(entry, parent, root)
        if before_rename:
            await self.attest(parent, root)
        items = await self.listing(parent)
        current = self.listed_file(items, entry)
        # Only the native view returns a revision. A changed ctime needs
        # positive detail confirmation, even when the ID and GCID still match.
        if modified is not None:
            require(current.modified and current.modified == (modified or entry.modified), '文件详情与清单的时间不一致')
        return current, items


class Attempt:
    """One file, the original organizer row and cursor, no blind mutation retry."""
    meta_key = 'native_recovery'
    completed = '光鸭限定补录 · 已核实原生归档回执'

    def __init__(self, org, context, view, member, row):
        self.org, self.context, self.view = org, context, view
        self.run, self.row = context.run or context.state, row
        self.entry = checkpoint_entry(member['entry'])
        self.parent = Entry(dirname(self.entry.path), member['parent_id'], True, account=self.entry.account)
        self.seal = view.policy['seal']
        self.plan = json.loads(row['plan'] or '{}')
        self.meta = self.plan.get(self.meta_key, {})
        self.cursor = row['cursor']
        e = self.entry
        require((row['id'], row['file_id'], row['source'], row['size'], row['modified']) ==
                (member['jid'], e.id, e.path, e.size, e.modified)
                and row['scope'] == context.scope and row['profile_id'] == self.run.profile_id
                and not row['review_action'] and row['depends_on_id'] is None and not e.read_only
                and e.account == view.source.account and video(e) and e.path.startswith(view.source.path + '/')
                and e.optical_hash and e.optical_hash[0] == 3 and self.parent.id.isdecimal(), '原记录已变化')
        if self.meta:
            require(self.meta.get('seal') == self.seal and row['state'] in ('planned', 'uncertain')
                    and bool(self.meta.get('pending')) == (row['state'] == 'uncertain')
                    and 0 <= self.cursor <= len(self.plan['steps']), '回执记录与原授权不符')
        else:
            require(row['state'] == member['prior'] and not self.cursor, '原计划已变化')

    def check(self):
        self.run.check()
        self.view.check()
        config = self.org.config(self.run.profile_id)
        require(config['enabled'] and all(config.get(k) == v for k, v in self.plan['settings'].items())
                and config['archive'] == self.view.archive.path and config['source'] == self.view.source.path
                and not self.org.memory_conflict(self.plan)
                and not any(self.org.active_deletion(path) for path in (self.entry.path, self.plan['destination'])),
                '方案、记忆或清理状态已变化')

    def persist(self, db, state, message, step):
        row = self.row
        payload = json.dumps(self.plan, ensure_ascii=False)
        updated = time.time()
        changed = db.execute("""UPDATE organizer_files SET state=?,cursor=?,plan=?,destination=?,
                message=?,updated=?,retry_at=0,retry_count=0 WHERE id=? AND scope=? AND profile_id=?
                AND file_id=? AND source=? AND size=? AND modified=? AND cursor=? AND state=? AND plan=?
                AND updated=? AND review_action='' AND depends_on_id IS NULL""",
                (state, self.cursor, payload, self.plan['destination'], message, updated, row['id'],
                 row['scope'], row['profile_id'], self.entry.id, self.entry.path, self.entry.size,
                 self.entry.modified, row['cursor'], row['state'], row['plan'], row['updated']))
        require(changed.rowcount == 1, '提交前原记录发生变化')
        if step:
            self.org.suspend_cleanup(step, transaction=db)
        if state == 'done':
            strm_queue.handoff(db, self.run.profile_id, self.plan['destination'])
        return dict(state=state, cursor=self.cursor, plan=payload, updated=updated)

    def save(self, state, message, *, batch=None, reserve=False):
        # All intents must commit before the single RPC. Don't advance any
        # in-memory revision until every compare-and-swap has succeeded.
        updates = []
        with self.org.store.db as db:
            for attempt in batch or (self,):
                step = attempt.plan['steps'][attempt.cursor] if reserve else None
                updates.append((attempt.row, attempt.persist(db, state, message, step)))
        for row, changes in updates:
            row.update(changes)

    async def submit(self, op, payload, *, batch=None, directory=None, move_deadline=None):
        # Unlike a read, no 401 refresh/replay after the intent is recorded.
        group = batch or (self,)
        require(op in ('move_file', 'rename', 'create_dir') and not any(a.meta.get('pending') for a in group),
                '不可重复提交')
        cloud = self.view.cloud
        started = time.monotonic()

        def reserve():
            for attempt in group:
                attempt.check()
                check_special(splitext(attempt.entry.name)[0])
            if op == 'move_file':
                require(move_deadline is not None, '缺少移动核验时限')
                if time.monotonic() >= move_deadline:
                    raise ExpiredMove('移动核验过期，未提交移动')
            require(time.monotonic() - started < 15, '等待时间过长，需重新核实两端')
            for attempt in group:
                attempt.meta['pending'] = {'op': op, 'directory': directory}
            self.save('uncertain', '光鸭原生归档回执待核对，不重复提交', batch=group, reserve=op != 'create_dir')
            if op == 'move_file':
                # Only this live submission has a send time. Never restore it from a journal.
                self.move_started = time.time()

        data = await cloud.recovery_write(op, payload, self.view.owner, reserve)
        self.view.check()
        if op == 'move_file':
            task = data.get('taskId')
            require(task and type(task) in (int, str), '移动任务号缺失')
            for attempt in group:
                attempt.meta['pending'].update(task=str(task), leader=self.row['id'])
            self.save('uncertain', '正在核对光鸭原生移动任务', batch=group)
        elif op == 'create_dir':
            fid = str(data.get('fileId'))
            require(fid.isdecimal() and data.get('resType') == 2
                    and str(data.get('parentId')) == payload['parentId']
                    and data.get('fileName') == payload['dirName'], '建目录回执不符')
            self.meta['pending']['id'] = fid
            self.save('uncertain', '正在核对光鸭原生目录')

    async def confirm_directory(self):
        pending = self.meta['pending']
        path = pending['directory']
        require(pending.get('id') and self.plan['destination'].startswith(path + '/'), '建目录结果未明')
        items = await self.view.children(dirname(path), refresh=True)
        folder = named(items, basename(path))
        require(folder and folder.directory and folder.id == pending['id'], '目录回读不符')
        await self.view.attest(folder, self.view.archive, (await self.view.locate(dirname(path))).id)
        self.meta.pop('pending')
        self.save('planned', '光鸭已核实新目录')

    async def target(self):
        dest = dirname(self.plan['destination'])
        view = self.view
        if self.meta.get('pending', {}).get('op') == 'create_dir':
            await self.confirm_directory()
        parent = view.archive
        for segment in dest[len(parent.path)+1:].split('/'):
            path = parent.path + '/' + path_segment(segment)
            folder = await view.locate(path)
            if not folder:
                require(not self.cursor and not self.meta.get('dest_id') and not self.meta.get('pending'),
                        '已绑定目标目录消失')
                prior = self.org.store.db.execute("""SELECT 1 FROM organizer_files WHERE profile_id=?
                    AND state='uncertain' AND json_valid(plan)
                    AND (json_extract(plan,'$.native_recovery.pending.directory')=?
                         OR json_extract(plan,'$.native_archive.pending.directory')=?) LIMIT 1""",
                    (self.run.profile_id, path, path)).fetchone()
                require(not prior, '同一目录已有未知回执')
                await self.verify_source()
                items = await view.children(parent.path, refresh=True)
                require(not named(items, segment), '新目录已被占用')
                await self.submit('create_dir', dict(parentId=parent.id, dirName=segment, failIfNameExist=True),
                                  directory=path)
                await self.confirm_directory()
                folder = await view.locate(path)
            require(folder and folder.directory, '新目录身份未明')
            parent = folder
        require(parent.path == dest and self.meta.setdefault('dest_id', parent.id) == parent.id, '归档目录已变化')
        return parent

    async def verify_source(self):
        current, _ = await self.view.file(self.entry, self.parent, self.view.source)
        require(current.modified == self.entry.modified, '源文件写入时间已变化')

    async def poll_move(self):
        pending = self.meta['pending']
        task = pending.get('task')
        if not task:
            # Lost response: only an exact bilateral landing proof can advance.
            return
        key = (pending.get('leader', self.row['id']), task)
        receipts = self.view.move_receipts
        if key not in receipts:
            try:
                await self.wait_for_move(task)
            except RECOVERY_ERRORS:
                receipts[key] = False
                raise
            receipts[key] = True
        require(receipts[key], '同批移动结果未确认，保留待核对')

    async def wait_for_move(self, task):
        for _ in range(4):
            result = await self.view.read('/get_task_status', taskId=task)
            status = result.get('status')
            require(type(status) is int, '移动任务状态无效')
            if status == 2:
                require((result.get('detail') or {}).get('code', 0) in (0, '0', None), '移动任务返回错误')
                return
            require(status in (0, 1), '移动未成功，保留待核对')
            await asyncio.sleep(1)
        raise IncompleteDirectory('光鸭原生移动尚未完成')

    async def verify_departure(self):
        await self.view.attest(self.parent, self.view.source)
        source = await self.view.listing(self.parent, verified=True)
        require(not any(item.id == self.entry.id for item in source) and not named(source, self.entry.name),
                '源端回执未收敛')
        return source

    async def verify_landing(self, folder, path, *, before_rename=False):
        expected = replace(self.entry, path=path)
        await self.verify_departure()
        return await self.view.file(expected, folder, self.view.archive, before_rename=before_rename)

    async def prepare(self, fresh_dirs):
        view = self.view
        if not self.meta:
            check_special(splitext(self.entry.name)[0])
            fresh = await self.org.plan(view, self.context.lookup, self.context.rules, self.context.config,
                                        self.entry, self.context.scope, fresh_dirs=fresh_dirs)
            if fresh.get('retired') or fresh.get('wash_rejection'):
                raise Review('该计划涉及重复或洗版淘汰，限定补录不执行删除')
            if self.plan:
                require(self.plan.get('destination') == fresh['destination']
                        and self.plan.get('tmdb') == fresh['tmdb'], '原计划与复算结果不一致')
            self.plan = fresh
            self.meta = self.plan['native_recovery'] = {'seal': self.seal}
        validate_steps(self.entry, self.plan, view.archive.path)
        self.check()

    def episode_slot(self):
        matches = SEASON_EPISODE.findall(basename(self.plan['destination']))
        if self.plan.get('kind') != 'tv' or len(matches) != 1 or matches[0][2]:
            return None
        season, episode, _ = matches[0]
        if int(season) and int(episode):
            return int(season), int(episode)

    def names(self):
        return {name_key(self.entry.name), name_key(basename(self.plan['destination']))}

    async def siblings(self, folder, following, fresh_dirs):
        # Only consecutive, untouched rows in the sealed checkpoint are
        # eligible. A partial write or a newly conflicting slot ends the group.
        slot = self.episode_slot()
        if not slot or self.row['state'] != 'waiting':
            return
        episodes, names, fingerprints = {slot}, self.names(), {self.entry.optical_hash}
        for member in following:
            if (member['prior'] != 'waiting' or member['parent_id'] != self.parent.id
                    or dirname(member['entry']['path']) != self.parent.path):
                break
            rows = self.org.store.rows("SELECT * FROM organizer_files WHERE id=? AND state='waiting' AND plan=''",
                                       (member['jid'],))
            if not rows:
                break
            other = Attempt(self.org, self.context, self.view, member, rows[0])
            if other.entry.optical_hash in fingerprints:
                break
            await other.prepare(fresh_dirs)
            key = other.episode_slot()
            if (not key or key[0] != slot[0] or key in episodes or other.plan['tmdb'] != self.plan['tmdb']
                    or dirname(other.plan['destination']) != folder.path or names & other.names()):
                break
            other.meta['dest_id'] = folder.id
            episodes.add(key)
            names.update(other.names())
            fingerprints.add(other.entry.optical_hash)
            yield other

    def check_move(self, source, target, basis):
        current = self.view.listed_file(source, self.entry)
        require(current.modified == self.entry.modified, '源文件写入时间已变化')
        if self.plan.get('wash_basis'):
            require(basis == self.plan['wash_basis']['videos'], '目标目录版本改变')
        require(not named(target, self.entry.name) and not named(target, basename(self.plan['destination'])),
                '目标名称已存在')

    async def verify_move_source(self):
        await self.view.file_detail(self.entry, self.parent, self.view.source)

    async def move(self, folder, following, fresh_dirs):
        group = [self]
        try:
            async for other in self.siblings(folder, following, fresh_dirs):
                group.append(other)
        except RECOVERY_ERRORS:
            # A failed lookahead still gets its own turn and its own result.
            pass
        deadline = await self.verify_move_group(folder, group, allow_prefix=True)
        await self.send_move_group(folder, group, deadline)

    async def verify_move_group(self, folder, group, *, allow_prefix=False):
        from .organizer import archive_video_key
        view = self.view
        deadline = time.monotonic() + MOVE_PROOF_SECONDS
        for index, attempt in enumerate(group):
            try:
                await attempt.verify_move_source()
            except IncompleteDirectory:
                if not index or not allow_prefix:
                    raise
                del group[index:]
                break
        # Share exactly one final pair of fresh listings, never the planning
        # cache. Each member has its own detail, CD2 proof and durable intent.
        source = await view.listing(self.parent)
        target = await view.children(folder.path, refresh=True)
        located = await view.locate(folder.path)
        require(located and located.id == folder.id, '移动前归档目录 ID 已变化')
        basis = archive_video_key(target)
        for index, attempt in enumerate(group):
            try:
                attempt.check_move(source, target, basis)
            except IncompleteDirectory:
                if not index or not allow_prefix:
                    raise
                del group[index:]
                break
        return deadline

    async def send_move_group(self, folder, group, deadline, *, sending=None):
        payload = dict(fileIds=[a.entry.id for a in group], parentId=folder.id)
        for attempt in range(2):
            try:
                async with (sending if sending is not None else nullcontext()):
                    await self.submit('move_file', payload, batch=group, move_deadline=deadline)
                return
            except ExpiredMove:
                # A pre-send veto is the only retryable case. Release the send
                # slot while rechecking all original members and both listings.
                if attempt or any(member.meta.get('pending') for member in group):
                    raise
                self.run.index_counts['ordinary_batch_recheck'] += 1
                deadline = await self.verify_move_group(folder, group)

    async def start(self, following=()):
        fresh_dirs = {}
        await self.prepare(fresh_dirs)
        folder = await self.target()
        if not self.cursor and not self.meta.get('pending'):
            await self.move(folder, following, fresh_dirs)
        return folder

    async def execute(self, following=()):
        folder = await self.start(following)
        await self.finish(folder)

    async def rename(self, landed, entries):
        step = self.plan['steps'][self.cursor]
        name = basename(self.plan['destination'])
        require(step['mode'] == 'rename' and landed.path == step['source']
                and not named(entries, name), '目标名称已存在')
        await self.submit('rename', dict(fileId=self.entry.id, newName=name))

    def advance(self, folder, landed):
        step = self.plan['steps'][self.cursor]
        op = 'move_file' if step['mode'] == 'move' else 'rename'
        require(self.meta['pending']['op'] == op and landed.path == step['destination'], '在途操作与计划不符')
        self.view.cache.pop(folder.path, None)
        self.cursor += 1
        self.meta.pop('pending')
        self.save('planned', '光鸭已核实归档步骤')

    async def finish(self, folder):
        """Strict per-file settlement, also used for restarts and ambiguous listings."""
        final = self.plan['destination']
        landed = entries = None
        while self.cursor < len(self.plan['steps']):
            step = self.plan['steps'][self.cursor]
            op = 'move_file' if step['mode'] == 'move' else 'rename'
            if not self.meta.get('pending'):
                # A resumed rename always reads both sides again.
                if entries is None:
                    landed, entries = await self.verify_landing(folder, step['source'], before_rename=True)
                await self.rename(landed, entries)
            require(self.meta['pending']['op'] == op, '在途操作与计划不符')
            if op == 'move_file':
                await self.poll_move()
            landed, entries = await self.verify_landing(folder, step['destination'],
                                                       before_rename=self.cursor + 1 < len(self.plan['steps']))
            self.advance(folder, landed)
        if not landed:
            landed, _ = await self.verify_landing(folder, final)
        self.complete(landed)

    def complete(self, landed):
        require(landed.path == self.plan['destination'], '最终路径不符合计划')
        # A pre-fix, in-flight rename may have landed in a regular slot. Do
        # not publish that association to OM or STRM when resuming the run.
        check_special(splitext(self.entry.name)[0])
        self.check()
        om = self.plan.pop('om_archive', None)
        self.save('done', self.completed)
        self.org.record_om_archive(self.plan, om)


async def recover_granted(org, context):
    run = context.run
    policy = grant(org.store)
    if not policy or (policy['run'], policy['profile']) != (run.id, run.profile_id):
        return set()
    require(policy['identity'] == run.scan_identity and context.scope == policy['identity'][0]
            and context.source.id == policy['root_id'] and context.source.path == policy['source']
            and context.config['archive'] == policy['archive'] and context.config['mode'] == 'builtin'
            and context.source.account == policy['identity'][2] and context.write_drive.directories,
            '断点、账号或归档方案已变化')
    view = VerifiedView(context.read_drive, org.directory_guard, policy)
    members = sorted(policy['members'], key=lambda m: (m['prior'] != 'planned', m['entry']['path']))
    protected = {m['jid'] for m in members}
    run.recovery_ids = {m['entry']['id'] for m in members}
    completed = 0
    org.note(run, f'光鸭限定补录 · {len(members)} 条，仅补建目录、移动和改名，禁止覆盖与删除')
    for i, member in enumerate(members, 1):
        run.check()
        entry = checkpoint_entry(member['entry'])
        jid = member['jid']
        rows = org.store.rows('SELECT * FROM organizer_files WHERE id=? AND scope=?', (jid, context.scope))
        require(rows and rows[0]['file_id'] == entry.id and rows[0]['source'] == entry.path, '断点记录已更换')
        row = rows[0]
        if row['state'] not in ('done', 'review'):
            run.set_stage('applying', f'光鸭限定补录 {i}/{len(members)} · {entry.name}', entry.name)
            try:
                async with org.operation_lock:
                    await Attempt(org, context, view, member, row).execute(members[i:i + MOVE_LIMIT - 1])
            except RECOVERY_ERRORS as exc:
                reason = str(exc) if isinstance(exc, (Review, IncompleteDirectory, CloudError)) else type(exc).__name__
                # A name, duplicate or quality conflict is not permission to retire either copy.
                review = isinstance(exc, Review) and not row['cursor'] and row['state'] in ('planned', 'waiting')
                org.store.execute("""UPDATE organizer_files SET state=CASE WHEN ? THEN 'review' ELSE state END,
                    message=?,updated=? WHERE id=? AND scope=? AND updated=? AND state IN ('waiting','planned','uncertain')""",
                    (review, '光鸭限定补录 · 已保留 · ' + reason[:240], time.time(), jid, context.scope, row['updated']))
            org.log_result(run, jid)
        else:
            run.results[jid] = row['state']
        if run.results[jid] == 'done':
            completed += 1
        elif run.results[jid] != 'review':
            run.deferred_entries[entry.path] = entry
        run.pending_entries.pop(entry.path, None)
        run.stability_due.pop(entry.path, None)
    org.note(run, f'光鸭限定补录 · 已确认 {completed}/{len(members)}，其余保留待核对')
    return protected


async def handoff_entry(store, drive, profile, source, archive, *, root_id=None):
    """A positive file proof for STRM only. Never supply proof of absence."""
    active = store.db.execute("""SELECT settings FROM organizer_profiles
                WHERE id=? AND json_valid(settings) AND json_extract(settings,'$.guangya_native')=1""",
                (profile,)).fetchone()
    if not active and not os.environ.get('YAMM_RECOVERY_SHA256'):
        return None
    rows = store.rows("""SELECT id,plan,scope,file_id FROM organizer_files
        WHERE profile_id=? AND destination=? AND state='done' ORDER BY updated DESC LIMIT 1""", (profile, source))
    if not rows:
        return None
    row = rows[0]
    plan = json.loads(row['plan'] or '{}')
    try:
        if active and plan.get('native_archive'):
            from .organizer_guangya import archive_handoff
            return await archive_handoff(drive, json.loads(active[0]), row, plan, profile, source, archive, root_id)
        meta = plan.get('native_recovery')
        if not meta or not os.environ.get('YAMM_RECOVERY_SHA256'):
            return None
        policy = grant(store)
        require(meta['seal'] == policy['seal'] and policy['profile'] == profile
                and policy['archive'] == archive and policy['identity'][0] == row['scope']
                and (root_id is None or root_id == policy['identity'][1])
                and plan['destination'] == source and not meta.get('pending'), '归档回执不符')
        member = next((m for m in policy['members'] if m['jid'] == row['id']), None)
        require(member and member['entry']['id'] == row['file_id'], '文件不在授权清单')
        original = checkpoint_entry(member['entry'])
        validate_steps(original, plan, archive)
        view = VerifiedView(drive, drive.directory_guard, policy)
        folder = Entry(dirname(source), meta['dest_id'], True, account=view.archive.account)
        verified, _ = await view.file(replace(original, path=source), folder, view.archive)
        return verified
    except (CloudError, httpx.HTTPError, DriveError, OSError, KeyError, TypeError, ValueError) as exc:
        raise IncompleteDirectory('光鸭原生归档回执尚待复核，保留 STRM') from exc
