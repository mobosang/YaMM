"""Opt-in Guangya reads and archive writes. Recycle uses the shared claim journal."""
import asyncio
import hashlib
import json
import time
from collections import Counter, OrderedDict
from collections.abc import Sequence
from contextlib import nullcontext
from dataclasses import dataclass, replace
from datetime import datetime
from itertools import islice
from posixpath import basename, dirname

import httpx

from .cd2 import Entry, IncompleteDirectory
from .cloud import CloudError
from .organizer_discovery import SharedReads, checkpoint_entry, video
from .organizer_metrics import detail_work
from .organizer_moves import batch_prefix, simple_move
from .organizer_recovery import (Attempt, MOVE_LIMIT, MOVE_PROOF_SECONDS, RECOVERY_ERRORS, VerifiedView,
                                 name_key, named, require, validate_steps)
from .organizer_rules import Review


ARCHIVE_ERRORS = RECOVERY_ERRORS + (TypeError, KeyError)


def account_key(owner):
    return 'native-' + hashlib.sha256(owner.encode()).hexdigest() if owner else ''


def retirement(plan):
    return (plan.get('manual_remove') or plan.get('wash_rejection') or plan.get('retired')
            or any(s['retire'] or s['mode'] == 'recycle' for s in plan['steps']))


@dataclass(frozen=True)
class Replacement:
    entry: Entry
    operation: str
    payload: dict
    deadline: float


@dataclass(frozen=True)
class SourceReceipt:
    """Complete source inventory from a confirmed move, local to one live scan."""
    parent: Entry
    entries: tuple[Entry, ...]
    received: float
    observed: float = 0

    def usable(self, parent):
        return (self.parent.path == parent.path and self.parent.id == parent.id
                and self.parent.account == parent.account and time.monotonic() - self.received < 10)


@dataclass(frozen=True)
class Admission:
    parent: Entry
    observed: float
    completed: float
    members: dict[str, Entry]


class SeasonInventory:
    """Incremental episode counts for scheduling, never a directory proof."""

    def __init__(self, folder):
        self.folder_id = folder.id
        self.name = folder.name
        self.members = {}
        self.slots = Counter()

    def reconcile(self, entries):
        from .organizer import resident_episodes

        # A replacement with the same filename or a rename of the same ID
        # changes the Entry. Keep the slot while any version still occupies it.
        actual = {e for e in entries if video(e)}
        added = actual - self.members.keys()
        removed = self.members.keys() - actual
        for item in removed:
            self.slots.subtract(self.members.pop(item))
        for item in added:
            episodes = resident_episodes(item.name, self.name)
            self.members[item] = episodes
            self.slots.update(episodes)
        if removed:
            self.slots = +self.slots
        return bool(added or removed)


class NativeDrive(VerifiedView):
    """One scan's read view. Cached paths are navigation hints, never write receipts."""
    address = 'guangya-native'

    def __init__(self, guard, config, run=None):
        self.drive = self
        self.archive_only = False
        self.guard, self.cloud = guard, guard.cloud
        self.owner = guard.store.get('cloud_cache_owner', '')
        self.binding = self.owner, self.address
        self.mount = guard.store.guangya_mount()
        self.account = config.get('native_account')
        self.cache = {}
        self.branches = {}
        # Only for the ordered check window. Neither writers nor receipt
        # checks consult these snapshots. A transfer turn gets a new view.
        self.admissions = OrderedDict()
        self.admission_reads = SharedReads()
        self.observations = {}
        self.changed_parents = OrderedDict()
        self.source_receipt = None
        self.opened_source = None
        self.seasons = OrderedDict()
        self.root_hints = run.root_hints if run else None
        self.index_counts = run.index_counts if run else Counter()
        self.move_receipts = {}
        self.counts = Counter()
        self.expected = dict(run.cursor.pending_directory_ids) if run and run.cursor else {}
        self.recheck_paths = set()
        self.check()

    def check(self, path=None):
        if (not self.cloud or not self.owner or account_key(self.owner) != self.account
                or self.guard.store.get('cloud_cache_owner') != self.owner
                or self.guard.store.guangya_mount() != self.mount):
            raise IncompleteDirectory('光鸭原生整理账号或挂载已变化，请核对方案')

    @classmethod
    async def open(cls, guard, config, run=None, *, archive_only=False):
        self = cls(guard, config, run)
        self.archive_only = archive_only
        top = Entry(self.mount, '', True, account=self.account)
        roots = {}
        for key in (('archive',) if archive_only else ('source', 'archive')):
            path = config[key]
            require(path.startswith(top.path + '/'), '目录超出光鸭挂载')
            folder = top
            for part in path[len(top.path)+1:].split('/'):
                if folder.path not in roots:
                    roots[folder.path] = await self.listing(folder)
                folder = named(roots[folder.path], part)
                require(folder and folder.directory, '找不到配置的光鸭目录')
            self.cache.update(roots)
            await self.attest(folder, folder)
            if key == 'source':
                self.opened_source = time.monotonic()
            setattr(self, key, folder)
        if archive_only:
            self.source = None
            return self
        require(self.source.id != self.archive.id, '源和归档目录相同')
        binding = [self.account, self.source.path, self.source.id, self.archive.path, self.archive.id]
        self.policy = {'seal': hashlib.sha256(json.dumps(binding).encode()).hexdigest()}
        if run and run.continuing:
            self.restore_root()
        return self

    def detail_origin(self, root):
        if self.archive_only:
            return 'strm'
        if not hasattr(self, 'archive'):
            return 'roots'
        return 'source' if root == self.source else 'archive'

    async def read(self, endpoint, **args):
        try:
            result = await super().read(endpoint, **args)
        except (CloudError, httpx.HTTPError) as exc:
            raise IncompleteDirectory('光鸭原生详情或任务状态暂不可用') from exc
        self.check()
        return result

    def check_ancestor(self, path, fid):
        super().check_ancestor(path, fid)
        # A progressive source listing may be partial. Every positive ID,
        # including a checkpoint binding, must still agree with the detail.
        known = self.branches.get(dirname(path), {}).get(path)
        if known is not None:
            require(known.directory and known.path == path and known.id == fid
                    and known.account == self.account, '源目录清单与详情的祖先身份冲突')
        require(self.expected.get(path, fid) == fid, '断点与详情的祖先目录 ID 冲突')

    async def attest(self, item, root, parent_id=None):
        _, parent, _ = await self.lineage(item, root, parent_id)
        return parent

    async def file_detail(self, entry, parent, root):
        _, _, modified = await self.lineage(entry, root, parent.id)
        return modified

    async def source_inventory(self, entry, parent):
        # A last receipt can locate a *positive* member only. Require a new
        # detail with the exact revision and lineage. A miss never proves absence.
        receipt, self.source_receipt = self.source_receipt, None
        modified = await self.file_detail(entry, parent, self.source)
        if modified and modified != entry.modified:
            raise IncompleteDirectory('光鸭源文件详情的时间已变化，需重新核对')
        if (receipt and receipt.usable(parent) and modified
                and named(receipt.entries, entry.name) == entry):
            self.index_counts['source_reuse'] += 1
            return receipt.entries, modified
        entries = await self.listing(parent)
        self.listed_file(entries, entry)
        return entries, modified

    async def listing(self, folder, *, verified=False, on_partial=None):
        entries = await super().listing(folder, verified=verified, on_partial=on_partial)
        self.check()
        return [replace(e, read_only=False) for e in entries]

    def bind(self, entry):
        if entry.path in self.expected and self.expected[entry.path] != entry.id:
            raise IncompleteDirectory(f'光鸭断点目录 ID 已变化 · {entry.path}')

    def restore_root(self, child=None):
        if not self.root_hints:
            return False
        if child and child in self.branches.get(self.source.path, {}):
            return True
        folders = self.root_hints.read((self.address, self.policy['seal']))
        if not folders or (child and child not in folders):
            return False
        # Only directory IDs for navigation. children() still attests each
        # selected folder, and a new child forces a full root read.
        self.branches[self.source.path] = dict(folders)
        self.counts['root_hint_hits'] += 1
        return True

    def check_source(self, path):
        self.check()

    def archive_probe(self, path):
        self.check()
        return nullcontext()

    def invalidate(self, *paths):
        for path in paths:
            if self.admissions.pop(path, None) or path in self.observations:
                self.changed_parents[path] = None
                if len(self.changed_parents) > 64:
                    self.changed_parents.popitem(last=False)
            self.observations.pop(path, None)
            self.admission_reads.pending.pop(path, None)
            if self.source and path == self.source.path:
                self.opened_source = None
            if self.source_receipt and self.source_receipt.parent.path == path:
                self.source_receipt = None
            self.cache.pop(path, None)
            self.branches.pop(path, None)

    def remember_admission(self, folder, entries, observed, completed):
        videos = {e.path: e for e in entries if video(e) and e.id and e.modified and e.optical_hash}
        if videos:
            self.changed_parents.pop(folder.path, None)
            self.admissions[folder.path] = Admission(folder, observed, completed, videos)
            self.admissions.move_to_end(folder.path)
            # Keep at least the last complete parent, even when a single
            # large folder exceeds the normal multi-parent memory budget.
            total = sum(len(snapshot.members) for snapshot in self.admissions.values())
            while len(self.admissions) > 1 and (len(self.admissions) > 16 or total > 32768):
                total -= len(self.admissions.popitem(last=False)[1].members)

    def confirmed_departure(self, receipt):
        self.source_receipt = receipt
        # Keep the original observation time, including time spent renaming.
        # Only remaining positive members can enter the identification queue.
        # Journal parents carry path/ID/account only. Bind to the actual
        # discovery entry, never synthesize a directory timestamp or version.
        parent = self.known_source_parent(receipt.parent.path)
        if (receipt.observed and parent and not parent.read_only and receipt.usable(parent)
                and parent.account == self.account):
            self.remember_admission(parent, receipt.entries, receipt.observed, receipt.received)
            self.index_counts['inventory_departures'] += 1

    def known_source_parent(self, path):
        return self.source if path == self.source.path else self.branches.get(dirname(path), {}).get(path)

    def remember_season(self, folder, entries, *, compare=False):
        # Scheduling only. A wash may have several intermediate mutations.
        # The next fresh list always wins, even if the folder timestamp is unchanged.
        stock = self.seasons.get(folder.path)
        known = stock is not None and stock.folder_id == folder.id
        if not known:
            stock = SeasonInventory(folder)
        try:
            changed = stock.reconcile(entries)
        except Review:
            # A naming conflict is handled by the real planner. In particular,
            # a scheduling hint must never fail an already committed write.
            self.seasons.pop(folder.path, None)
            self.index_counts['inventory_unusable'] += 1
            return ()
        if compare and known and changed:
            self.index_counts['inventory_season_drift'] += 1
        self.seasons[folder.path] = stock
        self.seasons.move_to_end(folder.path)
        total = sum(len(s.members) for s in self.seasons.values())
        while len(self.seasons) > 16 or total > 32768:
            total -= len(self.seasons.popitem(last=False)[1].members)
        return stock.slots

    def admission_miss(self, entry, stable_after):
        path = dirname(entry.path)
        parent = self.known_source_parent(path)
        cached = self.admissions.get(path)
        if not cached:
            return 'invalidated' if path in self.changed_parents else 'new'
        if not parent or cached.parent != parent:
            return 'identity'
        self.bind(parent)
        if time.monotonic() - cached.completed >= 10:
            return 'expired'
        if cached.observed < stable_after:
            return 'stability'
        if cached.members.get(entry.path) != entry or entry.account != self.account or entry.read_only:
            return 'revision'
        self.admissions.move_to_end(path)

    async def admit(self, entry, stable_after):
        """Share an in-flight parent read, never another member's decision."""
        self.check()
        path = dirname(entry.path)
        reason = self.admission_miss(entry, stable_after)
        if not reason:
            self.index_counts['verify_parent_reuse'] += 1
            return entry

        async def fetch():
            self.index_counts['verify_parent_' + reason] += 1
            return await self.children(path, refresh=True, admission=True)

        while True:
            entries, joined = await self.admission_reads.read(path, fetch)
            self.check()
            if not joined:
                current = named(entries, entry.name)
                return current if current and video(current) else None
            # A follower may have a later stability deadline, a different
            # revision, or arrive during a write. No shared negative evidence.
            reason = self.admission_miss(entry, stable_after)
            if not reason:
                self.index_counts['verify_parent_joined'] += 1
                return entry

    async def source_folder(self, path, *, verify=False, navigating=False):
        if path == self.source.path:
            if verify:
                await self.attest(self.source, self.source)
            return self.source
        require(path.startswith(self.source.path + '/'), '源目录越界')
        parent = dirname(path)
        if path not in self.branches.get(parent, {}):
            await self.children(parent, refresh=True, discovery=navigating)
        siblings = self.branches.get(parent, {})
        folder = siblings.get(path)
        require(folder, '源目录不存在或已变化')
        self.bind(folder)
        if verify or folder.read_only:
            await self.attest(folder, self.source)
        if folder.read_only:
            folder = replace(folder, read_only=False)
            siblings[path] = folder
        return folder

    async def children(self, path, refresh=False, *, writing=False, on_partial=None, discovery=False, admission=False):
        if discovery and not writing:
            entries, joined = await self.admission_reads.read(
                path, lambda: self._children(path, refresh, on_partial=on_partial, discovery=True))
            self.check()
            if joined:
                self.index_counts['discovery_parent_joined'] += 1
            return entries
        return await self._children(path, refresh, writing=writing, on_partial=on_partial, admission=admission)

    async def _children(self, path, refresh, *, writing=False, on_partial=None, discovery=False, admission=False):
        self.check()
        if path == self.mount:
            return await self.listing(Entry(path, '', True, account=self.account))
        if self.source and (path == self.source.path or path.startswith(self.source.path + '/')):
            self.admissions.pop(path, None)
            stamp, observed = object(), time.time()
            self.observations[path] = stamp
            # Consume the root detail from open() once for navigation. A
            # forced writer, an empty-directory check and a receipt always
            # take independent evidence. Never carry the proof across turns.
            reuse = False
            if path == self.source.path:
                checked, self.opened_source = self.opened_source, None
                reuse = (discovery and not writing and checked is not None
                         and time.monotonic() - checked < 10)
                if reuse:
                    self.index_counts['discovery_detail_reuse'] += 1

            def hint(page):
                self.check()
                if self.observations.get(path) is not stamp:
                    return False
                # Only expose positively identified folders for descent. Each
                # child's detail must still attest the full path and root ID.
                candidates = on_partial(page)
                for e in candidates:
                    self.bind(e)
                    self.branches.setdefault(path, {})[e.path] = e
                    self.expected[e.path] = e.id
                return bool(candidates)

            try:
                folder = await self.source_folder(path, verify=not reuse, navigating=discovery or admission)
                entries = await self.listing(folder, verified=True, on_partial=hint if on_partial else None)
                if self.known_source_parent(path) != folder:
                    raise IncompleteDirectory('核验期间光鸭父目录身份已变化')
                if self.observations.get(path) is not stamp:
                    self.index_counts['inventory_superseded'] += 1
                    if admission or writing:
                        raise IncompleteDirectory('源目录核验期间已变化，需重新核对')
                    return entries
            finally:
                if self.observations.get(path) is stamp:
                    del self.observations[path]
            if not writing and (discovery or admission):
                self.remember_admission(folder, entries, observed, time.monotonic())
            self.branches[path] = {e.path: e for e in entries if e.directory}
            if self.root_hints and path == self.source.path:
                self.root_hints.remember((self.address, self.policy['seal']), entries)
            return entries
        if not refresh and path in self.cache:
            return self.cache[path]
        folder = await self.locate(path)
        require(folder, '归档目录不可见')
        await self.attest(folder, self.archive)
        entries = await self.listing(folder, verified=True)
        self.cache[path] = entries
        return entries

    async def stat(self, path):
        self.check()
        for folder in (self.source, self.archive):
            if path == folder.path:
                return folder
        return named(await self.children(dirname(path), refresh=True), basename(path))

    async def bind_plan(self, plan):
        if retirement(plan):
            plan['native_retirement'] = self.policy['seal']
            return
        entry = checkpoint_entry(plan['incoming'])
        validate_steps(entry, plan, self.archive.path)
        require(entry.account == self.account and entry.modified and entry.size > 0
                and entry.optical_hash and entry.optical_hash[0] == 3, '文件身份或指纹不完整')
        parent = await self.source_folder(dirname(entry.path))
        plan['native_archive'] = dict(seal=self.policy['seal'], parent_id=parent.id)
        plan['settings']['guangya_native'] = True

    async def parent(self, path):
        directory = dirname(path)
        if self.source and path.startswith(self.source.path + '/'):
            return await self.source_folder(directory), self.source
        require(path.startswith(self.archive.path + '/'), '文件不在整理范围内')
        folder = await self.locate(directory)
        require(folder, '无法确认归档目录')
        return folder, self.archive

    async def verify_file(self, item, *, require_time=False):
        """Require the exact listing revision, file ID, native GCID and full lineage."""
        if (not item or item.directory or item.account != self.account or item.read_only
                or not item.modified or item.size <= 0 or not item.optical_hash
                or item.optical_hash[0] != 3):
            raise IncompleteDirectory('光鸭文件身份或指纹已变化，保留原件')
        folder, root = await self.parent(item.path)
        modified = await self.file_detail(item, folder, root)
        if (require_time or modified) and modified != item.modified:
            raise IncompleteDirectory('光鸭清单和详情的文件时间不一致，保留原件')
        return folder

    @detail_work('wash')
    async def verify_replacement_landing(self, item, step, plan):
        """A move can change ctime. Never rebase the source or a recycle target."""
        expected = checkpoint_entry(step['entry'])
        if (not item or item.path != step['destination'] or not expected.modified
                or expected.read_only or expected.directory or not item.modified
                or item.account != self.account or expected.account != self.account
                or item.id != expected.id or item.size != expected.size
                or not expected.optical_hash or item.optical_hash != expected.optical_hash):
            raise IncompleteDirectory('光鸭落点路径、账号、文件 ID、大小或 GCID 不符，保留原件')
        changed_time = item.modified != expected.modified
        if changed_time:
            require(step['mode'] == 'rename' or step.get('native_task'), '移动时间变化且缺少任务号')
        folder = await self.verify_file(item, require_time=changed_time)
        # Preserve the immutable discovery revision. The next rename must
        # compare against the confirmed landing, even after a restart.
        plan['native_landing'] = dict(path=item.path, modified=item.modified)
        return folder

    @detail_work('wash')
    async def replacement_entries(self, step):
        """Read both sides of a wash write. The landed file detail below
        must prove the destination parent and every ancestor before advancing.
        An unverified empty response is never a successful landing.
        """
        source, dest = step['source'], step['destination']
        folder, _ = await self.parent(dest)
        origin = dirname(source)
        fresh = {}
        departure = None
        if origin != folder.path:
            observed = time.time()
            parent = await self.source_folder(origin, verify=True)
            fresh[origin] = await self.listing(parent, verified=True)
            require(not any(e.id == step['entry']['id'] for e in fresh[origin]), '源目录仍包含被移动的文件 ID')
            departure = SourceReceipt(parent, tuple(fresh[origin]), time.monotonic(), observed)
        fresh[folder.path] = await self.listing(folder)
        return named(fresh[origin], basename(source)), named(fresh[folder.path], basename(dest)), fresh, departure

    async def verify_recycle(self, parent, targets, retained, *, companions=None):
        """Verify both sides independently of the planner before claiming the exact IDs."""
        for entry in retained:
            if not entry or not entry.path.startswith(self.archive.path + '/'):
                raise IncompleteDirectory('无法确认归档保留版本，保留原件')
            async with detail_work('retained'):
                await self.verify_file(entry)
        retained_ids = {e.id for e in retained}
        for entry in targets:
            if entry.id in retained_ids or dirname(entry.path) != parent.path:
                raise IncompleteDirectory('回收与保留对象冲突，保留原件')
            async with detail_work('recycle'):
                folder = await self.verify_file(entry)
            if folder.id != parent.id:
                raise IncompleteDirectory('光鸭回收目录已变化，保留原件')
        # A detail call is not a second directory listing. Re-read the actual
        # parent, with a reliable total, after checking all companion files.
        final = await self.listing(parent)
        if companions is not None and {e.id: e for e in companions} != {e.id: e for e in final}:
            raise IncompleteDirectory('回收前目录或字幕归属变化，保留原件')
        for item in targets + retained:
            if dirname(item.path) == parent.path and named(final, item.name) != item:
                raise IncompleteDirectory('回收前目录成员已变化，保留原件')
        return [dict(name=e.name, id=e.id, kind=1, size=e.size) for e in targets + retained], len(final) == len(targets)

    @detail_work('wash')
    async def prepare_replacement(self, step, reads, landing=None):
        """Verify a single move or rename. Never reuse these proofs for recycle."""
        source, dest = step['source'], step['destination']
        expected = replace(checkpoint_entry(step['entry']), path=source)
        if landing:
            require(landing['path'] == source, '洗版落点与后续步骤不符')
            expected = replace(expected, modified=landing['modified'])
        require(expected.account == self.account and expected.modified and expected.size > 0
                and not expected.read_only and not expected.directory, '新版本缺少可核实身份')
        origin, source_root = await self.parent(source)
        target, root = await self.parent(dest)
        proof = reads.take(expected, origin.id, target.id) if isinstance(reads, NativePlanReads) else None
        deadline = proof.deadline if proof else time.monotonic() + MOVE_PROOF_SECONDS
        if proof:
            entry = self.listed_file(proof.source, expected)
            destinations = proof.target
        else:
            modified = await self.file_detail(expected, origin, source_root)
            require(not modified or modified == expected.modified, '洗版文件详情的时间已变化，保留原件')
            entries = await self.listing(origin)
            entry = self.listed_file(entries, expected)
            if target == origin:
                destinations = entries
            else:
                await self.attest(target, root)
                destinations = await self.listing(target, verified=True)
        require(entry == expected and not named(destinations, basename(dest)), '新版本已变化或目标名称已占用')
        if step['mode'] == 'move':
            require(root == self.archive and basename(dest) == entry.name, '洗版移动路径不符')
            return Replacement(entry, 'move_file', dict(fileIds=[entry.id], parentId=target.id), deadline)
        require(step['mode'] == 'rename' and origin == target, '洗版改名路径不符')
        return Replacement(entry, 'rename', dict(fileId=entry.id, newName=basename(dest)), deadline)

    async def replace_step(self, step, change, before_send):
        """Submit once. The caller journals the intent before sending."""
        def reserve():
            require(time.monotonic() < change.deadline, '洗版核验已过期，需重新核实两端')
            before_send()

        try:
            result = await self.cloud.recovery_write(change.operation, change.payload, self.owner, reserve)
        except (CloudError, httpx.HTTPError) as exc:
            raise IncompleteDirectory('光鸭洗版提交未确认，保留原操作') from exc
        finally:
            self.invalidate(dirname(step['source']), dirname(step['destination']))
        if change.operation == 'move_file':
            task = result.get('taskId') if isinstance(result, dict) else None
            require(task and type(task) in (int, str), '未收到移动任务号，等待核对落点')
            step['native_task'] = str(task)

    async def check_task(self, step):
        task = step.get('native_task')
        if task:
            receipt = await self.read('/get_task_status', taskId=task)
            detail = receipt.get('detail', {})
            require(receipt.get('status') == 2 and isinstance(detail, dict) and detail.get('code', 0) in (0, '0', None),
                    '光鸭移动回执未确认，等待复查')


@dataclass(frozen=True)
class NativeBatch:
    moves: tuple


@dataclass(frozen=True)
class MoveProof:
    entry: Entry
    parent_id: str
    folder_id: str
    source: Sequence[Entry]
    target: Sequence[Entry]
    revision: str
    finished: float
    deadline: float

    def matches(self, entry, origin, target):
        return self.entry == entry and self.parent_id == origin and self.folder_id == target


def ready_siblings(batch):
    """Extend an unchanged reserved prefix while its per-file details are in flight."""
    previous = ()
    while True:
        current = tuple(islice(batch_prefix(batch), 1, None))
        if len(current) <= len(previous) or any(a is not b for a, b in zip(previous, current)):
            return
        yield from current[len(previous):]
        if not batch.first.write_generation:
            return
        # No sleep and no cloud calls to fill a batch. Reapply the same
        # directory, generation, season, episode and conflict barriers.
        previous = current


class NativePlanReads(dict):
    """Only the current prepare/apply pair under WriteGate can share these listings."""
    def __init__(self, batch=None, ticket=None):
        super().__init__()
        self.batch, self.ticket = batch, ticket
        self.siblings = []
        self.proof = None

    async def preflight(self, view, entry, parent, source, occupied=()):
        batch = self.batch
        self.siblings.clear()
        if (not batch or not self.ticket or not batch.queue or batch.first.entry != entry
                or not batch.first.identified or batch.first.identified.duplicate_paths
                or batch.first.identified.local_winner):
            return
        leader = batch.first.identified
        edition = batch.first.edition
        if (leader.clues.kind != 'tv' or not leader.final_name
                or (not edition and set(leader.clues.episodes).intersection(occupied))):
            return
        seen = {entry.optical_hash}
        names = {name_key(entry.name), name_key(leader.final_name)}
        for move in ready_siblings(batch):
            candidate = move.entry
            if (move.edition != edition or move.record['state'] != 'waiting'
                    or move.record['plan'] or move.record.get('depends_on_id')
                    or move.identified.duplicate_paths or move.identified.local_winner
                    or not candidate.optical_hash or candidate.optical_hash in seen
                    or candidate.read_only or candidate.account != view.account):
                break
            # Only skip a known resident slot within a single indexed TV
            # generation. The skipped job keeps its position and all its
            # names, IDs and fingerprints remain barriers for later siblings.
            item = move.identified
            if not item.final_name:
                break
            try:
                member_names = {name_key(candidate.name), name_key(item.final_name)}
            except (Review, ValueError, IncompleteDirectory):
                break
            if names & member_names:
                break
            names.update(member_names)
            seen.add(candidate.optical_hash)
            # A later edition can enter a different permitted slot. This is
            # only a lookahead; batch_members still requires a fresh simple
            # plan for every peer and never batches replacements or retirements.
            if not edition and set(item.clues.episodes).intersection(occupied):
                if not move.write_generation or len(item.clues.episodes) != 1:
                    break
                continue
            try:
                if named(source, candidate.name) != candidate:
                    break
                modified = await view.file_detail(candidate, parent, view.source)
                if not modified or modified != candidate.modified:
                    break
            except IncompleteDirectory:
                # The unverified suffix stays in the queue for its own checks.
                break
            self.siblings.append(move)
            if len(self.siblings) == MOVE_LIMIT - 1:
                break

    def take(self, expected, origin, target):
        proof, self.proof = self.proof, None
        now = time.monotonic()
        if proof and proof.matches(expected, origin, target) and now - proof.finished < 1 and now < proof.deadline:
            return proof

    async def ordinary_proof(self, entry, origin, folder):
        previous = self.proof
        proof = self.take(entry, origin, folder.id)
        if (proof or not previous or not previous.matches(entry, origin, folder.id)
                or not self.siblings or not self.batch or not self.ticket):
            return proof
        # A previously filled batch waited too long between plan and submit.
        # Recheck both sides once for the whole prefix. Do not renew a
        # replacement, an unbound job or any receipt from a previous run.
        drive = self.batch.context.write_drive
        view = drive._inner
        view.source_receipt = None
        view.index_counts['ordinary_batch_recheck'] += 1
        await self.target(drive, entry, folder)
        return self.take(entry, origin, folder.id)

    async def target(self, drive, entry, folder):
        # Read in the same order as Attempt.move. Plan the exact version from
        # the last target page, so there is no second pagination before send.
        view = drive._inner
        parent = await view.source_folder(dirname(entry.path))
        self.proof = None
        self.siblings.clear()
        occupied = ()
        hint = bool(self.batch and self.batch.context.config['wash']
                    and self.batch.first.write_generation and self.batch.first.identified
                    and self.batch.first.identified.clues.kind == 'tv')
        if hint:
            # Scheduling only. The decision and every peer plan below
            # always use the last, freshly attested listing.
            prior = view.seasons.get(folder.path)
            if prior and prior.folder_id == folder.id:
                occupied = prior.slots
                view.index_counts['inventory_season_hits'] += 1
            elif self.batch.queue and self.batch.queue.upcoming():
                occupied = view.remember_season(folder, await drive.children(folder.path))
        # Reading a scheduling hint for a large season grants no write authority.
        # Only the following source proof and fresh target listing age together.
        deadline = time.monotonic() + MOVE_PROOF_SECONDS
        prior_receipt = view.source_receipt
        source, revision = await view.source_inventory(entry, parent)
        if prior_receipt and source is prior_receipt.entries:
            deadline = min(deadline, prior_receipt.received + MOVE_PROOF_SECONDS)
        await self.preflight(view, entry, parent, source, occupied)
        target = await drive.children(folder.path, refresh=True)
        if hint:
            view.remember_season(folder, target, compare=True)
        self[folder.path] = target
        finished = time.monotonic()
        self.proof = MoveProof(entry, parent.id, folder.id, source, target, revision, finished, deadline)
        return target


class ExpiredLanding(IncompleteDirectory):
    """A rename waited too long before its intent was reserved."""


class ChangedRevision(IncompleteDirectory):
    """A landing timestamp cannot be explained by this confirmed move."""

    def __init__(self, reason, modified):
        super().__init__('落点时间变化，需核实详情')
        self.reason = reason
        self.modified = modified


def revision_issue(attempt, modified):
    """Only an observed, forward restamp inside this confirmed move is valid."""
    if not modified or not attempt.entry.modified:
        return 'missing'
    if attempt.cursor or attempt.plan['steps'][attempt.cursor]['mode'] != 'move':
        return 'rename'
    if not attempt.source_verified:
        return 'source'
    if not attempt.move_window:
        return 'unconfirmed'
    started, confirmed = attempt.move_window
    try:
        revision = datetime.fromisoformat(modified).timestamp()
        original = datetime.fromisoformat(attempt.entry.modified).timestamp()
    except (ValueError, TypeError, OSError, OverflowError):
        return 'invalid'
    if not 0 <= confirmed - started < 15:
        return 'window'
    if revision <= original:
        return 'backwards'
    if revision < int(started):
        return 'early'
    if revision > int(confirmed):
        return 'late'
    return None


@dataclass(frozen=True)
class LandingReceipt:
    """One complete inventory per phase, scoped to the live directory reservation."""
    source: SourceReceipt
    folder: Entry
    entries: tuple[Entry, ...]
    checked: float

    @classmethod
    @detail_work('landing')
    async def read(cls, first, folder):
        view = first.view
        source = first.departure
        if source and source.usable(first.parent):
            view.index_counts['source_reuse'] += 1
            checked = time.monotonic()
            await view.attest(folder, view.archive)
        else:
            observed = time.time()
            await view.attest(first.parent, view.source)
            # Source pagination and the independent target detail use separate
            # clocks. Always join both before listing the destination. Age the
            # target from the start of the overlap, not the end of pagination.
            checked = time.monotonic()
            target = asyncio.create_task(view.attest(folder, view.archive))
            try:
                entries = await view.listing(first.parent, verified=True)
                await target
            finally:
                if not target.done():
                    target.cancel()
                await asyncio.gather(target, return_exceptions=True)
            source = SourceReceipt(first.parent, tuple(entries), time.monotonic(), observed)
        entries = await view.listing(folder)
        return cls(source, folder, tuple(entries), checked)

    def check_fresh(self, attempt):
        if not self.source.usable(attempt.parent) or time.monotonic() - self.checked >= 10:
            raise ExpiredLanding('批次核验已过期，需重新核实两端')

    def match(self, attempt):
        self.check_fresh(attempt)
        step = attempt.plan['steps'][attempt.cursor]
        entry = attempt.entry
        require(attempt.meta['dest_id'] == self.folder.id and dirname(step['destination']) == self.folder.path
                and not any(e.id == entry.id for e in self.source.entries)
                and not named(self.source.entries, entry.name), '源端或归档目录回执不符')
        landed = attempt.view.listed_file(self.entries, replace(entry, path=step['destination']))
        if step['mode'] == 'move' and len(attempt.plan['steps']) == 2:
            require(not named(self.entries, basename(attempt.plan['destination'])), '目标名称已存在')
        if not landed.modified or landed.modified != (attempt.landing_modified or entry.modified):
            if issue := revision_issue(attempt, landed.modified):
                raise ChangedRevision(issue, landed.modified)
            attempt.view.index_counts['landing_restamped'] += 1
        return landed


class NativeAttempt(Attempt):
    meta_key = 'native_archive'
    completed = '光鸭原生整理 · 已核实归档回执'
    reads = None
    departure = None
    move_started = None
    source_verified = False
    move_window = None
    landing_modified = None
    rename_receipt = None
    peers = ()

    def complete(self, landed):
        super().complete(landed)
        # Publish only the final, committed identity. No source/checkpoint
        # paths, intermediate names or write permissions cross this boundary.
        folder = Entry(dirname(landed.path), self.meta['dest_id'], True, account=self.view.account)
        self.view.guard.archive_hints.remember(self.view.archive, folder, landed, handoff=True)

    async def verify_move_source(self):
        # Slow planning and cold folders reacquire both sides in Attempt.move.
        # This is a new source proof, not a continuation of the expired one.
        revision = await self.view.file_detail(self.entry, self.parent, self.view.source)
        require(not revision or revision == self.entry.modified, '源文件详情的时间已变化，需重新核对')
        self.source_verified = bool(revision)
        self.view.index_counts['landing_source_rechecked'] += 1

    async def submit(self, op, payload, *, batch=None, directory=None, move_deadline=None):
        try:
            await super().submit(op, payload, batch=batch, directory=directory, move_deadline=move_deadline)
        finally:
            # A failed CAS does not count as a send. A lost reply still does.
            if op == 'move_file' and self.row['state'] == 'uncertain':
                metrics = self.context.state.progress.metrics
                metrics['move_batches'] += 1
                metrics['move_slots'] += MOVE_LIMIT
                metrics['move_files'] += len(payload['fileIds'])

    async def verify_departure(self):
        # Once the move is confirmed, an immediate rename in the destination
        # cannot mutate the inbox. A resumed attempt has no such evidence.
        if self.departure and self.departure.usable(self.parent):
            require(not any(e.id == self.entry.id for e in self.departure.entries)
                    and not named(self.departure.entries, self.entry.name), '源端回执未收敛')
            self.view.index_counts['source_reuse'] += 1
            return self.departure.entries
        observed = time.time()
        source = await super().verify_departure()
        self.departure = SourceReceipt(self.parent, tuple(source), time.monotonic(), observed)
        return source

    async def batch_members(self, folder, source, target, basis):
        if not self.reads.siblings or not self.episode_slot():
            return
        ctx = self.reads.batch.context
        reserved = self.names()
        slots = {self.episode_slot()}
        for move in self.reads.siblings:
            try:
                plan = await self.org.plan(ctx.write_drive, ctx.lookup, ctx.rules, ctx.config,
                                           move.entry, ctx.scope, identified=move.identified,
                                           fresh_dirs={folder.path: target}, lookahead=True)
                if not simple_move(plan, move.entry, folder.path) or plan.get('local_winner'):
                    break
                await self.view.bind_plan(plan)
                meta = plan['native_archive']
                if meta['parent_id'] != self.parent.id:
                    break
                member = dict(jid=move.record['id'], entry=plan['incoming'], parent_id=self.parent.id, prior='waiting')
                other = NativeAttempt(self.org, self.context, self.view, member, dict(move.record))
                other.plan, other.meta = plan, meta
                meta['dest_id'] = folder.id
                await other.prepare({})
                slot = other.episode_slot()
                if (not slot or slot in slots or slot[0] != self.episode_slot()[0]
                        or plan['tmdb'] != self.plan['tmdb'] or reserved & other.names()):
                    break
                other.check_move(source, target, basis)
            except (IncompleteDirectory, Review, ValueError):
                break
            slots.add(slot)
            reserved.update(other.names())
            yield move, other

    async def move(self, folder, following, fresh_dirs):
        # A missing season could not be planned against a real folder. After
        # creation and attestation, build a new batch from the reserved prefix.
        # Do not promote a stale plan or a resumed write into this fast path.
        if (self.reads is not None and self.reads.ticket and self.reads.batch
                and self.reads.batch.first.write_generation and folder.path not in self.reads
                and self.episode_slot() and simple_move(self.plan, self.entry, folder.path)
                and self.reads.batch.queue.upcoming()):
            drive = self.reads.batch.context.write_drive
            target = await self.reads.target(drive, self.entry, folder)
            require(not target, '新归档目录已有成员，需重新规划')
            self.view.index_counts['new_folder_preflights'] += 1
        if self.reads is not None and (proof := await self.reads.ordinary_proof(self.entry, self.parent.id, folder)):
            from .organizer import archive_video_key
            source, target = proof.source, proof.target
            basis = archive_video_key(target)
            self.check_move(source, target, basis)
            can_share = self.reads.ticket and simple_move(self.plan, self.entry, folder.path)
            started = time.monotonic()
            if can_share:
                self.peers = [pair async for pair in self.batch_members(folder, source, target, basis)]
            if time.monotonic() - started < 1:
                group = [self, *(peer for _, peer in self.peers)]
                self.source_verified = bool(proof.revision and proof.revision == self.entry.modified)
                for peer in group[1:]:
                    # preflight() accepts siblings only with a positive, identical revision.
                    peer.source_verified = True
                ticket = self.reads.ticket
                await self.send_move_group(folder, group, proof.deadline, sending=ticket.gate.sending if ticket else None)
                if can_share:
                    ticket.start_landing(self.entry.path, self.plan['destination'])
                return
            self.peers = ()
        # Slow planning or restart always reacquires both sides.
        await super().move(folder, following, fresh_dirs)

    async def prepare(self, fresh_dirs):
        require(self.meta and self.plan['settings'].get('guangya_native') is True
                and not self.plan.get('native_recovery'), '缺少原生整理授权')
        validate_steps(self.entry, self.plan, self.view.archive.path)
        self.check()

    def check(self):
        super().check()
        if self.rename_receipt is not None:
            self.rename_receipt.check_fresh(self)
        config = self.org.config(self.run.profile_id)
        require(config.get('native_account') == self.view.account and config.get('guangya_native')
                and self.org.current_wash_rule(config, self.plan), '原生整理配置已变化')


@detail_work('handoff')
async def archive_handoff(drive, config, row, plan, profile, source, archive, root_id):
    """Bridge a completed native video into the existing, CD2-bound STRM scope."""
    from .organizer import organizer_scope
    meta = plan['native_archive']
    original = checkpoint_entry(plan['incoming'])
    require(config['archive'] == archive and source == plan['destination'] and not meta.get('pending')
            and original.id == row['file_id'] and not plan.get('native_recovery'), '归档回执不符')
    validate_steps(original, plan, archive)
    root = await drive.stat(archive)
    require(root and root.directory and root.account and root.path == archive
            and (root_id is None or root.id == root_id), 'STRM 归档范围已变化')
    view = await NativeDrive.open(drive.directory_guard, config)
    require(meta['seal'] == view.policy['seal'] and root.id == view.archive.id
            and original.account == view.account and organizer_scope(config, view.source, profile) == row['scope'],
            '归档账号或目录已变化')
    folder = Entry(dirname(source), meta['dest_id'], True, account=view.account)
    verified, _ = await view.file(replace(original, path=source), folder, view.archive)
    return replace(verified, account=root.account)


def _defer(org, row, exc):
    # Never turn a submitted operation into a fresh attempt, even on a lost HTTP reply.
    message = str(exc) if isinstance(exc, (IncompleteDirectory, Review)) else '请求或回执异常'
    message = '光鸭原生整理 · ' + message.removeprefix('光鸭限定补录 · ')
    with org.store.db as db:
        changed = db.execute("""UPDATE organizer_files SET message=?,updated=?
            WHERE id=? AND state=? AND cursor=? AND plan=? AND updated=?""",
            (message, time.time(), row['id'], row['state'], row['cursor'], row['plan'], row['updated']))
        if changed.rowcount:
            org.defer_recheck(row, row['state'], time.time())


async def _settle_member(attempt, folder, receipt):
    """Return True only for a newly submitted rename awaiting its final listing."""
    reason = 'listing'
    if receipt is not None:
        try:
            landed = receipt.match(attempt)
            attempt.departure, entries = receipt.source, receipt.entries
        except IncompleteDirectory as exc:
            reason = ('expired' if isinstance(exc, ExpiredLanding) else
                      'time' if isinstance(exc, ChangedRevision) else 'identity')
            if isinstance(exc, ChangedRevision):
                attempt.view.index_counts['landing_time_' + exc.reason] += 1
                if attempt.context.run:
                    window = ('%.3f～%.3f' % attempt.move_window if attempt.move_window else '未取得')
                    attempt.org.note(attempt.run, f'归档 #{attempt.row["id"]} 时间戳回退 · {exc.reason} · '
                                     f'源时间 {attempt.entry.modified} · 落点 {exc.modified or "缺失"} · '
                                     f'移动窗口（Unix 秒）{window}')
            receipt = None
    if receipt is None:
        # Re-read both sides for this member only. A confirmed change in
        # ctime can rejoin the final listing without changing the source.
        attempt.view.index_counts['landing_fallback'] += 1
        attempt.view.index_counts['landing_fallback_' + reason] += 1
        attempt.departure = None
        step = attempt.plan['steps'][attempt.cursor]
        async with detail_work('fallback'):
            landed, entries = await attempt.verify_landing(
                folder, step['destination'], before_rename=attempt.cursor + 1 < len(attempt.plan['steps']))
    attempt.check()
    attempt.advance(folder, landed)
    if attempt.cursor == len(attempt.plan['steps']):
        attempt.complete(landed)
        return False
    # The send clock may yield to playback. Expiry is checked again
    # inside reserve(), before persisting or sending the rename.
    attempt.landing_modified = landed.modified
    attempt.rename_receipt = receipt
    try:
        await attempt.rename(landed, entries)
        return True
    except ExpiredLanding:
        attempt.view.index_counts['landing_fallback'] += 1
        attempt.view.index_counts['landing_fallback_expired'] += 1
        attempt.departure = None
    finally:
        attempt.rename_receipt = None
    async with detail_work('fallback'):
        await attempt.finish(folder)
    return False


async def _settle_batch(group, folder):
    """A single confirmed move task, followed by at most one rename per member."""
    first = group[0]
    pending = first.meta['pending']
    key = first.row['id'], pending.get('task')
    fresh = pending.get('task') and key not in first.view.move_receipts
    await first.poll_move()
    if fresh and first.move_started and first.view.move_receipts.get(key):
        confirmed = time.time()
        for attempt in group:
            if attempt.meta['pending'] == pending:
                attempt.move_window = first.move_started, confirmed
    while group:
        try:
            receipt = await LandingReceipt.read(group[0], folder)
        except IncompleteDirectory:
            receipt = None
        renames = []
        for attempt in group:
            try:
                if await _settle_member(attempt, folder, receipt):
                    renames.append(attempt)
            except ARCHIVE_ERRORS as exc:
                _defer(attempt.org, attempt.row, exc)
        group = renames
    return receipt


async def execute_archive(org, context, row, plan, reads):
    """Only committed members leave the queue. Each must prove its own landing."""
    view = context.read_drive
    first = None
    peers = []
    final_listing = None
    try:
        meta = plan['native_archive']
        member = dict(jid=row['id'], entry=plan['incoming'], parent_id=meta['parent_id'])
        first = NativeAttempt(org, context, view, member, row)
        if isinstance(reads, NativePlanReads):
            first.reads = reads
        fresh = not first.cursor and not first.meta.get('pending')
        async with nullcontext() if fresh and first.reads is not None else detail_work('resume'):
            folder = await first.start()
            peers = first.peers
            if fresh and simple_move(first.plan, first.entry, folder.path):
                final_listing = await _settle_batch([first, *(p for _, p in peers)], folder)
            else:
                await first.finish(folder)
    except ARCHIVE_ERRORS as exc:
        # A failed intent transaction leaves the suffix untouched. A lost
        # reply or task failure retains every committed member for recheck.
        _defer(org, row, exc)
        if first:
            peers = [(m, p) for m, p in first.peers if p.row['state'] == 'uncertain']
            for _, peer in peers:
                _defer(org, peer.row, exc)
    finally:
        results = [(row, plan), *((peer.row, peer.plan) for _, peer in peers)]
        for record, decision in results:
            context.write_drive._invalidate(dirname(record['source']), dirname(decision['destination']),
                                            record['source'], decision['destination'])
    attempts = [first, *(peer for _, peer in peers)]
    receipt = max((a.departure for a in attempts if a and a.row['state'] == 'done' and a.departure),
                  key=lambda r: r.received, default=None)
    if all(record['state'] == 'done' for record, _ in results):
        if receipt:
            view.confirmed_departure(receipt)
        if final_listing and context.config['wash'] and first.episode_slot():
            view.remember_season(folder, final_listing.entries)
            view.index_counts['inventory_season_updates'] += 1
    batch = NativeBatch((reads.batch.first, *(m for m, _ in peers))) if peers else None
    return receipt, results, batch
