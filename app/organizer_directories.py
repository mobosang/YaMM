"""Per-scan Guangya directory fallback. Native-only data is never a CD2 receipt."""
import asyncio
import re
import time
from collections import Counter
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from posixpath import dirname

from .cd2 import DriveError, Entry, IncompleteDirectory
from .guangya_directory import HOLD_SECONDS


# Only a new plan can use negative evidence. Receipt polling, recovery and
# verification immediately before a mutation must always see live responses.
_planning = ContextVar('organizer_archive_planning', default=None)


@dataclass
class RootHints:
    """One in-memory source root, for resuming DFS / locating a parent only."""
    key: tuple = ()
    until: float = 0
    folders: dict | None = None
    visible: frozenset = frozenset()

    def remember(self, key, entries):
        # Never propagate a positive permission, file, or empty-directory proof.
        self.folders = {e.path: replace(e, read_only=True) for e in entries if e.directory}
        self.visible = frozenset(e.path for e in entries if e.directory and not e.read_only)
        self.key = key
        self.until = time.monotonic() + 300

    def read(self, key):
        if self.key == key and self.until > time.monotonic():
            return self.folders

    def clear(self):
        self.folders = None
        self.visible = frozenset()


@contextmanager
def archive_planning(holds):
    token = _planning.set(holds)
    try:
        yield
    finally:
        _planning.reset(token)


class NativeOnlyDirectory(IncompleteDirectory):
    """A verified native listing for the local index, unavailable to the writer."""

    def __init__(self, folder, entries):
        super().__init__(f'已读取光鸭原生目录，等待 CD2 确认 · {folder.path}')
        self.folder = folder
        self.entries = entries


def native_modified(row):
    """The Guangya mount maps ctime to writeTime, including after a move."""
    created = row.get('ctime')
    if type(created) is int and 0 < created < 253402300800:
        return datetime.fromtimestamp(created, timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    return ''


def native_entry(parent, fid, name, directory, row):
    size = 0 if directory else row.get('fileSize', row.get('size'))
    if type(size) is not int or not 0 <= size < 2**63 or row.get('isForbidden'):
        raise IncompleteDirectory('光鸭文件大小或访问状态异常')
    modified = native_modified(row)
    value = row.get('gcid')
    digest = value.lower() if isinstance(value, str) else ''
    fingerprint = None
    if not directory and re.fullmatch('[0-9a-f]{40}', digest) and digest != '0' * 40:
        fingerprint = (3, digest)
    return Entry(parent.path + '/' + name, fid, directory, size, modified, True, parent.account, fingerprint)


def agrees(actual, expected):
    return (actual is not None and actual.path == expected.path and actual.id == expected.id
            and actual.directory == expected.directory and actual.account == expected.account
            and (actual.directory or (actual.size == expected.size and actual.optical_hash
                 and actual.optical_hash == expected.optical_hash)))


class OrganizerDirectories:
    """Bind fallback to this scan's account, roots and directory IDs.

    Keep the strict CD2 reader unchanged for STRM pruning, cleanup, and manual
    operations. Only a proven incomplete view can enable a native subtree.
    """

    def __init__(self, drive, guard, source, archive, run, note=None):
        self.drive, self.guard = drive, guard
        self.binding = guard.key(drive, source.path)[:2]
        self.roots = {e.path: e for e in (source, archive)}
        self.archive = archive.path
        self.source = source.path
        self.hints = run.root_hints
        self.hint_key = (*self.binding, source.path, source.id, source.account)
        self.expected = dict(run.cursor.pending_directory_ids) if run.cursor else {}
        self.recheck_paths = set()
        self.note = note
        self.reported = set()
        self.branches = {}  # path -> direct children, only for native-backed paths
        self.locks = {}
        self.counts = Counter()
        self.failed = set()
        # Replay can contain hundreds of siblings. A negative lookup may
        # postpone them, but it must never authorize writing or pruning.
        self.unconfirmed_sources = set()

    def check(self, path):
        if not self.binding[0] or self.guard.key(self.drive, path)[:2] != self.binding:
            raise IncompleteDirectory('光鸭账号或挂载已变化')
        while self.failed:
            if path in self.failed:
                raise IncompleteDirectory(f'光鸭分页尚未完成，本轮保留 · {path}')
            if dirname(path) == path:
                break
            path = dirname(path)

    def under_root(self, path):
        return any(path == root or path.startswith(root + '/') for root in self.roots)

    @contextmanager
    def archive_probe(self, path):
        self.check(path)
        holds = _planning.get()
        if holds is None or not path.startswith(self.archive + '/'):
            yield
            return
        parent = path
        while parent != self.archive:
            block = holds.get(parent)
            if block:
                if block[0] > time.monotonic():
                    self.counts['archive_hits'] += 1
                    raise IncompleteDirectory(block[1])
                del holds[parent]
            parent = dirname(parent)
        try:
            yield
        except DriveError as error:
            if (isinstance(error, IncompleteDirectory) or
                    (error.operation == 'GetSubFiles' and error.grpc_code == 'NOT_FOUND')):
                if self.guard.key(self.drive, path)[:2] == self.binding:
                    self.counts['archive_blocks'] += 1
                    holds[path] = (time.monotonic() + HOLD_SECONDS, str(error))
            raise

    def invalidate(self, *paths):
        if self.source in paths:
            self.hints.clear()
        for path in paths:
            self.branches.pop(path, None)
            self.unconfirmed_sources.discard(path)

    def restore_root(self, child=None):
        self.check(self.source)
        hints = self.hints.read(self.hint_key)
        if not hints or (child and child not in hints):
            return False
        # Keep the shared set read-only. A fresh stat can rebind an originally
        # visible folder for this slice only, never the next transfer.
        self.branches[self.source] = hints.copy()
        self.counts['root_hint_hits'] += 1
        return True

    def check_source(self, path):
        self.check(path)
        if path in self.unconfirmed_sources:
            raise IncompleteDirectory(f'已读取光鸭原生目录，等待 CD2 确认 · {path}')

    async def native(self, folder):
        self.check(folder.path)
        key = (*self.binding, folder.path)
        try:
            rows = await self.guard.native_rows(self.drive, key, folder)
            result = [native_entry(folder, *row) for row in rows]
            if len({e.name.casefold() for e in result}) != len(result):
                raise IncompleteDirectory('光鸭目录存在重名或大小写冲突')
            self.counts['native_reads'] += 1
            return result
        except IncompleteDirectory:
            self.failed.add(folder.path)
            raise

    def bind(self, entry):
        expected_id = self.expected.get(entry.path)
        if expected_id and entry.id != expected_id:
            raise IncompleteDirectory(f'断点目录 ID 已变化 · {entry.path}')

    async def parent_hint(self, path):
        # A resumed cursor can start several levels below a truncated root.
        # Resolve each parent by exact name and ID, never by a stale index alone.
        current = path
        chain = []
        while current not in self.roots:
            chain.append(current)
            current = dirname(current)
            if current in self.branches:
                break
        else:
            return self.roots.get(path)
        folder = None
        for child in reversed(chain):
            self.check(current)
            if current not in self.branches and folder and folder.read_only:
                async with self.locks.setdefault(current, asyncio.Lock()):
                    if current not in self.branches:
                        items = await self.native(folder)
                        self.branches[current] = {e.path: e for e in items if e.directory}
            if current not in self.branches:
                return None
            folder = self.branches[current].get(child)
            if not folder:
                raise IncompleteDirectory(f'无法从光鸭完整清单定位目录 · {child}')
            self.bind(folder)
            current = child
        return folder

    async def confirm_folder(self, folder):
        self.check(folder.path)
        current = await self.drive.stat(folder.path)
        self.check(folder.path)
        if not agrees(current, folder) or current.read_only:
            raise IncompleteDirectory(f'CD2 暂不能确认光鸭目录身份 · {folder.path}')
        return current

    async def _hidden(self, folder, writing, items=None):
        if writing:
            raise IncompleteDirectory(f'写入前 CD2 无法独立核实目录 · {folder.path}')
        if items is None:
            items = await self.native(folder)
        self.branches[folder.path] = {e.path: e for e in items if e.directory}
        self.unconfirmed_sources.add(folder.path)
        self.counts['index_only'] += 1
        raise NativeOnlyDirectory(folder, items)

    async def children(self, path, refresh=False, *, writing=False):
        if not self.under_root(path):
            return await self.drive.children(path, refresh=refresh)
        self.check(path)
        if path == self.source:
            self.hints.clear()
        hint = await self.parent_hint(path)
        if hint and hint.read_only:
            direct = await self.drive.stat(path)
            if direct is None:
                return await self._hidden(hint, writing)
            if not agrees(direct, hint) or direct.read_only:
                raise IncompleteDirectory(f'CD2 目录身份与光鸭不一致 · {path}')
            if (dirname(path) == self.source and path in self.hints.visible
                    and self.hints.read(self.hint_key) and self.hints.folders.get(path) is hint
                    and self.branches.get(self.source, {}).get(path) is hint):
                hint = direct
                self.branches[self.source][path] = direct
        try:
            entries, count = await self.drive._list_children(path, refresh)
        except DriveError as error:
            if (hint and path not in self.roots and error.operation == 'GetSubFiles'
                    and error.grpc_code == 'NOT_FOUND'):
                return await self._hidden(hint, writing)
            raise
        self.check(path)
        key = (*self.binding, path)
        before = self.guard.baseline(key)
        if path not in self.recheck_paths and not (hint and hint.read_only) and not self.guard.suspicious(before, count):
            self.guard.remember(key, before, count)
            return entries
        if count != len(entries):
            raise IncompleteDirectory(f'CD2 包含不可见成员 · {path}')
        folder = await self.drive.stat(path)
        if (not folder or not folder.directory or not folder.account or folder.read_only
                or (hint and not agrees(folder, hint))
                or not any(folder.account == root.account for root in self.roots.values())):
            raise IncompleteDirectory(f'无法绑定 CD2 与光鸭目录 · {path}')
        self.bind(folder)
        native = await self.native(folder)
        self.check(path)
        indexed = {e.id: e for e in native}
        supplied = {e.id: e for e in entries}
        if (len(supplied) != count or len(native) < count or
                any(e.id not in indexed or not agrees(e, indexed[e.id]) for e in entries)):
            raise IncompleteDirectory(f'CD2 和光鸭目录成员冲突 · {path}')
        if writing:
            # A multi-page list may span a minute. Bind it again after the final page.
            await self.confirm_folder(folder)
        if len(native) == count:
            self.guard.remember(key, before, count)
            return entries
        if count == 0:
            return await self._hidden(folder, writing, native)
        # Keep the original CD2 objects, including their actual permissions.
        # Additional folders can guide navigation but require stat before use.
        merged = [supplied.get(e.id, e) for e in native]
        self.branches[path] = {e.path: e for e in merged if e.directory}
        if path == self.source and not writing:
            self.hints.remember(self.hint_key, merged)
        self.guard.remember(key, before, len(merged))
        self.counts['supplemented'] += 1
        self.counts['extra'] += len(merged) - count
        if self.note and path not in self.reported:
            self.note(f'光鸭原生分页补齐 · CD2 {count} 项 → {len(merged)} 项 · {path}')
            self.reported.add(path)
        if writing and any(not e.directory and e.id not in supplied for e in merged):
            raise IncompleteDirectory(f'写入前 CD2 未能核实目录中的全部文件 · {path}')
        return merged
