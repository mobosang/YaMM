"""Check suspicious CD2 snapshots and require independent evidence for STRM removal."""
import json
import time
from collections import Counter, OrderedDict
from posixpath import basename, dirname

import httpx

from .cd2 import DriveError, IncompleteDirectory, path_segment
from .cleanup import file_spec
from .cloud import CloudError
from .organizer_native import LIST, PAGE
from .organizer_metrics import archive_reader

BASELINE_MIN = 32
HOLD_SECONDS = 900


class ArchiveHints:
    """Bounded navigation hints for native readers, never write or absence proofs."""

    def __init__(self):
        self.items = OrderedDict()
        self.totals = Counter()

    def event(self, reason):
        self.totals[archive_reader() + '_' + reason] += 1

    def remember(self, root, folder, entry, *, handoff=False):
        if (not folder.directory or folder.path != dirname(entry.path) or not folder.id
                or not root.id or not root.account or root.account != folder.account
                or entry.account != root.account or not entry.path.startswith(root.path + '/')
                or not entry.id or entry.read_only or entry.directory or not entry.modified
                or not entry.optical_hash or entry.optical_hash[0] != 3 or entry.size <= 0):
            if handoff:
                self.totals['handoff_incomplete'] += 1
            return
        if handoff:
            self.totals['handoff'] += 1
        now = time.monotonic()
        for node in (folder, entry):
            key = (root.account, root.path, root.id, node.path)
            self.items[key] = now, folder, node
            self.items.move_to_end(key)
        while len(self.items) > 2048:
            self.items.popitem(last=False)

    def lookup(self, root, path):
        key = (root.account, root.path, root.id, path)
        hit = self.items.get(key)
        if hit and time.monotonic() - hit[0] < 300:
            return hit[1:]
        self.event('expired' if hit else 'miss')
        self.items.pop(key, None)

    def forget(self, root, path):
        self.items.pop((root.account, root.path, root.id, path), None)


class DirectoryGuard:
    def __init__(self, store, cloud):
        self.store = store
        self.cloud = cloud
        # Cache only reasons to preserve a directory, never deletion permission.
        self.holds = OrderedDict()
        self.archive_hints = ArchiveHints()

    def key(self, drive, path):
        return self.store.get('cloud_cache_owner', ''), drive.address, path

    def before_listing(self, drive, path):
        if not self.holds:
            return
        key = self.key(drive, path)
        self._check_hold(key)
        # After a truncated root refresh CD2 can also return NOT_FOUND for
        # *every* descendant beyond that page. A visible branch still needs
        # its own complete read. This hint only defers inaccessible branches.
        while (parent := dirname(path)) and parent != path:
            self._check_hold((*key[:2], parent), child=basename(path))
            path = parent

    def _check_hold(self, key, *, child=None):
        hold = self.holds.get(key)
        if hold is None:
            return
        until, visible = hold
        if until <= time.monotonic():
            del self.holds[key]
        elif child is None or child not in visible:
            raise IncompleteDirectory(f'目录保护中，稍后复核 · {key[2]}')

    def _hold(self, key, entries=()):
        visible = frozenset(e.name for e in entries if e.directory) if len(entries) <= PAGE else frozenset()
        self.holds[key] = time.monotonic() + HOLD_SECONDS, visible
        self.holds.move_to_end(key)
        if len(self.holds) > 512:
            self.holds.popitem(last=False)

    async def native_rows(self, drive, key, folder, *, expected=None, confirmed_empty_parent=None,
                          on_partial=None):
        if (not self.cloud or not key[0] or not folder or folder.path != key[2] or not folder.directory
                or not (folder.id.isdecimal() or (folder.id == '' and folder.path == self.store.guangya_mount()))
                or key != self.key(drive, key[2])):
            raise IncompleteDirectory('无法绑定光鸭目录身份')
        def decode(rows):
            if key != self.key(drive, key[2]):
                raise IncompleteDirectory('光鸭账号已变化')
            result = []
            seen = set()
            for row in rows:
                item = file_spec(row)
                if (type(item['kind']) is not int or item['kind'] not in (1, 2)
                        or not item['id'].isdecimal() or item['id'] in seen
                        or not isinstance(item['name'], str)):
                    raise IncompleteDirectory('光鸭目录成员格式异常')
                seen.add(item['id'])
                result.append((item['id'], path_segment(item['name']), item['kind'] == 2, row))
            return result

        try:
            options = {'on_partial': lambda page: on_partial(decode(page))} if on_partial else {}
            rows = await self.cloud.pages(LIST, {'parentId': folder.id}, verify_parent=True,
                                          expected_count=expected, directory_owner=key[0],
                                          confirmed_empty_parent=confirmed_empty_parent, **options)
            return decode(rows)
        except (CloudError, httpx.HTTPError, ValueError) as exc:
            detail = str(exc) if isinstance(exc, CloudError) else '光鸭原生目录校验失败'
            raise IncompleteDirectory(detail) from None

    async def _members(self, drive, key, folder, *, expected=None):
        rows = await self.native_rows(drive, key, folder, expected=expected)
        return {(fid, name, directory) for fid, name, directory, _ in rows}

    def baseline(self, key):
        previous = self.store.db.execute(
            'SELECT entries FROM guangya_directory_sizes WHERE owner=? AND endpoint=? AND path=?', key
        ).fetchone()
        return previous[0] if previous else 0

    @staticmethod
    def suspicious(before, raw_count):
        return raw_count == PAGE or (before >= BASELINE_MIN and raw_count * 2 <= before)

    def remember(self, key, before, raw_count):
        if before != raw_count and max(before, raw_count) >= BASELINE_MIN:
            self.store.execute('INSERT OR REPLACE INTO guangya_directory_sizes VALUES (?,?,?,?)',
                               (*key, raw_count))

    async def validate(self, drive, path, entries, raw_count):
        key = self.key(drive, path)
        before = self.baseline(key)
        # Count protobuf records before filtering forbidden and unsupported items.
        if self.suspicious(before, raw_count):
            self._check_hold(key)
            try:
                folder = await drive.stat(path)
                native = await self._members(drive, key, folder, expected=raw_count)
                if native != {(e.id, e.name, e.directory) for e in entries}:
                    raise IncompleteDirectory('光鸭与 CD2 目录成员不一致')
            except DriveError as exc:
                self._hold(key, entries)
                raise IncompleteDirectory(f'目录保护 · {path} · {exc}') from None
        self.remember(key, before, raw_count)

    async def confirm_missing(self, drive, root, source, fingerprint):
        """Walk up a missing subtree until a real parent can independently confirm the gap."""
        key = self.key(drive, root.path)
        try:
            file_id, _, _ = json.loads(fingerprint)
            if not isinstance(file_id, str) or not file_id.isdecimal():
                raise ValueError
        except (ValueError, TypeError):
            raise IncompleteDirectory('原文件 ID 无法核对') from None
        child = source
        while child.startswith(root.path + '/'):
            path = dirname(child)
            parent_key = (*key[:2], path)
            # A stale delete push must not block normal discovery of new files.
            absence_key = (*parent_key, 'absence')
            self._check_hold(absence_key)
            parent = root if path == root.path else await drive.stat(path)
            if parent is None:
                child = path
                continue
            if parent.account != root.account:
                raise IncompleteDirectory('CD2 目录账号已变化')
            try:
                # When the whole movie vanished, compare both views of the
                # category before treating a missing branch as a deletion.
                if child != source:
                    children = await drive.children(path, refresh=True)
                    if any(e.name.casefold() == basename(child).casefold() for e in children):
                        raise IncompleteDirectory('CD2 父目录仍包含该目录')
                members = await self._members(drive, parent_key, parent)
                name = basename(child).casefold()
                if any(n.casefold() == name or fid == file_id for fid, n, _ in members):
                    raise IncompleteDirectory('光鸭原生目录仍包含该资源')
            except DriveError:
                self._hold(absence_key)
                raise
            return key
        raise IncompleteDirectory('无法确认 STRM 来源路径')
