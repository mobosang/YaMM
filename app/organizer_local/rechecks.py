"""Durable, bounded discovery of Guangya branches that CD2 cannot yet confirm."""
import time
from posixpath import dirname

from ..cd2 import DriveError, IncompleteDirectory
from ..guangya_directory import HOLD_SECONDS
from ..organizer_discovery import ScanCursor
from ..organizer_directories import NativeOnlyDirectory


RECHECK_BATCH = 32


def retry_delay(attempts):
    return min(HOLD_SECONDS * 2 ** min(attempts, 5), 6 * 3600)


def due_directories(db, profile_id, scope, now):
    # Never claim or acknowledge a transfer revision for a directory retry.
    return [dict(row) for row in db.execute("""
        SELECT path,directory_id,scope,'directory' AS reason FROM organizer_directory_rechecks
        WHERE profile_id=? AND scope=? AND retry_at<=?
        ORDER BY retry_at,path LIMIT ?""", (profile_id, scope, now, RECHECK_BATCH))]


class DirectoryRechecks:
    def __init__(self, db, context):
        self.db = db
        self.run = context.state
        self.key = self.run.profile_id, context.scope
        self.reader = context.write_drive.directories
        self.root = context.source
        self.hidden = set()
        self.bound = {}
        self.transfer_due = False
        self.next_poll = 0
        self.warned = 0
        self.expected = self.reader.expected
        self.targeted = bool(self.run.batch and self.run.batch[0]['reason'] == 'directory')
        if self.targeted:
            self.expected.update({r['path']: r['directory_id'] for r in self.run.batch
                                  if r['scope'] == self.key[1]})
            self.reader.recheck_paths.update(r['path'] for r in self.run.batch
                                             if r['scope'] == self.key[1])

    def cursor(self):
        paths = [r['path'] for r in self.run.batch if r['scope'] == self.key[1]
                 and (r['path'] == self.root.path or r['path'].startswith(self.root.path + '/'))]
        ids = {p: self.expected[p] for p in paths}
        return ScanCursor(paths, {self.root.id, *ids.values()}, pending_directory_ids=ids)

    def current(self, path):
        return self.db.execute("""SELECT directory_id,attempts,retry_at FROM organizer_directory_rechecks
            WHERE profile_id=? AND scope=? AND path=?""", (*self.key, path)).fetchone()

    def cooling(self, path):
        old = self.current(path)
        if not old:
            return False
        self.reader.recheck_paths.add(path)
        if path == self.root.path or (self.run.batch and not self.targeted):
            return False
        expected = self.run.cursor.pending_directory_ids.get(path) if self.run.cursor else None
        return bool(old['retry_at'] > time.time() and
                    (not expected or not old['directory_id'] or old['directory_id'] == expected))

    def yield_to_transfer(self, path, directory_id):
        """Yield a known hidden branch, never the root, a normal scan or an active receipt."""
        if not directory_id or path == self.root.path or (self.run.batch and not self.targeted):
            return False
        now = time.time()
        if self.next_poll <= now:
            self.next_poll = now + 1
            self.transfer_due = self.db.execute("""SELECT 1 FROM organizer_changes
                WHERE profile_id=? AND reason='transfer' AND attempts=0 AND retry_at<=? LIMIT 1""",
                (self.run.profile_id, now)).fetchone() is not None
        if not self.transfer_due:
            return False
        hint = self.reader.branches.get(dirname(path), {}).get(path)
        hints = self.run.root_hints
        if (not self.targeted and hint and path in hints.visible
                and hints.folders and hints.folders.get(path) is hint):
            return False
        if not self.targeted and not (hint and hint.read_only and hint.id == directory_id):
            if not self.run.resumed or not self.db.execute("""SELECT 1 FROM organizer_index_ready
                    WHERE profile_id=? AND scope=? AND root_id=? AND subtree=? AND parent_id=?
                    AND read_only LIMIT 1""", (*self.key, self.root.id, path, directory_id)).fetchone():
                return False
        self.queue([(path, directory_id)])
        return True

    def queue(self, paths):
        with self.db:
            added = self.db.executemany("""INSERT OR IGNORE INTO organizer_directory_rechecks
                (profile_id,scope,path,directory_id,attempts,retry_at,reason)
                VALUES (?,?,?,?,0,0,'child')""", ((*self.key, path, fid) for path, fid in paths))
            self.run.index_counts['queued_children'] += added.rowcount

    def defer(self, path, directory_id, reason):
        old = self.current(path)
        if old and not directory_id:
            directory_id = old['directory_id']
        now = time.time()
        attempts = 0
        if old and old['directory_id'] == directory_id:
            if old['retry_at'] > now:
                return False
            attempts = old['attempts']
        with self.db:
            self.db.execute("""INSERT OR REPLACE INTO organizer_directory_rechecks
                (profile_id,scope,path,directory_id,attempts,retry_at,reason) VALUES (?,?,?,?,?,?,?)""",
                (*self.key, path, directory_id or '', attempts + 1, now + retry_delay(attempts), reason))
        self.run.index_counts['deferred_directories'] += 1
        self.warned += 1
        return self.warned <= 3

    def observed(self, path, directory_id, entries, *, hidden=False):
        if self.run.batch:
            self.bound[path] = {e.path: e for e in entries if e.directory}
        if hidden:
            self.hidden.add(path)
        if hidden or self.targeted:
            # Do not recursively monopolize discovery behind an inaccessible
            # parent. Each child will rebind its ancestors in a later slice.
            self.queue((e.path, e.id) for e in entries if e.directory and not e.name.startswith('.')
                       and e.id and e.id != directory_id and e.id != self.root.id)
        if hidden or any(e.read_only and not e.directory for e in entries):
            self.defer(path, directory_id, 'identity')
        elif path in self.reader.recheck_paths and (not self.run.batch or self.targeted):
            # A transfer hint can visit just one selected file. It cannot
            # discharge a directory-wide hold on the other members.
            with self.db:
                self.db.execute("""DELETE FROM organizer_directory_rechecks
                    WHERE profile_id=? AND scope=? AND path=?""", (*self.key, path))

    async def bind(self, path, discovery):
        """Reconstruct parent hints once per slice, never from the persisted file index."""
        if path == self.root.path:
            return
        if not path.startswith(self.root.path + '/'):
            raise IncompleteDirectory('复查目录不在当前源目录内')
        parent = dirname(path)
        if (parent == self.root.path and not self.targeted and self.run.continuing
                and parent not in self.bound and self.reader.restore_root(path)):
            # A cached child still requires a live identity check in children().
            # A miss cannot prove absence and must go through full pagination.
            entry = self.reader.branches[parent][path]
            self.reader.bind(entry)
            self.expected[path] = entry.id
            return entry
        if parent not in self.bound:
            await self.bind(parent, discovery)
            try:
                entries = await discovery.children(parent, refresh=True)
            except NativeOnlyDirectory as held:
                entries = held.entries
            except DriveError as error:
                if error.grpc_code != 'NOT_FOUND':
                    raise
                raise IncompleteDirectory('复查上级目录暂不可见') from error
            self.bound[parent] = {e.path: e for e in entries if e.directory}
        entry = self.bound[parent].get(path)
        if not entry or not entry.id:
            raise IncompleteDirectory('复查目录未出现在最新父目录中')
        self.reader.bind(entry)
        self.expected[path] = entry.id
        return entry
