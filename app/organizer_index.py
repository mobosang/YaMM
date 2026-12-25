"""Per-profile discovery snapshots. Never authorize a move or deletion from this index."""
import json
from posixpath import basename

from .organizer_discovery import DirectoryObservation, conflict_key, video
from .organizer_rules import SEASON, TMDB_TAG


class DirectoryIndex:
    def __init__(self, store, scope, profile_id, root, counters, can_skip, *, refresh_new_media=False):
        self.store = store
        self.db, self.scope, self.profile_id = store.db, scope, profile_id
        self.counters = counters
        self.can_skip = can_skip
        self.refresh_new_media = refresh_new_media
        self.parents = {root.path: (root.id, root.modified)}
        self.visited = set()
        self.incomplete = False

    def previous(self, path):
        identity, modified = self.parents.get(path, ('', ''))
        if not identity:
            return None, False
        row = self.db.execute("""SELECT modified,videos FROM organizer_directory_index
            WHERE profile_id=? AND path=? AND scope=? AND directory_id=?""",
            (self.profile_id, path, self.scope, identity)).fetchone()
        if not row:
            # Only predict the need for a refresh, never the contents of a folder.
            name = basename(path)
            return None, self.refresh_new_media and bool(SEASON.fullmatch(name) or TMDB_TAG.search(name))
        # A changed timestamp is a refresh hint. An unchanged one never prunes a subtree.
        return row, bool(modified and row['modified'] != modified and row['videos'] != '{}')

    def seed(self, entries):
        for entry in entries:
            if entry.directory:
                self.parents[entry.path] = (entry.id, entry.modified)

    def forget(self, path, directory_id):
        self.parents.pop(path, None)
        self.store.forget_organizer_directory(self.profile_id, self.scope, path, directory_id)

    def observe(self, path, entries, previous, fresh):
        ambiguous = DirectoryObservation.conflicts(entries)
        self.visited.add(path)
        identity, modified = self.parents.pop(path, ('', ''))
        current = {}
        self.seed(entries)
        for entry in entries:
            if video(entry) and (not ambiguous or conflict_key(entry) not in ambiguous):
                current[entry.name] = [*entry.fingerprint, list(entry.optical_hash or ()), entry.read_only]
        if not identity:
            return DirectoryObservation(ambiguous, fresh=fresh)
        old = {}
        if previous:
            try:
                saved = json.loads(previous['videos'])
                if isinstance(saved, dict):
                    old = saved
            except (ValueError, TypeError):
                pass
        same = [name for name, stamp in current.items() if old.get(name) == stamp and stamp[0]]
        self.counters.update(directories=1, added=len(current.keys() - old.keys()),
                             removed=len(old.keys() - current.keys()), unchanged=len(same),
                             changed=len(current.keys() & old.keys()) - len(same))
        if not previous or old != current or previous['modified'] != modified:
            with self.db:
                self.db.execute("""INSERT OR REPLACE INTO organizer_directory_index
                    (profile_id,path,scope,directory_id,modified,videos) VALUES (?,?,?,?,?,?)""",
                    (self.profile_id, path, self.scope, identity, modified,
                     json.dumps(current, ensure_ascii=False, separators=(',', ':'))))
        skipped = frozenset(self._check_history(path, current, same)) if same else frozenset()
        return DirectoryObservation(ambiguous, skipped, fresh)

    def _check_history(self, path, current, same):
        # Re-read current state even after a restart or interrupted scan. Never infer
        # completion from observation. The unique history key supports each point lookup.
        candidates = [[path.rstrip('/') + '/' + name, *current[name][:3]] for name in same]
        for row in self.store.organizer_history_candidates(self.scope, self.profile_id, candidates):
            if self.can_skip(row):
                yield row['source'], (row['file_id'], row['size'], row['modified'])

    def finish_full_scan(self):
        # Partial scans and resumed cursors cannot prove that an unseen directory is gone.
        with self.db:
            self.db.execute("""DELETE FROM organizer_directory_index WHERE profile_id=?
                AND (scope<>? OR path NOT IN (SELECT value FROM json_each(?)))""",
                (self.profile_id, self.scope, json.dumps(list(self.visited), ensure_ascii=False)))
