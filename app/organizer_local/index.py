"""Per-directory generations. A listing is advisory, never a write authorization."""
import asyncio
import hashlib
import json
import time
from posixpath import dirname

from ..om_cache import fingerprint_sha1
from ..organizer_discovery import DirectoryObservation, conflict_key, video


INDEX_BATCH = 128


class FileIndex:
    def __init__(self, store, profile_id, scope, root_id, config_digest, counters, is_subtitle):
        self.db = store.db
        self.key = (profile_id, scope)
        self.root_id = root_id or ''
        self.config_digest = config_digest
        self.counters = counters
        self.is_subtitle = is_subtitle
        # One organizer scan owns discovery. An interrupted staging generation
        # is not a checkpoint and cannot stand in for a successful listing.
        store.execute("""DELETE FROM organizer_index_generations
            WHERE profile_id=? AND status='building'""", (profile_id,))

    def _row(self, entry, ambiguous):
        kind = ('directory' if entry.directory else 'video' if video(entry)
                else 'subtitle' if self.is_subtitle(entry) else 'other')
        typ, sha = entry.optical_hash or (None, None)
        digest = fingerprint_sha1(typ, sha, entry.size)
        return (entry.id, entry.path, entry.name, kind, entry.size, entry.modified,
                entry.read_only, typ if digest else None, digest, conflict_key(entry) in ambiguous)

    def _invalidate(self, key):
        # Keep prior rows for diagnostics but do not expose them to the planner.
        with self.db:
            self.db.execute("""UPDATE organizer_index_generations SET status='partial'
                WHERE profile_id=? AND scope=? AND subtree=? AND status='complete'""", key)

    def generation(self, entry):
        """Match a live candidate to its complete directory version, never by basename alone."""
        typ, sha = entry.optical_hash or (None, None)
        digest = fingerprint_sha1(typ, sha, entry.size)
        if not digest or not entry.id or entry.read_only:
            return None
        row = self.db.execute("""SELECT e.generation FROM organizer_index_generations g
            CROSS JOIN organizer_index_entries e USING(profile_id,scope,generation)
            WHERE g.profile_id=? AND g.scope=? AND g.subtree=? AND g.status!='building'
              AND g.status='complete' AND g.config_digest=? AND g.root_id=? AND e.file_id=?
              AND e.path=? AND e.size=? AND e.modified=? AND e.hash_type=? AND e.sha1=?
              AND e.kind='video' AND NOT e.ambiguous AND NOT e.read_only""",
            (*self.key, dirname(entry.path), self.config_digest, self.root_id, entry.id,
             entry.path, entry.size, entry.modified, typ, digest)).fetchone()
        return row[0] if row else None

    def preview_row(self, entry):
        """Bind a read-only hint to one immutable file in one complete listing."""
        if not entry.read_only or not entry.id:
            return None
        typ, sha = entry.optical_hash or (None, None)
        return self.db.execute("""SELECT generation,preview FROM organizer_index_ready
            WHERE profile_id=? AND scope=? AND root_id=? AND config_digest=? AND subtree=?
            AND file_id=? AND path=? AND size=? AND modified=? AND read_only AND NOT ambiguous
            AND kind='video' AND hash_type IS ? AND sha1 IS ?""",
            (*self.key, self.root_id, self.config_digest, dirname(entry.path), entry.id,
             entry.path, entry.size, entry.modified, typ if sha else None,
             fingerprint_sha1(typ, sha, entry.size))).fetchone()

    def save_preview(self, generation, entry, preview):
        with self.db:
            self.db.execute("""UPDATE organizer_index_entries SET preview=?
                WHERE profile_id=? AND scope=? AND generation=? AND file_id=? AND read_only
                AND path=? AND NOT ambiguous""",
                (json.dumps(preview, ensure_ascii=False), *self.key, generation, entry.id, entry.path))

    async def capture(self, directory, parent_id, entries, check):
        key = (*self.key, directory)
        parent_id = parent_id or ''
        status = 'complete' if parent_id and self.root_id else 'partial'
        digest = hashlib.sha256()
        ids = set()
        for start in range(0, len(entries), INDEX_BATCH):
            check()
            chunk = entries[start:start + INDEX_BATCH]
            for entry in chunk:
                if not entry.id or entry.id in ids or dirname(entry.path) != directory:
                    self._invalidate(key)
                    self.counters['index_incomplete'] += 1
                    return
                ids.add(entry.id)
            digest.update(json.dumps([(e.id, e.name, e.directory, e.size, e.modified, e.read_only, e.optical_hash)
                                      for e in chunk], ensure_ascii=False, separators=(',', ':')).encode())
            if start + INDEX_BATCH < len(entries):
                await asyncio.sleep(0)

        check()
        # A targeted transfer hint can supply a listing without a parent ID.
        # Never infer its identity from an old path or fetch it just to index.
        fingerprint = digest.hexdigest()
        prior = self.db.execute("""SELECT * FROM organizer_index_generations
            WHERE profile_id=? AND scope=? AND subtree=? AND status!='building'""", key).fetchone()
        if prior and prior['parent_id'] and not parent_id:
            # A hint cannot establish identity, but can disprove an old snapshot.
            if (prior['root_id'] != self.root_id or prior['listing_digest'] != fingerprint
                    or prior['config_digest'] != self.config_digest):
                self._invalidate(key)
            self.counters['index_incomplete'] += 1
            return
        if (prior and prior['root_id'] == self.root_id and prior['status'] == status and prior['parent_id'] == parent_id
                and prior['config_digest'] == self.config_digest and prior['listing_digest'] == fingerprint):
            self.counters['index_reused'] += 1
        else:
            if not await self._publish(directory, parent_id, entries, fingerprint, status, check):
                return
            self.counters['index_batches'] += max(1, (len(entries) + INDEX_BATCH - 1) // INDEX_BATCH)
        self.counters['indexed_entries'] += len(entries)
        self.counters['index_directories'] += 1
        if status == 'partial':
            self.counters['index_incomplete'] += 1

    async def _publish(self, directory, parent_id, entries, fingerprint, status, check):
        ambiguous = DirectoryObservation.conflicts(entries)
        generation = None
        published = False
        try:
            for start in range(0, max(len(entries), 1), INDEX_BATCH):
                check()
                chunk = entries[start:start + INDEX_BATCH]
                end = start + len(chunk)
                # No transaction spans an await. Publish the last chunk and retire
                # the previous generation together, including for an empty directory.
                with self.db:
                    if generation is None:
                        generation = self.db.execute("""INSERT INTO organizer_index_generations
                            (profile_id,scope,root_id,subtree,parent_id,config_digest,listing_digest,status,updated)
                            VALUES (?,?,?,?,?,?,?,'building',?)""",
                            (*self.key, self.root_id, directory, parent_id, self.config_digest,
                             fingerprint, time.time())).lastrowid
                    if not self.db.execute("""UPDATE organizer_index_generations SET cursor=?
                            WHERE generation=? AND status='building'""", (end, generation)).rowcount:
                        return False  # Invalidated by a directory receipt or profile reset.
                    self.db.executemany("""INSERT INTO organizer_index_entries
                        (profile_id,scope,generation,parent_id,file_id,path,name,kind,size,modified,
                         read_only,hash_type,sha1,ambiguous) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        ((*self.key, generation, parent_id, *self._row(e, ambiguous)) for e in chunk))
                    if end == len(entries):
                        self.db.execute("""DELETE FROM organizer_index_generations
                            WHERE profile_id=? AND scope=? AND subtree=? AND status!='building'""",
                            (*self.key, directory))
                        self.db.execute("UPDATE organizer_index_generations SET status=? WHERE generation=?",
                                        (status, generation))
                if end < len(entries):
                    await asyncio.sleep(0)
            published = True
            return True
        finally:
            if generation is not None and not published:
                with self.db:
                    self.db.execute("DELETE FROM organizer_index_generations WHERE generation=? AND status='building'",
                                    (generation,))

    def finish_full_scan(self, visited):
        with self.db:
            self.db.execute("""DELETE FROM organizer_index_generations WHERE profile_id=?
                AND (scope<>? OR subtree NOT IN (SELECT value FROM json_each(?)))""",
                (*self.key, json.dumps(list(visited), ensure_ascii=False)))
