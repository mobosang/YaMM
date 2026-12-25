"""Observe source discovery only. Verification, writes and receipts keep their live drives."""
import hashlib
import json
from posixpath import basename, dirname, splitext

from ..cd2 import DriveError, IncompleteDirectory
from ..organizer_directories import NativeOnlyDirectory
from ..organizer_lookup import LookupError, TMDB
from ..organizer_rules import Review

from .index import FileIndex, INDEX_BATCH
from .planner import cluster_versions
from .rechecks import DirectoryRechecks


class _NeedsMetadata(LookupError):
    pass


class LocalPreview(TMDB):
    """Use the normal name/series rules, but never wait on AI or a remote catalogue."""

    def ai_providers(self):
        return []

    async def request(self, *args, **kwargs):
        raise _NeedsMetadata()


class IndexedDiscovery:
    def __init__(self, discovery, store, context, directories, is_subtitle):
        self.discovery = discovery
        self.progressive = getattr(discovery, 'progressive', False)
        self.run = context.state
        self.source = context.source
        self.preview_rules = context.rules
        self.rules = context.rules if context.lookup and context.config['wash'] else None
        self.directories = directories
        # Do not persist credentials or build a cache key from access tokens.
        settings = {k: context.config[k] for k in (
            'archive', 'retired', 'processed_dir', 'mode', 'rename', 'wash', 'naming', 'quality', 'categories')}
        settings['recognition_version'] = store.get('organizer_recognition_version', 0)
        digest = hashlib.sha256(json.dumps(settings, sort_keys=True).encode()).hexdigest()
        self.index = FileIndex(store, self.run.profile_id, context.scope, self.source.id,
                               digest, self.run.index_counts, is_subtitle)
        self.rechecks = (DirectoryRechecks(store.db, context)
                         if context.run and context.write_drive.directories else None)

    async def children(self, path, refresh=False, *, on_partial=None):
        retry = self.rechecks
        if retry and retry.cooling(path):
            self.run.index_counts['cooling_directories'] += 1
            raise IncompleteDirectory('目录复查冷却中')
        if retry and self.run.batch:
            folder = await retry.bind(path, self.discovery)
            if folder:
                self.directories.seed([folder])
        parent_id = None
        try:
            options = {'on_partial': on_partial} if on_partial else {}
            entries = await self.discovery.children(path, refresh=refresh, **options)
        except NativeOnlyDirectory as held:
            if not retry:
                raise
            entries, parent_id = held.entries, held.folder.id
        self.run.check()
        hidden = parent_id is not None
        if path == self.source.path:
            parent_id = self.source.id
        elif not hidden:
            parent_id = self.directories.parents.get(path, ('', ''))[0]
            if not parent_id and self.run.cursor:
                parent_id = self.run.cursor.pending_directory_ids.get(path, '')
        await self.index.capture(path, parent_id, entries, self.run.check)
        if retry:
            retry.observed(path, parent_id, entries, hidden=hidden)
        if self.rules and parent_id and len(entries) > INDEX_BATCH:
            entries = await cluster_versions(entries, self.rules, self.run.check)
        if retry and not hidden and any(e.read_only and e.directory for e in entries):
            # DFS pops the last folder first. Queue unconfirmed siblings below
            # normal folders, preserving relative order within both classes.
            entries = sorted(entries, key=lambda e: not (e.directory and e.read_only))
        return entries

    async def preview(self, entry, identify):
        """Advisory only. No discover(), execution plan, dependencies or write queue."""
        counts = self.run.index_counts
        row = self.index.preview_row(entry)
        if not row or row['preview']:
            if row:
                counts['preview_reused'] += 1
            return
        try:
            item = await self.run.wait_interruptible(identify(entry))
            if item.duplicate_paths:
                preview = {'action': 'duplicate', 'paths': item.duplicate_paths}
            else:
                preview = {'action': 'archive', 'relative': item.relative, 'name': item.final_name}
        except _NeedsMetadata:
            parent = dirname(entry.path)
            try:
                clues = self.preview_rules.name_rules(splitext(entry.name)[0], basename(parent), basename(dirname(parent)))
                preview = {'action': 'hint', 'title': clues.title, 'tmdb': clues.tmdb,
                           'season': clues.season, 'episodes': clues.episodes}
            except (Review, ValueError):
                preview = {'action': 'review'}
        except (Review, ValueError):
            preview = {'action': 'review'}
        except (DriveError, LookupError):
            counts['preview_failed'] += 1
            return
        self.index.save_preview(row['generation'], entry, preview)
        counts['previewed'] += 1

    def finish_full_scan(self):
        self.index.finish_full_scan(self.directories.visited)
