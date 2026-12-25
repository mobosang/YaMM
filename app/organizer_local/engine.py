"""Observe source discovery only. Verification, writes and receipts keep their live drives."""
import hashlib
import json

from ..organizer_directories import NativeOnlyDirectory

from .index import FileIndex, INDEX_BATCH
from .planner import cluster_versions


class IndexedDiscovery:
    def __init__(self, discovery, store, context, directories, is_subtitle):
        self.discovery = discovery
        self.run = context.state
        self.source = context.source
        self.rules = context.rules if context.lookup and context.config['wash'] else None
        self.directories = directories
        # Do not persist credentials or build a cache key from access tokens.
        settings = {k: context.config[k] for k in (
            'archive', 'retired', 'processed_dir', 'mode', 'rename', 'wash', 'naming', 'quality', 'categories')}
        settings['recognition_version'] = store.get('organizer_recognition_version', 0)
        digest = hashlib.sha256(json.dumps(settings, sort_keys=True).encode()).hexdigest()
        self.index = FileIndex(store, self.run.profile_id, context.scope, self.source.id,
                               digest, self.run.index_counts, is_subtitle)

    async def children(self, path, refresh=False):
        try:
            entries = await self.discovery.children(path, refresh=refresh)
        except NativeOnlyDirectory as held:
            # Store a read-only snapshot, but never hand it to the planner or
            # the empty-folder collector. The cursor retains its original ID.
            await self.index.capture(path, held.folder.id, held.entries, self.run.check)
            raise
        self.run.check()
        if path == self.source.path:
            parent_id = self.source.id
        else:
            parent_id = self.directories.parents.get(path, ('', ''))[0]
            if not parent_id and self.run.cursor:
                parent_id = self.run.cursor.pending_directory_ids.get(path, '')
        await self.index.capture(path, parent_id, entries, self.run.check)
        if self.rules and parent_id and len(entries) > INDEX_BATCH:
            return await cluster_versions(entries, self.rules, self.run.check)
        return entries

    def finish_full_scan(self):
        self.index.finish_full_scan(self.directories.visited)
