"""Ownership checks and writeback for one existing STRM during playback."""
import hashlib
import json
from contextlib import suppress
from functools import cached_property
from pathlib import PurePosixPath
from typing import Literal

from .organizer_rules import Review
from .playback_ranges import ByteSpan, ProbeSource
from .strm import Exports, ReadOptions, Strm
from .strm_metadata import ProbeResult, StrmMetadata, mediainfo


ProbeFailure = Literal['unavailable', 'incomplete']
CommitOutcome = Literal['completed', 'incomplete', 'stale', 'unowned']


class PlaybackTarget:
    """Keep the media bytes and the OM manifest from the same cache snapshot."""

    @classmethod
    def for_pending(cls, strm: Strm, source: ProbeSource, entry, row):
        """Skip an exact hit before opening the output directory or a drive."""
        target = cls(strm, source, entry, row)
        if (row['probe_status'] == 'ready' and not target.partial and not target.local_partial and target.cached
                and target.manifest and target.stored(target.owned.get(target.sidecar))):
            return None
        return target

    def __init__(self, strm: Strm, source: ProbeSource, entry, row, *, cached_only=False, automatic=False):
        self.strm = strm
        self.om = strm.om
        self.item = row
        self.plan_id = source.plan_id
        self.entry = entry
        self.config = row['settings']
        self.rel = PurePosixPath(source.path).relative_to(self.config['source'])
        self.pointer = str(self.rel.with_suffix('.strm'))
        self.owned = json.loads(row['artifacts'])
        catalog = strm.catalog_for(self.config, entry, self.rel, StrmMetadata)
        self.kind = catalog.kind
        self.locations = catalog.locations(self.rel)
        self.sidecar = self.locations['mediainfo']
        self.original = None
        self.cached_only = cached_only
        self.automatic = automatic
        self.key = (self.om.stored_key(*entry.optical_hash, entry.size) if cached_only
                    else strm.om_key(entry, catalog))
        if not self.key and not automatic:
            raise Review('缺少已验证的 OM 文件记录')
        self.local_partial = json.loads(row['probe_result'] or '{}').get('metadataIncomplete') is True
        self._reload()
        self.data = None
        self.probe = ProbeResult({})

    @cached_property
    def exports(self):
        return Exports(self.strm.local_output(self.config['output'])[1])

    def drive(self):
        return self.strm.drive(self.config)

    def matches(self):
        content = self.strm.pointer_data(self.config, self.rel)
        digest = hashlib.sha256(content).hexdigest()
        return (self.owned.get(self.pointer) == digest
                and self.exports.matches({self.pointer: digest}, self.pointer, content))

    def check_sidecar(self):
        """Only an absent or still-owned file is eligible for enrichment."""
        eligible, self.original = self.exports.read_for_update(self.sidecar, self.owned.get(self.sidecar))
        return eligible

    def _reload(self):
        if not self.key:
            self.manifest, self.cached, self.partial = None, None, self.local_partial
            return
        self.manifest, self.cached, incomplete = self.om.playback_media(self.key)
        # Another path can finish the same file while this path still has a
        # partial export. Reuse the completed asset instead of probing again.
        self.partial = incomplete or (not self.cached and self.local_partial)

    async def prepare(self, *, check_remote=True):
        if not self.matches() or (self.key and self.manifest is None and self.om.has_sha1(self.entry.optical_hash[1])):
            return False
        if not self.partial:
            self.data = self.cached or (None if self.automatic else self.original)
        if check_remote and self.key and not self.data and await self.strm.fill_om(
                self.key, PurePosixPath(self.pointer).name, need_media=True):
            # The remote import already stored the blob and updated OM.
            self._reload()
            if not self.partial:
                self.data = self.cached
        return True

    def ensure_manifest(self):
        if self.manifest is not None or not self.key:
            return True
        # Restore only from owned artifacts after CD2 confirms the source.
        # Never undo a corrected TMDB identity.
        if self.om.has_sha1(self.entry.optical_hash[1]) or not self.strm.seed_existing(
                self.key, self.pointer, self.exports, self.locations, self.owned, incomplete=self.local_partial):
            return False
        self._reload()
        if not self.data and not self.partial:
            self.data = self.cached
        return self.manifest is not None

    @property
    def needs_probe(self):
        return not self.data

    async def probe_media(self, drive, entry, spans: list[ByteSpan]) -> ProbeFailure | None:
        if not self.strm.probe.available():
            return 'unavailable'
        options = ReadOptions(limit=self.config['probe_mib'], media_kind=self.kind,
                              plan_id=self.plan_id, spans=spans, background=True)
        probe = await self.strm.read_media(drive, entry, options)
        self.probe = probe
        result = probe.metadata
        if (result.get('state') != 'ok' or (self.partial and result.get('metadataIncomplete'))
                or (probe.analysis and probe.analysis.info.get('reason') == 'fingerprint')):
            return 'incomplete'
        self.data = mediainfo(result, self.entry.size)
        if not self.data:
            return 'incomplete'

    @property
    def has_ranges(self):
        return bool(self.probe.spans or self.probe.analysis)

    def store_ranges(self, cache):
        cache.store_probe(self.entry.optical_hash, self.entry.size, self.probe.analysis, self.probe.spans,
                          self.probe.metadata.get('mkvLayout'))

    def stored(self, digest):
        return bool(digest and (digest == self.manifest.get('mediainfo')
                                or self.om.is_supplement(self.key, digest)))

    def commit(self) -> CommitOutcome:
        strm = self.strm
        result = self.probe.metadata
        if ((not self.automatic and strm.probe_busy()) or (self.key and self.om.lookup(self.key) != self.manifest)
                or not self.matches()):
            return 'stale'
        expected = self.owned[self.sidecar] if self.original is not None else None
        try:
            digest = self.exports.write(self.sidecar, self.data, expected=expected, strict=True)
        except (Review, FileExistsError):
            return 'unowned'
        if not digest:
            return 'unowned'
        committed = False
        try:
            # A completed probe may produce the same bytes as a partial one.
            # Only a cache reuse can omit the OM completeness update.
            stored = self.key and not result and self.data == self.cached and self.stored(digest)
            if self.cached_only and not stored:
                return 'stale'
            committed = strm.commit_playback_export(
                self.item, self.key, self.manifest, new_media=None if stored else self.data, digest=digest,
                entry=self.entry, result=result, artifacts={**self.owned, self.sidecar: digest},
                head_tail_hash=self.probe.head_tail_hash,
                output=(self.exports.root / self.sidecar).as_posix())
            if not committed:
                return 'stale'
            return 'incomplete' if result.get('metadataIncomplete') else 'completed'
        finally:
            if not committed and self.data != self.original:
                self._restore_sidecar(digest)

    def _restore_sidecar(self, digest):
        # Never undo an edit made after our write, even on a database error.
        with suppress(Review):
            if self.original is None:
                self.exports.remove(self.sidecar, digest)
            else:
                self.exports.write(self.sidecar, self.original, expected=digest, strict=True)
