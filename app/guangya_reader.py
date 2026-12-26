"""Read-only STRM and OneMedia access to an explicitly bound native archive."""
from posixpath import basename, dirname

import httpx

from . import cd2_pb2 as wire
from .cd2 import DirectoryTooLarge, DriveError, IncompleteDirectory
from .cloud import CloudError
from .organizer_guangya import NativeDrive
from .organizer_recovery import named


def native_archive(profile, path):
    root = profile.get('archive')
    return bool(profile.get('guangya_native') and root and (path == root or path.startswith(root + '/')))


class NativeArchiveReader:
    address = NativeDrive.address
    directory_bytes = 0

    def __init__(self, guard, profile, source):
        if not guard or not native_archive(profile, source):
            raise IncompleteDirectory('未绑定光鸭原生归档目录')
        self.guard, self.profile, self.source = guard, profile, source

    async def __aenter__(self):
        self.view = await NativeDrive.open(self.guard, self.profile, archive_only=True)
        self.root = await self.view.locate(self.source)
        if not self.root:
            raise IncompleteDirectory('光鸭原生归档根目录不可见')
        if self.root != self.view.archive:
            await self.view.attest(self.root, self.view.archive)
        return self

    async def __aexit__(self, *args):
        self.view = None

    def uses_guangya(self, path):
        return path == self.source or path.startswith(self.source + '/')

    def check(self, path):
        self.view.check()
        if not self.uses_guangya(path) or any(p in ('.', '..', '') for p in path[1:].split('/')):
            raise IncompleteDirectory('请求超出光鸭归档目录')

    async def children(self, path, refresh=False, *, limit=None):
        self.check(path)
        hints = self.guard.archive_hints
        hint = hints.lookup(self.view.archive, path)
        if hint and hint[1].directory:
            # Skip walking from the mount. Prove this folder is still at the
            # exact path below the bound root before reading all its pages.
            folder = hint[1]
            try:
                await self.view.attest(folder, self.root)
                entries = await self.view.listing(folder, verified=True)
            except IncompleteDirectory:
                hints.forget(self.view.archive, path)
                hints.event('invalid')
                raise
            hints.event('directory_hit')
        else:
            entries = await self.view.children(path, refresh=True)
        if limit is not None and len(entries) > limit:
            raise DirectoryTooLarge('光鸭目录超出核对上限')
        return entries

    async def stat(self, path):
        self.check(path)
        if path == self.source:
            await self.view.attest(self.root, self.view.archive)
            return self.root
        hints = self.guard.archive_hints
        hint = hints.lookup(self.view.archive, path)
        if hint and not hint[1].directory:
            folder, expected = hint
            # One live leaf detail proves the entire lineage, including the
            # root and direct parent IDs. A positive fresh listing is still
            # required, even for a probe that just read this same file.
            try:
                modified = await self.view.file_detail(expected, folder, self.root)
                if modified == expected.modified:
                    current = named(await self.view.listing(folder), expected.name)
                    if current == expected:
                        hints.event('file_hit')
                        return current
            except IncompleteDirectory:
                hints.forget(self.view.archive, path)
                hints.event('invalid')
                raise
            hints.forget(self.view.archive, path)
            if modified:
                hints.event('changed')
                raise IncompleteDirectory('光鸭归档交接后文件已变化，等待重新核对')
            hints.event('missing_time')
            # Missing detail ctime cannot validate a hint. Fall through to
            # normal resolution with a live folder proof and file identity.
        hints.event('fallback')
        entry = named(await self.children(dirname(path)), basename(path))
        if entry:
            if entry.directory:
                await self.view.attest(entry, self.root)
            else:
                folder = await self.view.verify_file(entry)
                hints.remember(self.view.archive, folder, entry)
        return entry

    async def download_entry(self, expected):
        from .playback import LinkError, checked_native_link, direct_url
        if expected.directory or await self.stat(expected.path) != expected:
            raise IncompleteDirectory('光鸭文件已变化，未申请直链')
        try:
            data = await self.view.cloud.download_link(expected.id, self.view.owner, self.view.check, probe=True)
            self.view.check()
            reply, _ = checked_native_link(data)
            return wire.DownloadUrlPathInfo(directUrl=direct_url(reply))
        except (CloudError, httpx.HTTPError, LinkError, ValueError):
            raise DriveError('光鸭原生直链暂不可用') from None
