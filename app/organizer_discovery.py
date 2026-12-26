"""Source discovery only. The writer and receipt checks never reuse these listings."""
import asyncio
from collections import Counter
from dataclasses import asdict, dataclass, field, replace
from inspect import isawaitable
from posixpath import dirname, splitext

from .cd2 import DirectoryTooLarge, DriveError, Entry, IncompleteDirectory, cd2_read_lane
from .organizer_metrics import detail_work

VIDEO_EXTENSIONS = {'.mkv', '.mp4', '.m4v', '.avi', '.mov', '.webm', '.ts', '.m2ts', '.wmv', '.iso'}


class ScanStopped(Exception):
    pass


def checkpoint_entry(data):
    return Entry(**{**data, 'optical_hash': tuple(data['optical_hash']) if data.get('optical_hash') else None})


def conflict_key(entry):
    """A single incremental cursor can contain files from unrelated parents."""
    return dirname(entry.path).rstrip('/') + '/' + entry.name.casefold()


@dataclass
class ScanCursor:
    pending: list
    visited: set
    entries: list = field(default_factory=list)
    offset: int = 0
    counted: bool = False
    pending_directory_ids: dict[str, str] = field(default_factory=dict)
    ambiguous: frozenset[str] = frozenset()

    def snapshot(self):
        return {'pending': self.pending, 'visited': sorted(self.visited),
                'entries': [asdict(entry) for entry in self.entries[self.offset:]], 'counted': self.counted,
                'pending_directory_ids': self.pending_directory_ids, 'ambiguous': sorted(self.ambiguous)}

    @classmethod
    def restore(cls, data):
        entries = [checkpoint_entry(entry) for entry in data['entries']]
        saved = frozenset(data.get('ambiguous', ()))
        # Old checkpoints stored only basenames. A sibling may already be
        # behind the cursor, so retain that protection for remaining matches.
        ambiguous = frozenset(key for key in saved if '/' in key)
        if len(ambiguous) != len(saved):
            ambiguous |= frozenset(conflict_key(e) for e in entries if e.name.casefold() in saved)
        return cls(list(data['pending']), set(data['visited']), entries, counted=data['counted'],
                   pending_directory_ids=dict(data.get('pending_directory_ids', {})),
                   ambiguous=ambiguous)


def video(entry):
    return (not entry.directory and entry.size > 0 and not entry.name.startswith('.')
            and splitext(entry.name)[1].lower() in VIDEO_EXTENSIONS)


@dataclass(frozen=True)
class DirectoryObservation:
    """A listing's decisions travel with its entries, never across directories."""
    ambiguous: frozenset[str] = frozenset()
    skippable: frozenset = frozenset()
    fresh: bool = False
    listing: list = field(default_factory=list, compare=False, repr=False)

    @staticmethod
    def conflicts(entries):
        counts = Counter(map(conflict_key, entries))
        return frozenset(name for name, count in counts.items() if count > 1)

    def conflicts_with(self, entry):
        return bool(self.ambiguous) and conflict_key(entry) in self.ambiguous


@dataclass
class _Listing:
    task: asyncio.Task
    readers: int = 0


class SharedReads:
    """Join overlapping reads only. The last reader owns cancellation and cleanup."""

    def __init__(self):
        self.pending = {}

    async def read(self, key, fetch):
        listing = self.pending.get(key)
        joined = bool(listing and not listing.task.done())
        if not joined:
            listing = self.pending[key] = _Listing(asyncio.create_task(fetch()))
        listing.readers += 1
        try:
            return await asyncio.shield(listing.task), joined
        finally:
            listing.readers -= 1
            if not listing.readers:
                if self.pending.get(key) is listing:
                    del self.pending[key]
                if not listing.task.done():
                    listing.task.cancel()
                    await asyncio.gather(listing.task, return_exceptions=True)
                elif not listing.task.cancelled():
                    listing.task.exception()


EARLY_FOLDERS = 10


class DirectoryReads(SharedReads):
    """Share only overlapping reads of the same directory in one scan."""

    def __init__(self, drive, *, progressive=False, native=False):
        self.drive = drive
        self.progressive = progressive
        self.native = native
        super().__init__()

    @detail_work('discovery')
    async def children(self, path, refresh=False, *, on_partial=None):
        options = {'on_partial': on_partial} if on_partial else {}
        # NativeDrive owns the single flight for both discovery and admission.
        # A second flight here would outlive the writer's invalidation.
        if self.native:
            return await self.drive.children(path, refresh=refresh, discovery=True, **options)
        result, _ = await self.read((path, refresh), lambda: self.drive.children(path, refresh=refresh, **options))
        return result


def _missing_listing(error):
    return error.operation == 'GetSubFiles' and error.grpc_code == 'NOT_FOUND'


def isolated_listing_error(error):
    return (isinstance(error, (IncompleteDirectory, DirectoryTooLarge)) or
            (error.operation == 'GetSubFiles' and error.grpc_code == 'PERMISSION_DENIED'))


async def _confirmed_missing(drive, root, directory, run):
    # A saved DFS path can outlive its parent. Only a successful fresh listing
    # can confirm the gap. Never infer that the configured source disappeared.
    child = directory
    while child.startswith(root.rstrip('/') + '/') and child != root:
        parent = dirname(child)
        if parent == child:
            return False
        try:
            with cd2_read_lane('directory', borrow_idle=True):
                entries = await run.wait_interruptible(drive.children(parent, refresh=True))
        except DriveError as error:
            if parent == root or not _missing_listing(error):
                raise
            child = parent
            continue
        return not any(entry.path == child for entry in entries)
    return False


async def walk(drive, root, run=None, concurrency=1, *, before_listing=None, on_empty=None, note, index=None):
    limit = max(1, int(concurrency or 1))
    rechecks = getattr(drive, 'rechecks', None) if index else None
    cursor = run.cursor if run and run.cursor else ScanCursor([root.path], {root.id})
    if index:
        cursor.ambiguous |= DirectoryObservation.conflicts(cursor.entries)
        observation = DirectoryObservation(cursor.ambiguous, listing=cursor.entries)
    if run:
        run.cursor = cursor

    # CD2 retains serial DFS order. Native discovery can descend before the
    # parent's last page. Only complete listings can emit files or mark empty.
    stop_task = asyncio.create_task(run.stop.wait()) if run else None
    tasks = {}  # path -> asyncio.Task
    progressive = getattr(drive, 'progressive', False) is True and index is not None and limit > 1
    hints = {}
    parents = set()
    deferred = []
    current_task = None

    async def _fetch_dir(directory, signal):
        if before_listing is not None:
            await before_listing()
        if rechecks and rechecks.yield_to_transfer(directory, cursor.pending_directory_ids.get(directory)):
            return None
        previous, force_listing = index.previous(directory) if index else (None, False)
        refresh = force_listing or directory == root.path or (run is not None and run.batch is not None)
        def early(page):
            folders = [e for e in page if e.directory and not e.name.startswith('.')
                       and e.id not in cursor.visited][:EARLY_FOLDERS]
            if folders:
                signal.set_result(folders)
            return folders

        with cd2_read_lane('directory', borrow_idle=True):
            options = {'on_partial': early} if signal else {}
            try:
                entries = await drive.children(directory, refresh=refresh, **options)
            except IncompleteDirectory:
                if not signal or not signal.done():
                    raise
                # The tree can change during pagination. Restart from page
                # zero once, never stitch a new total onto an old prefix.
                entries = await drive.children(directory, refresh=True)
            return entries, previous, force_listing

    def _schedule_prefetch():
        # Prefetch from the top of the DFS stack (end of pending list) up to concurrency limit.
        for directory in reversed(cursor.pending):
            if len(tasks) >= limit:
                break
            if directory not in tasks:
                signal = None
                if progressive and len(parents) < limit - 1:
                    signal = hints[directory] = asyncio.get_running_loop().create_future()
                tasks[directory] = asyncio.create_task(_fetch_dir(directory, signal))

    try:
        while cursor.pending or cursor.offset < len(cursor.entries):
            if run:
                run.check()
            if cursor.offset == len(cursor.entries):
                directory = cursor.pending[-1]
                if run:
                    run.progress.current_directory = directory
                    run.progress.directory_lane = 'directory'
                if directory not in tasks and len(tasks) >= limit:
                    victim = next(path for path in reversed(tasks) if path not in parents)
                    speculative = tasks.pop(victim)
                    hints.pop(victim, None)
                    speculative.cancel()
                    await asyncio.gather(speculative, return_exceptions=True)
                _schedule_prefetch()
                current_task = tasks.pop(directory)
                signal = hints.pop(directory, None)
                parents.discard(directory)
                if stop_task is not None or signal:
                    waiting = {t for t in (current_task, stop_task, signal) if t is not None}
                    done, _ = await asyncio.wait(waiting, return_when=asyncio.FIRST_COMPLETED)
                    if stop_task in done:
                        raise ScanStopped
                    if signal in done and len(parents) < limit - 1 and (
                            not current_task.done() or not current_task.exception()):
                        folders = [e for e in signal.result() if e.id not in cursor.visited]
                        if folders:
                            # Keep the parent on the checkpoint stack until its
                            # full inventory is consumed. IDs suppress a second
                            # traversal when its first page is encountered again.
                            index.seed(folders)
                            for e in reversed(folders):
                                cursor.visited.add(e.id)
                                cursor.pending.append(e.path)
                                cursor.pending_directory_ids[e.path] = e.id
                            parents.add(directory)
                            tasks[directory] = current_task
                            current_task = None
                            continue
                try:
                    result = await current_task
                    if result is None:
                        cursor.pending.pop()
                        cursor.pending_directory_ids.pop(directory, None)
                        index.incomplete = True
                        current_task = None
                        continue
                    entries, previous, force_listing = result
                except DriveError as error:
                    if not run or directory == root.path:
                        raise
                    incomplete = error if isinstance(error, IncompleteDirectory) else None
                    if rechecks and (isolated_listing_error(error) or
                                     (rechecks.targeted and _missing_listing(error))):
                        incomplete = error
                    elif _missing_listing(error):
                        try:
                            if run.batch is None and not await _confirmed_missing(drive, root.path, directory, run):
                                if not rechecks:
                                    raise
                                incomplete = error
                        except IncompleteDirectory as parent_error:
                            incomplete = parent_error
                    elif not incomplete:
                        raise
                    if incomplete:
                        # A partial child or parent listing cannot retire index rows.
                        if index:
                            index.incomplete = True
                        if rechecks:
                            report = rechecks.defer(directory, cursor.pending_directory_ids.get(directory), 'incomplete')
                            cursor.pending_directory_ids.pop(directory, None)
                        else:
                            deferred.append(directory)
                            report = len(deferred) <= 3
                        if report:
                            note(run, f'目录未完整列出，保留原索引 · {incomplete}', 'warning')
                    else:
                        if index:
                            index.forget(directory, cursor.pending_directory_ids.get(directory))
                        note(run, f'{"增量" if run.batch is not None else "扫描"}目录已不在原位置，跳过 · {directory}')
                        cursor.pending_directory_ids.pop(directory, None)
                    cursor.pending.pop()
                    current_task = None
                    continue
                current_task = None
                hidden = rechecks and directory in rechecks.hidden
                if hidden:
                    # Children are durably queued for bounded recursive discovery.
                    # Never clear a directory or infer missing history from this list.
                    index.incomplete = True
                    cursor.ambiguous = DirectoryObservation.conflicts(entries)
                    observation = DirectoryObservation(cursor.ambiguous, listing=entries)
                    entries = [e for e in entries if not e.directory]
                elif index:
                    observation = replace(index.observe(directory, entries, previous, force_listing), listing=entries)
                    cursor.ambiguous = observation.ambiguous
                if not hidden and not entries and on_empty is not None and directory != root.path:
                    result = on_empty(directory, cursor.pending_directory_ids.get(directory))
                    if isawaitable(result):
                        await result
                cursor.entries = entries
                cursor.pending.pop()
                cursor.pending_directory_ids.pop(directory, None)
                cursor.offset = 0
                cursor.counted = False
                if not cursor.entries:
                    continue
            entry = cursor.entries[cursor.offset]
            if entry.directory and entry.id not in cursor.visited and not entry.name.startswith('.'):
                cursor.visited.add(entry.id)
                if not (rechecks and rechecks.targeted):
                    cursor.pending.append(entry.path)
                    cursor.pending_directory_ids[entry.path] = entry.id
            elif video(entry):
                yield (entry, observation) if index else entry
            cursor.offset += 1
            cursor.counted = False
    finally:
        # Keep the original IDs and DFS order across both pauses and errors,
        # but never feed an inaccessible directory back into this same pass.
        cursor.pending[:0] = reversed(deferred)
        if stop_task is not None and not stop_task.done():
            stop_task.cancel()
        cleanup = list(tasks.values())
        if current_task is not None and current_task not in cleanup:
            cleanup.append(current_task)
        for t in cleanup:
            if not t.done():
                t.cancel()
        if stop_task is not None:
            cleanup.append(stop_task)
        if cleanup:
            await asyncio.gather(*cleanup, return_exceptions=True)


async def walk_targeted(drive, root, only_paths, run=None, failures=None, *, report_directory=True, observed=False):
    by_parent = {}
    for p in only_paths:
        if p.startswith(root.path + '/'):
            by_parent.setdefault(dirname(p), []).append(p)
    for directory in sorted(by_parent):
        if run:
            run.check()
            if report_directory:
                run.progress.current_directory = directory
                run.progress.directory_lane = 'status'
        try:
            request = drive.children(directory, refresh=True)
            with cd2_read_lane('status'):
                entries = await (run.wait_interruptible(request) if run else request)
        except DriveError as error:
            if failures is None:
                raise
            failures.append((directory, sorted(by_parent[directory]), error))
            continue
        target_set = set(by_parent[directory])
        if observed:
            observation = DirectoryObservation(DirectoryObservation.conflicts(entries), fresh=True, listing=entries)
        for entry in entries:
            if entry.path in target_set and video(entry):
                yield (entry, observation) if observed else entry
