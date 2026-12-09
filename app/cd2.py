import re
from asyncio import Event, Future, get_running_loop, timeout as async_timeout
from collections import deque
from collections.abc import Callable
from contextlib import asynccontextmanager, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, replace
from enum import Enum, auto
from posixpath import basename
from threading import Lock
from time import monotonic, monotonic_ns
from urllib.parse import urlsplit
from weakref import WeakKeyDictionary

import grpc
from google.protobuf.message import DecodeError
from google.protobuf.empty_pb2 import Empty

from . import cd2_pb2 as wire
from .store import DEFAULT_GUANGYA_MOUNT


GUANGYA_ERROR_166 = re.compile(r'(?<!\d)166(?!\d)')
GUANGYA_REQUEST_INTERVAL_NS = 1_000_000_000 // 5
GUANGYA_LANE_INTERVAL_NS = 1_000_000_000
GUANGYA_IDLE_DIRECTORY_INTERVAL_NS = GUANGYA_LANE_INTERVAL_NS // 4
GUANGYA_ORDINARY_LANES = ('directory', 'status', 'mutation')
GUANGYA_LANES = (*GUANGYA_ORDINARY_LANES, 'receipt')
_guangya_clock_lock = Lock()
_guangya_queues = WeakKeyDictionary()
_next_guangya_request_ns = 0
_read_context = ContextVar('cd2_read_context', default=(None, False))
_pipeline_pressure = ContextVar('cd2_pipeline_pressure', default=None)
CD2_MUTATIONS = frozenset(('CreateFolder', 'MoveFile', 'RenameFile'))


class DirectoryPhase(Enum):
    QUEUED = auto()
    RESPONSE = auto()


@dataclass
class DirectoryMetrics:
    directory_requests: int = 0
    directory_throttle_seconds: float = 0
    directory_rpc_seconds: float = 0

    def __add__(self, other):
        return DirectoryMetrics(
            self.directory_requests + other.directory_requests,
            self.directory_throttle_seconds + other.directory_throttle_seconds,
            self.directory_rpc_seconds + other.directory_rpc_seconds,
        )


@contextmanager
def cd2_read_lane(lane, *, borrow_idle=False):
    token = _read_context.set((lane, borrow_idle))
    try:
        yield
    finally:
        _read_context.reset(token)


@contextmanager
def cd2_pipeline_pressure(queue_at_capacity):
    token = _pipeline_pressure.set(queue_at_capacity)
    try:
        yield
    finally:
        _pipeline_pressure.reset(token)


def _pipeline_stage(lane, borrow_idle):
    if lane == 'directory':
        return 'discovery'
    if lane == 'status' and not borrow_idle:
        return 'checking'
    return 'moving'


@dataclass(frozen=True)
class _RequestWaiter:
    turn: Future
    borrow_idle: bool
    queue_at_capacity: Callable[[str], bool] | None


class GuangyaRequestQueue:
    """FIFO base quotas, priority receipts, and one shared send clock."""

    def __init__(self):
        self.pending = {lane: deque() for lane in GUANGYA_LANES}
        self.active = dict.fromkeys(GUANGYA_LANES, 0)
        self.next_send = dict.fromkeys((
            *GUANGYA_LANES, 'spare', 'receipt_loan', 'directory_loan', 'checking_boost', 'moving_boost',
        ), 0)
        self.next_idle_directory_send = 0
        self.next_lane = 0
        self.pump = None
        self.changed = Event()

    def next_request(self, now):
        extra_in_use = self.active['directory'] > 1 or self.active['status'] > 1
        ready = {}
        for lane, queue in self.pending.items():
            while queue and queue[0].turn.cancelled():
                queue.popleft()
            # Each lane has one place. Directory or status may borrow the fourth
            # ordinary place, leaving the confirmation lane free for sent writes.
            available = self.active[lane] == 0 or (
                lane in ('directory', 'status') and self.active[lane] == 1 and not extra_in_use)
            if queue and available:
                ready[lane] = queue[0]

        budgets = [('receipt', budget, ready['receipt']) for budget in ('receipt', 'spare')] if 'receipt' in ready else []

        def add_boost(lane, stage):
            if lane not in ready:
                return
            waiter = next((item for item in self.pending[lane] if not item.turn.done()
                           and item.queue_at_capacity is not None and _pipeline_stage(lane, item.borrow_idle) == stage
                           and item.queue_at_capacity(stage)), None)
            if waiter is not None:
                budgets.append((lane, f'{stage}_boost', waiter))

        lanes = GUANGYA_ORDINARY_LANES
        ordinary = lanes[self.next_lane:] + lanes[:self.next_lane]
        add_boost('receipt', 'moving')
        budgets.extend((lane, lane, ready[lane]) for lane in ordinary if lane in ready)
        # Each pressured stage can use an extra turn on the same shared send clock.
        add_boost('mutation', 'moving')
        add_boost('status', 'moving')
        add_boost('status', 'checking')
        if 'status' in ready and not self.active['receipt'] and not self.pending['receipt']:
            # A write's preflight can use its loan even when a normal check is first in line for the base rate.
            preflight = next((item for item in self.pending['status'] if item.borrow_idle and not item.turn.done()), None)
            if preflight is not None:
                budgets.extend(('status', budget, preflight) for budget in ('spare', 'receipt_loan'))
        if not self.active['directory'] and not self.pending['directory']:
            # A blocked or finished walker frees its rate for draining the pipeline.
            # Keep the real discovery clock free for when the walker resumes.
            budgets.extend((lane, 'directory_loan', ready[lane]) for lane in ('mutation', 'status') if lane in ready)
        directory = ready.get('directory')
        idle_directory = directory and directory.borrow_idle and not any(
            self.active[lane] or self.pending[lane] for lane in GUANGYA_LANES if lane != 'directory'
        )

        earliest = None
        for lane, budget, waiter in budgets:
            due = self.next_send[budget]
            if lane == 'directory' and idle_directory:
                due = self.next_idle_directory_send
            if budget == 'receipt_loan':
                # An idle loan must not postpone the next real confirmation.
                due = max(due, self.next_send['receipt'])
            if due <= now:
                return (lane, budget, waiter), due
            if earliest is None or due < earliest:
                earliest = due
        return None, earliest

    async def wait_for_turn(self, delay):
        self.changed.clear()
        try:
            async with async_timeout(delay):
                await self.changed.wait()
        except TimeoutError:
            pass

    async def dispatch(self):
        global _next_guangya_request_ns
        try:
            while True:
                now = monotonic_ns()
                ready, due = self.next_request(now)
                if due is None:
                    return
                with _guangya_clock_lock:
                    delay = max(due, _next_guangya_request_ns) - now
                    if ready is not None and delay <= 0:
                        _next_guangya_request_ns = now + GUANGYA_REQUEST_INTERVAL_NS
                if delay > 0:
                    await self.wait_for_turn(delay / 1_000_000_000)
                    continue
                lane, budget, waiter = ready
                self.active[lane] += 1
                if lane != 'receipt':
                    self.next_lane = (GUANGYA_ORDINARY_LANES.index(lane) + 1) % len(GUANGYA_ORDINARY_LANES)
                admitted = get_running_loop().create_future()
                self.pending[lane].remove(waiter)
                waiter.turn.set_result(admitted)
                await admitted
                started = monotonic_ns()
                with _guangya_clock_lock:
                    _next_guangya_request_ns = max(_next_guangya_request_ns, started + GUANGYA_REQUEST_INTERVAL_NS)
                self.next_send[budget] = started + GUANGYA_LANE_INTERVAL_NS
                if lane == 'directory':
                    self.next_idle_directory_send = started + GUANGYA_IDLE_DIRECTORY_INTERVAL_NS
        finally:
            self.pump = None

    def wake(self):
        self.changed.set()
        if self.pump is None or self.pump.done():
            self.pump = get_running_loop().create_task(self.dispatch())

    @asynccontextmanager
    async def slot(self, lane, *, borrow_idle=False):
        turn = get_running_loop().create_future()
        waiter = _RequestWaiter(turn, borrow_idle, _pipeline_pressure.get())
        self.pending[lane].append(waiter)
        self.wake()
        try:
            try:
                async with async_timeout(30):
                    admitted = await turn
            except TimeoutError:
                raise DriveError('等待光鸭 CD2 请求名额超时') from None
            admitted.set_result(None)
            yield
        finally:
            if turn.done() and not turn.cancelled():
                admitted = turn.result()
                if not admitted.done():
                    admitted.set_result(None)
                self.active[lane] -= 1
            elif waiter in self.pending[lane]:
                turn.cancel()
                self.pending[lane].remove(waiter)
            self.wake()

    def status(self):
        return {
            lane: {'active': self.active[lane], 'queued': sum(not waiter.turn.done() for waiter in self.pending[lane])}
            for lane in GUANGYA_LANES
        }


def guangya_request_queue():
    loop = get_running_loop()
    with _guangya_clock_lock:
        queue = _guangya_queues.get(loop)
        if queue is None:
            queue = _guangya_queues[loop] = GuangyaRequestQueue()
        return queue


def _clean_detail(value):
    if not isinstance(value, str):
        return ''
    cleaned = ''.join(ch for ch in value.strip() if ord(ch) >= 32 and ord(ch) != 127)
    return cleaned[:200]


def _extract_upstream_code(detail):
    return 166 if detail and GUANGYA_ERROR_166.search(detail) else None


class DriveError(Exception):
    def __init__(self, message, *, operation='', grpc_code='', detail='', upstream_code=None):
        super().__init__(message)
        self.operation = operation
        self.grpc_code = grpc_code
        self.detail = detail
        self.upstream_code = upstream_code

    @property
    def is_name_rejected(self):
        return self.upstream_code == 166 and self.operation in ('CreateFolder', 'RenameFile')


def path_segment(value):
    if (not isinstance(value, str) or not value or value in ('.', '..')
            or '/' in value or '\\' in value or any(ord(c) < 32 for c in value)):
        raise ValueError('CD2 路径包含无效的文件或目录名')
    return value


def drive_path(value):
    value = value.strip().rstrip('/')
    if not value.startswith('/'):
        raise ValueError('请填写从 CD2 网盘名称开始的绝对路径')
    for name in value[1:].split('/'):
        path_segment(name)
    return value


def cd2_address(value):
    parsed = urlsplit(value.strip())
    if (parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username
            or parsed.password or parsed.path not in ('', '/') or parsed.query or parsed.fragment):
        raise ValueError('CD2 地址应为 HTTP 或 HTTPS 服务地址')
    host = f'[{parsed.hostname}]' if ':' in parsed.hostname else parsed.hostname
    port = parsed.port or (443 if parsed.scheme == 'https' else 19798)
    return f'{parsed.scheme}://{host}:{port}'


@dataclass(frozen=True)
class Entry:
    path: str
    id: str
    directory: bool = False
    size: int = 0
    modified: str = ''
    read_only: bool = False
    account: str = ''
    optical_hash: tuple[int, str] | None = None

    @property
    def name(self):
        return basename(self.path)

    @property
    def fingerprint(self):
        return self.id, self.size, self.modified


class CD2:
    def __init__(self, address, token, *, guangya_mount=DEFAULT_GUANGYA_MOUNT):
        self.address = cd2_address(address)
        self.guangya_mount = guangya_mount
        parsed = urlsplit(self.address)
        options = [('grpc.enable_retries', 0), ('grpc.enable_http_proxy', 0)]
        self.channel = (grpc.aio.secure_channel(parsed.netloc, grpc.ssl_channel_credentials(), options=options)
                        if parsed.scheme == 'https' else grpc.aio.insecure_channel(parsed.netloc, options=options))
        self.metadata = (('authorization', f'Bearer {token}'),)
        self.directory_bytes = 0
        self._directory_metrics = DirectoryMetrics()
        self._directory_requests = {}
        self._sent_requests = deque()

    def directory_metrics(self):
        return replace(self._directory_metrics)

    def _expire_sent_requests(self, now):
        while self._sent_requests and self._sent_requests[0][0] <= now - 1:
            self._sent_requests.popleft()

    def _record_sent_request(self, lane, now):
        override, borrow_idle = _read_context.get()
        if lane != 'mutation':
            lane = override or lane
        self._expire_sent_requests(now)
        self._sent_requests.append((now, _pipeline_stage(lane, borrow_idle)))

    def pipeline_qps(self):
        self._expire_sent_requests(monotonic())
        counts = dict.fromkeys(('discovery', 'checking', 'moving'), 0)
        for _, stage in self._sent_requests:
            counts[stage] += 1
        return counts

    def directory_phase(self, path, *, lane='directory'):
        active = self._directory_requests.get((path, lane))
        if not active:
            return None
        return DirectoryPhase.RESPONSE if DirectoryPhase.RESPONSE in active.values() else DirectoryPhase.QUEUED

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        await self.channel.close()

    def method(self, name, reply, stream=False):
        channel_method = self.channel.unary_stream if stream else self.channel.unary_unary
        return channel_method('/clouddrive.CloudDriveFileSrv/' + name,
                              request_serializer=lambda message: message.SerializeToString(),
                              response_deserializer=reply.FromString)

    @staticmethod
    def rpc_error(error, operation=''):
        code = error.code()
        detail = _clean_detail(error.details() if hasattr(error, 'details') else '')
        upstream_code = _extract_upstream_code(detail)
        if code in (grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAUTHENTICATED):
            return DriveError('CD2 令牌无效或缺少目录权限', operation=operation, grpc_code=code.name, detail=detail)
        if code == grpc.StatusCode.UNIMPLEMENTED:
            return DriveError('当前 CD2 版本不支持所需的文件操作', operation=operation, grpc_code=code.name, detail=detail)
        if upstream_code == 166 and operation in ('CreateFolder', 'RenameFile'):
            return DriveError(
                f'CD2 {operation} 被光鸭拒绝（166：{detail or "名称不可用，请更换后重试"}）',
                operation=operation, grpc_code=code.name, detail=detail, upstream_code=166,
            )
        if detail and operation:
            return DriveError(
                f'CD2 {operation} 未成功（{code.name}：{detail}）',
                operation=operation, grpc_code=code.name, detail=detail, upstream_code=upstream_code,
            )
        return DriveError(
            f'CD2 请求未成功（{code.name}）',
            operation=operation, grpc_code=code.name, detail=detail, upstream_code=upstream_code,
        )

    def uses_guangya(self, *paths):
        return any(path == self.guangya_mount or path.startswith(self.guangya_mount + '/') for path in paths)

    @staticmethod
    def request_slot(lane, regulated):
        if not regulated:
            return nullcontext()
        if lane == 'mutation':
            return guangya_request_queue().slot(lane)
        override, borrow_idle = _read_context.get()
        return guangya_request_queue().slot(override or lane, borrow_idle=borrow_idle)

    @staticmethod
    def observe_rate_limit(error, regulated):
        global _next_guangya_request_ns
        if not regulated or error.code() != grpc.StatusCode.RESOURCE_EXHAUSTED:
            return
        with _guangya_clock_lock:
            _next_guangya_request_ns = max(_next_guangya_request_ns, monotonic_ns() + 5_000_000_000)

    async def unary(self, name, request, reply, timeout=15, *, paths=(), before_send=None):
        regulated = self.uses_guangya(*paths)
        lane = 'mutation' if name in CD2_MUTATIONS else 'status'
        try:
            async with self.request_slot(lane, regulated):
                if before_send is not None:
                    before_send()
                call = self.method(name, reply)(request, metadata=self.metadata, timeout=timeout)
                self._record_sent_request(lane, monotonic())
                return await call
        except grpc.aio.AioRpcError as error:
            self.observe_rate_limit(error, regulated)
            if name == 'FindFileByPath' and error.code() == grpc.StatusCode.NOT_FOUND:
                return None
            if name == 'GetDownloadFileList' and error.code() in (grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAUTHENTICATED):
                raise DriveError('CD2 令牌无法查看传输任务，请在流量设置中填写有任务查看权限的令牌', operation=name) from None
            raise self.rpc_error(error, operation=name) from None
        except DecodeError:
            raise DriveError('CD2 返回的数据格式无法识别', operation=name) from None

    @staticmethod
    def entry(row, path):
        if row.fullPathName and row.fullPathName.rstrip('/') != path:
            raise DriveError('CD2 返回的文件路径与请求不一致')
        directory = row.isDirectory or row.fileType == wire.CloudDriveFile.Directory
        if not row.id or row.isForbidden or row.fileType == wire.CloudDriveFile.Other:
            return None
        stamp = row.writeTime.ToJsonString() if row.HasField('writeTime') else ''
        optical_hash = None
        if not directory and row.CloudAPI.name.strip().casefold() in ('光鸭云盘', 'guangyapan'):
            for kind in (wire.CloudDriveFile.Sha1, wire.CloudDriveFile.PikPakSha1):
                digest = row.fileHashes.get(kind, '').strip().lower()
                if re.fullmatch(r'[0-9a-f]{40}', digest) and digest != '0' * 40:
                    optical_hash = (kind, digest)
                    break
        return Entry(path, row.id, directory, row.size, stamp,
                     row.readOnly or row.CloudAPI.readOnly, row.CloudAPI.userName, optical_hash)

    async def children(self, path, refresh=False):
        entries, _ = await self._list_children(path, refresh)
        return entries

    async def empty_directory(self, path):
        directory = await self.stat(path)
        if not directory or not directory.directory or directory.read_only:
            return None
        # Unavailable entries are excluded from children() but still occupy the directory.
        _, has_entries = await self._list_children(path, refresh=True)
        return None if has_entries else directory

    async def _list_children(self, path, refresh):
        request = wire.ListSubFileRequest(path=path, forceRefresh=refresh, checkExpires=True)
        reader = self.method('GetSubFiles', wire.SubFilesReply, stream=True)
        regulated = self.uses_guangya(path)
        queued_at = monotonic()
        response_at = None
        override, _ = _read_context.get()
        key = (path, override or 'directory')
        token = object()
        active = self._directory_requests.setdefault(key, {})
        try:
            active[token] = DirectoryPhase.QUEUED if regulated else DirectoryPhase.RESPONSE
            async with self.request_slot('directory', regulated):
                response_stream = reader(request, metadata=self.metadata, timeout=30)
                response_at = monotonic()
                self._record_sent_request('directory', response_at)
                self._directory_metrics.directory_requests += 1
                active[token] = DirectoryPhase.RESPONSE
                result = []
                has_entries = False
                async for response in response_stream:
                    self.directory_bytes += response.ByteSize()
                    has_entries = has_entries or bool(response.subFiles)
                    for row in response.subFiles:
                        entry = self.entry(row, path + '/' + path_segment(row.name))
                        if entry is not None:
                            result.append(entry)
                return result, has_entries
        except grpc.aio.AioRpcError as error:
            self.observe_rate_limit(error, regulated)
            raise self.rpc_error(error, operation='GetSubFiles') from None
        except DecodeError:
            raise DriveError('CD2 返回的目录列表无法识别') from None
        finally:
            now = monotonic()
            if regulated:
                self._directory_metrics.directory_throttle_seconds += (response_at if response_at is not None else now) - queued_at
            if response_at is not None:
                self._directory_metrics.directory_rpc_seconds += now - response_at
            del active[token]
            if not active:
                del self._directory_requests[key]

    async def stat(self, path):
        row = await self.unary('FindFileByPath', wire.FindFileByPathRequest(path=path), wire.CloudDriveFile, paths=(path,))
        if row is not None:
            self.directory_bytes += row.ByteSize()
        return self.entry(row, path) if row is not None else None

    async def downloads(self):
        response = await self.unary('GetDownloadFileList', Empty(), wire.GetDownloadFileListResult, timeout=4)
        return response.downloadFiles

    async def changes(self):
        reader = self.method('PushMessage', wire.CloudDrivePushMessage, stream=True)
        try:
            async for response in reader(Empty(), metadata=self.metadata):
                yield response.fileSystemChange if response.HasField('fileSystemChange') else None
        except grpc.aio.AioRpcError as error:
            if error.code() in (grpc.StatusCode.PERMISSION_DENIED, grpc.StatusCode.UNAUTHENTICATED):
                raise DriveError('CD2 拒绝消息订阅，请检查令牌的「推送消息」权限') from None
            raise self.rpc_error(error) from None
        except DecodeError:
            raise DriveError('CD2 变更通知格式无法识别') from None

    async def download_link(self, path):
        request = wire.GetDownloadUrlPathRequest(path=path, lazy_read=True, get_direct_url=True)
        return await self.unary('GetDownloadUrlPath', request, wire.DownloadUrlPathInfo, paths=(path,))

    async def mkdir(self, parent, name):
        response = await self.unary('CreateFolder', wire.CreateFolderRequest(parentPath=parent, folderName=name),
                                    wire.CreateFolderResult, paths=(parent,))
        if not response.result.success:
            detail = _clean_detail(response.result.errorMessage)
            if _extract_upstream_code(detail) == 166:
                raise DriveError(
                    f'CD2 CreateFolder 被光鸭拒绝（166：{detail}）',
                    operation='CreateFolder', detail=detail, upstream_code=166,
                )
        return response.result.success

    async def move(self, source, destination, *, before_send=None):
        request = wire.MoveFileRequest(theFilePaths=[source], destPath=destination,
                                       conflictPolicy=wire.MoveFileRequest.Skip, moveAcrossClouds=False)
        return (await self.unary('MoveFile', request, wire.FileOperationResult, paths=(source, destination),
                                 before_send=before_send)).success

    async def rename(self, source, name, *, before_send=None):
        response = await self.unary('RenameFile', wire.RenameFileRequest(theFilePath=source, newName=name),
                                    wire.FileOperationResult, paths=(source,), before_send=before_send)
        if not response.success:
            detail = _clean_detail(response.errorMessage)
            if _extract_upstream_code(detail) == 166:
                raise DriveError(
                    f'CD2 RenameFile 被光鸭拒绝（166：{detail}）',
                    operation='RenameFile', detail=detail, upstream_code=166,
                )
        return response.success
