import re
from asyncio import Event, Future, get_running_loop, sleep, timeout as async_timeout
from collections import deque
from collections.abc import Callable
from contextlib import asynccontextmanager, contextmanager, nullcontext
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from enum import Enum, auto
from posixpath import basename
from threading import Lock
from time import monotonic, monotonic_ns
from urllib.parse import urlsplit
from weakref import WeakKeyDictionary

import grpc
from google.protobuf.message import DecodeError
from google.protobuf.empty_pb2 import Empty

from .organizer_metrics import sent
from . import cd2_pb2 as wire
from .store import DEFAULT_GUANGYA_MOUNT


GUANGYA_ERROR_166 = re.compile(r'(?<!\d)166(?!\d)')
_INVALID_SEGMENT = re.compile(r'[/\\\x00-\x1f]')
_SHA1 = re.compile(r'[0-9a-f]{40}')
_SHA1_KINDS = (wire.CloudDriveFile.Sha1, wire.CloudDriveFile.PikPakSha1)
_DIRECTORY_YIELD_ROWS = 256
SECOND_NS = 1_000_000_000
GUANGYA_MAX_QPS = 5
GUANGYA_REQUEST_INTERVAL_NS = SECOND_NS // GUANGYA_MAX_QPS
GUANGYA_LANE_INTERVAL_NS = SECOND_NS
GUANGYA_IDLE_DIRECTORY_INTERVAL_NS = GUANGYA_LANE_INTERVAL_NS // 4
GUANGYA_ORDINARY_LANES = ('directory', 'status', 'mutation')
GUANGYA_LANES = (*GUANGYA_ORDINARY_LANES, 'receipt')
ORGANIZER_STAGE_PRIORITY = {'moving': 0, 'checking': 1, 'discovery': 2}
ORGANIZER_MAX_BYPASS_NS = 5 * SECOND_NS
_guangya_clock_lock = Lock()
_guangya_queues = WeakKeyDictionary()
_read_context = ContextVar('cd2_read_context', default=(None, False))
_pipeline_pressure = ContextVar('cd2_pipeline_pressure', default=None)
_request_rate = ContextVar('cd2_request_rate', default=None)
CD2_MUTATIONS = frozenset(('CreateFolder', 'MoveFile', 'RenameFile'))


@dataclass
class _GuangyaSendClock:
    _not_before_ns: int = 0
    _starts: deque = field(default_factory=deque)
    _total: int = 0
    _peak: int = 0

    def _expire(self, now):
        while self._starts and self._starts[0] <= now - SECOND_NS:
            self._starts.popleft()

    def admit(self, now):
        # Count one shared slot, not the second clock adjustment after
        # acknowledgement. All loops and lanes use the same lock.
        self.record(now)
        self._expire(now)
        self._starts.append(now)
        self._total += 1
        self._peak = max(self._peak, len(self._starts))

    def status(self, now):
        self._expire(now)
        return dict(requests=self._total, qps=len(self._starts), peak=self._peak, limit=GUANGYA_MAX_QPS)

    def available_at(self) -> int:
        return self._not_before_ns

    def record(self, started: int) -> None:
        self.defer_until(started + GUANGYA_REQUEST_INTERVAL_NS)

    def defer_until(self, deadline: int) -> None:
        self._not_before_ns = max(self._not_before_ns, deadline)


_guangya_send_clock = _GuangyaSendClock()


def guangya_status():
    with _guangya_clock_lock:
        return _guangya_send_clock.status(monotonic_ns())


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


def validate_cd2_request_qps(qps: int) -> None:
    if type(qps) is not int or qps < 1:
        raise ValueError('CD2 请求并发数需要填写不少于 1 的整数')


@dataclass
class CD2RequestRate:
    """Shared send history for one organizing run and all its request lanes."""

    qps: int
    _starts: deque[int] = field(default_factory=deque, init=False, repr=False)

    def __post_init__(self):
        validate_cd2_request_qps(self.qps)
        self.qps = min(self.qps, GUANGYA_MAX_QPS)

    @property
    def interval_ns(self):
        return (SECOND_NS + self.qps - 1) // self.qps

    def available_at(self, now):
        while self._starts and self._starts[0] <= now - SECOND_NS:
            self._starts.popleft()
        if not self._starts:
            return now
        due = self._starts[-1] + self.interval_ns
        if len(self._starts) >= self.qps:
            # When the limit drops, account for requests already sent in the current window.
            due = max(due, self._starts[-self.qps] + SECOND_NS)
        return due

    def record(self, started):
        self._starts.append(started)

    def update_qps(self, qps: int) -> bool:
        validate_cd2_request_qps(qps)
        qps = min(qps, GUANGYA_MAX_QPS)
        if self.qps == qps:
            return False
        self.qps = qps
        return True


@contextmanager
def cd2_request_rate(rate):
    token = _request_rate.set(rate)
    try:
        yield
    finally:
        _request_rate.reset(token)


@dataclass(frozen=True)
class _RequestWaiter:
    turn: Future
    borrow_idle: bool
    queue_at_capacity: Callable[[str], bool] | None
    rate: CD2RequestRate | None
    enqueued: int = field(default_factory=lambda: monotonic_ns())


@dataclass(frozen=True)
class _DispatchChoice:
    lane: str
    waiter: _RequestWaiter
    quota: str | None = None  # Without a lane quota, only the shared send clocks apply.

    def stage_priority(self, now):
        # A long write queue must not keep overtaking a stability or replay
        # check until its 30 s slot timeout. Only compare eligible requests
        # sharing one organizer rate. Playback and receipts are selected first.
        if now - self.waiter.enqueued >= ORGANIZER_MAX_BYPASS_NS:
            return -1, self.waiter.enqueued
        return ORGANIZER_STAGE_PRIORITY[_pipeline_stage(self.lane, self.waiter.borrow_idle)], 0


class GuangyaRequestQueue:
    """FIFO base quotas, priority receipts, and one shared send clock."""

    def __init__(self):
        self.pending = {lane: deque() for lane in (*GUANGYA_LANES, 'api', 'playback', 'prefetch')}
        self.active = dict.fromkeys(self.pending, 0)
        self.last_api = False
        self.playback_streak = 0
        self.next_send = dict.fromkeys((
            *GUANGYA_LANES, 'spare', 'receipt_loan', 'directory_loan', 'checking_boost', 'moving_boost',
        ), 0)
        self.next_idle_directory_send = 0
        self.next_lane = 0
        self.pump = None
        self.changed = Event()

    def detail_blocker(self):
        for lane in ('playback', 'receipt'):
            if self.pending[lane] or self.active[lane]:
                return lane
        return None

    def next_request(self, now):
        for lane in ('playback', 'prefetch'):
            queue = self.pending[lane]
            while queue and queue[0].turn.cancelled():
                queue.popleft()
        play = self.pending['playback']
        # Limit the foreground burst so a stream of seeks cannot starve
        # already submitted writes. Speculative reads only take idle turns.
        if play and self.playback_streak < 2:
            return _DispatchChoice('playback', play[0]), now
        choice, due = self.next_regular_request(now)
        if choice is not None:
            return choice, due
        if play:
            return _DispatchChoice('playback', play[0]), now
        if self.pending['prefetch']:
            return _DispatchChoice('prefetch', self.pending['prefetch'][0]), now
        return None, due

    def next_regular_request(self, now):
        # Native HTTP and compatibility requests share the same send clock,
        # not the organizer's lane quotas. Alternate if both have work ready.
        api = self.pending['api']
        while api and api[0].turn.cancelled():
            api.popleft()
        if api and not self.last_api:
            return _DispatchChoice('api', api[0]), now
        choice, due = self.next_cd2_request(now)
        if api and choice is None:
            return _DispatchChoice('api', api[0]), now
        return choice, due

    def next_cd2_request(self, now):
        extra_in_use = self.active['directory'] > 1 or self.active['status'] > 1
        ready = {}
        for lane in GUANGYA_LANES:
            queue = self.pending[lane]
            while queue and queue[0].turn.cancelled():
                queue.popleft()
            # Each lane has one place. Directory or status may borrow the fourth
            # ordinary place, leaving the confirmation lane free for sent writes.
            available = self.active[lane] == 0 or (
                lane in ('directory', 'status') and self.active[lane] == 1 and not extra_in_use)
            if queue and available:
                ready[lane] = queue[0]

        choices = []
        receipt = ready.get('receipt')
        if receipt is not None:
            choices.extend(_DispatchChoice('receipt', receipt, quota) for quota in ('receipt', 'spare'))
            if receipt.rate is not None:
                choices.append(_DispatchChoice('receipt', receipt))

        def add_boost(lane, stage):
            if lane not in ready:
                return
            waiter = next((item for item in self.pending[lane] if not item.turn.done()
                           and item.queue_at_capacity is not None and _pipeline_stage(lane, item.borrow_idle) == stage
                           and item.queue_at_capacity(stage)), None)
            if waiter is not None:
                choices.append(_DispatchChoice(lane, waiter, f'{stage}_boost'))

        lanes = GUANGYA_ORDINARY_LANES
        ordinary = lanes[self.next_lane:] + lanes[:self.next_lane]
        add_boost('receipt', 'moving')
        choices.extend(_DispatchChoice(lane, ready[lane], lane) for lane in ordinary if lane in ready)
        # Each pressured stage can use an extra turn on the same shared send clock.
        add_boost('mutation', 'moving')
        add_boost('status', 'moving')
        add_boost('status', 'checking')
        if 'status' in ready and not self.active['receipt'] and not self.pending['receipt']:
            # A write's preflight can use its loan even when a normal check is first in line for the base rate.
            preflight = next((item for item in self.pending['status'] if item.borrow_idle and not item.turn.done()), None)
            if preflight is not None:
                choices.extend(_DispatchChoice('status', preflight, quota) for quota in ('spare', 'receipt_loan'))
        if not self.active['directory'] and not self.pending['directory']:
            # A blocked or finished walker frees its rate for draining the pipeline.
            # Keep the real discovery clock free for when the walker resumes.
            choices.extend(_DispatchChoice(lane, ready[lane], 'directory_loan')
                           for lane in ('mutation', 'status') if lane in ready)
        directory = ready.get('directory')
        idle_directory = directory and directory.borrow_idle and not any(
            self.active[lane] or self.pending[lane] for lane in GUANGYA_LANES if lane != 'directory'
        )
        # Configured runs can use their remaining shared rate when a lane's base budget is busy.
        choices.extend(_DispatchChoice(lane, ready[lane])
                       for lane in ordinary if lane in ready and ready[lane].rate is not None)
        if 'status' in ready:
            preflight = next((item for item in self.pending['status']
                              if item.rate is not None and item.borrow_idle and not item.turn.done()), None)
            if preflight is not None and preflight is not ready['status']:
                choices.append(_DispatchChoice('status', preflight))

        earliest = None
        selected = None
        for choice in choices:
            quota = choice.quota
            due = now if quota is None else self.next_send[quota]
            if quota == 'directory' and idle_directory:
                due = self.next_idle_directory_send
            if quota == 'receipt_loan':
                # An idle loan must not postpone the next real confirmation.
                due = max(due, self.next_send['receipt'])
            if choice.waiter.rate is not None:
                due = max(due, choice.waiter.rate.available_at(now))
            if due <= now:
                if choice.lane == 'receipt':
                    return choice, due
                # Preserve the shared scheduler's turn across callers. Within the selected
                # organizer run, let a ready downstream request take that turn first.
                if selected is None or (choice.waiter.rate is not None and choice.waiter.rate is selected.waiter.rate
                                        and choice.stage_priority(now) < selected.stage_priority(now)):
                    selected = choice
            elif earliest is None or due < earliest:
                earliest = due
        return (selected, now) if selected is not None else (None, earliest)

    async def wait_for_turn(self, delay):
        self.changed.clear()
        try:
            async with async_timeout(delay):
                await self.changed.wait()
        except TimeoutError:
            pass

    async def dispatch(self):
        try:
            while True:
                now = monotonic_ns()
                choice, due = self.next_request(now)
                if due is None:
                    return
                rate = choice.waiter.rate if choice is not None else None
                with _guangya_clock_lock:
                    delay = max(due, _guangya_send_clock.available_at()) - now
                    if choice is not None and delay <= 0:
                        _guangya_send_clock.admit(now)
                if delay > 0:
                    await self.wait_for_turn(delay / SECOND_NS)
                    continue
                lane, waiter = choice.lane, choice.waiter
                self.active[lane] += 1
                self.playback_streak = min(2, self.playback_streak + 1) if lane == 'playback' else 0
                if lane not in ('playback', 'prefetch'):
                    self.last_api = lane == 'api'
                if lane in GUANGYA_ORDINARY_LANES:
                    self.next_lane = (GUANGYA_ORDINARY_LANES.index(lane) + 1) % len(GUANGYA_ORDINARY_LANES)
                admitted = get_running_loop().create_future()
                self.pending[lane].remove(waiter)
                waiter.turn.set_result(admitted)
                await admitted
                started = monotonic_ns()
                with _guangya_clock_lock:
                    _guangya_send_clock.record(started)
                if rate is not None:
                    rate.record(started)
                if choice.quota is not None:
                    self.next_send[choice.quota] = started + GUANGYA_LANE_INTERVAL_NS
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
        waiter = (_RequestWaiter(turn, False, None, None) if lane not in GUANGYA_LANES else
                  _RequestWaiter(turn, borrow_idle, _pipeline_pressure.get(), _request_rate.get()))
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


def guangya_request_queue(*, create=True):
    try:
        loop = get_running_loop()
    except RuntimeError:
        if create:
            raise
        return None
    with _guangya_clock_lock:
        queue = _guangya_queues.get(loop)
        if queue is None and create:
            queue = _guangya_queues[loop] = GuangyaRequestQueue()
        return queue


async def wait_guangya_send(lane='api'):
    """Reserve a single outbound start, without holding the lane during network I/O."""
    async with guangya_request_queue().slot(lane):
        pass


def update_cd2_request_qps(rate: CD2RequestRate, qps: int) -> None:
    if rate.update_qps(qps):
        queue = guangya_request_queue(create=False)
        if queue is not None:
            queue.wake()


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
            or _INVALID_SEGMENT.search(value)):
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


@dataclass(frozen=True, slots=True)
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


class DirectoryTooLarge(DriveError):
    """A bounded listing was stopped before all members could be verified."""


class IncompleteDirectory(DriveError):
    """A partial directory is not evidence of absence or permission to write."""


class CD2:
    def __init__(self, address, token, *, guangya_mount=DEFAULT_GUANGYA_MOUNT, directory_guard=None):
        self.address = cd2_address(address)
        self.guangya_mount = guangya_mount
        self.directory_guard = directory_guard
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
        while self._sent_requests and self._sent_requests[0][0] <= now - SECOND_NS:
            self._sent_requests.popleft()

    def _record_sent_request(self, lane):
        now = monotonic_ns()
        override, borrow_idle = _read_context.get()
        if lane != 'mutation':
            lane = override or lane
        self._expire_sent_requests(now)
        self._sent_requests.append((now, _pipeline_stage(lane, borrow_idle)))
        sent('cd2')

    def pipeline_qps(self):
        self._expire_sent_requests(monotonic_ns())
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
                              response_deserializer=None if reply is bytes else reply.FromString)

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
        if not regulated or error.code() != grpc.StatusCode.RESOURCE_EXHAUSTED:
            return
        with _guangya_clock_lock:
            _guangya_send_clock.defer_until(monotonic_ns() + 5 * SECOND_NS)

    async def unary(self, name, request, reply, timeout=15, *, paths=(), before_send=None):
        regulated = self.uses_guangya(*paths)
        lane = 'mutation' if name in CD2_MUTATIONS else 'status'
        try:
            async with self.request_slot(lane, regulated):
                if before_send is not None:
                    before_send()
                call = self.method(name, reply)(request, metadata=self.metadata, timeout=timeout)
                self._record_sent_request(lane)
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
        full_path = row.fullPathName
        if full_path and full_path.rstrip('/') != path:
            raise DriveError('CD2 返回的文件路径与请求不一致')
        file_id, file_type = row.id, row.fileType
        if not file_id or row.isForbidden or file_type == wire.CloudDriveFile.Other:
            return None
        directory = row.isDirectory or file_type == wire.CloudDriveFile.Directory
        api = row.CloudAPI
        stamp = row.writeTime.ToJsonString() if row.HasField('writeTime') else ''
        optical_hash = None
        if not directory and api.name.strip().casefold() in ('光鸭云盘', 'guangyapan'):
            hashes = row.fileHashes
            for hash_type in _SHA1_KINDS:
                digest = hashes.get(hash_type, '').strip().lower()
                if _SHA1.fullmatch(digest) and digest != '0' * 40:
                    optical_hash = (hash_type, digest)
                    break
        return Entry(path, file_id, directory, row.size, stamp,
                     row.readOnly or api.readOnly, api.userName, optical_hash)

    async def children(self, path, refresh=False, *, limit=None):
        guard = self.directory_guard if self.uses_guangya(path) else None
        if guard:
            guard.before_listing(self, path)
        entries, raw_count = await self._list_children(path, refresh, limit=limit)
        # Native verification may itself need a request slot. Release the CD2
        # stream and its lane first, including on a forced refresh.
        if guard:
            await guard.validate(self, path, entries, raw_count)
        return entries

    async def empty_directory(self, path):
        directory = await self.stat(path)
        if not directory or not directory.directory or directory.read_only:
            return None
        # Unavailable entries are excluded from children() but still occupy the directory.
        _, count = await self._list_children(path, refresh=True, occupancy_only=True)
        if not count and self.directory_guard and self.uses_guangya(path):
            self.directory_guard.before_listing(self, path)
            await self.directory_guard.validate(self, path, [], 0)
        return None if count else directory

    async def _list_children(self, path, refresh, *, occupancy_only=False, limit=None):
        request = wire.ListSubFileRequest(path=path, forceRefresh=refresh, checkExpires=True)
        # Count original protobuf bytes without re-encoding the entire page with ByteSize().
        reader = self.method('GetSubFiles', bytes, stream=True)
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
                self._record_sent_request('directory')
                self._directory_metrics.directory_requests += 1
                active[token] = DirectoryPhase.RESPONSE
                result = []
                raw_count = 0
                prefix = path + '/'
                processed = 0
                async for packet in response_stream:
                    self.directory_bytes += len(packet)
                    rows = wire.SubFilesReply.FromString(packet).subFiles
                    del packet
                    if limit is not None and processed + len(rows) > limit:
                        response_stream.cancel()
                        raise DirectoryTooLarge('目录过大，跳过预取')
                    raw_count += len(rows)
                    if occupancy_only:
                        # Drain the forced refresh, including errors. Any raw row blocks cleanup.
                        continue
                    for row in rows:
                        entry = self.entry(row, prefix + path_segment(row.name))
                        if entry is not None:
                            result.append(entry)
                        processed += 1
                        if processed % _DIRECTORY_YIELD_ROWS == 0:
                            await sleep(0)  # Let pending receipts and other tasks run between batches.
                return result, raw_count
        except grpc.aio.AioRpcError as error:
            self.observe_rate_limit(error, regulated)
            reason = self.rpc_error(error, operation='GetSubFiles')
            reason.directory = path
            raise reason from None
        except DecodeError:
            raise DriveError('CD2 返回的目录列表无法识别', operation='GetSubFiles') from None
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

    async def mkdir(self, parent, name, *, before_send=None):
        response = await self.unary('CreateFolder', wire.CreateFolderRequest(parentPath=parent, folderName=name),
                                    wire.CreateFolderResult, paths=(parent,), before_send=before_send)
        if not response.result.success:
            detail = _clean_detail(response.result.errorMessage)
            if _extract_upstream_code(detail) == 166:
                raise DriveError(
                    f'CD2 CreateFolder 被光鸭拒绝（166：{detail}）',
                    operation='CreateFolder', detail=detail, upstream_code=166,
                )
        return response.result.success

    async def move(self, source, destination, *, before_send=None):
        return await self.move_many([source], destination, before_send=before_send)

    async def move_many(self, sources, destination, *, before_send=None):
        paths = tuple(sources)
        if not paths or len(set(paths)) != len(paths):
            raise ValueError('移动列表为空或含重复路径')
        request = wire.MoveFileRequest(theFilePaths=paths, destPath=destination,
                                       conflictPolicy=wire.MoveFileRequest.Skip, moveAcrossClouds=False)
        return (await self.unary('MoveFile', request, wire.FileOperationResult, paths=(*paths, destination),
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
