import asyncio
from functools import cached_property, lru_cache
import hashlib
import json
import logging
import re
import sqlite3
import time
import uuid
from weakref import WeakValueDictionary
from collections import Counter, defaultdict, deque
from contextlib import AsyncExitStack, aclosing, asynccontextmanager, nullcontext, suppress
from dataclasses import asdict, dataclass, field, replace
from itertools import batched, chain, islice
from posixpath import basename, dirname, splitext
from typing import Literal
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, Field

from .cd2 import (
    CD2, CD2RequestRate, DirectoryMetrics, DirectoryPhase, DriveError, Entry, GUANGYA_MAX_QPS, IncompleteDirectory,
    cd2_address, cd2_pipeline_pressure,
    cd2_read_lane, cd2_request_rate, drive_path, guangya_request_queue, guangya_status, update_cd2_request_qps, validate_cd2_request_qps,
)
from .cleanup import cleanup_file_paths
from .cloud import TaskFailed
from .guangya_directory import DirectoryGuard, HOLD_SECONDS
from .organizer_directories import OrganizerDirectories, RootHints, archive_planning
from .organizer_guangya import NativeBatch, NativeDrive, NativePlanReads, account_key, execute_archive, retirement
from .organizer_recovery import recover_granted
from .om_cache import fingerprint_sha1, identity_key
from .organizer_schedule import DirectoryPrefix, EmptyFolderMove, MAX_INFLIGHT, WriteGate, conflicts, recycle_hint, resource_keys
from .organizer_nonmedia import clip_kind
from .organizer_checks import Check, CheckInput, OrderedChecks
from .organizer_discovery import (
    DirectoryReads, ScanCursor, ScanStopped, VIDEO_EXTENSIONS, checkpoint_entry, video, walk, walk_targeted,
)
from .organizer_index import DirectoryIndex
from .organizer_local.engine import IndexedDiscovery, LocalPreview
from .organizer_local.index import INDEX_BATCH
from .organizer_local.planner import VirtualArchive, recognition_order, split_pack
from .organizer_local.rechecks import retry_delay
from .organizer_local.scheduler import LocalScheduler, verify_generation
from .organizer_local.transfers import PendingRecognition, TransferPending, TransferSlice, TransferTurns, resume_slice, save_slice
from .organizer_metrics import detail_work, measuring, measuring_details
from .organizer_receipts import ReceiptPoller
from .organizer_progress import RunFiles
from .organizer_moves import (
    INDEXED_MOVE_LIMIT, ArchiveBatch, BatchChanged, BatchSubtitles, batch_prefix, eligible_sibling,
    simple_move, reserve_members, record_receipts, recovery_prefix, saved_object,
)
from .organizer_ai import AI_REASONS, AI_REVIEW_SQL, RETRY_SECONDS, AIUnavailable, queue_due_reviews
from .organizer_lookup import (DEFAULT_AI_DISAMBIG_PROMPT, DEFAULT_AI_RESTORE_PROMPT, FinalTitleMiss,
                               LookupError, SeriesIdentities, TMDB, TMDBRequestPool, TMDBUnavailable)
from .organizer_retirement import next_retirement_cleanup, retirement_status
from .organizer_triggers import OrganizerTriggers, TriggerSettings, TRIGGER_LABELS, automatic
from . import strm_queue
from .organizer_rules import (RULE_SIZE, RULE_URLS, SEASON, TMDB_TAG, Clues, Review, Rules, filename_quality,
                              check_special, parse_name, release_season, series_directory, set_runtime_tuning, unmapped_special)


logger = logging.getLogger(__name__)

SUBTITLE_EXTENSIONS = {'.srt', '.ass', '.ssa', '.vtt', '.sub', '.idx', '.sup', '.smi', '.lrc'}
SUBTITLE_DIR_NAMES = {'sub', 'subs', 'subtitle', 'subtitles', '字幕'}
SUBTITLE_TAG_RE = re.compile(
    r'^(?:zh|zh-cn|zh-tw|zh-hk|zh-hans|zh-hant|chs|cht|sc|tc|cn|tw|hk|en|eng|jp|jpn|ja|ko|kor|'
    r'chs&eng|cht&eng|sc&en|tc&en|chs\.eng|cht\.eng|default|forced|sdh|hi|cc|commentary|'
    r'简体|繁体|简中|繁中|简英|繁英|双语|中英|特效|国语|粤语)$',
    re.I,
)
GUANGYA_MOUNT = '/光鸭云盘'
NATIVE_RECYCLE = '光鸭原生回收站'
SYNC_INTERVAL = 6 * 3600
STABLE_SECONDS = 5
DISCOVERY_QUEUE_SIZE = 128
MOVE_QUEUE_SIZE = 128
RECHECK_BATCH_SIZE = 64
EMPTY_FOLDER_BATCH_SIZE = 32
SECRET_KEYS = ('cd2_token', 'tmdb_token', 'ai_token')
RECOGNITION_KEYS = (
    'tmdb_token', 'tmdb_credentials', 'ai_url', 'ai_model', 'ai_token', 'ai_providers', 'ai_timeout',
    'extra_noise_tags', 'extra_wrapper_dirs', 'extra_edition_keywords', 'extra_lang_tags',
    'long_anime_ep_threshold', 'enable_en_fallback', 'ai_restore_prompt', 'ai_disambig_prompt',
)
PLAN_SETTINGS = ('cd2_url', 'source', 'archive', 'retired', 'wash', 'mode')
# Older strict_title_reply plans did not verify provider errors, role and explicit null scores.
TITLE_REPLY_VERSION = 2
WASH_EXCLUDED = '候选文件命中评分规则的排除条件'
WASH_NO_SLOT = '候选文件未命中洗版版本槽位'
WASH_SCORE = '未达到 MediaTidy 洗版条件'
WASH_SLOT_LIMIT = '已经达到评分规则的版本数量上限'
RETIRE_CONFLICT_ERROR = '淘汰目录已存在同名文件'
REVIEW_OPEN_SQL = "state IN ('review','uncertain')"
# Keep the list and card counters aligned with can_review_action, including the pre-move conflict.
REVIEW_ACTIONABLE_SQL = "(state='review' AND (plan='' OR (cursor=0 AND message=?)))"
WAITING_CLOUD = '同目录暂停提交新转存，等待在途转存或清理完成后优先整理'


def local_recovery_plan(raw, cursor, state, review_action):
    """Reject broken operation envelopes without changing their durable intent."""
    if not raw and state == 'planned' and cursor == 0 and review_action == 'remove':
        return {}  # The existing manual discard path returns it for confirmation.
    plan = saved_object(raw)
    steps = plan.get('steps')
    if (not isinstance(steps, list) or not steps or not isinstance(cursor, int) or not 0 <= cursor <= len(steps)
            or (cursor == len(steps) and state != 'planned')
            or not isinstance(plan.get('settings'), dict) or not all(k in plan['settings'] for k in PLAN_SETTINGS)
            or not isinstance(plan.get('destination'), str) or not isinstance(plan.get('message'), str)):
        return None
    if plan.get('batch_move'):
        try:
            checkpoint_entry(plan['incoming'])
        except (AttributeError, KeyError, TypeError, ValueError):
            return None
    for step in steps:
        if (not isinstance(step, dict) or step.get('mode') not in ('move', 'rename', 'recycle')
                or not isinstance(step.get('source'), str) or not isinstance(step.get('destination'), str)
                or not isinstance(step.get('retire'), bool) or not isinstance(step.get('entry'), dict)
                or not {'id', 'size'} <= step['entry'].keys()):
            return None
    return plan


class AIProvider(BaseModel):
    id: str | None = Field(default=None, max_length=64)
    name: str = Field(default='', max_length=100)
    url: str = Field(default='', max_length=2048)
    model: str = Field(default='', max_length=200)
    token: str | None = Field(default=None, max_length=8192)
    keep_token: bool | None = None
    source_index: int | None = Field(default=None, ge=0)


class TMDBCredential(BaseModel):
    id: str | None = Field(default=None, max_length=64)
    name: str = Field(default='', max_length=100)
    token: str | None = Field(default=None, max_length=8192)


class OrganizerRecognition(BaseModel):
    tmdb_token: str | None = Field(default=None, max_length=8192)
    tmdb_credentials: list[TMDBCredential] | None = Field(default=None, max_length=10)
    ai_url: str = Field(default='', max_length=2048)
    ai_model: str = Field(default='', max_length=200)
    ai_token: str | None = Field(default=None, max_length=8192)
    ai_providers: list[AIProvider] | None = Field(default=None, max_length=10)
    ai_timeout: int = Field(default=30, ge=5, le=300)
    extra_noise_tags: str | None = Field(default=None, max_length=2000)
    extra_wrapper_dirs: str | None = Field(default=None, max_length=2000)
    extra_edition_keywords: str | None = Field(default=None, max_length=2000)
    extra_lang_tags: str | None = Field(default=None, max_length=2000)
    long_anime_ep_threshold: int | None = Field(default=None, ge=10, le=500)
    enable_en_fallback: bool | None = Field(default=None)
    ai_restore_prompt: str | None = Field(default=None, max_length=8000)
    ai_disambig_prompt: str | None = Field(default=None, max_length=8000)
    expected_version: int | None = Field(default=None, ge=0)


class OrganizerSettings(OrganizerRecognition, TriggerSettings):
    enabled: bool = Field(default=False, strict=True)
    mode: Literal['builtin', 'mp_wash', 'external'] = Field(default='builtin')
    organizer_strategy: Literal['pipeline', 'local_index'] = 'pipeline'
    guangya_native: bool = Field(default=False, strict=True)
    recycle_unidentified: bool = Field(default=False, strict=True)
    cd2_url: str = Field(default='', max_length=2048)
    cd2_token: str | None = Field(default=None, max_length=8192)
    source: str = Field(default='', max_length=4096)
    archive: str = Field(default='', max_length=4096)
    retired: str = Field(default='', max_length=4096)
    processed_dir: str = Field(default='', max_length=4096)
    retired_cleanup: bool = Field(default=False, strict=True)
    retired_keep_days: int = Field(default=7, ge=0, le=365, strict=True)
    retired_cleanup_time: str = Field(default='03:00', pattern=r'^(?:[01][0-9]|2[0-3]):[0-5][0-9]$')
    stable_seconds: int = Field(default=STABLE_SECONDS, ge=0, le=300, strict=True)
    scan_concurrency: int = Field(default=4, ge=1, le=16, strict=True)
    cd2_request_qps: int = Field(default=2, ge=1, strict=True)
    naming: str = Field(default='standard', max_length=200)
    quality: str = Field(default='balanced', max_length=200)
    rename: bool = Field(default=False, strict=True)
    wash: bool = Field(default=False, strict=True)
    auto_sync: bool = Field(default=True, strict=True)
    categories: str = Field(default='', max_length=RULE_SIZE)


class CheckpointChanged(ValueError):
    pass


def checkpoint_settings(config):
    settings = [config.get(key) for key in ('cd2_url', 'source', 'archive', 'retired', 'processed_dir', 'mode')]
    # Preserve the six-field signature of existing pipeline checkpoints.
    if config.get('organizer_strategy') == 'local_index':
        settings.append('local_index')
    if config.get('guangya_native'):
        settings[0] = NativeDrive.address
        settings.extend(('guangya_native', config.get('native_account')))
    return settings


@dataclass(frozen=True)
class IdentifiedCandidate:
    clues: Clues
    media: dict
    relative: str
    final_name: str
    category: str
    facts: dict
    duplicate_paths: tuple[str, ...] = ()
    refresh_identity: bool = False
    local_winner: dict | None = None


@dataclass(frozen=True)
class ReadyMove:
    entry: Entry
    record: dict
    identified: IdentifiedCandidate | None
    series: str
    completed: asyncio.Event
    write_generation: int | None = None
    mixed_pack: bool = False
    title_miss: str = ''
    edition: int = 0


class StaleArchiveHint(Exception):
    """Leave the write gate before retrying recognition without the index hint."""


MOVE_BATCH_LIMIT = 16
ARCHIVE_SLICE = 4
RECYCLE_BATCH_LIMIT = 32
CHECK_STALL_SECONDS = 120


class MoveQueue(asyncio.Queue):
    """Bounded shared queue. Only the scheduler and directory owners remove entries."""
    batch_limit = MOVE_BATCH_LIMIT
    recycle_limit = RECYCLE_BATCH_LIMIT

    def __init__(self, size, season_key=None):
        self.season_key = season_key
        super().__init__(size)
        self.changed = asyncio.Event()
        self.wash_ready = deque()

    def resume_wash(self, jid, cursor, updated):
        # This is only a wake-up hint. The durable plan survives pauses and
        # the writer checks the exact revision again under the operation lock.
        self.wash_ready.append((jid, cursor, updated))
        self.changed.set()

    def put_nowait(self, item):
        super().put_nowait(item)
        self.changed.set()

    def pending(self):
        return tuple(self._queue)

    def take(self, item):
        index = next(i for i, value in enumerate(self._queue) if value is item)
        self._queue.rotate(-index)
        try:
            self.get_nowait()
        finally:
            self._queue.rotate(index)
        self.changed.set()

    def available(self, active, *, prefer_archive=True):
        blocked = []
        fallback = None
        empty = None
        for move in self._queue:
            if move is None:
                break
            if isinstance(move, EmptyFolderMove):
                empty = empty or move
                continue
            keys = resource_keys(move)
            if (not any(view.conflicts(move, keys) for view in active)
                    and not any(conflicts(self, season, owned, move, keys) for season, owned in blocked)):
                if not prefer_archive or not recycle_hint(move):
                    return move
                if fallback is None:
                    fallback = move
            # A queued earlier season has the same conflict rules as an active owner.
            blocked.append((self.season_key(move) if self.season_key else None, keys))
        return fallback or empty


@dataclass
class MoveBatchContext:
    context: 'ScanContext'
    queue: DirectoryPrefix | None
    first: ReadyMove
    members: list[tuple[ReadyMove, dict]] = field(default_factory=list)
    manual_rows: tuple = ()


@dataclass(frozen=True)
class ApplyResult:
    may_be_empty: bool = False
    batch: MoveBatchContext | ArchiveBatch | NativeBatch | None = None
    awaiting_rename: bool = False
    pending_wash: bool = False


RUN_PHASE_LABELS = {
    'scanning': '扫描目录',
    'resuming': '续跑未完成任务',
    'planning': '识别与规划',
    'applying': '移动与重命名',
    'checking_receipt': '核对移动回执',
    'backfill': '同批补核',
    'cleanup': '清理残留目录',
    'waiting_stable': '等待文件稳定',
}


@dataclass
class ScanProgress:
    phase: str = 'scanning'
    current_file: str = ''
    current_action: str = ''
    current_directory: str = ''
    directory_lane: str = 'directory'
    queues: tuple[asyncio.Queue, asyncio.Queue] | None = field(default=None, repr=False)
    discovery_done: bool = False
    discovery_blocked: bool = False
    active_checks: tuple[Check, ...] = ()
    rechecking_stability: bool = False
    moving_file: str = ''
    recycling_folder: str = ''
    awaiting_recycle: int = 0
    receipt_seconds: float = 0
    identification_seconds: float = 0
    series_wait_seconds: float = 0
    recycle_submit_seconds: float = 0
    recycle_batches: int = 0
    recycle_files: int = 0
    metrics: Counter = field(default_factory=Counter)

    def throughput(self):
        m = self.metrics
        requests = m['cd2'] + m['native_other'] + m['native_pages']
        return {
            'requests': requests, 'native_pages': m['native_pages'],
            'per_hundred': round(requests * 100 / m['archived'], 1) if m['archived'] else None,
            'move_batches': m['move_batches'], 'move_files': m['move_files'],
            'move_fill': round(100 * m['move_files'] / (m['move_slots'] or m['move_batches'] * MOVE_BATCH_LIMIT), 1)
                         if m['move_batches'] else None,
            'recycle_fill': round(100 * self.recycle_files / (self.recycle_batches * RECYCLE_BATCH_LIMIT), 1)
                            if self.recycle_batches else None,
        }

    def queue_at_capacity(self, stage):
        if self.queues is None:
            return False
        checks, moves = self.queues
        queue = checks if stage == 'checking' else moves
        # Dequeuing one item shouldn't remove pressure while that item still needs requests.
        count = len(self.active_checks) if stage == 'checking' else int(bool(self.moving_file))
        return queue.qsize() + count >= queue.maxsize

    def status(self, cd2: CD2 | None, qps_limit: int | None = None):
        phase, current_action, current_file = self.phase, self.current_action, self.current_file
        pipeline = None
        if self.queues:
            directory_phase = cd2.directory_phase(self.current_directory, lane=self.directory_lane) if cd2 else None
            directory_action = f'正在读取目录：{self.current_directory}' if self.current_directory else ''
            if directory_phase is DirectoryPhase.QUEUED:
                directory_action = f'等待光鸭目录请求名额：{self.current_directory}'
            elif directory_phase is DirectoryPhase.RESPONSE:
                directory_action = f'等待 CD2 返回目录列表：{self.current_directory}'
            if not self.discovery_done and self.queue_at_capacity('moving'):
                directory_action = '待移动队列已满，暂停预读目录'
            elif self.discovery_blocked or (not self.discovery_done and self.queue_at_capacity('checking')):
                directory_action = '等待核对队列腾出位置'
            checks, moves = self.queues
            head = self.active_checks[0] if self.active_checks else None
            checking_action = head.action if head else ('正在复查文件稳定性' if self.rechecking_stability else '')
            recycling_file = f'清理空目录 · {basename(self.recycling_folder)}' if self.recycling_folder else ''
            pipeline = {
                'directory_action': directory_action or ('本轮目录读取结束' if self.discovery_done else '准备读取目录'),
                'checking_file': head.filename if head else '', 'checking_action': checking_action,
                'active_checks': len(self.active_checks),
                'moving_file': self.moving_file or recycling_file,
                'waiting_check': checks.qsize(), 'check_capacity': checks.maxsize,
                'awaiting_recycle': self.awaiting_recycle,
                'throughput': self.throughput(),
                'detail_sources': {k.removeprefix('detail_'): v for k, v in self.metrics.items()
                                   if k.startswith('detail_')},
                'recycle_batches': self.recycle_batches, 'recycle_files': self.recycle_files,
                'receipt_seconds': round(self.receipt_seconds, 1),
                'recycle_submit_seconds': round(self.recycle_submit_seconds, 1),
                'series_wait_seconds': round(self.series_wait_seconds, 1),
                'identification_seconds': round(self.identification_seconds, 1),
                'waiting_move': moves.qsize(), 'move_capacity': moves.maxsize,
            }
            if cd2:
                pipeline['qps'] = cd2.pipeline_qps()
            if qps_limit is not None:
                pipeline['qps_limit'] = qps_limit
            if not self.moving_file:
                current_file = pipeline['checking_file']
                if checking_action:
                    phase = 'planning'
                    current_action = f'{checking_action}：{current_file}' if current_file else checking_action
                elif self.discovery_done and self.recycling_folder and phase != 'waiting_stable':
                    phase, current_file = 'cleanup', basename(self.recycling_folder)
                    current_action = f'正在清理旧空目录：{self.recycling_folder}'
                elif phase != 'waiting_stable':
                    phase, current_action = 'scanning', directory_action or '正在处理已发现的文件'
        return {
            'phase': phase, 'phase_label': RUN_PHASE_LABELS.get(phase, phase),
            'current_file': current_file, 'current_action': current_action, 'pipeline': pipeline,
        }


@dataclass
class ScanRun:
    id: int
    profile_id: int
    stop: asyncio.Event = field(default_factory=asyncio.Event)
    results: dict = field(default_factory=dict)
    stability_due: dict = field(default_factory=dict)
    started: float = field(default_factory=time.time)
    scanned: int = 0
    processed: int = 0
    progress: ScanProgress = field(default_factory=ScanProgress)
    recent: list = field(default_factory=list)
    pausing: bool = False
    resumed: bool = False
    resume_config: list = field(default_factory=list)
    scan_identity: list | None = None
    cursor: ScanCursor | None = None
    batch: list | None = None
    missing_hints: set = field(default_factory=set)
    pending_entries: dict[str, Entry] = field(default_factory=dict)
    deferred_entries: dict[str, Entry] = field(default_factory=dict)
    recovery_ids: set[str] = field(default_factory=set)
    pending_empty_folders: dict[str, str | None] = field(default_factory=dict)
    backlog_after: str = ''
    backlog_queued: int = 0
    touched_folders: set = field(default_factory=set)
    ai_timeouts: dict[int, Entry] = field(default_factory=dict)
    duplicate_skipped: int = 0
    duplicate_retired: int = 0
    replanned: int = 0
    history_skipped: int = 0
    index_counts: Counter = field(default_factory=Counter)
    archive_holds: dict = field(default_factory=dict, repr=False)
    root_hints: RootHints = field(default_factory=RootHints, repr=False)
    series_identities: SeriesIdentities = field(default_factory=SeriesIdentities, repr=False)
    turns: TransferTurns | None = field(default=None, repr=False)
    transfer_slice: TransferSlice | None = field(default=None, repr=False)
    files: RunFiles = field(default_factory=RunFiles, repr=False)
    transfer_resume: dict | None = field(default=None, repr=False)
    transfer_recognition: PendingRecognition | None = field(default=None, repr=False)
    recognition: PendingRecognition = field(default_factory=PendingRecognition, repr=False)
    continuing: bool = False
    history_seconds: float = 0
    directory_metrics: DirectoryMetrics = field(default_factory=DirectoryMetrics)
    drive: CD2 | None = field(default=None, repr=False)
    request_rate: CD2RequestRate | None = field(default=None, repr=False)

    @property
    def unstable(self):
        return len(self.stability_due)

    @property
    def unstable_paths(self):
        return self.stability_due.keys()

    def checkpoint(self):
        return json.dumps({
            'config': self.resume_config, 'identity': self.scan_identity,
            'metrics': dict(self.progress.metrics), 'recycle_files': self.progress.recycle_files,
            'recycle_batches': self.progress.recycle_batches,
            'walk': self.cursor.snapshot() if self.cursor else None,
            'missing_hints': sorted(self.missing_hints),
            'scanned': self.scanned, 'processed': self.processed, 'results': self.results,
            'files': self.files.snapshot(), 'transfer_resume': self.transfer_resume,
            'stability_due': self.stability_due,
            'pending_entries': [asdict(entry) for entry in (self.deferred_entries | self.pending_entries).values()],
            'pending_empty_folders': self.pending_empty_folders,
            'backlog_after': self.backlog_after, 'backlog_queued': self.backlog_queued,
            'touched_folders': sorted(self.touched_folders),
            'ai_timeouts': [(record_id, asdict(entry)) for record_id, entry in self.ai_timeouts.items()],
            'elapsed': max(0, time.time() - self.started), 'recent': self.recent,
            'history_skipped': self.history_skipped, 'history_seconds': self.history_seconds,
            'duplicate_skipped': self.duplicate_skipped, 'duplicate_retired': self.duplicate_retired,
            'replanned': self.replanned,
            'directory_index': dict(self.index_counts),
            **asdict(self.directory_metrics),
        }, ensure_ascii=False)

    def restore(self, payload):
        data = json.loads(payload)
        self.progress.metrics = Counter(data.get('metrics', {}))
        self.progress.recycle_files = data.get('recycle_files', 0)
        self.progress.recycle_batches = data.get('recycle_batches', 0)
        self.resume_config, self.scan_identity = data['config'], data['identity']
        self.cursor = ScanCursor.restore(data['walk']) if data['walk'] is not None else None
        self.missing_hints = set(data.get('missing_hints', []))
        self.scanned, self.processed = data['scanned'], data['processed']
        self.results = {int(record_id): state for record_id, state in data['results'].items()}
        self.files = RunFiles.restore(data.get('files'))
        self.transfer_resume = data.get('transfer_resume')
        self.stability_due = data['stability_due']
        # Earlier checkpoints stored the last group of paths separately.
        for path in data.get('recheck_paths') or []:
            self.stability_due.setdefault(path, data.get('settle_until', 0))
        self.pending_entries = {item['path']: checkpoint_entry(item) for item in data.get('pending_entries', [])}
        for entry in self.pending_entries.values():
            self.files.observe(entry)
        self.pending_empty_folders = data.get('pending_empty_folders', {})
        self.backlog_after = data.get('backlog_after', '')
        self.backlog_queued = data.get('backlog_queued', 0)
        self.touched_folders = set(data['touched_folders'])
        self.ai_timeouts = {record_id: checkpoint_entry(entry) for record_id, entry in data['ai_timeouts']}
        self.recent = data['recent']
        self.started = time.time() - data['elapsed']
        self.history_skipped, self.history_seconds = data['history_skipped'], data['history_seconds']
        self.duplicate_skipped = data.get('duplicate_skipped', 0)
        self.duplicate_retired = data.get('duplicate_retired', 0)
        self.replanned = data.get('replanned', 0)
        self.index_counts = Counter(data.get('directory_index', {}))
        self.directory_metrics = DirectoryMetrics(
            data['directory_requests'], data['directory_throttle_seconds'], data['directory_rpc_seconds'],
        )
        self.resumed = True
        return 'files' not in data

    def check(self):
        if self.stop.is_set():
            raise ScanStopped

    async def wait_interruptible(self, operation):
        task = asyncio.create_task(operation)
        stop_task = asyncio.create_task(self.stop.wait())
        try:
            done, _ = await asyncio.wait((task, stop_task), return_when=asyncio.FIRST_COMPLETED)
            if stop_task in done:
                raise ScanStopped
            return task.result()
        finally:
            for pending in (task, stop_task):
                if not pending.done():
                    pending.cancel()
            await asyncio.gather(task, stop_task, return_exceptions=True)

    def set_stage(self, phase, action='', file=''):
        self.progress.phase = phase
        self.progress.current_action = action
        self.progress.current_file = file

    def local_progress(self):
        """Only counters for the current scope. Never publish checkpoint payloads or plans."""
        elapsed = max(0, time.time() - self.started)
        archived = self.progress.metrics['archived']
        return dict(run_id=self.id, scanned=self.scanned, processed=self.processed, archived=archived,
                    elapsed=int(elapsed), per_minute=round(archived * 60 / elapsed, 2) if elapsed else 0,
                    index=dict(self.index_counts), throughput=self.progress.throughput(),
                    recycle_files=self.progress.recycle_files, recycle_batches=self.progress.recycle_batches)

    def status(self, profile):
        counts = Counter(status for jid, status in self.results.items() if jid not in self.files.frozen)
        cd2 = self.drive if isinstance(self.drive, CD2) else None
        metrics = self.directory_metrics + cd2.directory_metrics() if cd2 else self.directory_metrics
        source, archive = profile.get('source') or '', profile.get('archive') or ''
        cd2_queue = guangya_request_queue().status() if cd2 and cd2.uses_guangya(source, archive) else None
        qps_limit = self.request_rate.qps if cd2_queue is not None and self.request_rate else None
        return {
            'run_id': self.id, 'profile_id': self.profile_id,
            'profile_name': profile.get('name', f'方案 #{self.profile_id}'),
            'source': source, 'archive': archive,
            'state': 'stopping' if self.stop.is_set() else 'running',
            **self.progress.status(cd2, qps_limit),
            'started': self.started, 'elapsed': max(0, int(time.time() - self.started)),
            'scanned': self.scanned, 'processed': self.processed, 'pausing': self.pausing,
            'file_progress': self.files.summary(self.results),
            'backlog_queued': self.backlog_queued,
            'history_skipped': self.history_skipped, 'history_seconds': round(self.history_seconds, 1),
            'duplicate_skipped': self.duplicate_skipped, 'duplicate_retired': self.duplicate_retired,
            'replanned': self.replanned,
            'directory_index': dict(self.index_counts),
            'directory_requests': metrics.directory_requests,
            'directory_throttle_seconds': round(metrics.directory_throttle_seconds, 1),
            'directory_rpc_seconds': round(metrics.directory_rpc_seconds, 1),
            'cd2_queue': cd2_queue,
            'counts': {
                'done': counts['done'], 'retired': counts['retired'],
                'review': counts['review'] + counts['uncertain'],
                'waiting': counts['waiting'] + counts['planned'], 'unstable': self.unstable,
            },
            'recent': list(reversed(self.recent)),
        }

    def push_event(self, level, message):
        self.recent.append({'at': time.time(), 'level': level, 'message': message})
        if len(self.recent) > 8:
            del self.recent[:-8]


class DirectorySnapshot(tuple):
    """Indexes live only as long as this ordered, immutable CD2 listing."""

    @classmethod
    def of(cls, entries):
        return entries if isinstance(entries, cls) else cls(entries)

    @cached_property
    def by_name(self):
        names = defaultdict(list)
        for entry in self:
            names[entry.name.casefold()].append(entry)
        return names

    @cached_property
    def by_tmdb(self):
        folders = defaultdict(list)
        for entry in self:
            if entry.directory:
                tags = TMDB_TAG.findall(entry.name)
                if len(tags) == 1:
                    folders[tags[0]].append(entry)
        return folders

    @cached_property
    def by_season(self):
        folders = defaultdict(list)
        for entry in self:
            if entry.directory and SEASON.fullmatch(entry.name):
                season = release_season(entry.name)
                if season is not None:
                    folders[season].append(entry)
        return folders


class CachedDrive:
    """Per-scan CD2 wrapper caching non-forced directory listings and stats with mutation invalidation."""

    def __init__(self, inner):
        self._inner = inner
        self.directories = None
        self._children = {}
        self._stats = {}

    @property
    def directory_bytes(self):
        return getattr(self._inner, 'directory_bytes', 0)

    def _invalidate(self, *paths):
        if self.directories:
            self.directories.invalidate(*paths)
        for path in paths:
            if not path:
                continue
            self._children.pop(path, None)
            self._stats.pop(path, None)

    async def children(self, path, refresh=False):
        with self.directories.archive_probe(path) if self.directories else nullcontext():
            if not refresh and path in self._children:
                return self._children[path]
            if self.directories:
                listed = await self.directories.children(path, refresh=refresh, writing=True)
            else:
                listed = await self._inner.children(path, refresh=refresh)
        entries = DirectorySnapshot.of(listed)
        self._children[path] = entries
        for entry in entries:
            if entry.read_only:
                self._stats.pop(entry.path, None)
            else:
                self._stats[entry.path] = entry
        return entries

    async def stat(self, path):
        if path in self._stats:
            return self._stats[path]
        entry = await self._inner.stat(path)
        if entry is not None:
            self._stats[path] = entry
        return entry

    def _before_send(self, path, reserve=None):
        if not self.directories:
            return reserve

        def checked():
            self.directories.check(path)
            if reserve:
                reserve()
        return checked

    async def mkdir(self, parent, name):
        try:
            if self.directories:
                return await self._inner.mkdir(parent, name, before_send=self._before_send(parent))
            return await self._inner.mkdir(parent, name)
        finally:
            self._invalidate(parent, parent.rstrip('/') + '/' + name)

    async def move(self, source, dest_dir, *, before_send=None):
        try:
            return await self._inner.move(source, dest_dir, before_send=self._before_send(dest_dir, before_send))
        finally:
            self._invalidate(dirname(source), dest_dir, source, dest_dir.rstrip('/') + '/' + basename(source))

    def known_directory(self, path):
        item = self._stats.get(path)
        # A child mutation drops the directory stat. Its parent's listing is
        # still a scheduling hint only, never evidence for a write or deletion.
        if item is None and (parent := self._children.get(dirname(path))):
            candidates = parent.by_name.get(basename(path).casefold(), ())
            if len(candidates) == 1 and candidates[0].path == path:
                item = candidates[0]
        return bool(item and item.directory and item.id and not item.read_only)

    @property
    def supports_move_many(self):
        return callable(getattr(self._inner, "move_many", None))

    async def move_many(self, sources, dest_dir, *, before_send=None):
        try:
            return await self._inner.move_many(sources, dest_dir, before_send=self._before_send(dest_dir, before_send))
        finally:
            for source in sources:
                self._invalidate(dirname(source), dest_dir, source, dest_dir.rstrip('/') + '/' + basename(source))

    async def rename(self, source, new_name, *, before_send=None):
        try:
            return await self._inner.rename(source, new_name, before_send=self._before_send(source, before_send))
        finally:
            parent = dirname(source)
            self._invalidate(parent, source, parent.rstrip('/') + '/' + new_name)

    def __getattr__(self, name):
        return getattr(self._inner, name)


async def confirm_indexed_folder(drive, entry):
    """A native-only directory needs a fresh CD2 identity before use by a writer."""
    if entry and entry.directory and entry.read_only and isinstance(drive, CachedDrive) and drive.directories:
        with drive.directories.archive_probe(entry.path):
            return await drive.directories.confirm_folder(entry)
    return entry


@dataclass(frozen=True)
class ScanContext:
    read_drive: CD2 | NativeDrive
    write_drive: CachedDrive
    source: Entry
    lookup: TMDB | None
    rules: Rules
    config: dict
    scope: str
    state: ScanRun

    @property
    def run(self):
        # Persistent run IDs are positive.
        return self.state if self.state.id else None


def overlaps(a, b):
    a, b = a.rstrip('/'), b.rstrip('/')
    return a == b or a.startswith(b + '/') or b.startswith(a + '/')


def find_exact(entries, name):
    key = name.casefold()
    if isinstance(entries, DirectorySnapshot):
        found = entries.by_name.get(key)
    else:
        found = [entry for entry in entries if entry.name.casefold() == key]
    if not found:
        return None
    if len(found) != 1 or found[0].name != name:
        raise Review(f'存在重名或大小写冲突：{name}')
    return found[0]


def matches(entry, identity):
    return bool(entry and not entry.directory and entry.id == identity['id'] and entry.size == identity['size'])


def retry_wash_review(reason):
    return reason in (WASH_EXCLUDED, WASH_NO_SLOT, WASH_SLOT_LIMIT) or reason.startswith(WASH_SCORE + ' · ')


def organizer_scope(config, source, profile_id):
    identity = [NativeDrive.address if config.get('guangya_native') else config['cd2_url'],
                source.path, source.id, source.account]
    if profile_id != 1:
        identity.append(profile_id)
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


def same_video_revision(entry, current):
    return entry.fingerprint == current.fingerprint or (
        entry.id == current.id and entry.size == current.size and same_trusted_sha1(entry, current) is True
    )


@lru_cache(maxsize=4096)
def resident_episodes(filename, folder):
    # Cache only the pure parse, never membership or file identities.
    return parse_name(splitext(filename)[0], folder).episodes


def measured_quality(raw, size):
    """Only canonical values supported by the existing MediaTidy scoring rules."""
    source = json.loads(raw)[0]['MediaSourceInfo']
    if source.get('Size') != size:
        return {}
    streams = source['MediaStreams']

    def primary(kind):
        tracks = [t for t in streams if t.get('Type') == kind and not t.get('IsExternal')]
        preferred = [t for t in tracks if t.get('IsDefault')] or tracks
        return preferred[0] if len(preferred) == 1 else {}

    video, audio = primary('Video'), primary('Audio')
    width, height = video.get('Width'), video.get('Height')
    if type(width) is not int or type(height) is not int or min(width, height) <= 0:
        return {}
    # A cropped widescreen release can be 1920x800 or 3840x1600.
    resolution = {7680:'4320p', 3840:'2160p', 4096:'2160p', 1920:'1080p', 1280:'720p'}.get(width)
    if video.get('IsInterlaced'):
        resolution = '1080i' if height == 1080 else None
    codec = {'hevc':'H.265', 'h265':'H.265', 'avc':'H.264', 'h264':'H.264',
             'av1':'AV1', 'vp9':'VP9', 'mpeg2video':'MPEG-2'}.get(str(video.get('Codec')).lower())
    sound = {'aac':'AAC', 'ac3':'Dolby Digital', 'eac3':'Dolby Digital Plus', 'truehd':'Dolby TrueHD',
             'flac':'FLAC', 'opus':'Opus', 'mp3':'MP3', 'dts':'DTS'}.get(str(audio.get('Codec')).lower())
    hdr = video.get('VideoRangeType')
    depth = video.get('BitDepth')
    fields = {'resolution': resolution, 'video_codec': codec, 'audio_codec': sound,
              'hdr': hdr if hdr in ('HDR', 'HDR10', 'HDR10+', 'HLG', 'SDR', 'Dolby Vision') else None,
              'color_depth': f'{depth}-bit' if depth in (8, 10, 12) else None}
    return {key: value for key, value in fields.items() if value}


def _trusted_sha1(value):
    if not isinstance(value, (list, tuple)) or len(value) != 2:
        return None
    kind, digest = value
    if type(kind) is not int or not isinstance(digest, str):
        return None
    digest = digest.strip().lower()
    if not re.fullmatch(r'[0-9a-f]{40}', digest) or digest == '0' * 40:
        return None
    return kind, digest


def same_trusted_sha1(entry, identity):
    old_hash = _trusted_sha1(identity.get('optical_hash') if isinstance(identity, dict) else getattr(identity, 'optical_hash', None))
    new_hash = _trusted_sha1(entry.optical_hash if entry else None)
    if old_hash is None or new_hash is None:
        return None
    return old_hash == new_hash


def batch_hash_matches(entry, identity, indexed):
    # Indexed batches require positive hash evidence, including after restart.
    match = same_trusted_sha1(entry, identity)
    return match is True if indexed else match is not False


INVALID_NAME_CHARS = re.compile(r'[/\\:*?"<>|\x00-\x1f]')


def _safe_name(value):
    if not isinstance(value, str):
        return ''
    cleaned = re.sub(r'\s+', ' ', INVALID_NAME_CHARS.sub(' ', value)).strip(' .')
    return '' if cleaned in ('', '.', '..') else cleaned


def _replace_title_in_name(original, old_title, new_title):
    """Replace Chinese title with English title while preserving year, [tmdbid-...], season/episode, and quality."""
    new_title = _safe_name(new_title)
    if not new_title:
        return ''
    if old_title:
        pattern = re.compile(re.escape(old_title), re.I)
        if pattern.search(original):
            return _safe_name(pattern.sub(lambda _: new_title, original, count=1))
    # Fallback for folder names like "中文名 (2016) [tmdbid-380762]"
    marker = re.search(r'\s*(?:\(\d{4}\)|\[(?:tmdbid|tmdb)| - |\bS\d{1,3}E\d{1,4})', original, re.I)
    if marker and marker.start() > 0:
        return _safe_name(new_title + original[marker.start():])
    stem, ext = splitext(original)
    if ext:
        return _safe_name(new_title) + ext
    return new_title


def _rewrite_path_prefix(path, old_dir, new_dir):
    if path == old_dir:
        return new_dir
    if path.startswith(old_dir + '/'):
        return new_dir + path[len(old_dir):]
    return path


def _rewrite_plan_dir(plan, old_dir, new_dir):
    plan['destination'] = _rewrite_path_prefix(plan['destination'], old_dir, new_dir)
    if plan.get('replacement'):
        plan['replacement'] = _rewrite_path_prefix(plan['replacement'], old_dir, new_dir)
    if isinstance(plan.get('wash_basis'), dict) and plan['wash_basis'].get('folder'):
        plan['wash_basis']['folder'] = _rewrite_path_prefix(plan['wash_basis']['folder'], old_dir, new_dir)
    for step in plan.get('steps', []):
        step['source'] = _rewrite_path_prefix(step['source'], old_dir, new_dir)
        step['destination'] = _rewrite_path_prefix(step['destination'], old_dir, new_dir)


def is_subtitle(entry):
    return not entry.directory and splitext(entry.name)[1].lower() in SUBTITLE_EXTENSIONS


def subtitle_suffix_for_video(video_name, sub_name):
    """Return the suffix to append to a renamed video stem (including extension) if sub_name matches video_name."""
    sub_stem, sub_ext = splitext(sub_name)
    if sub_ext.lower() not in SUBTITLE_EXTENSIONS:
        return ''
    video_stem = splitext(video_name)[0]
    if not video_stem:
        return ''
    if sub_stem.casefold() == video_stem.casefold():
        return sub_ext
    if sub_stem.casefold().startswith(video_stem.casefold()):
        rest = sub_stem[len(video_stem):]
        if rest and rest[0] in '._- ':
            return rest + sub_ext
    return ''


def _subtitle_tag_suffix(sub_name):
    sub_stem, sub_ext = splitext(sub_name)
    parts = [p for p in re.split(r'[.\s_-]+', sub_stem) if p]
    tags = []
    for part in reversed(parts):
        if SUBTITLE_TAG_RE.match(part):
            tags.append(part)
        else:
            break
    if tags:
        return '.' + '.'.join(reversed(tags)) + sub_ext
    return sub_ext


def match_source_subtitles(video_name, dir_entries, sub_dir_entries, plan, final_dest_name):
    """Match companion subtitle entries in source dir (and Subs subdirs) and compute target names."""
    all_subs = [e for e in dir_entries if is_subtitle(e)] + [e for e in sub_dir_entries if is_subtitle(e)]
    if not all_subs:
        return []
    other_videos = [e for e in dir_entries if video(e) and e.name.casefold() != video_name.casefold()]
    matched = []
    used_paths = set()
    for sub in all_subs:
        suffix = subtitle_suffix_for_video(video_name, sub.name)
        if suffix:
            matched.append((sub, suffix))
            used_paths.add(sub.path)

    remaining = [s for s in all_subs if s.path not in used_paths]
    if remaining:
        kind = plan.get('kind')
        season = plan.get('season')
        episodes = plan.get('episodes') or []
        if kind == 'tv' and episodes:
            other_eps = set()
            for ov in other_videos:
                op = parse_name(ov.name)
                if op.episodes:
                    other_eps.add((op.season, tuple(op.episodes)))
            if (season, tuple(episodes)) not in other_eps and (None, tuple(episodes)) not in other_eps:
                for sub in remaining:
                    sp = parse_name(sub.name)
                    if sp.episodes == episodes and (sp.season is None or sp.season == season):
                        matched.append((sub, _subtitle_tag_suffix(sub.name)))
                        used_paths.add(sub.path)
        elif kind == 'movie' and not other_videos:
            for sub in remaining:
                suffix = _subtitle_tag_suffix(sub.name)
                if suffix == splitext(sub.name)[1] and sub.name:
                    stem, ext = splitext(sub.name)
                    safe_tag = _safe_name(stem)
                    suffix = ('.' + safe_tag + ext) if safe_tag and len(safe_tag) <= 24 else ext
                matched.append((sub, suffix))
                used_paths.add(sub.path)

    dest_stem = splitext(final_dest_name)[0]
    taken = set()
    results = []
    for sub, suffix in matched:
        candidate = dest_stem + suffix
        if candidate.casefold() in taken:
            stem_part, ext_part = splitext(candidate)
            seq = 2
            while f'{stem_part}.{seq}{ext_part}'.casefold() in taken:
                seq += 1
            candidate = f'{stem_part}.{seq}{ext_part}'
        taken.add(candidate.casefold())
        results.append((sub, candidate))
    return results


def resolve_retire_name(original_name, job_id, source_entries, retired_entries, reserved_lower=None):
    """Pick a conflict-free name in retired root: keep original if free, else append [job_id] / [job_id-N]."""
    reserved = reserved_lower if reserved_lower is not None else set()
    retired_lower = {entry.name.casefold() for entry in retired_entries} | reserved
    source_lower = {entry.name.casefold() for entry in source_entries}
    if original_name.casefold() not in retired_lower:
        reserved.add(original_name.casefold())
        return original_name
    stem, ext = splitext(original_name)
    seq = 1
    while True:
        tag = f'[{job_id}]' if seq == 1 else f'[{job_id}-{seq}]'
        candidate = f'{stem} {tag}{ext}'
        lowered = candidate.casefold()
        if lowered not in retired_lower and lowered not in source_lower:
            reserved.add(lowered)
            return candidate
        seq += 1


def mp_handoff_plan(config, entry):
    """Trust MoviePilot V3's classified path and filename; extract TMDB and season/episode for MediaTidy wash."""
    source = config['source']
    rel_dir = dirname(entry.path)[len(source) + 1:].strip('/')
    if not rel_dir:
        raise Review('MoviePilot 协同模式要求视频位于分类或作品子目录下')
    tags = {int(value) for value in TMDB_TAG.findall(rel_dir + '/' + entry.name)}
    if len(tags) != 1:
        raise Review('MoviePilot 输出路径缺少唯一 TMDB 编号，请在 MP 模板中保留 [tmdbid-{{tmdbid}}]')
    tmdb_id = tags.pop()
    parent_name = basename(rel_dir)
    season_match = SEASON.fullmatch(parent_name)
    parsed = parse_name(splitext(entry.name)[0], parent_name)
    kind = 'tv' if (parsed.episodes or season_match) else 'movie'
    season = parsed.season
    if kind == 'tv':
        if season is None and season_match:
            season = int(season_match[1] or season_match[2])
        if not parsed.episodes:
            raise Review('剧集文件缺少季集号，无法按洗版槽位比对')
    clues = replace(parsed, kind=kind, tmdb=tmdb_id, season=season)
    resource_dir = basename(dirname(rel_dir)) if season_match else parent_name
    title = TMDB_TAG.sub('', resource_dir).strip() or parsed.title or splitext(entry.name)[0]
    category = rel_dir.split('/', 1)[0]
    return clues, {'title': title}, rel_dir, entry.name, category


def wash_scoring_facts(facts):
    # Keep assumptions out of measured metadata and future OM enrichment.
    hdr = facts.get('hdr') or facts.get('dynamicRange') or 'SDR'
    return {**facts, 'hdr': hdr, 'dynamicRange': hdr}


def wash_rule_key(rule_id, rule):
    # Replan pending retirements made before the SDR fallback was introduced.
    return hashlib.sha256(json.dumps([rule_id, rule, 'unknown-range-as-sdr-v1'], sort_keys=True).encode()).hexdigest()


def archive_video_key(entries):
    files = sorted((entry.path, *entry.fingerprint) for entry in entries if video(entry))
    return hashlib.sha256(json.dumps(files).encode()).hexdigest()


class Organizer:
    def __init__(self, store, operation_lock, drive=None, http=None, *, directory_clear=None, om_cache=None):
        self.store, self.operation_lock = store, operation_lock
        self.drive = drive if drive is not None else self._connect_cd2
        self.directory_clear = directory_clear
        self.directory_guard = DirectoryGuard(store, getattr(directory_clear, 'cloud', None))
        self.receipts = ReceiptPoller(self)
        self.om_cache = om_cache
        self.http = http or httpx.AsyncClient(timeout=15, trust_env=False, follow_redirects=False)
        self.tmdb_pool = TMDBRequestPool()
        self.lock, self.sync_lock, self.wake = asyncio.Lock(), asyncio.Lock(), asyncio.Event()
        self.triggers = OrganizerTriggers(self, VIDEO_EXTENSIONS, SUBTITLE_EXTENSIONS, SUBTITLE_DIR_NAMES)
        self.request_rates = {}
        self.next_sync = 0
        self.active_run = None
        self.plan_reader = asyncio.Lock()
        self.rule_cache = None
        legacy = {**OrganizerSettings().model_dump(), **self.store.get('organizer', {})}
        due = time.time() + legacy['minutes'] * 60 if automatic(legacy) and legacy['full_scan'] else None
        with self.store.db:
            self.store.db.execute('''INSERT INTO organizer_profiles(id,name,settings,next_scan)
                SELECT 1,?,?,? WHERE NOT EXISTS (SELECT 1 FROM organizer_profiles)''',
                                  ('现有整理配置', self.profile_json(legacy), due))
            self.store.db.execute('INSERT OR IGNORE INTO settings VALUES (?,?)',
                                  ('organizer_recognition', json.dumps({k: legacy[k] for k in RECOGNITION_KEYS})))
            self.store.db.execute("""UPDATE organizer_profiles SET next_scan=? WHERE next_scan IS NOT NULL
                AND instr(json_extract(settings,'$.source'),?)=1
                AND id IN (SELECT profile_id FROM organizer_runs WHERE state='running'
                  AND id NOT IN (SELECT run_id FROM organizer_batches))""",
                                  (time.time(), self.guangya_mount() + '/'))
            self.store.db.execute("""UPDATE organizer_runs SET state='interrupted',finished=?,
                message='服务重启，已提交的 CD2 操作将在下次运行时核对'
                WHERE state IN ('running','stopping')""", (time.time(),))
            self.store.db.execute('''UPDATE organizer_profiles SET next_scan=NULL
                WHERE id IN (SELECT profile_id FROM organizer_scan_checkpoints WHERE paused=1)''')
            self.store.db.execute("""DELETE FROM organizer_batches WHERE run_id NOT IN
                (SELECT run_id FROM organizer_scan_checkpoints UNION SELECT id FROM organizer_runs WHERE state='queued')""")

    def _connect_cd2(self, address, token):
        return CD2(address, token, guangya_mount=self.guangya_mount(), directory_guard=self.directory_guard)

    async def close(self):
        await self.http.aclose()

    def profile(self, profile_id):
        rows = self.store.rows('''SELECT p.*,s.next_at AS next_retired_cleanup FROM organizer_profiles p
            LEFT JOIN organizer_retirement_schedule s ON s.profile_id=p.id WHERE p.id=?''', (profile_id,))
        if not rows:
            raise ValueError('整理配置不存在')
        return rows[0]

    @staticmethod
    def profile_config(profile):
        config = {**OrganizerSettings().model_dump(), **json.loads(profile['settings'])}
        if type(config['cd2_request_qps']) is int:
            config['cd2_request_qps'] = min(config['cd2_request_qps'], GUANGYA_MAX_QPS)
        config.pop('expected_version', None)
        return config

    @staticmethod
    def profile_json(config):
        return json.dumps({k: v for k, v in config.items() if k not in RECOGNITION_KEYS and k != 'expected_version'})

    def recognition_version(self):
        return int(self.store.get('organizer_recognition_version', 0) or 0)

    def recognition_config(self, saved=None):
        if saved is None:
            saved = self.store.get('organizer_recognition', {})
        defaults = OrganizerRecognition().model_dump()
        config = {k: saved.get(k, defaults[k]) for k in RECOGNITION_KEYS}
        credentials = config['tmdb_credentials']
        if credentials is None:
            token = config['tmdb_token'] or ''
            credentials = [{'id': 'legacy-tmdb', 'name': 'TMDB 1', 'token': token}] if token else []
        config['tmdb_credentials'] = credentials
        config['tmdb_token'] = credentials[0]['token'] if credentials else ''
        config['ai_token'] = config['ai_token'] or ''
        if not config.get('ai_providers'):
            if config.get('ai_url'):
                config['ai_providers'] = [{
                    'id': 'legacy-0',
                    'name': 'AI #1',
                    'url': config['ai_url'],
                    'model': config.get('ai_model', ''),
                    'token': config.get('ai_token') or '',
                }]
            else:
                config['ai_providers'] = []
        else:
            config['ai_providers'] = [
                {**p, 'id': p.get('id') or f'legacy-{idx}'}
                for idx, p in enumerate(config['ai_providers'])
            ]
        config['extra_noise_tags'] = str(config.get('extra_noise_tags') or '')
        config['extra_wrapper_dirs'] = str(config.get('extra_wrapper_dirs') or '')
        config['extra_edition_keywords'] = str(config.get('extra_edition_keywords') or '')
        config['extra_lang_tags'] = str(config.get('extra_lang_tags') or '')
        config['long_anime_ep_threshold'] = int(config.get('long_anime_ep_threshold') or 30)
        config['enable_en_fallback'] = True if config.get('enable_en_fallback') is None else bool(config.get('enable_en_fallback'))
        config['ai_restore_prompt'] = str(config.get('ai_restore_prompt') or '')
        config['ai_disambig_prompt'] = str(config.get('ai_disambig_prompt') or '')
        set_runtime_tuning(config)
        return config

    def recognition_snapshot(self):
        rows = self.store.rows("SELECT key,value FROM settings WHERE key IN ('organizer_recognition','organizer_recognition_version')")
        settings = {row['key']: json.loads(row['value']) for row in rows}
        return self.recognition_config(settings.get('organizer_recognition', {})), int(settings.get('organizer_recognition_version') or 0)

    @staticmethod
    def public_recognition(config, version):
        return {
            'recognition_version': version,
            'tmdb_token_set': bool(config['tmdb_token']),
            'tmdb_credentials': [{'id': item['id'], 'name': item['name']} for item in config['tmdb_credentials']],
            'ai_timeout': config['ai_timeout'],
            'ai_providers': [
                {'id': p['id'], 'name': p.get('name', ''), 'url': p.get('url', ''),
                 'model': p.get('model', ''), 'token_set': bool(p.get('token'))}
                for p in config['ai_providers']
            ],
            'extra_noise_tags': config['extra_noise_tags'],
            'extra_wrapper_dirs': config['extra_wrapper_dirs'],
            'extra_edition_keywords': config['extra_edition_keywords'],
            'extra_lang_tags': config['extra_lang_tags'],
            'long_anime_ep_threshold': config['long_anime_ep_threshold'],
            'enable_en_fallback': config['enable_en_fallback'],
            'ai_restore_prompt': config['ai_restore_prompt'],
            'ai_disambig_prompt': config['ai_disambig_prompt'],
            'default_ai_restore_prompt': DEFAULT_AI_RESTORE_PROMPT,
            'default_ai_disambig_prompt': DEFAULT_AI_DISAMBIG_PROMPT,
        }

    def config(self, profile_id=None):
        # Shared rules and title lookup use the first remaining profile. Never
        # redirect a request for an explicitly selected, deleted profile.
        if profile_id is None:
            profile_id = self.store.rows('SELECT MIN(id) AS id FROM organizer_profiles')[0]['id']
        return {**self.profile_config(self.profile(profile_id)), **self.recognition_config()}

    def guangya_mount(self):
        return self.store.guangya_mount()

    def native_recycle(self, path):
        return path.startswith(self.guangya_mount() + '/')

    def retirement_target(self, config, path):
        if self.native_recycle(path):
            return NATIVE_RECYCLE
        return config['retired'] + '/' + basename(path)

    def cloud_sources(self, holding=False, *, exclude=None):
        mount = self.guangya_mount()
        profiles = self.store.rows("""SELECT id,settings FROM organizer_profiles p WHERE ?=0 OR next_scan<=?
            OR EXISTS (SELECT 1 FROM organizer_runs r WHERE r.profile_id=p.id AND r.state IN ('queued','running','stopping'))""",
                                  (int(holding), time.time()))
        sources = set()
        for row in profiles:
            if row['id'] == exclude:
                continue
            config = json.loads(row['settings'])
            if holding and config.get('mode') == 'external':
                continue
            source = config.get('source', '')
            if config.get('enabled') and source.startswith(mount + '/'):
                sources.add(source[len(mount):].rstrip('/'))
        return sorted(sources)

    def permitted_transfer(self):
        run = self.active_run
        if run and run.turns and not run.stop.is_set():
            return run.turns.permitted
        return None

    def holds_transfer(self, target, job_id=None, target_id=None):
        run = self.active_run
        exclude = None
        if run and run.turns and run.turns.permits(job_id, target, target_id):
            exclude = run.profile_id
        return any(overlaps(target, root) for root in self.cloud_sources(holding=True, exclude=exclude))

    def protects_cleanup(self, job, manifest):
        sources = [root for root in self.cloud_sources() if overlaps(job['target_name'], root)]
        if not sources:
            return False
        for path in cleanup_file_paths(job, manifest):
            if splitext(path)[1].lower() in VIDEO_EXTENSIONS and any(
                    path.startswith(root + '/') and not any(part.startswith('.') for part in path[len(root)+1:].split('/'))
                    for root in sources):
                return True
        return False

    def rules(self, config, remote=None, local=None):
        if remote is None:
            remote = self.store.get('organizer_remote_rules', {}).get('texts', [])
        if local is None:
            local = self.store.get('organizer_local_rules', '')
        key = tuple(remote), local, config['categories']
        if self.rule_cache is None or self.rule_cache[0] != key:
            self.rule_cache = key, Rules(*key)
        return self.rule_cache[1]

    @staticmethod
    def token(value):
        value = (value or '').strip()
        if not value.isascii() or any(ord(c) < 33 or ord(c) == 127 for c in value):
            raise ValueError('接口令牌只能包含无空格的 ASCII 字符')
        return value

    def _validate_ai_endpoint(self, url, model, token, label='AI'):
        url = (url or '').strip()
        model = (model or '').strip()
        token = self.token(token)
        if url:
            parsed = urlsplit(url)
            if (parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username or parsed.password
                    or parsed.query or parsed.fragment or not parsed.path.rstrip('/').endswith('/chat/completions')
                    or not model):
                raise ValueError(f'{label} 请填写完整的 Chat Completions 地址和模型名称')
        elif model:
            raise ValueError(f'{label} 已填写模型名称，请同时填写 Chat Completions 地址')
        return url, model, token

    def validate_recognition(self, config, existing_providers=None, existing_tmdb_credentials=()):
        config = {k: config.get(k) for k in RECOGNITION_KEYS}
        previous_tmdb = {item['id']: item for item in existing_tmdb_credentials}
        credentials, used_ids, used_tokens = [], set(), set()
        for entry in config['tmdb_credentials'] or []:
            item = entry.model_dump() if isinstance(entry, TMDBCredential) else entry
            entry_id = item.get('id') or ''
            if entry_id and (entry_id not in previous_tmdb or entry_id in used_ids):
                raise ValueError('TMDB 凭据列表已变更，请刷新页面后重试')
            token = self.token(item.get('token')) or previous_tmdb.get(entry_id, {}).get('token', '')
            if not token:
                raise ValueError('请输入 TMDB API Key 或 Bearer Token')
            if token in used_tokens:
                raise ValueError('TMDB 凭据重复，请保留一条')
            entry_id = entry_id or uuid.uuid4().hex[:12]
            used_ids.add(entry_id)
            used_tokens.add(token)
            credentials.append({'id': entry_id, 'name': (item.get('name') or '').strip() or f'TMDB {len(credentials) + 1}',
                                'token': token})
        config['tmdb_credentials'] = credentials
        config['tmdb_token'] = credentials[0]['token'] if credentials else ''
        raw_providers = config.get('ai_providers')
        if raw_providers is not None:
            previous = existing_providers or []
            prev_by_id = {p.get('id'): p for p in previous if p.get('id')}
            used_ids = set()
            cleaned = []
            for idx, entry in enumerate(raw_providers):
                item = entry.model_dump() if isinstance(entry, AIProvider) else dict(entry)
                entry_id = (item.get('id') or '').strip()
                name = (item.get('name') or '').strip()[:100]
                url = (item.get('url') or '').strip()
                model = (item.get('model') or '').strip()
                raw_token = item.get('token')
                keep_token = item.get('keep_token')
                if not url and not model:
                    continue
                matched_prev = prev_by_id.get(entry_id) if entry_id and entry_id not in used_ids else None
                if raw_token is None or raw_token == '':
                    if keep_token is False:
                        raw_token = ''
                    elif keep_token is True:
                        if not matched_prev or matched_prev.get('url') != url:
                            raise ValueError('AI 服务列表已变更，请刷新页面后重试')
                        raw_token = matched_prev.get('token', '')
                    else:
                        prev_match = previous[idx] if idx < len(previous) and previous[idx].get('url') == url else next(
                            (p for p in previous if p.get('url') == url and p.get('model') == model), None
                        )
                        raw_token = prev_match.get('token', '') if prev_match else ''
                url, model, token = self._validate_ai_endpoint(url, model, raw_token, label=name or f'第 {idx + 1} 级 AI')
                if matched_prev and matched_prev.get('url') == url:
                    assigned_id = entry_id
                else:
                    assigned_id = uuid.uuid4().hex[:12]
                used_ids.add(assigned_id)
                cleaned.append({'id': assigned_id, 'name': name or f'AI #{len(cleaned) + 1}', 'url': url, 'model': model, 'token': token})
            config['ai_providers'] = cleaned
            primary = cleaned[0] if cleaned else {'url': '', 'model': '', 'token': ''}
            config['ai_url'], config['ai_model'], config['ai_token'] = primary['url'], primary['model'], primary['token']
        else:
            url, model, token = self._validate_ai_endpoint(config.get('ai_url'), config.get('ai_model'), config.get('ai_token'))
            config['ai_url'], config['ai_model'], config['ai_token'] = url, model, token
            config['ai_providers'] = []
            if url:
                previous = existing_providers[0] if existing_providers else {}
                entry_id = previous.get('id') if previous.get('url') == url else None
                config['ai_providers'] = [
                    {'id': entry_id or uuid.uuid4().hex[:12], 'name': 'AI #1', 'url': url, 'model': model, 'token': token},
                ]
        raw_timeout = config.get('ai_timeout')
        if raw_timeout is None:
            raw_timeout = 30
        if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, int) or not 5 <= raw_timeout <= 300:
            raise ValueError('AI 请求超时须为 5～300 秒之间的整数')
        config['ai_timeout'] = raw_timeout
        return config

    @staticmethod
    def check_recognition_version(values, current_version, require_version):
        expected = values.get('expected_version')
        if require_version and expected is None:
            raise ValueError('共享识别配置版本缺失，请刷新页面后重试')
        if expected is not None and expected != current_version:
            raise ValueError('共享识别配置已被其他页面更新，请刷新页面后重试')

    def recognition_update(self, current, values):
        merged = {**current, **{k: v for k, v in values.items() if v is not None}}
        credentials = current['tmdb_credentials']
        if values.get('tmdb_token') is not None and values.get('tmdb_credentials') is None:
            token = self.token(values['tmdb_token'])
            # Older clients edit only the primary credential.
            primary = {**(credentials[0] if credentials else {}), 'token': token}
            merged['tmdb_credentials'] = ([primary] if token else []) + credentials[1:]
        if values.get('ai_providers') is None and any(values.get(k) is not None for k in ('ai_url', 'ai_model', 'ai_token')):
            merged['ai_providers'] = None
        return self.validate_recognition(merged, existing_providers=current['ai_providers'],
                                         existing_tmdb_credentials=credentials)

    def write_recognition(self, config, version):
        self.store.db.executemany('INSERT OR REPLACE INTO settings VALUES (?,?)', [
            ('organizer_recognition', json.dumps(config)),
            ('organizer_recognition_version', json.dumps(version)),
        ])
        set_runtime_tuning(config)

    def save_recognition(self, values, *, require_version=False):
        with self.store.db:
            self.store.db.execute('BEGIN IMMEDIATE')
            current, version = self.recognition_snapshot()
            self.check_recognition_version(values, version, require_version)
            config = self.recognition_update(current, values)
            changed = config != current
            if changed:
                version += 1
                self.write_recognition(config, version)
        if changed and self.active_run:
            self.stop(self.active_run.profile_id)
        return self.public_recognition(config, version)

    def validate(self, config):
        validate_cd2_request_qps(config['cd2_request_qps'])
        config['cd2_request_qps'] = min(config['cd2_request_qps'], GUANGYA_MAX_QPS)
        triggers = TriggerSettings.model_validate(config)
        if triggers.merge_seconds > triggers.merge_max_seconds:
            raise ValueError('最大合并等待时间不能小于事件合并等待时间')
        for key in ('source', 'archive', 'retired', 'processed_dir'):
            if config[key].strip():
                config[key] = drive_path(config[key])
        paths = [config[key] for key in ('source', 'archive', 'retired', 'processed_dir') if config[key]]
        if len({path.split('/')[1] for path in paths}) > 1:
            raise ValueError('待整理、归档、淘汰和残留目标目录须位于同一个 CD2 网盘')
        source, archive, retired, processed_dir = (config[k] for k in ('source', 'archive', 'retired', 'processed_dir'))
        if source and any(p and overlaps(source, p) for p in (archive, retired, processed_dir)):
            raise ValueError('待整理目录不能与归档、淘汰或残留目标目录重叠')
        if archive and retired and (archive == retired or archive.startswith(retired + '/')):
            raise ValueError('归档目录不能设在淘汰目录里')
        if processed_dir and archive and overlaps(processed_dir, archive):
            raise ValueError('残留目标目录不能与归档目录重叠')
        if config['cd2_url'].strip():
            config['cd2_url'] = cd2_address(config['cd2_url'])
        config['cd2_token'] = self.token(config['cd2_token'])
        mode = config.get('mode', 'builtin')
        if config['organizer_strategy'] not in ('pipeline', 'local_index'):
            raise ValueError('未知的整理策略')
        if mode == 'external' and config['organizer_strategy'] == 'local_index':
            raise ValueError('外部整理由 MoviePilot 调度，无法使用大包本地索引模式')
        if config.get('guangya_native'):
            if mode != 'builtin' or any(not self.native_recycle(p) for p in (source, archive) if p or config['enabled']):
                raise ValueError('光鸭原生整理仅支持内置模式，源和归档目录均须位于光鸭挂载下')
            if config['enabled'] and (not config.get('native_account') or
                    config['native_account'] != account_key(self.store.get('cloud_cache_owner', ''))):
                raise ValueError('光鸭账号未登录或已变化，请核对原方案绑定的账号')
            config['push_trigger'] = False
        if config['enabled']:
            if config.get('guangya_native'):
                if not config['tmdb_token']:
                    raise ValueError('启用前请填写 TMDB 凭据')
            elif mode == 'external':
                if any(not config[k] for k in ('archive', 'cd2_url', 'cd2_token')):
                    raise ValueError('外部整理模式启用前请填写归档目录和 CD2 凭据')
            elif mode == 'mp_wash':
                if any(not config[k] for k in ('source', 'archive', 'cd2_url', 'cd2_token')):
                    raise ValueError('MoviePilot 协同洗版模式启用前请填写待入库目录、归档目录和 CD2 凭据')
            elif any(not config[k] for k in ('source', 'archive', 'cd2_url', 'cd2_token', 'tmdb_token')):
                raise ValueError('启用前请填写待整理和归档目录，以及 CD2 和 TMDB 凭据')
        if config['wash'] and not config['retired'] and not (self.native_recycle(source) and self.native_recycle(archive)):
            raise ValueError('开启洗版前请指定淘汰目录')
        if config['retired_cleanup'] and not config['retired'].startswith(self.guangya_mount() + '/'):
            raise ValueError(f'开启计划清理前请指定光鸭云盘（{self.guangya_mount()}）下的淘汰目录')
        self.rules(config)
        return config

    def checked_config(self, current, values, profile_id=None):
        config = {**current, **{k: v for k, v in values.items() if k in current and v is not None}}
        if config['guangya_native']:
            binding = current.get('native_account') if current.get('guangya_native') else None
            config['native_account'] = binding or account_key(self.store.get('cloud_cache_owner', ''))
        else:
            config.pop('native_account', None)
            config['recycle_unidentified'] = False
        config.update(self.recognition_update(current, values))
        address = cd2_address(config['cd2_url']) if config['cd2_url'].strip() else ''
        if address != current['cd2_url'] and not values.get('cd2_token'):
            config['cd2_token'] = ''
        config = self.validate(config)
        if current.get('recycle_unidentified') and any(
                config[k] != current[k] for k in ('source', 'archive', 'mode')):
            config['recycle_unidentified'] = False
        if config['enabled'] and config['source']:
            for profile in self.store.rows('SELECT * FROM organizer_profiles WHERE id!=?', (profile_id or 0,)):
                other = self.profile_config(profile)
                if (other['enabled'] and other['source']
                        and (config['guangya_native'] or other['guangya_native'] or config['cd2_url'] == other['cd2_url'])
                        and overlaps(config['source'], other['source'])):
                    raise ValueError(f'待整理目录与已启用的「{profile["name"]}」重叠')
        return config

    @staticmethod
    def profile_name(name):
        name = name.strip()
        if not name:
            raise ValueError('请输入整理配置名称')
        return name

    def create(self, name, values, copy_from=None):
        base = self.config(copy_from) if copy_from is not None else {**OrganizerSettings().model_dump(), **self.recognition_config()}
        config = self.checked_config(base, {**values, **self.recognition_config(), 'enabled': False,
                                            'retired_cleanup': False, 'recycle_unidentified': False})
        # Older databases use INTEGER PRIMARY KEY without AUTOINCREMENT. A stale
        # card must never address a new profile that reused the deleted row ID.
        return self.store.execute('''INSERT INTO organizer_profiles(id,name,settings)
            SELECT max(coalesce(max(id),0),?)+1,?,? FROM organizer_profiles''',
            (self.store.get('organizer_max_deleted_id', 0), self.profile_name(name), self.profile_json(config))).lastrowid

    def has_pending_cleanup(self, profile_id):
        # Directory cleanup may outlive a scan and still own a submitted cloud task.
        return bool(self.store.rows("""SELECT 1 FROM directory_clears c
            WHERE (c.organizer_run_id IN (SELECT id FROM organizer_runs WHERE profile_id=?)
                   AND c.state IN ('organizer_empty','organizer_files')
                   AND EXISTS (SELECT 1 FROM directory_clear_parts p
                               WHERE p.clear_id=c.id AND p.state!='queued'))
               OR (c.retirement_run_id IN (SELECT id FROM organizer_retirement_runs WHERE profile_id=?)
                   AND c.state IN ('queued','running')) LIMIT 1""", (profile_id, profile_id)))

    def delete(self, profile_id):
        self.profile(profile_id)
        remaining = self.store.rows('SELECT id FROM organizer_profiles WHERE id!=? ORDER BY id LIMIT 1', (profile_id,))
        if not remaining:
            raise ValueError('至少保留一个整理方案')
        if self.store.rows(
            "SELECT 1 FROM organizer_runs WHERE profile_id=? AND state IN ('queued','running','stopping') LIMIT 1",
            (profile_id,),
        ):
            raise ValueError('该整理方案正在运行或排队中，请先停止后再删除')
        for row in self.store.rows('SELECT id, settings FROM strm_plans'):
            if json.loads(row['settings']).get('profile_id') == profile_id:
                raise ValueError('仍有 STRM 方案绑定此整理方案，请先删除或修改对应 STRM 方案')
        # A finished scan can still own an independent, submitted cloud task. Its run
        # must survive until the receipt is reconciled (SQLite may reuse deleted IDs).
        if self.has_pending_cleanup(profile_id):
            raise ValueError('该方案仍有回收任务待核对，请完成后再删除')
        if self.store.rows("""SELECT 1 FROM organizer_files
                WHERE profile_id=? AND state IN ('moving','uncertain') LIMIT 1""", (profile_id,)):
            raise ValueError('该方案仍有移动或回收回执待核对，不能删除')
        traffic = self.store.get('organizer_traffic', {})
        uses_profile = traffic.get('profile_id', 1) == profile_id
        if uses_profile and traffic.get('enabled'):
            raise ValueError('流量统计正在使用此方案，请先在方案详情中关闭流量统计再删除')
        with self.store.db:
            if uses_profile:
                traffic['profile_id'] = remaining[0]['id']
                self.store.db.execute('INSERT OR REPLACE INTO settings VALUES (?,?)',
                                      ('organizer_traffic', json.dumps(traffic)))
            if profile_id > self.store.get('organizer_max_deleted_id', 0):
                self.store.db.execute('INSERT OR REPLACE INTO settings VALUES (?,?)',
                                      ('organizer_max_deleted_id', json.dumps(profile_id)))
            self.store.db.execute("""UPDATE directory_clears SET state='blocked',error='所属整理方案已删除'
                WHERE organizer_run_id IN (SELECT id FROM organizer_runs WHERE profile_id=?)
                  AND state IN ('organizer_empty','organizer_files')""", (profile_id,))
            self.store.db.execute(
                'DELETE FROM organizer_events WHERE run_id IN (SELECT id FROM organizer_runs WHERE profile_id=?)',
                (profile_id,),
            )
            self.store.db.execute('DELETE FROM organizer_lookup_calls WHERE profile_id=? AND strm_plan_id IS NULL',
                                  (profile_id,))
            self.store.db.execute('DELETE FROM organizer_runs WHERE profile_id=?', (profile_id,))
            self.store.db.execute('DELETE FROM organizer_scan_checkpoints WHERE profile_id=?', (profile_id,))
            self.store.db.execute('DELETE FROM organizer_files WHERE profile_id=?', (profile_id,))
            self.store.db.execute('DELETE FROM organizer_retirement_runs WHERE profile_id=?', (profile_id,))
            self.store.db.execute('DELETE FROM organizer_retirement_schedule WHERE profile_id=?', (profile_id,))
            self.triggers.reset(profile_id)
            self.store.db.execute('DELETE FROM organizer_profiles WHERE id=?', (profile_id,))
        self.request_rates.pop(profile_id, None)
        self.triggers.changed.set()
        self.wake.set()

    def check_strategy_switch(self, profile_id):
        if self.store.rows("""SELECT 1 FROM organizer_runs WHERE profile_id=?
                AND state IN ('queued','running','stopping') LIMIT 1""", (profile_id,)):
            raise ValueError('方案正在运行或排队，请结束任务后再切换整理策略')
        if self.store.rows('SELECT 1 FROM organizer_scan_checkpoints WHERE profile_id=?', (profile_id,)):
            raise ValueError('方案存在未完成的断点，请先继续并完成原任务')
        if self.has_pending_cleanup(profile_id) or self.store.rows(f"""SELECT 1 FROM organizer_files
                WHERE profile_id=? AND (state IN ('planned','moving','uncertain') OR
                    (state='review' AND NOT {REVIEW_ACTIONABLE_SQL})) LIMIT 1""", (profile_id, RETIRE_CONFLICT_ERROR)):
            raise ValueError('方案还有未完成的操作或待核对回执，请处理后再切换整理策略')

    def save(self, values, profile_id=1, name=None, *, require_version=False):
        with self.store.db:
            self.store.db.execute('BEGIN IMMEDIATE')
            profile = self.profile(profile_id)
            current_recognition, version = self.recognition_snapshot()
            updates_recognition = any(k in values for k in RECOGNITION_KEYS)
            if updates_recognition:
                self.check_recognition_version(values, version, require_version)
            current = {**self.profile_config(profile), **current_recognition}
            config = self.checked_config(current, values, profile_id)
            if (config['organizer_strategy'] != current['organizer_strategy']
                    or config['guangya_native'] != current['guangya_native']
                    or (current['organizer_strategy'] == 'local_index' and config['mode'] != current['mode'])):
                self.check_strategy_switch(profile_id)
                self.store.db.execute("""UPDATE organizer_files SET depends_on_id=NULL,plan_generation=NULL
                    WHERE profile_id=? AND state='waiting' AND depends_on_id IS NOT NULL""", (profile_id,))
                self.store.db.execute('DELETE FROM organizer_index_generations WHERE profile_id=?', (profile_id,))
                self.store.db.execute('DELETE FROM organizer_directory_rechecks WHERE profile_id=?', (profile_id,))
                self.store.db.execute("UPDATE organizer_trigger_state SET local_progress='' WHERE profile_id=?", (profile_id,))
            due = profile['next_scan']
            paused = self.store.rows('SELECT 1 FROM organizer_scan_checkpoints WHERE profile_id=? AND paused=1', (profile_id,))
            if not automatic(config) or not config['full_scan'] or paused:
                due = None
            elif due is None or config['minutes'] != current['minutes']:
                due = time.time() + config['minutes'] * 60
            next_retirement = profile['next_retired_cleanup']
            if not config['retired_cleanup']:
                next_retirement = None
            elif next_retirement is None or any(config[k] != current[k] for k in ('retired', 'retired_cleanup_time', 'retired_keep_days')):
                next_retirement = next_retirement_cleanup(time.time(), config['retired_cleanup_time'])
            recognition = {k: config[k] for k in RECOGNITION_KEYS}
            recognition_changed = updates_recognition and recognition != current_recognition
            profile_changed = any(config[k] != current.get(k) for k in config
                                  if k not in RECOGNITION_KEYS and k not in TriggerSettings.model_fields
                                  and k not in ('stable_seconds', 'cd2_request_qps'))
            if any(config[k] != current[k] for k in ('source', 'cd2_url', 'mode', 'guangya_native')):
                self.store.db.execute("""UPDATE organizer_runs SET state='stopped',finished=?,message='方案已变更，取消旧路径的增量整理'
                    WHERE profile_id=? AND state='queued' AND id IN (SELECT run_id FROM organizer_batches)""",
                    (time.time(), profile_id))
                self.triggers.reset(profile_id)
            elif config['poll_trigger'] != current['poll_trigger']:
                self.store.db.execute('UPDATE organizer_trigger_state SET baseline=NULL WHERE profile_id=?', (profile_id,))
            self.store.db.execute('UPDATE organizer_profiles SET name=?,settings=?,next_scan=? WHERE id=?',
                                  (profile['name'] if name is None else self.profile_name(name),
                                   self.profile_json(config), due, profile_id))
            if next_retirement is None:
                self.store.db.execute('DELETE FROM organizer_retirement_schedule WHERE profile_id=?', (profile_id,))
            else:
                self.store.db.execute('''INSERT INTO organizer_retirement_schedule VALUES (?,?)
                    ON CONFLICT(profile_id) DO UPDATE SET next_at=excluded.next_at''', (profile_id, next_retirement))
            if recognition_changed:
                self.write_recognition(recognition, version + 1)
        if recognition_changed and self.active_run and self.active_run.profile_id != profile_id:
            self.stop(self.active_run.profile_id)
        if not config['enabled'] or ((profile_changed or recognition_changed) and self.active_run and self.active_run.profile_id == profile_id):
            self.stop(profile_id)
        elif self.active_run and self.active_run.profile_id == profile_id and self.active_run.request_rate:
            update_cd2_request_qps(self.active_run.request_rate, config['cd2_request_qps'])
        self.triggers.changed.set()
        self.wake.set()

    def profiles(self):
        profiles = self.store.rows('''SELECT p.*,s.next_at AS next_retired_cleanup,r.id AS run_id,r.state AS run_state,r.message AS run_message,r.trigger AS last_trigger,
            (SELECT MAX(started) FROM organizer_runs WHERE profile_id=p.id) AS last_scan
            FROM organizer_profiles p LEFT JOIN organizer_retirement_schedule s ON s.profile_id=p.id LEFT JOIN organizer_runs r
            ON r.id=(SELECT MAX(id) FROM organizer_runs WHERE profile_id=p.id) ORDER BY p.id''')
        for item in profiles:
            config = self.profile_config(item)
            del item['settings']
            item.update({key: config[key] for key in ('source', 'archive', 'enabled', 'minutes', 'full_scan',
                                                     'retired_cleanup', 'mode', 'organizer_strategy', 'guangya_native')})
            item.update(self.triggers.summary(item['id'], config))
            item['trigger_label'] = TRIGGER_LABELS.get(item['last_trigger'], '')
        return profiles

    def review_counts(self, profile_id=None):
        where = REVIEW_OPEN_SQL
        params = [RETIRE_CONFLICT_ERROR]
        if profile_id is not None:
            where += ' AND profile_id=?'
            params.append(profile_id)
        rows = self.store.rows(f'''SELECT profile_id, COUNT(*) AS total, SUM({REVIEW_ACTIONABLE_SQL}) AS pending
            FROM organizer_files WHERE {where} GROUP BY profile_id''', params)
        return {r['profile_id']: (r['pending'], r['total'] - r['pending']) for r in rows}

    def profile_overview(self):
        profiles = self.profiles()
        counts = self.review_counts()
        for profile in profiles:
            profile['pending_count'], profile['receipt_count'] = counts.get(profile['id'], (0, 0))
        return {'profiles': profiles, 'live': self.live_status(profiles)}

    def recent_items(self, profile_id, page=1):
        items = self.store.rows("""SELECT id,source,destination,state,message,updated,plan,cursor,file_id,size FROM organizer_files
            WHERE profile_id=? ORDER BY updated DESC,id DESC LIMIT 20 OFFSET ?""", (profile_id, (page-1)*20))
        strm_queue.progress(self.store.db, profile_id, items)
        for item in items:
            item.pop('file_id')
            item.pop('size')
            item['retryable'] = self.can_review_action(item)
            raw_plan = item.pop('plan') or ''
            item.pop('cursor')
            plan = saved_object(raw_plan)
            item['retired'] = plan.get('retired', [])
            item['title'] = plan.get('title', '')
            item['tmdb'] = plan.get('tmdb')
            item['om_identity'] = bool(plan.get('om_identity'))
            quality = plan.get('quality')
            item['om_scored'] = bool(plan.get('om_residents') or isinstance(quality, dict) and quality.get('om_fields'))
        return items

    def status(self, page=1, profile_id=1):
        profiles = self.profiles()
        if not profiles:
            raise ValueError('整理配置不存在')
        if not any(item['id'] == profile_id for item in profiles):
            profile_id = profiles[0]['id']
        recognition, version = self.recognition_snapshot()
        config = {**self.profile_config(self.profile(profile_id)), **recognition}
        public = {k: v for k, v in config.items() if k not in SECRET_KEYS and k not in ('tmdb_credentials', 'native_account')}
        for key in SECRET_KEYS:
            public[key + '_set'] = bool(config.get(key))
        public.update(self.public_recognition(recognition, version))
        rules = self.rules(config)
        profile = next(item for item in profiles if item['id'] == profile_id)
        profile['pending_count'], profile['receipt_count'] = self.review_counts(profile_id).get(profile_id, (0, 0))
        count = self.store.rows('SELECT COUNT(*) AS n FROM organizer_files WHERE profile_id=?', (profile_id,))[0]['n']
        items = self.recent_items(profile_id, page)
        return {'settings': public, 'profile': profile, 'profiles': profiles,
                'live': self.live_status(profiles),
                'retirement': retirement_status(self.store, profile_id),
                'active': profile['run_state'] in ('running', 'stopping'),
                'error': profile['run_message'] if profile['run_state'] == 'failed' else '',
                'last_scan': profile['last_scan'], 'next_scan': profile['next_scan'], 'items': items, 'total': count,
                'rules': {'sources': RULE_URLS, 'updated': self.store.get('organizer_remote_rules', {}).get('at'),
                          'local': bool(self.store.get('organizer_local_rules')),
                          'counts': {k: len(rows) for k, rows in rules.data.items()},
                          'naming': [{'id': k, 'name': v.get('name', k)} for k, v in rules.naming.items()],
                          'quality': [{'id': k, 'name': v.get('name', k)} for k, v in rules.quality.items()]}}

    async def sync_rules(self):
        async with self.sync_lock:
            async def download(url):
                async with self.http.stream('GET', url) as response:
                    response.raise_for_status()
                    content = bytearray()
                    async for chunk in response.aiter_bytes():
                        content.extend(chunk)
                        if len(content) > RULE_SIZE:
                            raise ValueError('订阅规则超过 512 KB')
                return content.decode('utf-8-sig')
            try:
                texts = await asyncio.gather(*(download(url) for url in RULE_URLS))
            except (httpx.HTTPError, UnicodeError):
                raise ValueError('MediaTidy 订阅暂不可读取，已保留上次同步的规则') from None
            self.rules(self.config(), remote=texts)
            self.store.set('organizer_remote_rules', {'texts': texts, 'at': time.time()})
            self.next_sync = time.time() + SYNC_INTERVAL

    def import_rules(self, text):
        self.rules(self.config(), local=text)
        self.store.set('organizer_local_rules', text)
        self.wake.set()

    async def name_memory_work(self, media_type, tmdb_id):
        config = self.config()
        lookup = TMDB(self.http, config, self.rules(config), pool=self.tmdb_pool)
        detail = await lookup.detail(media_type, tmdb_id)
        if not detail:
            raise ValueError('TMDB 未找到该作品，或该作品已被识别规则屏蔽')
        title = detail.get('title' if media_type == 'movie' else 'name')
        original_title = detail.get('original_title' if media_type == 'movie' else 'original_name')
        year = lookup.year(detail, media_type)
        if not isinstance(title, str) or not title.strip():
            raise ValueError('TMDB 详情缺少正式片名')
        return {'media_type': media_type, 'tmdb_id': tmdb_id, 'title': title.strip(),
                'original_title': original_title.strip() if isinstance(original_title, str) else '', 'year': year}

    def _drop_active_run_results(self, profile_id, record_ids):
        run = self.active_run
        if run and run.profile_id == profile_id:
            for rid in record_ids:
                run.results.pop(rid, None)

    def retry(self, job_id, profile_id=1):
        changed = self.store.execute("""UPDATE organizer_files
            SET state='waiting',plan='',destination='',cursor=0,message='',retry_at=?,updated=?
            WHERE id=? AND profile_id=? AND state='review'
              AND (plan='' OR (cursor=0 AND message=?))""",
            (time.time(), time.time(), job_id, profile_id, RETIRE_CONFLICT_ERROR)).rowcount
        if not changed:
            raise ValueError('只有尚未提交移动的记录可以重新识别')
        self._drop_active_run_results(profile_id, (job_id,))
        self.store.execute('UPDATE organizer_trigger_state SET maintenance_at=0 WHERE profile_id=?', (profile_id,))
        self.wake.set()

    def retry_review_batch(self, profile_id=1, query=''):
        config = self.validate(self.config(profile_id))
        if not config['enabled'] or config['mode'] == 'external':
            raise ValueError('请先启用本机整理方案')
        now = time.time()
        where, select_params = self._review_filter(profile_id, query or '', 'pending')
        with self.store.db:
            self.store.db.execute('BEGIN IMMEDIATE')
            target_ids = [r[0] for r in self.store.db.execute(f'SELECT id FROM organizer_files {where}', select_params).fetchall()]
            changed = self.store.db.execute(
                f"""UPDATE organizer_files
                    SET state='waiting',plan='',destination='',cursor=0,retry_count=0,retry_at=0,
                        message='已批量加入重新入库队列',review_action='reprocess',updated=?
                    {where}""",
                [now, *select_params],
            ).rowcount
            if changed:
                self.store.db.execute('UPDATE organizer_trigger_state SET maintenance_at=0 WHERE profile_id=?', (profile_id,))
                scheduled = self.automatic_ready(profile_id, config)
            else:
                scheduled = False
        if changed:
            self._drop_active_run_results(profile_id, target_ids)
            self.wake.set()
        msg = (
            f'已将 {changed} 条待确认资源加入重新整理队列' + ('' if scheduled else '，继续整理后执行')
            if changed else '当前没有可重新整理的待确认资源'
        )
        return {'queued': changed, 'scheduled': scheduled, 'message': msg}

    @staticmethod
    def can_review_action(row):
        return row['state'] == 'review' and (not row['plan'] or (
            row['cursor'] == 0 and row['message'] == RETIRE_CONFLICT_ERROR))

    @staticmethod
    def _review_filter(profile_id, query, view):
        where = 'WHERE profile_id=? AND '
        params = [profile_id]
        if view in ('pending', 'receipts'):
            where += REVIEW_OPEN_SQL + (' AND ' if view == 'pending' else ' AND NOT ') + REVIEW_ACTIONABLE_SQL
            params.append(RETIRE_CONFLICT_ERROR)
        elif view == 'history':
            where += f"review_action<>'' AND NOT ({REVIEW_OPEN_SQL})"
        else:
            where += f"({REVIEW_OPEN_SQL} OR review_action<>'')"
        if query := query.strip().lower():
            where += ' AND (instr(lower(source),?)>0 OR instr(lower(message),?)>0)'
            params.extend((query, query))
        return where, params

    def _review_config(self, profile_id, action):
        config = self.validate(self.config(profile_id))
        if not config['enabled'] or config['mode'] == 'external':
            raise ValueError('请先启用本机整理方案')
        if action == 'remove' and not config['retired'] and not self.native_recycle(config['source']):
            raise ValueError('请先设置方案的淘汰目录')
        return config

    def discard_preview(self, profile_id, query):
        config = self._review_config(profile_id, 'remove')
        where, params = self._review_filter(profile_id, query, 'pending')
        rows = self.store.rows('SELECT id,updated FROM organizer_files ' + where + ' ORDER BY source,id', params)
        return {'items': rows, 'source': config['source'], 'retired': config['retired'],
                'native_recycle': self.native_recycle(config['source'])}

    def review_records(self, profile_id, page, query, view='all', job_id=None):
        profile = self.profile(profile_id)
        config = self.profile_config(profile)
        where, params = self._review_filter(profile_id, query, view)
        if job_id is not None:
            where += ' AND id=?'
            params.append(job_id)
        total = self.store.rows('SELECT COUNT(*) AS n FROM organizer_files ' + where, params)[0]['n']
        page_size = 50
        page = min(page, max(1, (total + page_size - 1) // page_size))
        rows = self.store.rows('''SELECT id,source,destination,state,message,updated,review_action,plan,cursor
            FROM organizer_files ''' + where + f' ORDER BY updated DESC,id DESC LIMIT {page_size} OFFSET ?',
                               (*params, (page - 1) * page_size))
        for row in rows:
            row['actionable'] = self.can_review_action(row)
            row.pop('plan')
            row.pop('cursor')
        result = {'items': rows, 'total': total, 'page': page, 'page_size': page_size, 'retired': config['retired'],
                  'native_recycle': self.native_recycle(config['source'])}
        if view != 'all':
            pending, receipts = self.review_counts(profile_id).get(profile_id, (0, 0))
            result.update(profile_name=profile['name'], pending_count=pending, receipt_count=receipts,
                          can_process=config['enabled'] and config['mode'] != 'external')
        return result

    def review_file(self, job_id, profile_id, expected_updated):
        rows = self.store.rows('SELECT * FROM organizer_files WHERE id=? AND profile_id=?', (job_id, profile_id))
        if not rows or rows[0]['updated'] != expected_updated or not self.can_review_action(rows[0]):
            raise ValueError('该记录已变化或有移动回执待核对，请刷新后查看')
        return rows[0]

    def _reserve_review_identity(self, profile_id, job_id, scope, entry):
        """Under BEGIN IMMEDIATE, check all siblings before moving a completed key aside."""
        prior = self.store.rows("""SELECT id,state,scope,size,modified FROM organizer_files
            WHERE profile_id=? AND source=? AND file_id=? AND id!=?""", (profile_id, entry.path, entry.id, job_id))
        if any(r['state'] in ('moving', 'uncertain', 'planned') for r in prior):
            return '这条源文件已有排队或待核对的移动记录'
        for other in prior:
            if (other['scope'], other['size'], other['modified']) != (scope, entry.size, entry.modified):
                continue
            if other['state'] not in ('done', 'retired', 'skipped'):
                return '这条源文件已有更新的待处理记录'
            self.store.db.execute('UPDATE organizer_files SET scope=? WHERE id=?',
                                  (f'{scope}:completed:{other["id"]}', other['id']))
        return None

    async def queue_review_action(self, job_id, profile_id, action, expected_updated):
        row = self.review_file(job_id, profile_id, expected_updated)
        config = self._review_config(profile_id, action)
        path = row['source']
        if not path.startswith(config['source'] + '/'):
            if action == 'remove':
                now = time.time()
                with self.store.db:
                    self.store.db.execute('BEGIN IMMEDIATE')
                    self.review_file(job_id, profile_id, expected_updated)
                    self.store.db.execute(
                        """UPDATE organizer_files SET state='skipped',plan='',destination='',cursor=0,
                           retry_count=0,retry_at=0,message='源文件不在当前待整理目录，已直接丢弃任务',
                           review_action='remove',updated=? WHERE id=?""",
                        (now, job_id),
                    )
                self._drop_active_run_results(profile_id, (job_id,))
                return {'id': job_id, 'state': 'skipped', 'message': '源文件不在当前待整理目录，已直接丢弃任务'}
            raise ValueError('原文件位于当前待整理目录之外')
        active = self.active_run
        rate = active.request_rate if active and active.profile_id == profile_id else self.request_rate(profile_id, config)
        entry = None
        source = None
        async with self.scan_drive(config, None, request_rate=rate) as drive:
            with cd2_read_lane('status'):
                source = await self.require_folder(drive, config['source'], False)
                try:
                    entry = find_exact(await drive.children(dirname(path), refresh=True), basename(path))
                except DriveError as error:
                    if error.grpc_code != 'NOT_FOUND':
                        raise ValueError('源文件无法核实，请稍后重试') from error
                    entry = None
        missing_or_changed = (
            not entry or not video(entry) or entry.read_only or entry.id != row['file_id'] or entry.size != row['size']
            or (row['modified'] and entry.modified != row['modified'])
        )
        if missing_or_changed:
            if action == 'remove' and entry is None:
                now = time.time()
                with self.store.db:
                    self.store.db.execute('BEGIN IMMEDIATE')
                    self.review_file(job_id, profile_id, expected_updated)
                    self.store.db.execute(
                        """UPDATE organizer_files SET state='skipped',plan='',destination='',cursor=0,
                           retry_count=0,retry_at=0,message='源文件已不存在或已移动，已直接丢弃任务',
                           review_action='remove',updated=? WHERE id=?""",
                        (now, job_id),
                    )
                self._drop_active_run_results(profile_id, (job_id,))
                return {'id': job_id, 'state': 'skipped', 'message': '源文件已不存在或已移动，已直接丢弃任务'}
            raise ValueError('源文件已移动、变化或无法核实，请刷新待确认记录')
        scope = organizer_scope(config, source, profile_id)
        now = time.time()
        state, plan, destination = 'waiting', '', ''
        message = '已加入重新入库队列'
        if action == 'remove':
            if config.get('guangya_native') and row['scope'] != scope:
                raise ValueError('原记录与当前光鸭账号或目录不符，请先重新核对')
            state = 'planned'
            destination = self.retirement_target(config, path)
            native = self.native_recycle(path)
            move = {'source': path, 'destination': destination}
            message = '已加入光鸭原生回收队列' if native else '已加入移入淘汰目录队列'
            plan = json.dumps({'destination': destination, 'manual_remove': True, 'message': '人工移入光鸭原生回收站' if native else '人工移入淘汰目录',
                               **({'native_retirement': drive.policy['seal']} if config.get('guangya_native') else {}),
                               'settings': {k: config[k] for k in PLAN_SETTINGS}, 'retired': [move],
                               'steps': [{**move, 'mode': 'recycle' if native else 'move', 'entry': asdict(entry), 'retire': True}]},
                              ensure_ascii=False)
        with self.store.db:
            self.store.db.execute('BEGIN IMMEDIATE')
            self.review_file(job_id, profile_id, expected_updated)
            current = self.config(profile_id)
            if not current['enabled'] or checkpoint_settings(current) != checkpoint_settings(config):
                raise ValueError('整理方案已变化，请刷新后重新选择')
            if conflict := self._reserve_review_identity(profile_id, job_id, scope, entry):
                raise ValueError(conflict)
            self.store.db.execute('''UPDATE organizer_files SET scope=?,modified=?,state=?,plan=?,destination=?,
                cursor=0,retry_count=0,retry_at=0,message=?,review_action=?,updated=? WHERE id=?''',
                                  (scope, entry.modified, state, plan, destination, message, action, now, job_id))
            self.store.db.execute('UPDATE organizer_trigger_state SET maintenance_at=0 WHERE profile_id=?', (profile_id,))
            scheduled = self.automatic_ready(profile_id, config)
        self._drop_active_run_results(profile_id, (job_id,))
        if action == 'reprocess':
            prio = getattr(self, '_priority_reprocess', None)
            if prio is None:
                prio = self._priority_reprocess = {}
            q = prio.setdefault(profile_id, deque())
            if all(existing.path != entry.path for existing in q):
                q.appendleft(entry)
            message = '已提为最高优先级，将作为下一个资源优先整理'
        self.wake.set()
        if not scheduled:
            message += '，继续整理后执行'
        return {'id': job_id, 'state': state, 'message': message}

    async def batch_review_action(self, profile_id, action, job_ids, *, snapshot=None):
        if action not in ('reprocess', 'remove'):
            raise ValueError('不支持的批量操作')
        unique_ids = list(dict.fromkeys(int(i) for i in job_ids if int(i) > 0))
        if not unique_ids:
            raise ValueError('请先勾选需要处理的记录')
        if len(unique_ids) > 200:
            raise ValueError('单次最多批量处理 200 条记录')
        config = self._review_config(profile_id, action)

        native_recycle = self.native_recycle(config['source'])
        if snapshot and (snapshot.source, snapshot.retired, snapshot.native_recycle) != (
                config['source'], config['retired'], native_recycle):
            raise ValueError('方案目录或回收方式已改变，请刷新后重新确认')
        placeholders = ','.join('?' for _ in unique_ids)
        rows = self.store.rows(
            f"SELECT * FROM organizer_files WHERE profile_id=? AND id IN ({placeholders})",
            (profile_id, *unique_ids),
        )
        actionable_rows = [r for r in rows if self.can_review_action(r)
                           and (snapshot is None or snapshot.expected.get(r['id']) == r['updated'])]
        if not actionable_rows:
            return {'queued': 0, 'recycled': 0, 'discarded': 0, 'message': '勾选的记录已处理或状态已变化'}

        now = time.time()
        if action == 'reprocess':
            ids = [r['id'] for r in actionable_rows]
            ph = ','.join('?' for _ in ids)
            with self.store.db:
                self.store.db.execute('BEGIN IMMEDIATE')
                changed = self.store.db.execute(
                    f"""UPDATE organizer_files
                        SET state='waiting',plan='',destination='',cursor=0,retry_count=0,retry_at=0,
                            message='已批量加入重新入库队列',review_action='reprocess',updated=?
                        WHERE profile_id=? AND id IN ({ph}) AND {REVIEW_ACTIONABLE_SQL}""",
                    (now, profile_id, *ids, RETIRE_CONFLICT_ERROR),
                ).rowcount
                if changed:
                    self.store.db.execute('UPDATE organizer_trigger_state SET maintenance_at=0 WHERE profile_id=?', (profile_id,))
                    scheduled = self.automatic_ready(profile_id, config)
                else:
                    scheduled = False
            if changed:
                self._drop_active_run_results(profile_id, ids)
                self.wake.set()
            msg = f'已将选中的 {changed} 条记录加入重新整理队列' + ('' if scheduled else '，继续整理后执行')
            return {'queued': changed, 'recycled': 0, 'discarded': 0, 'message': msg}

        # Batch remove: group by parent folder so we minimize CD2 children calls
        active = self.active_run
        rate = active.request_rate if active and active.profile_id == profile_id else self.request_rate(profile_id, config)
        dir_cache: dict[str, list | None] = {}
        source_root = None
        async with self.scan_drive(config, None, request_rate=rate) as drive:
            with cd2_read_lane('status'):
                source_root = await self.require_folder(drive, config['source'], False)
                for row in actionable_rows:
                    path = row['source']
                    if not path.startswith(config['source'] + '/'):
                        continue
                    parent_dir = dirname(path)
                    if parent_dir not in dir_cache:
                        try:
                            dir_cache[parent_dir] = await drive.children(parent_dir, refresh=True)
                        except DriveError as error:
                            dir_cache[parent_dir] = [] if error.grpc_code == 'NOT_FOUND' else None

        scope = organizer_scope(config, source_root, profile_id)
        recycled = 0
        discarded = 0
        processed_ids = []
        with self.store.db:
            self.store.db.execute('BEGIN IMMEDIATE')
            current = self._review_config(profile_id, action)
            if (checkpoint_settings(current) != checkpoint_settings(config)
                    or self.native_recycle(current['source']) != native_recycle):
                raise ValueError('方案目录或回收方式已改变，请刷新后重新确认')
            for row in actionable_rows:
                path = row['source']
                entries = dir_cache.get(dirname(path))
                if entries is None or not path.startswith(config['source'] + '/'):
                    continue
                try:
                    entry = find_exact(entries, basename(path))
                except Review:
                    # A conflicting name must not cancel the rest of the page.
                    continue
                exists = bool(
                    entry and video(entry) and not entry.read_only
                    and entry.id == row['file_id'] and entry.size == row['size']
                    and (not row['modified'] or entry.modified == row['modified'])
                )
                if exists:
                    if config.get('guangya_native') and row['scope'] != scope:
                        continue
                    try:
                        self.review_file(row['id'], profile_id, row['updated'])
                    except ValueError:
                        continue
                    if self._reserve_review_identity(profile_id, row['id'], scope, entry):
                        continue
                    destination = self.retirement_target(config, path)
                    native = self.native_recycle(path)
                    move = {'source': path, 'destination': destination}
                    plan = json.dumps({
                        'destination': destination, 'manual_remove': True,
                        **({'native_retirement': drive.policy['seal']} if config.get('guangya_native') else {}),
                        'message': '人工批量移入光鸭原生回收站' if native else '人工批量移入淘汰目录',
                        'settings': {k: config[k] for k in PLAN_SETTINGS}, 'retired': [move],
                        'steps': [{**move, 'mode': 'recycle' if native else 'move', 'entry': asdict(entry), 'retire': True}],
                    }, ensure_ascii=False)
                    msg_item = '已加入光鸭原生回收队列' if native else '已加入移入淘汰目录队列'
                    changed = self.store.db.execute(
                        """UPDATE organizer_files SET scope=?,modified=?,state='planned',plan=?,destination=?,
                           cursor=0,retry_count=0,retry_at=0,message=?,review_action='remove',updated=?
                           WHERE id=? AND profile_id=? AND updated=? AND """ + REVIEW_ACTIONABLE_SQL,
                        (scope, entry.modified, plan, destination, msg_item, now, row['id'], profile_id, row['updated'], RETIRE_CONFLICT_ERROR),
                    ).rowcount
                    if not changed:
                        continue
                    recycled += 1
                    processed_ids.append(row['id'])
                elif entry is None:
                    changed = self.store.db.execute(
                        """UPDATE organizer_files SET state='skipped',plan='',destination='',cursor=0,
                           retry_count=0,retry_at=0,message='源文件已不存在或已移动，已直接丢弃任务',
                           review_action='remove',updated=?
                           WHERE id=? AND profile_id=? AND updated=? AND """ + REVIEW_ACTIONABLE_SQL,
                        (now, row['id'], profile_id, row['updated'], RETIRE_CONFLICT_ERROR),
                    ).rowcount
                    if not changed:
                        continue
                    discarded += 1
                    processed_ids.append(row['id'])
            if recycled:
                self.store.db.execute('UPDATE organizer_trigger_state SET maintenance_at=0 WHERE profile_id=?', (profile_id,))
                self.automatic_ready(profile_id, config)
        if processed_ids:
            self._drop_active_run_results(profile_id, processed_ids)
        if recycled:
            self.wake.set()
        parts = []
        if recycled:
            parts.append(f'{recycled} 个源文件已加入回收队列')
        if discarded:
            parts.append(f'{discarded} 个缺失源文件的任务已直接丢弃')
        return {'queued': 0, 'recycled': recycled, 'discarded': discarded, 'message': '，'.join(parts) or '未处理任何记录'}

    def automatic_ready(self, profile_id, config):
        return (automatic(config) and (not config['full_scan'] or self.profile(profile_id)['next_scan'] is not None)
                and not self.store.rows('SELECT 1 FROM organizer_scan_checkpoints WHERE profile_id=? AND paused=1',
                                        (profile_id,)))

    def start(self, profile_id, trigger='manual', *, fresh=False, batch=None):
        config = self.config(profile_id)
        if config.get('mode') == 'external':
            raise ValueError('当前方案为 MoviePilot V3 外部整理模式，由 MoviePilot 执行整理')
        if not config['enabled']:
            raise ValueError('请先启用这条整理配置')
        with self.store.db:
            self.store.db.execute('BEGIN IMMEDIATE')
            if self.store.rows("""SELECT 1 FROM organizer_runs WHERE profile_id=?
                AND state IN ('queued','running','stopping')""", (profile_id,)):
                raise ValueError('这条配置已在排队或运行')
            checkpoints = self.store.rows('SELECT run_id,paused,payload FROM organizer_scan_checkpoints WHERE profile_id=?', (profile_id,))
            checkpoint = checkpoints[0] if checkpoints else None
            if checkpoint and checkpoint['paused'] and trigger != 'manual':
                raise ValueError('这条配置已暂停，等待手动继续')
            if checkpoint and not fresh:
                if json.loads(checkpoint['payload'])['config'] != checkpoint_settings(config):
                    raise CheckpointChanged('整理目录或连接已变更，请使用全新整理')
                run_id = checkpoint['run_id']
                self.store.db.execute("""UPDATE organizer_runs SET state='queued',trigger=CASE WHEN id IN
                    (SELECT run_id FROM organizer_batches) THEN trigger ELSE ? END,finished=NULL,message='等待继续整理'
                    WHERE id=?""", (trigger, run_id))
            else:
                self.store.db.execute('DELETE FROM organizer_scan_checkpoints WHERE profile_id=?', (profile_id,))
                self.store.db.execute('DELETE FROM organizer_batches WHERE profile_id=?', (profile_id,))
                run_id = self.store.db.execute("""INSERT INTO organizer_runs(profile_id,trigger,state,created,message)
                    VALUES (?,?,'queued',?,'等待整理')""", (profile_id, trigger, time.time())).lastrowid
                if batch is not None:
                    self.triggers.claim(profile_id, run_id, batch)
        self.wake.set()
        return run_id

    def stop(self, profile_id, *, pause=False, queued_run_id=None):
        config = self.config(profile_id)
        run = self.active_run if self.active_run and self.active_run.profile_id == profile_id else None
        if pause and run is None:
            raise ValueError('当前方案没有正在运行的整理')
        if run and pause:
            run.pausing = True
        now = time.time()
        with self.store.db:
            checkpoints = self.store.rows('SELECT run_id,paused FROM organizer_scan_checkpoints WHERE profile_id=?', (profile_id,))
            held = bool(pause or (run and run.pausing) or (checkpoints and checkpoints[0]['paused']))
            cancelled = self.store.db.execute("""UPDATE organizer_runs SET state='stopped',finished=?,message='排队时已停止'
                WHERE profile_id=? AND state='queued' AND (? IS NULL OR id=?)""",
                (now, profile_id, queued_run_id, queued_run_id))
            if queued_run_id is not None and not cancelled.rowcount:
                raise ValueError('排队任务已变化，请刷新后查看')
            if cancelled.rowcount:
                self.triggers.cancel_queued(profile_id, now)
            self.store.db.execute('UPDATE organizer_profiles SET next_scan=? WHERE id=?',
                                  (now + config['minutes'] * 60 if automatic(config) and
                                   config['full_scan'] and not held else None, profile_id))
            if run:
                run.stop.set()
                self.store.db.execute("UPDATE organizer_runs SET state='stopping',message=? WHERE id=?",
                                      ('正在保存扫描断点' if run.pausing else '正在等待当前步骤结束', run.id))
        self.wake.set()

    def live_status(self, profiles=None):
        profiles = profiles if profiles is not None else self.profiles()
        by_id = {p['id']: p for p in profiles}
        run = self.active_run
        running = run.status(by_id.get(run.profile_id, {})) if run is not None else None
        if running and running.get('pipeline') and self.directory_clear and self.native_recycle(running['source']):
            cloud = self.directory_clear.cloud
            running['pipeline']['native_qps'] = cloud.native_qps()
            running['pipeline']['native_rates'] = cloud.native_rates()
            running['pipeline']['archive_reuse_totals'] = dict(self.directory_guard.archive_hints.totals)
        queued_rows = self.store.rows(
            "SELECT id, profile_id, started, message FROM organizer_runs WHERE state='queued' ORDER BY id"
        )
        queued = [{
            'run_id': row['id'],
            'profile_id': row['profile_id'],
            'profile_name': by_id.get(row['profile_id'], {}).get('name', f'方案 #{row["profile_id"]}'),
            'started': row['started'],
            'message': row['message'] or '排队等待执行',
        } for row in queued_rows]
        resumable = self.store.rows('''SELECT c.profile_id,c.run_id,c.scanned,c.processed,c.updated,
            r.message FROM organizer_scan_checkpoints c JOIN organizer_runs r ON r.id=c.run_id
            WHERE r.state IN ('paused','interrupted','failed','stopped') ORDER BY c.updated DESC''')
        return {'running': running, 'queued': queued, 'resumable': resumable, 'guangya': guangya_status()}

    def note(self, run, message, level='info'):
        run.push_event(level, message)
        self.store.execute('INSERT INTO organizer_events(run_id,created,level,message) VALUES (?,?,?,?)',
                           (run.id, time.time(), level, message))

    def log_result(self, run, job_id):
        if run is None:
            return
        item = self.store.rows('SELECT id,file_id,source,destination,state,message,plan FROM organizer_files WHERE id=?', (job_id,))[0]
        run.files.track(item)
        state = item['state']
        if state == 'done' and run.results.get(job_id) != state:
            run.progress.metrics['archived'] += 1
        if state == 'retired' and run.results.get(job_id) != state:
            if json.loads(item['plan'] or '{}').get('wash_rejection') == 'duplicate_sha1':
                run.duplicate_retired += 1
        run.results[job_id] = state
        if state == 'done':
            self.note(run, f'已整理 {item["source"]} → {item["destination"]}')
        elif state == 'retired':
            self.note(run, f'已淘汰 {item["source"]} → {item["destination"]} · {item["message"]}')
        else:
            message = item['message'] or '等待下次扫描'
            plan = json.loads(item['plan'] or '{}')
            if plan.get('wash_rejection') and message != plan['message']:
                message = f'{plan["message"]} · {message}'
            self.note(run, f'{item["source"]} · {message}', 'warning')

    def logs(self, profile_id, page, run_id, event_page):
        self.profile(profile_id)
        runs = self.store.rows('SELECT * FROM organizer_runs WHERE profile_id=? ORDER BY id DESC LIMIT 20 OFFSET ?',
                               (profile_id, (page - 1) * 20))
        total = self.store.rows('SELECT COUNT(*) AS n FROM organizer_runs WHERE profile_id=?', (profile_id,))[0]['n']
        picked = runs[:1] if run_id is None else self.store.rows(
            'SELECT * FROM organizer_runs WHERE profile_id=? AND id=?', (profile_id, run_id))
        if run_id is not None and not picked:
            raise ValueError('这条整理日志不属于当前配置')
        events, event_total = [], 0
        if picked:
            run_id = picked[0]['id']
            events = self.store.rows('SELECT * FROM organizer_events WHERE run_id=? ORDER BY id DESC LIMIT 30 OFFSET ?',
                                     (run_id, (event_page - 1) * 30))
            event_total = self.store.rows('SELECT COUNT(*) AS n FROM organizer_events WHERE run_id=?', (run_id,))[0]['n']
        return {'runs': runs, 'total': total, 'run': picked[0] if picked else None, 'events': events, 'event_total': event_total}

    async def execute_run(self, record):
        run = ScanRun(record['id'], record['profile_id'])
        attempt_started = time.time()
        self.active_run = run
        self.store.execute("UPDATE organizer_runs SET state='running',started=COALESCE(started,?),message='' WHERE id=?",
                           (attempt_started, run.id))
        state, message = 'done', ''
        directory_retry = False
        try:
            config = self.config(run.profile_id)
            checkpoint = self.store.rows('SELECT payload FROM organizer_scan_checkpoints WHERE run_id=?', (run.id,))
            run.batch = self.triggers.load_batch(run.id, run.profile_id,
                                                 waited_for_transfer=not checkpoint and record.get('message') == WAITING_CLOUD)
            if checkpoint:
                legacy_progress = run.restore(checkpoint[0]['payload'])
                if run.resume_config != checkpoint_settings(config):
                    raise CheckpointChanged('整理目录或连接已变更，请使用全新整理')
                # Old checkpoints have task IDs and pending entries, but no record
                # of the videos skipped before task creation. Never invent those.
                if legacy_progress and run.results:
                    for row in self.store.rows("""SELECT id,file_id,source,state,
                            CASE WHEN json_valid(plan) THEN json_extract(plan,'$.receipt_hold') END held
                        FROM organizer_files WHERE profile_id=? AND id IN (SELECT value FROM json_each(?))""",
                            (run.profile_id, json.dumps(list(run.results)))):
                        if row['state'] == 'uncertain' and row['held']:
                            run.files.frozen.add(row['id'])
                        else:
                            run.files.track(row)
                pending_ids = [rid for rid, st in run.results.items() if st == 'uncertain']
                if pending_ids:
                    for row in self.store.rows('''SELECT id,file_id,source,state FROM organizer_files WHERE profile_id=?
                            AND id IN (SELECT value FROM json_each(?)) AND state IN ('retired','review')''',
                            (run.profile_id, json.dumps(pending_ids))):
                        if row['id'] in run.files.frozen:
                            run.files.track(row)
                        run.results[row['id']] = row['state']
                # Reconcile restored review counters with live DB state (e.g. after batch retry-all).
                restored_review = [rid for rid, st in run.results.items() if st == 'review']
                if restored_review:
                    still_review = {
                        r['id'] for r in self.store.rows(
                            "SELECT id FROM organizer_files WHERE profile_id=? AND state='review'", (run.profile_id,)
                        )
                    }
                    for rid in restored_review:
                        if rid not in still_review:
                            run.results.pop(rid, None)
            else:
                run.resume_config = checkpoint_settings(config)
            guangya = config['source'].startswith(self.guangya_mount() + '/')
            label = TRIGGER_LABELS.get(record['trigger'], '整理')
            self.note(run, '从已保存的断点继续整理' if run.resumed else
                      (f'{label} · 定向核对 {len(run.batch)} 个路径' if run.batch else
                       '复核到期记录' if run.batch is not None else f'{label} · 开始扫描'))
            with measuring(run.progress.metrics):
                await self.scan(profile_id=run.profile_id, run=run,
                                finish_stability=record['trigger'] == 'manual' or guangya or run.batch is not None)
            run.check()
            counts = run.files.summary(run.results)
            pending = counts['review'] + counts['pending']
            frozen = counts['frozen']
            message = f'已整理 {counts["done"]} 个'
            if counts['retired']:
                message += f' · 已淘汰 {counts["retired"]} 个'
            if counts['skipped']:
                message += f' · 已跳过 {counts["skipped"]} 个'
            message += f' · 待处理 {pending} 个'
            if frozen:
                message += f' · 历史冻结回执 {frozen} 条'
            if run.index_counts['identity_pending'] or run.index_counts['queued_children']:
                message += (f' · 待核验视频 {run.index_counts["identity_pending"]} 个'
                            f' · 子目录排队 {run.index_counts["queued_children"]} 个')
            if run.deferred_entries or (run.cursor and run.cursor.pending):
                raise IncompleteDirectory(f'保留 {len(run.cursor.pending) if run.cursor else 0} 个目录、'
                                          f'{len(run.deferred_entries)} 个文件')
        except ScanStopped:
            state, message = ('paused', '已保存断点，可继续上次整理') if run.pausing else (
                'stopped', '已停止，本次未完成的文件留待下次运行核对')
        except asyncio.CancelledError:
            state = 'paused' if run.pausing else 'interrupted'
            message = '服务正在停止，保存扫描断点和未完成操作'
            raise
        except CheckpointChanged as error:
            state, message = 'paused', str(error)
        except TransferPending:
            # Keep even a manual run with scheduled scans disabled runnable.
            # ready_run will admit it only after the worker has settled the job.
            state, message = 'queued', WAITING_CLOUD
        except IncompleteDirectory as error:
            directory_retry = True
            provider = '光鸭原生' if self.config(run.profile_id).get('guangya_native') else 'CD2'
            state, message = 'interrupted', f'{provider} 目录保护 · {error}，已保存断点，{HOLD_SECONDS // 60} 分钟后复查'
        except TMDBUnavailable as error:
            attempts = len(TMDB.ORGANIZER_RETRY_DELAYS) + 1
            state, message = 'paused', f'{error}，连续 {attempts} 次失败，已暂停并保存断点'
        except (ValueError, Review, DriveError, LookupError) as error:
            state, message = 'failed', str(error)
        except Exception:
            state, message = 'failed', '整理任务发生内部异常'
            logger.exception('Organizer scan failed')
        finally:
            try:
                config = self.config(run.profile_id)
                with self.store.db:
                    now = time.time()
                    recover = state == 'interrupted' and config['source'].startswith(self.guangya_mount() + '/') and not run.stop.is_set()
                    due = now if recover else now + config['minutes'] * 60
                    if run.batch is not None:
                        deadline = self.profile(run.profile_id)['next_scan']
                        if deadline is not None:
                            due = deadline
                        self.triggers.finish(run, state, now)
                    if directory_retry:
                        if run.batch is None:
                            due = now + HOLD_SECONDS
                        self.store.db.execute('UPDATE organizer_trigger_state SET retry_at=? WHERE profile_id=?',
                                              (now + HOLD_SECONDS, run.profile_id))
                    elif state == 'done' and run.turns and run.resumed:
                        # A completed full checkpoint supersedes its old directory
                        # hold. Per-path retry deadlines remain in force.
                        self.store.db.execute('''UPDATE organizer_trigger_state SET retry_at=0
                            WHERE profile_id=? AND scope=? AND retry_at=?''',
                            (run.profile_id, run.scan_identity[0], run.turns.initial_retry))
                    has_work = (run.cursor is not None or run.pending_entries or run.deferred_entries
                                or run.pending_empty_folders or run.stability_due)
                    if (state in ('paused', 'interrupted', 'queued') or (state == 'failed' and has_work)) and run.resume_config:
                        self.save_checkpoint(run, state == 'paused', now)
                    else:
                        self.store.db.execute('DELETE FROM organizer_scan_checkpoints WHERE profile_id=?', (run.profile_id,))
                        self.store.db.execute('DELETE FROM organizer_batches WHERE run_id=?', (run.id,))
                    self.store.db.execute('UPDATE organizer_runs SET state=?,finished=?,message=? WHERE id=?',
                                          (state, None if state == 'queued' else now, message, run.id))
                    if run.scan_identity and config['organizer_strategy'] == 'local_index':
                        self.store.db.execute("""UPDATE organizer_trigger_state SET local_progress=?
                            WHERE profile_id=? AND scope=? AND CASE WHEN json_valid(local_progress)
                                THEN json_extract(local_progress,'$.run_id')=? END""",
                            (json.dumps(run.local_progress()), run.profile_id, run.scan_identity[0], run.id))
                    self.store.db.execute('UPDATE organizer_profiles SET next_scan=? WHERE id=?',
                                          (due if automatic(config) and config['full_scan']
                                           and state != 'paused' else None, run.profile_id))
                    self.store.db.execute('INSERT INTO organizer_events(run_id,created,level,message) VALUES (?,?,?,?)',
                                          (run.id, now, 'error' if state == 'failed' else 'info', message))
            finally:
                self.active_run = None

    def ready_run(self):
        mount = self.guangya_mount()
        for row in self.store.rows("SELECT * FROM organizer_runs WHERE state='queued' ORDER BY id"):
            config = self.config(row['profile_id'])
            source = config['source']
            if (not config['enabled'] or not source.startswith(mount + '/')
                    or not self.cloud_busy(source[len(mount):])):
                return row
            if row['message'] != WAITING_CLOUD:
                with self.store.db:
                    self.store.db.execute('UPDATE organizer_runs SET message=? WHERE id=?', (WAITING_CLOUD, row['id']))
                    self.store.db.execute('INSERT INTO organizer_events(run_id,created,level,message) VALUES (?,?,?,?)',
                                          (row['id'], time.time(), 'info', f'{source} · {WAITING_CLOUD}'))
        return None

    def schedule_due(self, now):
        profiles = self.store.rows("""SELECT p.*, c.run_id AS checkpoint, b.run_id AS batch,
                r.trigger, r.finished, s.retry_at FROM organizer_profiles p
            LEFT JOIN organizer_scan_checkpoints c ON c.profile_id=p.id
            LEFT JOIN organizer_batches b ON b.run_id=c.run_id
            LEFT JOIN organizer_runs r ON r.id=c.run_id
            LEFT JOIN organizer_trigger_state s ON s.profile_id=p.id
            WHERE coalesce(c.paused,0)=0 AND NOT EXISTS (
                SELECT 1 FROM organizer_runs a WHERE a.profile_id=p.id AND a.state IN ('queued','running','stopping'))
            ORDER BY p.next_scan IS NULL,p.next_scan,p.id""")
        for profile in profiles:
            pid = profile['id']
            config = self.profile_config(profile)
            full = profile['next_scan'] is not None and profile['next_scan'] <= now
            if not automatic(config) or not config['full_scan']:
                if full:
                    self.store.execute('UPDATE organizer_profiles SET next_scan=NULL WHERE id=?', (pid,))
                if not automatic(config):
                    continue
                full = False
            if profile['batch']:
                if (profile['retry_at'] or 0) > now:
                    continue
                trigger, batch = profile['trigger'], None
            elif full:
                trigger, batch = 'scheduled', None
                if (not profile['checkpoint'] and config['organizer_strategy'] == 'local_index'
                        and self.native_recycle(config['source'])):
                    pending = self.triggers.due(pid, config, now)
                    if pending and pending[0] == 'transfer' and not pending[1][0]['attempts']:
                        # Incremental completion retains next_scan, so the full scan stays due.
                        trigger, batch = pending
            else:
                if not self.automatic_ready(pid, config):
                    continue
                if profile['checkpoint'] and (config['full_scan'] or now < (profile['finished'] or 0) + 60):
                    continue
                pending = self.triggers.due(pid, config, now)
                if pending is None:
                    continue
                # Keep the existing cursor when an interrupted manual run owns
                # it. New events remain queued until that run has converged.
                trigger, batch = (profile['trigger'], None) if profile['checkpoint'] else pending
            try:
                self.start(pid, trigger, batch=batch)
            except CheckpointChanged:
                self.start(pid, 'scheduled', fresh=True)
            return True
        return False

    async def run(self):
        supervisor = asyncio.create_task(self.triggers.supervise())
        try:
            await self.run_scheduler()
        finally:
            supervisor.cancel()
            await asyncio.gather(supervisor, return_exceptions=True)

    async def run_scheduler(self):
        while True:
            self.wake.clear()
            self.triggers.next_merge = None
            now = time.time()
            if not self.lock.locked():
                queued = self.ready_run()
                if queued:
                    await self.execute_run(queued)
                    continue
                if self.schedule_due(now):
                    continue
                if now >= self.next_sync:
                    self.next_sync = now + 5
                    profiles = self.store.rows('SELECT id,settings FROM organizer_profiles')
                    if any((cfg := self.profile_config(p))['auto_sync'] and self.automatic_ready(p['id'], cfg)
                           for p in profiles):
                        last = self.store.get('organizer_remote_rules', {}).get('at', 0)
                        self.next_sync = max(last + SYNC_INTERVAL, now + 300)
                        try:
                            if now >= last + SYNC_INTERVAL:
                                await self.sync_rules()
                        except ValueError as error:
                            logger.warning('Organizer rule sync: %s', error)
            try:
                deadline = self.triggers.next_merge
                timeout = 5 if deadline is None else max(0.01, min(5, deadline - time.time()))
                await asyncio.wait_for(self.wake.wait(), timeout=timeout)
            except TimeoutError:
                pass

    def request_rate(self, profile_id, config):
        if profile_id not in self.request_rates:
            self.request_rates[profile_id] = CD2RequestRate(config['cd2_request_qps'])
        rate = self.request_rates[profile_id]
        update_cd2_request_qps(rate, config['cd2_request_qps'])
        return rate

    @asynccontextmanager
    async def scan_drive(self, config, run, *, request_rate=None, meter=None):
        meter = meter or run
        async with AsyncExitStack() as stack:
            if config.get('guangya_native'):
                raw_drive = await NativeDrive.open(self.directory_guard, config, run)
            else:
                raw_drive = await stack.enter_async_context(self.drive(config['cd2_url'], config['cd2_token']))
            before = getattr(raw_drive, 'directory_bytes', 0)
            rate = request_rate or CD2RequestRate(config['cd2_request_qps'])
            if meter:
                meter.drive = raw_drive
                meter.request_rate = rate
            with cd2_request_rate(rate):
                try:
                    yield raw_drive
                finally:
                    if meter:
                        if isinstance(raw_drive, CD2):
                            meter.directory_metrics += raw_drive.directory_metrics()
                        meter.drive = None
                        meter.request_rate = None
                        received = getattr(raw_drive, 'directory_bytes', 0) - before
                        self.store.execute('''UPDATE organizer_runs SET cd2_metadata_bytes=COALESCE(cd2_metadata_bytes,0)+?
                                           WHERE id=?''', (received, meter.id))

    async def scan(self, preview=False, profile_id=1, run=None, only_paths=None, *, finish_stability=False):
        if self.lock.locked():
            raise ValueError('已有一次整理扫描正在进行')
        async with self.lock:
            while True:
                result = await self._scan_once(preview, profile_id, run, only_paths, finish_stability)
                if not run or not run.turns or not run.turns.requested:
                    return result
                processed = await self._transfer_turn(run)
                run.continuing = True
                run.turns.resume(processed)

    def save_checkpoint(self, run, paused, now):
        self.store.db.execute('''INSERT OR REPLACE INTO organizer_scan_checkpoints
            (profile_id,run_id,payload,scanned,processed,paused,updated) VALUES (?,?,?,?,?,?,?)''',
            (run.profile_id, run.id, run.checkpoint(), run.scanned, run.processed, paused, now))

    async def _transfer_turn(self, run):
        # All directory owners have finished. The job and the scan retain separate
        # durable recovery points: a transfer revision and the original DFS cursor.
        turns = run.turns
        run.check()
        with self.store.db:
            self.save_checkpoint(run, False, time.time())
        self.note(run, '全量整理已保存断点，优先处理转存')
        run.index_counts['transfer_turns'] += 1
        if turns.job:
            run.root_hints.clear()
        await turns.transfer()
        run.check()
        if not turns.enabled():
            return False
        batch = turns.batch(time.time())
        if not batch:
            return False
        child = ScanRun(run.id, run.profile_id, stop=run.stop, batch=batch,
                        transfer_slice=TransferSlice(run.pending_entries, run.cursor),
                        scan_identity=run.scan_identity, resume_config=run.resume_config,
                        recovery_ids=run.recovery_ids, continuing=True,
                        progress=run.progress, results=run.results, recent=run.recent, files=run.files,
                        index_counts=run.index_counts, archive_holds=run.archive_holds, root_hints=run.root_hints,
                        series_identities=run.series_identities)
        resumed = resume_slice(child, run.transfer_resume)
        if resumed and run.transfer_recognition:
            child.recognition = run.transfer_recognition
        self.note(run, f'转存插队 · {"继续核对" if resumed else "定向核对"} {len(batch)} 条路径')
        try:
            await self._scan_once(False, run.profile_id, child, None, True)
        finally:
            run.scanned += child.scanned
            run.processed += child.processed
            run.replanned += child.replanned
            run.history_skipped += child.history_skipped
            run.duplicate_skipped += child.duplicate_skipped
            run.duplicate_retired += child.duplicate_retired
            run.history_seconds += child.history_seconds
        run.check()
        if child.transfer_slice.yielded:
            run.index_counts['transfer_yields'] += 1
            run.transfer_resume = save_slice(child)
            run.transfer_recognition = child.recognition if run.transfer_resume else None
            with self.store.db:
                now = time.time()
                turns.defer(child, now)
                self.save_checkpoint(run, False, now)
            self.note(run, '转存插队已到时限，保留未确认的路径，继续全量整理')
            return True
        if (not turns.enabled() or child.deferred_entries or child.pending_entries
                or child.unstable or (child.cursor and child.cursor.pending)):
            return True
        with self.store.db:
            now = time.time()
            if resumed:
                run.transfer_resume = None
                run.transfer_recognition = None
            acknowledged = self.triggers.acknowledge(child, now)
            run.index_counts['transfer_acknowledged'] += acknowledged
            self.save_checkpoint(run, False, now)
        self.note(run, f'转存插队 · 确认 {acknowledged} 条路径，继续全量整理')
        return True

    async def _scan_once(self, preview, profile_id, run, only_paths, finish_stability):
        if run:
            run.check()
        config = self.config(profile_id)
        if run and run.resume_config and checkpoint_settings(config) != run.resume_config:
            raise CheckpointChanged('整理目录或连接已变更，请使用全新整理')
        config.update(self.recognition_update(config, {}))
        config = self.validate(config)
        mode = config.get('mode', 'builtin')
        if mode == 'external':
            raise ValueError('当前方案为 MoviePilot V3 外部整理模式，由 MoviePilot 执行整理')
        required = ('cd2_url', 'cd2_token', 'source', 'archive') if mode == 'mp_wash' else ('cd2_url', 'cd2_token', 'source', 'archive', 'tmdb_token')
        if config['guangya_native']:
            required = ('source', 'archive', 'tmdb_token')
        if not all(config[k] for k in required):
            raise ValueError('请先保存 CD2 和整理目录配置' if mode == 'mp_wash' else '请先保存 CD2、TMDB 和整理目录配置')
        if not preview and not config['enabled']:
            if run:
                raise ScanStopped
            return []
        rules = self.rules(config)
        if mode == 'builtin' and config['naming'] not in rules.naming:
            raise ValueError('请先同步 MediaTidy 规则并选择命名规则')
        lookup = None if mode == 'mp_wash' else TMDB(
            self.http, config, rules, store=self.store, profile_id=profile_id,
            run_id=run.id if run else None, preview=preview, pool=self.tmdb_pool,
            cached_duration=self.cached_duration,
            on_retry=(lambda message: self.note(run, message, 'warning')) if run else None)
        # A priority slice owns only its cursor. Keep QPS, bytes and live status
        # on the full run, including during the slice.
        meter = self.active_run if run and self.active_run and run.id == self.active_run.id else run
        if meter and meter.turns and not meter.turns.same_account():
            raise CheckpointChanged('光鸭账号或挂载已变化，已保存断点，请核对后继续')
        async with self.scan_drive(config, run, meter=meter,
                                   request_rate=self.request_rate(profile_id, config)) as read_drive:
            # Keep archive snapshots on the writer side when directory reads overlap a move.
            drive = CachedDrive(read_drive)
            provider = '光鸭原生' if config['guangya_native'] else 'CD2'
            if run:
                run.set_stage('scanning', f'正在核对 {provider} 源目录：{config["source"]}')
            source_check = self.require_folder(drive, config['source'], preview)
            source = await (run.wait_interruptible(source_check) if run else source_check)
            if run:
                run.set_stage('scanning', f'正在核对 {provider} 归档目录：{config["archive"]}')
            archive_check = self.require_folder(drive, config['archive'], preview)
            archive = await (run.wait_interruptible(archive_check) if run else archive_check)
            if source.account and archive.account and source.account != archive.account:
                raise ValueError('待整理和归档目录对应不同的 CD2 账号')
            scope = organizer_scope(config, source, profile_id)
            if preview:
                return await self.preview_scan(drive, source, lookup, rules, config, scope)
            if run:
                scan_identity = [scope, archive.id, archive.account]
                if run.scan_identity is not None and run.scan_identity != scan_identity:
                    raise CheckpointChanged('源目录或归档目录身份已变化，请使用全新整理')
                run.scan_identity = scan_identity
                if lookup:
                    lookup.series_identities = run.series_identities.bind(
                        (profile_id, *scan_identity, self.recognition_version(), rules), run.index_counts)
                if isinstance(read_drive, NativeDrive):
                    drive.directories = read_drive
                elif (isinstance(read_drive, CD2) and self.directory_guard.cloud
                        and source.account and archive.account == source.account
                        and read_drive.uses_guangya(source.path) and read_drive.uses_guangya(archive.path)
                        and self.store.get('cloud_cache_owner', '')):
                    drive.directories = OrganizerDirectories(
                        read_drive, self.directory_guard, source, archive, run, lambda msg: self.note(run, msg))
                if (drive.directories and not run.turns and run.batch is None and not only_paths
                        and run is self.active_run and config['organizer_strategy'] == 'local_index'
                        and config['transfer_trigger']):
                    run.turns = TransferTurns(self, run, config)
                if ((run.resumed or run.continuing) and (run.pending_entries or run.cursor)
                        and isinstance(read_drive, CD2) and read_drive.uses_guangya(source.path)):
                    # Prime protection before replaying old paths. A missing
                    # branch of a partial root must stay in the checkpoint.
                    try:
                        reader = drive.directories or read_drive
                        if not (run.continuing and drive.directories and drive.directories.restore_root()):
                            await run.wait_interruptible(reader.children(source.path, refresh=True))
                    except IncompleteDirectory as error:
                        self.note(run, str(error), 'warning')
                progress = json.dumps(meter.local_progress()) if config['organizer_strategy'] == 'local_index' else ''
                self.store.execute("""INSERT INTO organizer_trigger_state(profile_id,scope,local_progress) VALUES (?,?,?)
                    ON CONFLICT(profile_id) DO UPDATE SET scope=excluded.scope,local_progress=excluded.local_progress""",
                    (profile_id, scope, progress))
            self.store.execute("""UPDATE organizer_files SET state='review',plan='',destination='',message=?,updated=?
                WHERE profile_id=? AND scope<>? AND cursor=0 AND (
                    (review_action='remove' AND state='planned') OR (review_action='reprocess' AND state='waiting')
                )""", ('方案或源目录已变化，请重新确认操作', time.time(), profile_id, scope))
            context = ScanContext(
                read_drive=read_drive, write_drive=drive, source=source, lookup=lookup, rules=rules,
                config=config, scope=scope, state=run if run is not None else ScanRun(0, profile_id),
            )
            if lookup and lookup.has_ai() and not only_paths and not (run and (run.resumed or run.continuing)):
                self.queue_ai_rechecks(context, initial=True)
            await self.scan_pipeline(context, only_paths=only_paths, finish_stability=finish_stability)
            return []

    async def source_snapshot(self, drive, source, entry, refreshed_parents, *, check_root=False):
        parent = dirname(entry.path)
        if not check_root and parent == source.path and parent not in refreshed_parents:
            return entry
        if parent not in refreshed_parents:
            with cd2_read_lane('status'):
                entries = await drive.children(parent, refresh=True)
            refreshed_parents.clear()
            refreshed_parents[parent] = DirectorySnapshot.of(entries)
        fresh = find_exact(refreshed_parents[parent], entry.name)
        return fresh if fresh and video(fresh) else None

    async def preview_scan(self, drive, source, lookup, rules, config, scope):
        result, refreshed = [], {}
        walker = self.walk(drive, source, concurrency=config['scan_concurrency'])
        async with aclosing(walker):
            async for entry in walker:
                fresh = await self.source_snapshot(drive, source, entry, refreshed)
                if not fresh or not same_video_revision(entry, fresh):
                    continue
                item = {'source': entry.path, 'title': '', 'tmdb': None, 'destination': '', 'retired': []}
                try:
                    with cd2_read_lane('status'):
                        plan = await self.plan(drive, lookup, rules, config, fresh, scope)
                    item.update({key: plan[key] for key in ('title', 'tmdb', 'destination', 'retired')})
                    item.update(state='planned', message=plan['message'])
                    if plan.get('wash_rejection'):
                        item['retire_candidate'] = True
                except (Review, ValueError) as error:
                    item.update(state='review', message=str(error))
                except (DriveError, LookupError) as error:
                    item.update(state='waiting', message=str(error))
                    result.append(item)
                    break
                result.append(item)
                if len(result) == 10:
                    break
        return result

    @detail_work('verify')
    async def verify_entry(self, context: ScanContext, entry, refreshed, *, fresh=False, replay=False):
        drive, source, config = context.read_drive, context.source, context.config
        scope, state, run = context.scope, context.state, context.run
        if entry.id in state.recovery_ids:
            return None
        record = self.discover(scope, entry, state.profile_id)
        if record['state'] in ('done', 'retired') and record['id'] not in state.results:
            checked_at = time.monotonic()
            try:
                returned = await self.returned_to_source(drive, entry, record)
            finally:
                state.history_seconds += time.monotonic() - checked_at
            if returned:
                action = '已淘汰' if record['state'] == 'retired' else '已整理'
                self.store.execute('UPDATE organizer_files SET scope=? WHERE id=?',
                                   (scope + ':completed:' + str(record['id']), record['id']))
                record = self.discover(scope, entry, state.profile_id)
                if run:
                    self.note(run, f'{action}文件重新进入待整理目录 · {entry.path}')
        if config['wash'] and record['state'] == 'review' and not record['plan']:
            reason = record['message']
            if retry_wash_review(reason):
                self.update(record['id'], state='waiting')
                record['state'] = 'waiting'
        if record['state'] != 'waiting':
            state.history_skipped += 1
            if record['id'] in state.results and record['id'] not in state.files.frozen:
                state.files.track(record)
            else:
                state.files.skip(entry)
            return None
        state.files.track(record)
        directory_wait = record['message'].startswith(('归档目录待复核', '源目录待复核'))
        if directory_wait and context.write_drive.directories and config['organizer_strategy'] == 'local_index':
            if record['retry_at'] > time.time() and not record['review_action']:
                return None
        elif record['retry_count']:
            # A real listing supersedes a previous missing-parent error.
            self.store.execute('UPDATE organizer_files SET retry_at=0,retry_count=0 WHERE id=?', (record['id'],))
        settle_wait = config['stable_seconds']
        if settle_wait and time.time() < record['created'] + settle_wait:
            if run:
                state.stability_due[entry.path] = record['created'] + settle_wait
            return None
        checked_at = time.time()
        directories = context.write_drive.directories
        try:
            if directories and not fresh:
                directories.check_source(dirname(entry.path))
            if fresh:
                current = entry
            elif isinstance(directories, NativeDrive):
                with cd2_read_lane('status'):
                    current = await directories.admit(entry, record['created'] + settle_wait if settle_wait else 0)
            else:
                current = await self.source_snapshot(
                    directories or drive, source, entry, refreshed, check_root=replay or bool(settle_wait))
            if current and current.read_only:
                raise IncompleteDirectory('光鸭原生条目尚未通过 CD2 写入身份核对')
        except IncompleteDirectory as error:
            if dirname(entry.path) == source.path and not directories:
                raise
            # Pending entries replay before discovery. Do not retire a waiter
            # or drop the checkpoint just because its parent lost a page.
            isolated = bool(directories and config['organizer_strategy'] == 'local_index')
            self.defer_directory(record, '源目录', error, isolated=isolated)
            if not isolated:
                state.deferred_entries[entry.path] = entry
            self.log_result(run, record['id'])
            return None
        if current is None:
            self.close_missing_waiters(scope, [entry.path], checked_at)
            state.files.missing(entry, record['id'])
            return None
        if current.fingerprint != entry.fingerprint:
            if same_video_revision(entry, current):
                try:
                    self.update(record['id'], modified=current.modified)
                    record['modified'] = current.modified
                except sqlite3.IntegrityError:
                    self.update(record['id'], state='skipped', message='已有更新快照记录')
                    return None
            else:
                fresh_record = self.discover(scope, current, state.profile_id)
                state.files.missing(entry, record['id'])
                state.files.observe(current)
                if run:
                    state.stability_due[current.path] = max(time.time(), fresh_record['created'] + settle_wait)
                return None
        return current, record

    async def scan_pipeline(self, context: ScanContext, *, only_paths, finish_stability):
        read_drive, drive, source = context.read_drive, context.write_drive, context.source
        lookup, rules, config = context.lookup, context.rules, context.config
        scope, state, run = context.scope, context.state, context.run
        profile_id = state.profile_id
        progress = state.progress
        isolate = bool(run and drive.directories and config['organizer_strategy'] == 'local_index')
        # Keep speculative aliases and failed lookups out of the live recognizer.
        preview_lookup = LocalPreview(
            self.http, config, rules, store=self.store, profile_id=profile_id, run_id=state.id,
            preview=True, pool=self.tmdb_pool, cached_duration=self.cached_duration,
        ) if isolate and lookup else None
        protected = (await recover_granted(self, context) if run and run.resumed and not run.continuing
                     and not config.get('guangya_native') else set())
        checks = asyncio.Queue(DISCOVERY_QUEUE_SIZE)
        def season_key(move):
            item = move.identified
            if (not item or config['wash'] or move.record['review_action'] or not item.clues.tmdb
                    or item.clues.kind != 'tv' or not item.clues.season or item.clues.uncertain
                    or not getattr(item, 'relative', '') or not SEASON.fullmatch(basename(item.relative))
                    or not drive.known_directory(config['archive'] + '/' + item.relative)):
                return None
            return item.clues.tmdb, item.clues.season

        moves = MoveQueue(MOVE_QUEUE_SIZE, season_key)
        progress.queues = (checks, moves)
        progress.discovery_done = False
        rate_queue = (guangya_request_queue()
                      if isinstance(read_drive, CD2) and read_drive.uses_guangya(source.path, config['archive']) else None)
        pending = state.pending_entries
        empty_folders = state.pending_empty_folders
        native_empty_folders = self.native_recycle(source.path) and not config.get('guangya_native')
        native_scan = run is not None and isinstance(read_drive, NativeDrive)
        clear_empty = not config.get('guangya_native') and (config['retired'] or native_empty_folders)
        empty_ready = asyncio.Event()
        failures = []
        replay = list(pending.values())
        refreshed = {}
        unfinished = self.store.rows("""SELECT * FROM organizer_files WHERE scope=?
            AND state IN ('planned','moving','uncertain') ORDER BY id""", (scope,)) if not only_paths or state.resumed else []
        now = time.time()
        recovery = []
        # Never-sent plans with a previous directory failure have no receipt
        # to reconcile. Keep them out of the ordered checker and writer queues.
        maintenance = deque()
        damaged = 0
        for row in unfinished:
            if (row['state'] == 'uncertain' and row['id'] not in state.results
                    and saved_object(row['plan']).get('receipt_hold')):
                state.files.frozen.add(row['id'])
            else:
                state.files.track(row)
            # An untouched, previously blocked plan has no outstanding RPC.
            # Keep it for maintenance without delaying transfers or directory slices.
            if row['id'] in protected or saved_object(row['plan']).get('native_recovery'):
                # A native operation must never fall through to a CD2 replay.
                state.results[row['id']] = row['state']
                continue
            if isolate and row['state'] == 'planned' and not row['cursor'] and not row['review_action']:
                # Older checkpoints recorded the CD2 failure without a deadline.
                legacy_hold = not row['retry_count'] and row['message'].startswith('CD2 暂不能确认光鸭目录身份')
                if legacy_hold:
                    with self.store.db:
                        self.defer_recheck(row, 'planned', now)
                if legacy_hold or row['retry_at'] > now or (state.batch and row['retry_count']):
                    state.results[row['id']] = row['state']
                    continue
            if config['organizer_strategy'] == 'local_index':
                plan = local_recovery_plan(row['plan'], row['cursor'], row['state'], row['review_action'])
                if plan is None:
                    damaged += 1
                    state.results[row['id']] = 'uncertain'
                    continue
                held = plan.get('receipt_hold')
                if (isolate and row['state'] == 'planned' and not row['cursor'] and row['retry_count']
                        and not row['review_action'] and not plan.get('batch_move') and not held):
                    maintenance.append(row)
                    state.results[row['id']] = 'planned'
                    continue
            else:
                held = (row['state'] == 'uncertain' and row['retry_at'] <= now
                        and row['plan'] and json.loads(row['plan']).get('receipt_hold'))
            if row['state'] == 'uncertain' and (row['retry_at'] > now or held):
                state.results[row['id']] = 'uncertain'
            else:
                recovery.append(row)
        if damaged and run:
            self.note(run, f'{damaged} 条计划无法核实，已保留原操作，请查看整理计划中的异常', 'warning')
        recovery_counts = Counter(row['source'] for row in recovery)
        recovering = {path: asyncio.Event() for path in recovery_counts}
        # Only untouched manual removals may yield. Finish unknown receipts and
        # partial moves before admitting new writes, including same-path conflicts.
        urgent, removals = deque(), deque()
        manual_entries = set()
        for row in recovery:
            if (row['review_action'] == 'remove' and row['state'] == 'planned' and not row['cursor']
                    and recovery_counts[row['source']] == 1 and json.loads(row['plan'] or '{}').get('manual_remove')):
                removals.append(row)
                manual_entries.add((row['source'], row['file_id'], row['size'], row['modified']))
            else:
                urgent.append(row)
        recovery_done = asyncio.Event()
        video_moves_idle = asyncio.Event()
        writer_progress = asyncio.Event()
        discovery_capacity_changed = asyncio.Event()
        series_moves = {}
        moving_paths = set()
        saved_listing = state.cursor.entries if state.cursor else None
        saved_directory = (dirname(saved_listing[state.cursor.offset].path)
                           if state.cursor and state.cursor.offset < len(saved_listing) else None)

        async def wait_for_discovery_capacity():
            while progress.queue_at_capacity('checking') or progress.queue_at_capacity('moving'):
                discovery_capacity_changed.clear()
                await discovery_capacity_changed.wait()

        async def wait_for_video_moves():
            while not video_moves_idle.is_set():
                await state.wait_interruptible(video_moves_idle.wait())
            state.check()

        async def put_check(item, *, walking=False):
            if walking:
                progress.discovery_blocked = checks.full()
            try:
                await state.wait_interruptible(checks.put(item))
                if rate_queue is not None and progress.queue_at_capacity('checking'):
                    rate_queue.wake()
            finally:
                if walking:
                    progress.discovery_blocked = False

        def can_skip(row):
            if row['state'] in ('done', 'retired'):
                # Other destinations must still be checked for files returned to source.
                return row['destination'] == NATIVE_RECYCLE
            return not (row['state'] == 'review' and config['wash'] and row['no_plan']
                        and retry_wash_review(row['message']))

        index = DirectoryIndex(
            self.store, scope, profile_id, source, state.index_counts, can_skip,
            refresh_new_media=not config['stable_seconds'] and source.path.startswith(self.guangya_mount() + '/'),
        )

        def conflicting(entry, observation):
            if not observation.conflicts_with(entry):
                return False
            # A path-keyed queue would collapse two distinct file IDs.
            # Never replace a pending receipt, manual action or completed history.
            row = self.discover(scope, entry, profile_id, ambiguous=True)
            if row['state'] == 'waiting' and not row['review_action'] and not row['plan']:
                self.update(row['id'], state='review', message=f'存在重名或大小写冲突：{entry.name}')
                self.log_result(run, row['id'])
            elif row['id'] not in state.results or row['id'] in state.files.frozen:
                state.files.skip(entry)
            return True

        last_listing = None
        last_preview = None

        def observe_listing(observation):
            nonlocal last_listing
            if lookup and observation is not last_listing:
                last_listing = observation
                lookup.observe_listing(e for e in observation.listing if video(e) and not observation.conflicts_with(e))

        async def enqueue(entry, observation, *, backlog=False):
            nonlocal last_preview
            state.check()
            state.files.observe(entry)
            if not backlog and not only_paths and not state.cursor.counted:
                state.scanned += 1
                state.cursor.counted = True
            if isolate and entry.read_only:
                if entry.path not in pending and not observation.conflicts_with(entry):
                    if preview_lookup and observation is not last_preview:
                        last_preview = observation
                        preview_lookup.observe_listing(e for e in observation.listing
                                                       if video(e) and not observation.conflicts_with(e))
                    pending[entry.path] = entry
                    await put_check(CheckInput(entry, False, False), walking=not backlog)
                return
            if conflicting(entry, observation):
                return
            if state.transfer_slice and state.transfer_slice.covered(entry):
                # Do not send the full scan's exact queued revision through
                # recognition and write preparation again. New IDs/revisions,
                # ambiguous names and read-only entries still take their own path.
                state.index_counts['transfer_shared'] += 1
                return
            if entry.path not in pending:
                observe_listing(observation)
                if ((entry.path, entry.fingerprint) in observation.skippable
                        and entry.path not in recovering and entry.path not in moving_paths):
                    state.history_skipped += 1
                    state.files.skip(entry)
                    state.index_counts['skipped'] += 1
                    return
                self.discover(scope, entry, profile_id)
                pending[entry.path] = entry
                if backlog:
                    state.backlog_queued += 1
                from_cursor = observation.listing is saved_listing
                fresh = observation.fresh or (state.batch is not None and not state.resumed and not from_cursor)
                if (native_scan and not config['stable_seconds'] and not backlog and not from_cursor):
                    # Native write preparation independently checks the member
                    # against a complete inventory and live provider detail.
                    fresh = True
                await put_check(CheckInput(entry, fresh, dirname(entry.path) == saved_directory), walking=not backlog)

        async def enqueue_empty_folder(folder, folder_id):
            if native_scan:
                if folder_id and folder.startswith(source.path + '/') and folder_id != source.id:
                    empty_folders[folder] = folder_id
                    await state.wait_interruptible(moves.put(EmptyFolderMove(folder, folder_id)))
                return
            empty_folders[folder] = folder_id
            empty_ready.set()

        async def recycle_empty_folders():
            target_names = None
            remaining = 0
            login_reported = False
            try:
                while True:
                    state.check()
                    if ((state.turns and state.turns.requested)
                            or (state.transfer_slice and state.transfer_slice.yielded)):
                        return
                    if not empty_folders:
                        if progress.discovery_done:
                            return
                        empty_ready.clear()
                        await state.wait_interruptible(empty_ready.wait())
                        continue
                    await wait_for_video_moves()
                    folder = next(iter(empty_folders))
                    if native_empty_folders:
                        if run and not self.store.get('cloud_cache_owner') and not login_reported:
                            self.note(run, '光鸭尚未登录，扫描发现的空目录将保留', 'warning')
                            login_reported = True
                        if run and self.directory_clear and self.directory_clear.queue_organizer_empty(
                                run.id, folder, empty_folders[folder], source, scope, config['cd2_url']):
                            state.touched_folders.discard(folder)
                        empty_folders.pop(folder)
                        continue
                    progress.recycling_folder = folder
                    with cd2_read_lane('status', borrow_idle=True):
                        if remaining == 0:
                            # The raw read can overlap video work without populating the writer's directory cache.
                            try:
                                target_names = {
                                    entry.name.casefold() for entry in await state.wait_interruptible(
                                        read_drive.children(config['retired'], refresh=True))
                                }
                            except DriveError:
                                # Per-folder lookup can still handle an unavailable listing or a missing recycle folder.
                                target_names = None
                            remaining = EMPTY_FOLDER_BATCH_SIZE
                        await wait_for_video_moves()
                        moved = await self.cleanup_residual_folders(
                            drive, scope, config, (folder,), run, discovered_ids=empty_folders, target_names=target_names)
                    state.touched_folders.difference_update(moved)
                    empty_folders.pop(folder)
                    remaining -= 1
                    progress.recycling_folder = ''
            except ScanStopped:
                return
            except Exception as error:
                failures.append(error)
                state.stop.set()
            finally:
                progress.recycling_folder = ''

        # Only discovery shares in-flight requests. Writes require independent CD2 evidence.
        discovery = DirectoryReads(drive.directories or read_drive, native=native_scan,
                                   progressive=isinstance(read_drive, NativeDrive) and state.batch is None)
        local = (IndexedDiscovery(discovery, self.store, context, index, is_subtitle)
                 if config['organizer_strategy'] == 'local_index' else None)
        source_reads = local or discovery
        hints = state.recognition if native_scan and (state.turns or state.transfer_slice) and local and lookup else None
        if hints:
            hints.bind(rules, local.index.config_digest, pending)
        planner = (VirtualArchive(context, local.index,
                                  lambda entry, facts: wash_scoring_facts(self.wash_facts(entry, facts)))
                   if local and lookup else None)
        scheduler = LocalScheduler(context, planner) if planner else None
        local_writeback = bool(scheduler and (native_empty_folders or native_scan)
                               and self.native_recycle(config['archive']) and not only_paths)
        staged = None

        async def publish(ready):
            state.check()
            state.index_counts['ready'] += 1
            if lookup and ready.series.count('/') >= 3 and ready.identified and ready.identified.clues.kind == 'tv':
                series_moves[ready.series] = ready
            moving_paths.add(ready.entry.path)
            video_moves_idle.clear()
            if not planner or moves.full():
                await state.wait_interruptible(moves.put(ready))
            else:
                moves.put_nowait(ready)
            if rate_queue is not None and progress.queue_at_capacity('moving'):
                rate_queue.wake()

        def hold(move):
            pending.pop(move.entry.path, None)
            if hints:
                hints.discard(move.entry)
            state.index_counts['local_held'] += 1

        async def discover_files():
            try:
                for entry in replay:
                    await put_check(CheckInput(entry, False, True))
                if native_scan:
                    for folder, folder_id in list(empty_folders.items()):
                        await enqueue_empty_folder(folder, folder_id)
                if state.batch is not None and state.cursor is None:
                    state.missing_hints.clear()
                    state.cursor = await self.triggers.resolve(source_reads, source, state)
                    if state.cursor is None:
                        self.note(state, '转存线索不足，补查源目录', 'warning')
                    else:
                        index.seed(state.cursor.entries)
                    if state.missing_hints:
                        provider = '光鸭原生' if native_scan else 'CD2'
                        self.note(state, f'{provider} 暂未列出 {len(state.missing_hints)} 个路径，稍后定向复查', 'warning')
                walker = (self.walk_targeted(source_reads, source, only_paths, state, failures=directory_failures, observed=True)
                          if only_paths else self.walk(source_reads, source, state, concurrency=config['scan_concurrency'],
                                                       before_listing=wait_for_discovery_capacity, index=index,
                                                       on_empty=enqueue_empty_folder if clear_empty or native_scan else None))
                async with aclosing(walker):
                    async for entry, observation in walker:
                        await enqueue(entry, observation)
            except ScanStopped:
                return
            except Exception as error:
                failures.append(error)
            finally:
                progress.current_directory = ''
                progress.discovery_done = True
                empty_ready.set()

        async def discover_backlog():
            if not run or only_paths or (isolate and state.batch):
                return
            try:
                by_parent = {}
                reserved = state.turns.pending_versions() if state.turns else {}
                for row in self.store.rows("""SELECT id,source,file_id,size,modified,review_action,retry_count,cursor,updated FROM organizer_files
                    WHERE scope=? AND state='waiting' AND retry_at<=? AND (review_action='reprocess' OR id IN (
                        SELECT MAX(id) FROM organizer_files WHERE scope=? AND state='waiting' GROUP BY source
                    )) ORDER BY (review_action='reprocess') DESC,id DESC""", (scope, time.time(), scope)):
                    path = row['source']
                    if (not row['review_action'] and not row['cursor'] and not row['retry_count']
                            and reserved.get(path) == (row['file_id'], row['size'], row['modified'])):
                        continue
                    parent = dirname(path)
                    if (parent > state.backlog_after or row['review_action'] == 'reprocess') and path.startswith(source.path + '/'):
                        by_parent.setdefault(parent, {}).setdefault(path, row)
                # One fresh parent snapshot can rule out many absent subtrees. Never
                # use it to authorize deletion, mark a file missing or skip live discovery.
                missing_roots = set()
                roots = {self._source_top_folder(source.path, directory) for directory in by_parent}
                roots.discard(None)
                known = drive.directories.branches.get(source.path, {}) if drive.directories else {}
                if roots and len(by_parent) >= 2 and not roots.issubset(known):
                    try:
                        with cd2_read_lane('status'):
                            listing = await state.wait_interruptible(discovery.children(source.path, refresh=True))
                        present = {e.path.casefold() for e in listing if not e.read_only}
                        missing_roots = {p for p in roots if p and p.casefold() not in present}
                    except DriveError:
                        pass  # Fall back to the existing targeted checks.
                deferred = 0
                for directory in sorted(by_parent):
                    state.check()
                    records = {path: row for path, row in by_parent.pop(directory).items()
                               if path not in pending and (row['review_action'] == 'reprocess' or row['id'] not in state.results)}
                    if records and self._source_top_folder(source.path, directory) in missing_roots:
                        self.defer_missing_tree(records, scope)
                        deferred += len(records)
                        state.backlog_after = max(state.backlog_after, directory)
                        await asyncio.sleep(0)
                        continue
                    if records:
                        errors = []
                        walker = self.walk_targeted(discovery, source, records, state, failures=errors, report_directory=False, observed=True)
                        checked_at = time.time()
                        missing = set(records)
                        async with aclosing(walker):
                            async for entry, observation in walker:
                                row = records[entry.path]
                                if row['review_action'] == 'reprocess':
                                    if entry.fingerprint != (row['file_id'], row['size'], row['modified']):
                                        continue
                                missing.discard(entry.path)
                                await enqueue(entry, observation, backlog=True)
                        self.remember_recheck_failures(errors, scope, state, run, retry_delay=None, backlog=records)
                        if not errors:
                            self.close_missing_waiters(scope, missing, checked_at)
                    state.backlog_after = max(state.backlog_after, directory)
                if deferred:
                    self.note(run, f'父目录缺失，已合并退避 {deferred} 条历史记录', 'warning')
            except ScanStopped:
                return
            except Exception as error:
                failures.append(error)
                state.stop.set()

        async def produce_checks():
            await asyncio.gather(discover_files(), discover_backlog())
            try:
                await state.wait_interruptible(checks.put(None))
            except ScanStopped:
                pass

        # Native siblings join only the parent RPC. Keep history changes for
        # the same source serialized. CD2 still owns a mutable parent snapshot.
        verification_locks = WeakValueDictionary()

        async def identify_or_pause(entry, refresh):
            try:
                if refresh:
                    return await self.identify_candidate(lookup, rules, config, entry, refresh_identity=True)
                return await self.identify_candidate(lookup, rules, config, entry)
            except TMDBUnavailable as error:
                # Signal the writer in this task, before unwinding the FIFO window.
                if not state.stop.is_set():
                    failures.append(error)
                    state.stop.set()
                    producer.cancel()
                raise ScanStopped from error

        async def check_one(check, entry, fresh, replayed):
            if pending.get(entry.path) is not entry:
                return
            record = None
            finished = False
            try:
                if isolate and entry.read_only:
                    check.action = '只读预整理，等待 CD2 身份核验'
                    await local.preview(entry, lambda e: self.identify_candidate(preview_lookup, rules, config, e))
                    state.index_counts['identity_pending'] += 1
                    finished = True
                    return
                # The writer owns this exact revision. Do not block the ordered
                # check window behind a long list of user-selected removals.
                if (entry.path, *entry.fingerprint) in manual_entries and not recovering[entry.path].is_set():
                    finished = True
                    return
                if entry.path in recovering:
                    check.action = '等待上次移动回执'
                    await state.wait_interruptible(recovering[entry.path].wait())
                check.action = '正在核对文件状态'
                lock_key = (entry.path if native_scan else dirname(entry.path)).casefold()
                async with verification_locks.setdefault(lock_key, asyncio.Lock()):
                    state.check()
                    checked = await state.wait_interruptible(
                        self.verify_entry(context, entry, refreshed, fresh=fresh, replay=replayed))
                if checked is None:
                    finished = True
                    return
                current, record = checked
                pending[entry.path] = current
                entry = current
                guard = None
                if record.get('depends_on_id') is not None:
                    # Legacy mode changes could leave a dependency without a local scheduler.
                    admitted, guard = await scheduler.recover(record, recovering) if scheduler else (False, None)
                    if not admitted:
                        state.index_counts['local_held'] += 1
                        finished = True
                        return
                if check.parallel and record.get('review_action'):
                    await check.wait_turn()
                    check.parallel = False
                parent = dirname(entry.path)
                series = check.series
                previous = series_moves.get(series)
                if previous is not None:
                    clues = rules.name_rules(splitext(entry.name)[0], basename(parent), basename(dirname(parent)))
                    if (clues.episodes and not clues.tmdb
                            and not (lookup and lookup.can_pipeline_episode(series, entry.path, clues, previous.identified.clues))):
                        check.action = '等待同剧前一项确认'
                        started = time.monotonic()
                        await state.wait_interruptible(previous.completed.wait())
                        progress.series_wait_seconds += time.monotonic() - started
                if run:
                    self.note(run, f'核对 {entry.path}')
                check.action = '正在识别资源'
                clip = (not guard and not record.get('review_action') and lookup and self.native_recycle(config['source'])
                        and clip_kind(entry, config['source'], self.cached_duration))
                if clip:
                    await check.wait_turn()
                    await publish(ReadyMove(entry, record, None, series, asyncio.Event()))
                    return
                started = time.monotonic()
                try:
                    identified = hints.take(entry, record) if hints and replayed and not guard else None
                    if identified and not self.duplicate_paths(config, entry):
                        state.index_counts['transfer_recognition_reuse'] += 1
                    else:
                        identified = await state.wait_interruptible(
                            identify_or_pause(entry, record.get('review_action') == 'reprocess'))
                except FinalTitleMiss as error:
                    if (not run or not lookup or guard or record.get('review_action') or check.parallel
                            or not self.can_recycle_unidentified(config, entry, record)):
                        raise
                    await check.wait_turn()
                    await publish(ReadyMove(entry, record, None, series, asyncio.Event(), title_miss=str(error)))
                    return
                finally:
                    progress.identification_seconds += time.monotonic() - started
                await check.wait_turn()
                state.check()
                if check.parallel and not getattr(identified, 'duplicate_paths', ()):
                    clues = identified.clues
                    if (clues.kind != 'tv' or clues.uncertain
                            or (clues.tmdb, clues.season, clues.episodes) != check.episode
                            or episode_key(series, entry) != check.episode):
                        raise Review('同剧并行识别证据发生变化，暂停该集归档')
                if guard:
                    identified = replace(identified, local_winner=guard)
                if hints:
                    hints.remember(entry, record, identified)
                ready = ReadyMove(entry, record, identified, series, asyncio.Event())
                if staged is not None and not record['review_action'] and not guard:
                    staged.append(ready)
                    return
                # From here the writer owns completion and the checkpoint retains the source entry.
                if moves.full():
                    check.action = '等待移动队列腾出位置'
                await publish(ready)
            except (Review, ValueError) as error:
                await check.wait_turn()
                state.check()
                if record is None:
                    record = self.discover(scope, entry, profile_id)
                    if record['state'] != 'waiting':
                        finished = True
                        return
                self.record_identification_review(state, record, entry, error)
                state.processed += 1
                self.log_result(run, record['id'])
                finished = True
            except (DriveError, LookupError) as error:
                await check.wait_turn()
                state.check()
                if record is not None:
                    self.update(record['id'], message=str(error))
                    self.log_result(run, record['id'])
                raise
            finally:
                if finished:
                    pending.pop(entry.path, None)
                    if hints:
                        hints.discard(entry)

        def report_checks(active):
            progress.active_checks = active
            discovery_capacity_changed.set()

        def episode_key(series, entry):
            if not lookup or only_paths or series == config['source'] or series not in lookup.series_cache:
                return None
            parent = dirname(entry.path)
            clues = rules.name_rules(splitext(entry.name)[0], basename(parent), basename(dirname(parent)))
            return lookup.pipeline_key(series, entry.path, clues)

        window = OrderedChecks(config['source'], check_one, report_checks,
                               limit=8 if lookup and not only_paths else 1, episode_key=episode_key)

        async def check_pack(items, *, streaming=False):
            nonlocal staged
            await window.drain()
            staged = [] if local_writeback else None
            ordered = recognition_order(items, rules, source.path, state.index_counts)
            for item in ordered:
                await window.submit(item)
            await window.drain()
            ready, staged = staged, None
            if ready:
                # Cross-directory lookups finish out of order. Network latency
                # must not break ties between equal-scoring versions.
                positions = {item.entry.path: pos for pos, item in enumerate(ordered)}
                ready.sort(key=lambda move: positions[move.entry.path])
                # split_pack can carry the last episode over the boundary.
                # Only look ahead when queued work exists beyond the end marker.
                lookahead = streaming and checks.qsize() > 1
                await scheduler.dispatch(ready, publish, hold, lookahead=lookahead)
            elif local_writeback:
                await scheduler.flush_duplicates(publish)

        async def recheck_paths(paths, *, ai_retry=False):
            checked_at = time.time()
            missing = set(paths)
            errors = []
            walker = self.walk_targeted(read_drive, source, paths, state, failures=errors, report_directory=False, observed=True)
            progress.rechecking_stability = True
            pack = []
            try:
                async with aclosing(walker):
                    async for entry, observation in walker:
                        if conflicting(entry, observation):
                            missing.discard(entry.path)
                            state.stability_due.pop(entry.path, None)
                            continue
                        if entry.path not in missing:
                            continue
                        missing.discard(entry.path)
                        observe_listing(observation)
                        # Let the writer absorb one ready pair before adding more overlap.
                        if moves.qsize() >= window.limit:
                            await window.drain()
                        # A concurrent listing or manual retry can claim the path
                        # while the targeted listing is in flight.
                        if ai_retry and (entry.path in pending or entry.path in moving_paths):
                            continue
                        pending[entry.path] = entry
                        state.stability_due.pop(entry.path, None)
                        item = CheckInput(entry, True, False)
                        if planner and not only_paths:
                            pack.append(item)
                        else:
                            await window.submit(item)
                    # Only settle missing paths after all yielded checks have finished.
                    if pack:
                        await check_pack(pack)
                    await window.drain()
            finally:
                progress.rechecking_stability = False
            for _, failed_paths, _ in errors:
                missing.difference_update(failed_paths)
            self.remember_recheck_failures(errors, scope, state, run, retry_delay=5)
            self.close_missing_waiters(scope, missing, checked_at)
            for path in missing:
                state.stability_due.pop(path, None)

        async def stable_batch(remaining):
            # Siblings from the same listing acquire slightly different
            # stability deadlines. Coalesce a single short wave outside the
            # write gate, without checking any member before its own deadline.
            now = time.time()
            ready = list(islice((p for p, due in remaining.items() if due <= now), RECHECK_BATCH_SIZE))
            if native_scan and local_writeback and ready and len(ready) < RECHECK_BATCH_SIZE:
                folder = dirname(ready[0])
                later = list(islice((due for p, due in remaining.items()
                                     if now < due <= now + .075 and dirname(p) == folder),
                                    RECHECK_BATCH_SIZE - len(ready)))
                if later:
                    await state.wait_interruptible(asyncio.sleep(max(later) - now))
                    now = time.time()
                    ready = list(islice((p for p in remaining if p not in moving_paths
                                         and state.stability_due.get(p, float('inf')) <= now), RECHECK_BATCH_SIZE))
            return ready

        async def check_files():
            carry = []
            # Never keep the run open just to wait for AI. Short runs hand the
            # same persisted deadlines to maintenance after completion.
            next_ai_check = 0 if state.resumed and not state.continuing else time.time() + RETRY_SECONDS
            try:
                while True:
                    state.check()
                    await window.reap()
                    prio_map = getattr(self, '_priority_reprocess', None)
                    prio_q = prio_map.get(profile_id) if prio_map else None
                    if prio_q:
                        prio_entry = prio_q.popleft()
                        if prio_entry.path not in moving_paths:
                            pending[prio_entry.path] = prio_entry
                            state.stability_due.pop(prio_entry.path, None)
                            if moves.full():
                                await window.drain()
                            await window.submit(CheckInput(prio_entry, True, False))
                        continue
                    now = time.time()
                    if (run and state.ai_timeouts and not only_paths and now >= next_ai_check
                            and lookup and lookup.has_ai()):
                        paths = self.queue_ai_rechecks(context, legacy=state.resumed and not next_ai_check)
                        next_ai_check = now + 30
                        due = paths - pending.keys() - moving_paths
                        if due:
                            await window.drain()
                            await recheck_paths(sorted(due), ai_retry=True)
                    ready_paths = list(islice((path for path, due in state.stability_due.items()
                                               if due <= now and path not in moving_paths), RECHECK_BATCH_SIZE))
                    if ready_paths and not only_paths:
                        await window.drain()
                        ready_paths = [path for path in ready_paths if path not in moving_paths
                                       and state.stability_due.get(path, float('inf')) <= now]
                        await recheck_paths(ready_paths)
                    if carry:
                        item = carry[0]
                    else:
                        try:
                            item = await state.wait_interruptible(asyncio.wait_for(checks.get(), timeout=1))
                        except TimeoutError:
                            continue
                    discovery_capacity_changed.set()
                    if item is None:
                        break
                    if planner and not only_paths:
                        # Bound both the lookahead and the idle wait. Never wait
                        # for an entire subtree or a slow next directory listing.
                        pack = carry or [item]
                        while len(pack) < INDEX_BATCH:
                            try:
                                item = checks.get_nowait() if not checks.empty() else await state.wait_interruptible(
                                    asyncio.wait_for(checks.get(), timeout=.015))
                            except TimeoutError:
                                break
                            discovery_capacity_changed.set()
                            if item is None:
                                break
                            pack.append(item)
                        pack, carry = split_pack(pack, rules)
                        await check_pack(pack, streaming=True)
                        if item is None:
                            break
                        continue
                    if moves.full():
                        await window.drain()
                    await window.submit(item)
                await window.drain()
                if local_writeback:
                    await scheduler.flush_duplicates(publish)
                if finish_stability and not only_paths:
                    checked_paths = set()
                    while True:
                        state.check()
                        remaining = {path: due for path, due in state.stability_due.items()
                                     if path not in checked_paths and path not in moving_paths}
                        if not remaining and not moving_paths and recovery_done.is_set():
                            break
                        now = time.time()
                        ready_paths = await stable_batch(remaining)
                        if ready_paths:
                            checked_paths.update(ready_paths)
                            await recheck_paths(ready_paths)
                            continue
                        wait = min(remaining.values()) - now if remaining else None
                        if wait is not None and not progress.moving_file and progress.phase != 'waiting_stable':
                            message = f'{len(remaining)} 个文件等待稳定，{int(wait) + 1} 秒后复查'
                            state.set_stage('waiting_stable', message)
                            if run:
                                self.note(run, message)
                        writer_progress.clear()
                        try:
                            await state.wait_interruptible(asyncio.wait_for(writer_progress.wait(), timeout=wait))
                        except TimeoutError:
                            pass
            except ScanStopped:
                return
            except Exception as error:
                failures.append(error)
                producer.cancel()
            finally:
                await window.close()
            try:
                await state.wait_interruptible(moves.put(None))
            except ScanStopped:
                pass

        def finish_move(move):
            pending.pop(move.entry.path, None)
            if hints:
                hints.discard(move.entry)
            moving_paths.discard(move.entry.path)
            if not moving_paths and recovery_done.is_set():
                video_moves_idle.set()
            move.completed.set()
            if series_moves.get(move.series) is move:
                series_moves.pop(move.series)
            moves.task_done()
            writer_progress.set()
            discovery_capacity_changed.set()

        async def finish_receipt(batch):
            with cd2_read_lane('receipt'):
                await self.confirm_wash_batch(batch)
            for member, _ in batch.members:
                finish_move(member)

        def recovered(rows):
            for finished in rows:
                recovery_counts[finished['source']] -= 1
                if not recovery_counts[finished['source']]:
                    recovering[finished['source']].set()
            progress.moving_file = ''

        async def move_files():
            active = {}
            gate = WriteGate(self.operation_lock)
            priority = state.transfer_slice
            # Limit the overrun to one already-admitted unit of work.
            job_limit = MAX_INFLIGHT if lookup and not only_paths and not priority else 1

            async def process(move, view):
                state.check()
                progress.moving_file = move.entry.name
                try:
                    batch = await self.move_candidate(context, move, view)
                finally:
                    progress.moving_file = ''
                if isinstance(batch, NativeBatch):
                    for member in batch.moves[1:]:
                        view.take(member)
                    for member in batch.moves:
                        state.processed += 1
                        self.log_result(run, member.record['id'])
                        finish_move(member)
                elif isinstance(batch, ArchiveBatch):
                    for member in batch.moves[1:]:
                        view.take(member)
                    await self.finish_archive_batch(context, batch, finish_move, gate)
                elif batch:
                    for member, _ in batch.members[1:]:
                        view.take(member)
                    view.submitted_recycle()
                    await finish_receipt(batch)
                else:
                    finish_move(move)

            async def worker(move, view):
                try:
                    await process(move, view)
                except ScanStopped:
                    state.stop.set()
                except Exception as error:
                    failures.append(error)
                    state.stop.set()
                finally:
                    del active[view]
                    progress.moving_file = next((m.entry.name for m in active.values()), '')
                    moves.changed.set()

            jobs = set()
            recovery_receipts = {}
            try:
                normal_turn = True
                dispatches = 0
                while True:
                    state.check()
                    moves.changed.clear()
                    if priority and not priority.remaining():
                        priority.yielded = True
                    if (priority and priority.yielded) or (state.turns and not urgent and not removals and not failures
                            and (maintenance or not (checker.done() and moves.pending() == (None,)))
                            and state.turns.due()):
                        # Do not interrupt any reservation, write, or receipt. Only
                        # speculative reads/checks can be cancelled. Unpublished and
                        # queued candidates already live in pending_entries.
                        if active:
                            await state.wait_interruptible(moves.changed.wait())
                            continue
                        producer.cancel()
                        checker.cancel()
                        progress.discovery_done = True
                        empty_ready.set()
                        return
                    # Give the oldest runnable directory every fourth dispatch.
                    move = moves.available(active, prefer_archive=dispatches % MAX_INFLIGHT != MAX_INFLIGHT - 1)
                    if not urgent and moves.wash_ready and (not normal_turn or move is None):
                        if active:
                            await state.wait_interruptible(moves.changed.wait())
                            continue
                        jid, cursor, updated = moves.wash_ready.popleft()
                        rows = self.store.rows("""SELECT * FROM organizer_files WHERE id=? AND profile_id=?
                            AND scope=? AND state='planned' AND cursor=? AND updated=?""",
                            (jid, profile_id, scope, cursor, updated))
                        if rows and local_recovery_plan(rows[0]['plan'], cursor, 'planned', rows[0]['review_action']):
                            progress.moving_file = basename(rows[0]['source'])
                            try:
                                await self.apply_queued(context, rows[0])
                                self.log_result(run, jid)
                            finally:
                                progress.moving_file = ''
                            normal_turn = True
                        continue
                    if urgent or (removals and (not normal_turn or move is None)):
                        if active:
                            await state.wait_interruptible(moves.changed.wait())
                            continue
                        manual = not urgent
                        record = urgent.popleft() if urgent else removals.popleft()
                        group = self.manual_batch(context, record, removals) if manual and removals else None
                        progress.moving_file = basename(record['source'])
                        state.set_stage('resuming', f'续跑未完成移动：{progress.moving_file}', progress.moving_file)
                        if local_writeback and not manual and urgent:
                            prefix = recovery_prefix(record, urgent, {k: config[k] for k in PLAN_SETTINGS})
                            if prefix:
                                await self.recover_archive_batch(context, prefix, gate)
                                for _ in prefix[1:]:
                                    urgent.popleft()
                                recovered(row for row, _, _ in prefix)
                                continue
                        with cd2_read_lane('status', borrow_idle=True):
                            outcome = await self.apply_queued(context, record, recovery_receipts=recovery_receipts,
                                                              batch=group)
                        completed = [record]
                        if outcome.batch:
                            for member, _ in outcome.batch.members[1:]:
                                if removals.popleft() is not member.record:
                                    raise RuntimeError('人工回收队列顺序异常')
                                completed.append(member.record)
                            with cd2_read_lane('receipt'):
                                await self.confirm_wash_batch(outcome.batch)
                        else:
                            self.log_result(run, record['id'])
                            if record['review_action'] != 'remove' or native_empty_folders:
                                self.note_touched_folder(state, config, record['source'], outcome.may_be_empty)
                        recovered(completed)
                        normal_turn = True
                        continue
                    if not removals and not recovery_done.is_set():
                        recovery_done.set()
                        if not moving_paths:
                            video_moves_idle.set()
                        writer_progress.set()
                    normal_turn = False
                    if move is None or len(active) >= job_limit:
                        if not active and moves.pending() == (None,):
                            if maintenance:
                                row = maintenance.popleft()
                                with cd2_read_lane('status', borrow_idle=True):
                                    await self.retry_idle_plan(context, row)
                                continue
                            moves.get_nowait()
                            moves.task_done()
                            return
                        if state.turns or priority:
                            # Transfers can arrive while discovery is waiting on a directory.
                            try:
                                timeout = priority.remaining() if priority else 1
                                await state.wait_interruptible(asyncio.wait_for(moves.changed.wait(), timeout))
                            except TimeoutError:
                                pass
                        else:
                            await state.wait_interruptible(moves.changed.wait())
                        continue
                    moves.take(move)
                    if isinstance(move, EmptyFolderMove):
                        # The durable worker performs the live preflight and
                        # receipt check. Never batch directory IDs with videos.
                        if empty_folders.get(move.path) == move.folder_id:
                            self.queue_native_empty(run, scope, read_drive,
                                                    Entry(move.path, move.folder_id, True, account=source.account))
                            empty_folders.pop(move.path)
                        moves.task_done()
                        writer_progress.set()
                        discovery_capacity_changed.set()
                        continue
                    dispatches += 1
                    view = DirectoryPrefix(moves, move, active, gate)
                    active[view] = move
                    job = asyncio.create_task(worker(move, view))
                    jobs.add(job)
                    job.add_done_callback(jobs.discard)
            except ScanStopped:
                state.stop.set()
                return
            except Exception as error:
                failures.append(error)
                state.stop.set()
            finally:
                if jobs:
                    await asyncio.gather(*jobs)
                video_moves_idle.set()
                discovery_capacity_changed.set()

        directory_failures = []
        with cd2_pipeline_pressure(progress.queue_at_capacity):
            producer = asyncio.create_task(produce_checks())
            checker = asyncio.create_task(check_files())
            writer = asyncio.create_task(move_files())
        tasks = [producer, checker, writer]
        if clear_empty and (not only_paths or empty_folders):
            tasks.append(asyncio.create_task(recycle_empty_folders()))
        async def monitor_checks():
            # Writer progress must not conceal a stalled recognition queue.
            last = None
            since = time.monotonic()
            warned = False
            while not checker.done():
                await asyncio.wait([checker], timeout=min(15, CHECK_STALL_SECONDS))
                active = progress.active_checks
                head = active[0] if active and not moves.full() else None
                if head is None or head is not last:
                    last, since, warned = head, time.monotonic(), False
                elif not warned and time.monotonic() - since >= CHECK_STALL_SECONDS:
                    self.note(run, f'核对超过 {CHECK_STALL_SECONDS} 秒未推进 · {head.action} · {head.filename}', 'warning')
                    warned = True

        monitor = asyncio.create_task(monitor_checks()) if run else None
        try:
            await asyncio.gather(*tasks, return_exceptions=True)
        finally:
            if monitor:
                monitor.cancel()
                await asyncio.gather(monitor, return_exceptions=True)
            progress.queues = None
            progress.moving_file = progress.current_directory = ''
        if failures:
            raise failures[0]
        state.check()
        if run and drive.directories and drive.directories.counts:
            stats = drive.directories.counts
            state.index_counts['root_hint_hits'] += stats['root_hint_hits']
            if stats['archive_blocks'] or stats['archive_hits']:
                state.index_counts.update({key: stats[key] for key in ('archive_hits', 'archive_blocks')})
                self.note(run, f'归档目录保护 · {stats["archive_blocks"]} 次核验失败，'
                               f'跳过 {stats["archive_hits"]} 次重复核验')
            self.note(run, f'光鸭目录降级 · 补齐 {stats["supplemented"]} 次，补回 {stats["extra"]} 项，'
                           f'仅可索引 {stats["index_only"]} 次，原生读取 {stats["native_reads"]} 次')
        if ((state.turns and state.turns.requested)
                or (state.transfer_slice and state.transfer_slice.yielded)):
            return
        if isolate and state.index_counts['deferred_directories']:
            self.note(run, f'目录独立复查 · 本轮延后 {state.index_counts["deferred_directories"]} 个目录，'
                           f'排入子目录 {state.index_counts["queued_children"]} 个，'
                           f'等待身份核验 {state.index_counts["identity_pending"]} 个视频')
        if not only_paths and (index.incomplete or state.deferred_entries):
            # A split pass cannot retire unseen index rows, run final folder
            # cleanup or consume the pending AI rechecks yet.
            return
        if not only_paths and state.batch is None and not (state.resumed or state.continuing) and not index.incomplete:
            index.finish_full_scan()
            if local:
                local.finish_full_scan()
        if directory_failures:
            self.remember_recheck_failures(directory_failures, scope, state, run)
            summary = '；'.join(f'{directory}（{reason}）' for directory, _, reason in directory_failures[:3])
            raise DriveError(f'定向复查部分目录刷新失败：{summary}')
        if state.ai_timeouts and lookup is not None:
            if run:
                run.set_stage('backfill', f'正在对 {len(state.ai_timeouts)} 条 AI 暂缓记录同批补核')
            with cd2_read_lane('status', borrow_idle=True):
                await self.backfill_ai_timeouts(context)
            state.ai_timeouts.clear()
        if not config.get('guangya_native') and (config.get('processed_dir') or native_empty_folders) and state.touched_folders:
            if run:
                run.set_stage('cleanup', f'正在检查 {len(state.touched_folders)} 个残留源目录')
            await self.cleanup_residual_folders(
                drive, scope, config, sorted(state.touched_folders), run,
                native_source=source if native_empty_folders else None,
            )
            state.touched_folders.clear()

    def close_missing_waiters(self, scope, paths, checked_at):
        # Only a successful fresh listing can retire a missing candidate. Move its
        # historical fingerprint aside so the exact same file can return later.
        if paths:
            with self.store.db:
                self.store.db.executemany("""UPDATE organizer_files SET
                    state=CASE WHEN review_action='reprocess' THEN 'review' ELSE 'skipped' END,
                    scope=CASE WHEN review_action='reprocess' THEN scope ELSE scope||':missing:'||id END,
                    message='源文件已移动或发生变化，请重新核对',updated=?
                    WHERE scope=? AND source=? AND state='waiting' AND updated<=? AND cursor=0 AND plan=''""",
                    ((time.time(), scope, path, checked_at) for path in paths))

    def defer_missing_tree(self, records, scope):
        now = time.time()
        with self.store.db as db:
            for row in records.values():
                delay = min(900 * 2 ** min(row['retry_count'], 7), 86400)
                db.execute("""UPDATE organizer_files SET retry_at=?,retry_count=retry_count+1,
                    message='上级目录不存在，等待重新发现',updated=?
                    WHERE id=? AND scope=? AND state='waiting' AND updated=? AND retry_at<=?""",
                    (now + delay, now, row['id'], scope, row['updated'], now))

    async def retry_idle_plan(self, context, row):
        run = context.run
        if not self.store.rows("""SELECT 1 FROM organizer_files WHERE id=? AND scope=? AND state='planned'
                AND cursor=0 AND review_action='' AND plan=? AND updated=? AND retry_at<=?""",
                (row['id'], context.scope, row['plan'], row['updated'], time.time())):
            return
        run.set_stage('resuming', '空闲复核未提交计划', basename(row['source']))
        run.index_counts['idle_plan_checks'] += 1
        # A negative stat on the exact blocked ancestor saves an entire
        # category walk. A positive answer still goes through all of apply().
        prefix = 'CD2 暂不能确认光鸭目录身份 · '
        folder = row['message'].removeprefix(prefix)
        if (row['message'].startswith(prefix) and folder.startswith(context.config['archive'] + '/')
                and row['destination'].startswith(folder + '/') and isinstance(context.read_drive, CD2)):
            try:
                reader = context.write_drive.directories
                reader.check(folder)
                current = await run.wait_interruptible(context.read_drive.stat(folder))
                reader.check(folder)
                if not current or not current.directory or current.read_only:
                    raise IncompleteDirectory(row['message'])
            except DriveError:
                with self.store.db:
                    self.defer_recheck(row, 'planned', time.time())
                run.index_counts['idle_plan_blocked'] += 1
                return
        outcome = await self.apply_queued(context, row)
        self.log_result(run, row['id'])
        self.note_touched_folder(run, context.config, row['source'], outcome.may_be_empty)

    def defer_recheck(self, row, expected_state, now):
        # Only defer the same unresolved step. A later move needs its own first reconciliation.
        delay = retry_delay(row['retry_count'])
        self.store.db.execute("""UPDATE organizer_files SET retry_at=?,retry_count=retry_count+1
            WHERE id=? AND state=? AND cursor=?""",
            (now + delay, row['id'], expected_state, row['cursor']))

    def remember_recheck_failures(self, failures, scope, state, run, *, retry_delay=0, backlog=None):
        for directory, paths, reason in failures:
            now = time.time()
            if retry_delay is not None:
                state.stability_due.update(dict.fromkeys(paths, now + retry_delay))
            with self.store.db:
                if backlog and (isinstance(reason, IncompleteDirectory) or
                                reason.operation == 'GetSubFiles' and reason.grpc_code == 'NOT_FOUND'):
                    for path in paths:
                        self.defer_recheck(backlog[path], 'waiting', now)
                self.store.db.executemany("""UPDATE organizer_files SET message=?,updated=?
                    WHERE scope=? AND source=? AND state='waiting'""", ((str(reason), now, scope, path) for path in paths))
            if run:
                self.note(run, f'定向复查目录刷新失败：{directory} · {reason}', 'warning')

    def queue_native_empty(self, run, scope, view, folder):
        queue = getattr(self.directory_clear, 'queue_organizer_empty', None)
        if (run and queue and folder and folder.directory and folder.account == view.account
                and folder.path.startswith(view.source.path + '/') and folder.id != view.source.id):
            # The journal owns every subsequent check, including the upward
            # walk. Never authorize deletion from a discovery snapshot.
            queue(run.id, folder.path, folder.id, view.source, scope, NativeDrive.address,
                  after_organizing=True, native=True)

    def note_touched_folder(self, state, config, path, may_be_empty):
        if config.get('guangya_native'):
            return
        if not config['processed_dir'] and not self.native_recycle(path):
            return
        folder = dirname(path)
        top = self._source_top_folder(config['source'], folder)
        if top:
            state.touched_folders.add(top)
            if may_be_empty:
                state.touched_folders.add(folder)

    def note_identification(self, run, entry, plan):
        if run and plan.get('reused_evidence'):
            ev = plan['reused_evidence']
            refs = ', '.join(f'#{rid}' for rid in ev['records'][:6])
            eps = '-'.join(f'E{ep:02d}' for ep in (ev['episodes'][0], ev['episodes'][-1])) if len(ev['episodes']) > 1 else f'E{ev["episodes"][0]:02d}'
            self.note(run, f'复用同批已确认记录 {refs} 的 TMDB {ev["tmdb"]} 核对 S{ev["season"]:02d}{eps} · {entry.path}')
        if run and plan.get('memory_hit'):
            mh = plan['memory_hit']
            mode_text = '模糊召回' if mh.get('mode') == 'fuzzy' else '精确命中'
            self.note(run, f'命中识别记忆库（{mode_text}）：「{mh["raw_alias"]}」→《{mh["title"]}》(TMDB {mh["tmdb"]}) · {entry.path}')

    def can_recycle_unidentified(self, config, entry, record):
        if record['state'] == 'waiting' and record.get('message') and record['message'] not in AI_REASONS:
            # A previous wash conflict, receipt issue or directory hold is
            # never converted into deletion authority by another recognition.
            return False
        return (config.get('recycle_unidentified') is True and config.get('guangya_native') is True
                and config['mode'] == 'builtin' and self.directory_clear and video(entry)
                and not self.store.rows("SELECT 1 FROM cleanup_claims WHERE file_id=?", (entry.id,))
                and entry.path.startswith(config['source'] + '/') and not entry.read_only
                and entry.account == config['native_account'] and entry.modified and entry.size > 0
                and entry.optical_hash and entry.optical_hash[0] == 3
                and fingerprint_sha1(*entry.optical_hash, entry.size)
                and not record.get('depends_on_id') and not record.get('review_action')
                and not self.store.rows("""SELECT 1 FROM organizer_files WHERE profile_id=:profile AND id<>:id
                    AND file_id=:fid AND state='done'
                    UNION ALL SELECT 1 FROM organizer_files WHERE profile_id=:profile AND id<>:id
                    AND file_id=:fid AND state IN ('moving','planned')
                    UNION ALL SELECT 1 FROM organizer_files WHERE profile_id=:profile AND id<>:id
                    AND file_id=:fid AND state='uncertain' LIMIT 1""",
                                        dict(profile=record['profile_id'], id=record['id'], fid=entry.id)))

    def clip_plan(self, entry, config):
        kind = clip_kind(entry, config['source'], self.cached_duration)
        owner = self.store.get('cloud_cache_owner')
        if not kind or not self.native_recycle(config['source']) or not owner:
            raise Review('非影视片段回收条件变化，请复核')
        return self.source_recycle_plan(entry, config, f'非影视片段自动回收 · {kind}', auto_clip=kind, clip_owner=owner)

    @staticmethod
    def source_recycle_plan(entry, config, message, **reason):
        move_step = {'source': entry.path, 'destination': NATIVE_RECYCLE}
        return {'destination': NATIVE_RECYCLE, 'manual_remove': True, **reason, 'message': message,
                'settings': {k: config[k] for k in PLAN_SETTINGS}, 'retired': [move_step],
                'steps': [{**move_step, 'mode': 'recycle', 'entry': asdict(entry), 'retire': True}]}

    def unidentified_plan(self, entry, config, reason):
        message = '最终识别失败，转入光鸭原生回收站 · ' + str(reason).removesuffix('，待确认')
        return self.source_recycle_plan(entry, config, message, auto_unidentified=True,
                                        title_reply_version=TITLE_REPLY_VERSION)

    def defer_directory(self, record, directory, error, *, isolated=False):
        now = time.time()
        delay = retry_delay(record['retry_count']) if isolated else HOLD_SECONDS
        self.store.execute("""UPDATE organizer_files SET message=?,retry_at=?,retry_count=retry_count+?,updated=?
            WHERE id=? AND scope=? AND source=? AND file_id=? AND size=? AND modified=?
            AND state='waiting' AND cursor=0""",
            (f'{directory}待复核 · {error}', now + delay, int(isolated), now, record['id'], record['scope'],
             record['source'], record['file_id'], record['size'], record['modified']))

    async def move_candidate(self, context: ScanContext, move: ReadyMove, queue=None):
        drive, lookup, rules = context.write_drive, context.lookup, context.rules
        config, scope, state, run = context.config, context.scope, context.state, context.run
        entry, record, identified = move.entry, move.record, move.identified
        jid = record['id']

        async def prepare(fresh_dirs, ticket=None):
            # Resolve aliases before reading the destination. Duplicate hints may
            # select a different archive, so keep those decisions exclusive.
            running = ticket.running() if ticket else ()
            if running:
                relative = getattr(identified, 'relative', '')
                target = None
                if relative and not self.duplicate_paths(config, entry):
                    target = (await self.archive_path(drive, config['archive'], relative, identified.clues)).casefold()
                for done, paths in running:
                    if not target or target in paths or dirname(entry.path).casefold() in paths:
                        await done.wait()
                state.check()

            async def read_plan():
                options = {'defer_fallback': True} if getattr(identified, 'duplicate_paths', ()) else {}
                return await state.wait_interruptible(self.plan(
                    drive, lookup, rules, config, entry, scope, identified=identified, fresh_dirs=fresh_dirs, **options,
                ))

            if move.title_miss:
                if not self.can_recycle_unidentified(config, entry, record):
                    raise Review('识别失败自动回收条件变化，保留原件')
                plan = self.unidentified_plan(entry, config, move.title_miss)
            elif identified is None:
                plan = self.clip_plan(entry, config)
            else:
                plan = await read_plan()
            target_dir = dirname(plan['destination'])
            if identified is not None and not plan.get('wash_rejection') and target_dir not in fresh_dirs:
                try:
                    await state.wait_interruptible(
                        self.folder(drive, config['archive'], target_dir, fresh_dirs=fresh_dirs))
                    if fresh_dirs:
                        # The refreshed parent may have exposed a directory missing from the original plan.
                        plan = await read_plan()
                except IncompleteDirectory:
                    raise
                except DriveError as error:
                    self.update(jid, state='waiting', plan='', destination='', message=str(error))
                    return None
            state.check()
            if not self.config(state.profile_id)['enabled']:
                raise ScanStopped
            if config.get('guangya_native'):
                await drive._inner.bind_plan(plan)
                state.check()
            payload = json.dumps(plan, ensure_ascii=False)
            # A queued sibling may have changed while the previous batch was
            # being verified. Never overwrite a newer review or submitted plan.
            with self.store.db as db:
                changed = db.execute("""UPDATE organizer_files SET state='planned',message=?,destination=?,plan=?,
                    review_action=CASE WHEN ? AND review_action='reprocess' THEN '' ELSE review_action END,
                    retry_at=0,retry_count=0,updated=? WHERE id=? AND state='waiting' AND cursor=0
                    AND scope=? AND source=? AND file_id=? AND size=? AND modified=? AND review_action=?""",
                    (plan['message'], plan['destination'], payload, 'native_archive' in plan, time.time(), jid, scope,
                     entry.path, *entry.fingerprint, record['review_action']))
                if not changed.rowcount:
                    return None
            if run and plan.get('skipped_recognition'):
                run.duplicate_skipped += 1
            self.note_identification(run, entry, plan)
            if config.get('guangya_native'):
                return self.store.rows('SELECT * FROM organizer_files WHERE id=?', (jid,))[0]
            return {**record, 'state': 'planned', 'plan': payload}

        try:
            state.set_stage('applying', f'正在核对归档目标：{entry.name}', entry.name)
            with cd2_read_lane('status', borrow_idle=True):
                batch = MoveBatchContext(context, queue, move) if queue is not None and record['review_action'] in ('', 'reprocess') else None
                try:
                    outcome = await self.apply_queued(context, record, prepare=prepare, batch=batch)
                except StaleArchiveHint:
                    state.check()
                    identified = await state.wait_interruptible(self._identify_media(
                        lookup, rules, config, entry, refresh_identity=identified.refresh_identity))
                    state.check()
                    # Re-enter with a fresh snapshot and no previous permission to delete.
                    if batch:
                        batch.first = replace(move, identified=identified)
                        queue.keys.update(resource_keys(batch.first))
                    outcome = await self.apply_queued(context, record, prepare=prepare, batch=batch)
                if outcome.batch is not None:
                    return outcome.batch
            self.note_touched_folder(state, config, entry.path, outcome.may_be_empty)
        except (Review, ValueError) as error:
            self.record_identification_review(state, record, entry, error)
        except (DriveError, LookupError) as error:
            # A single archive branch can vanish between the cached parent
            # listing and the first fresh read. Never convert a root failure,
            # source failure or an already submitted move into a new plan.
            missing = (isinstance(error, DriveError) and error.operation == 'GetSubFiles'
                       and error.grpc_code == 'NOT_FOUND'
                       and getattr(error, 'directory', '').startswith(config['archive'] + '/'))
            if isinstance(error, IncompleteDirectory) or missing:
                isolated = bool(drive.directories and config['organizer_strategy'] == 'local_index')
                self.defer_directory(record, '归档目录', error, isolated=isolated)
                if isinstance(error, IncompleteDirectory) and not isolated:
                    state.deferred_entries[entry.path] = entry
            else:
                self.update(jid, message=str(error))
                self.log_result(run, jid)
                if run:
                    raise
                return
        state.processed += 1
        self.log_result(run, jid)

    def queue_ai_rechecks(self, context, *, initial=False, legacy=False):
        state = context.state
        rows = queue_due_reviews(self.store, state.profile_id, context.scope, time.time(),
                                 limit=256 if initial else RECHECK_BATCH_SIZE, legacy=legacy or initial)
        if rows and context.run:
            self.note(context.run, f'AI 自动补核：{len(rows)} 条到期记录重新核对源文件和归档身份')
        for rid, _ in rows:
            state.ai_timeouts.pop(rid, None)
            if state.results.get(rid) == 'review':
                state.results.pop(rid)
                state.processed = max(0, state.processed - 1)
        return {path for _, path in rows}

    def record_identification_review(self, state, record, entry, error):
        if isinstance(error, AIUnavailable):
            now = time.time()
            attempts = record['retry_count'] if record['message'] in AI_REASONS else 0
            retry_at = error.until
            if attempts or retry_at <= now:
                retry_at = max(retry_at, now + min(1800, RETRY_SECONDS * 2 ** min(attempts, 5)))
            changed = self.store.execute("""UPDATE organizer_files
                SET state='review',message=?,retry_at=?,retry_count=?,updated=?
                WHERE id=? AND scope=? AND source=? AND file_id=? AND size=? AND modified=?
                  AND state='waiting' AND cursor=0 AND plan='' AND destination=''
                  AND depends_on_id IS NULL AND review_action IN ('','reprocess')""",
                (str(error), retry_at, attempts + 1, now, record['id'], record['scope'],
                 entry.path, *entry.fingerprint)).rowcount
            if changed:
                state.ai_timeouts[record['id']] = entry
            return
        self.update(record['id'], state='review', message=str(error))

    async def backfill_ai_timeouts(self, context: ScanContext):
        """Try confirmed sibling evidence now. Timed retries use the regular pipeline."""
        drive, lookup, rules = context.write_drive, context.lookup, context.rules
        config, scope, run = context.config, context.scope, context.run
        for record_id, entry in context.state.ai_timeouts.items():
            if run:
                run.check()
            rows = self.store.rows(
                f"SELECT * FROM organizer_files WHERE id=? AND scope=? AND {AI_REVIEW_SQL}",
                (record_id, scope, *AI_REASONS),
            )
            if not rows:
                continue
            series_folder = series_directory(entry.path, config['source'])
            if lookup.sibling_series_evidence(series_folder, entry.path) is None:
                continue
            record = rows[0]
            # Like the regular pipeline, reserve the unsubmitted revision before
            # awaiting a planner. A manual review action can otherwise race us.
            changed = self.store.execute(f"""UPDATE organizer_files SET state='waiting',updated=?
                    WHERE id=? AND updated=? AND {AI_REVIEW_SQL}""",
                    (time.time(), record_id, record['updated'], *AI_REASONS)).rowcount
            if not changed:
                continue
            try:
                try:
                    plan = await context.state.wait_interruptible(
                        self.plan(drive, lookup, rules, config, entry, scope))
                except (TMDBUnavailable, ScanStopped, asyncio.CancelledError):
                    self.store.execute("""UPDATE organizer_files SET state='review',updated=?
                        WHERE id=? AND state='waiting' AND cursor=0 AND plan=''""", (time.time(), record_id))
                    raise
                except AIUnavailable as error:
                    self.record_identification_review(context.state, record, entry, error)
                    self.log_result(run, record_id)
                    continue
                except FinalTitleMiss as error:
                    if not run or not self.can_recycle_unidentified(config, entry, record):
                        raise
                    plan = self.unidentified_plan(entry, config, error)
                if run and plan.get('reused_evidence'):
                    ev = plan['reused_evidence']
                    refs = ', '.join(f'#{rid}' for rid in ev['records'][:6])
                    eps = '-'.join(f'E{ep:02d}' for ep in (ev['episodes'][0], ev['episodes'][-1])) if len(ev['episodes']) > 1 else f'E{ev["episodes"][0]:02d}'
                    self.note(run, f'本轮定向补核：复用同批已确认记录 {refs} 的 TMDB {ev["tmdb"]} 核对 S{ev["season"]:02d}{eps} · {entry.path}')
                if config.get('guangya_native'):
                    await drive._inner.bind_plan(plan)
                self.update(record_id, state='planned', message=plan['message'],
                            destination=plan['destination'], plan=json.dumps(plan, ensure_ascii=False),
                            review_action='' if 'native_archive' in plan else record['review_action'])
                planned = self.store.rows('SELECT * FROM organizer_files WHERE id=?', (record_id,))[0]
                outcome = await self.apply(drive, planned, config, run, lookup=lookup)
                self.log_result(run, record_id)
                self.note_touched_folder(context.state, config, entry.path, outcome.may_be_empty)
            except TMDBUnavailable:
                raise
            except (Review, ValueError) as error:
                self.update(record_id, state='review', message=str(error))
                self.log_result(run, record_id)
            except (DriveError, LookupError) as error:
                self.update(record_id, state='review', message=str(error))
                self.log_result(run, record_id)

    @staticmethod
    def _source_top_folder(source_root, folder):
        prefix = source_root.rstrip('/') + '/'
        if not folder.startswith(prefix) or folder == prefix:
            return None
        return prefix + folder[len(prefix):].split('/', 1)[0]

    async def _inspect_residual_folder(self, drive, folder_path, run=None, residue=None):
        entry = await drive.stat(folder_path)
        if not entry or not entry.directory:
            return False, []
        visited = {entry.id}
        pending = [entry]
        empty_folders = []
        has_residue = False
        while pending:
            if run:
                run.check()
            current = pending.pop()
            entries = await drive.children(current.path, refresh=True)
            if not entries:
                empty_folders.append(current)
            for child in entries:
                if residue is not None:
                    if (not child.id or child.read_only or child.id in visited or child.name.startswith('.')
                            or (not child.directory and splitext(child.name)[1].lower() not in
                                SUBTITLE_EXTENSIONS | {'.nfo', '.png', '.jpg', '.jpeg', '.webp', '.txt', '.xml', '.gif'})):
                        return False, []
                    residue.append([current.id, child.id, 2 if child.directory else 1, child.name,
                                    0 if child.directory else child.size])
                if child.directory and child.id not in visited and not child.name.startswith('.'):
                    visited.add(child.id)
                    pending.append(child)
                elif video(child):
                    return False, []
                else:
                    has_residue = True
        return True, [] if has_residue else empty_folders

    def is_transfer_destination(self, folder):
        mount = self.guangya_mount()
        if not folder.startswith(mount + '/'):
            return False
        relative = folder[len(mount):]
        prefix = relative + '/'
        default = (self.store.get('target') or {}).get('name') or ''
        if default.rstrip('/') == relative or default.startswith(prefix):
            return True
        return bool(self.store.rows("""SELECT 1 FROM (
                SELECT target_name FROM sources WHERE enabled=1
                UNION ALL SELECT target_name FROM jobs WHERE status='queued'
            ) WHERE rtrim(target_name, '/')=? OR instr(target_name, ?)=1 LIMIT 1""", (relative, prefix)))

    def has_unfinished_files(self, scope, folder):
        # With BINARY ordering the next character after '/' is '0'.
        return bool(self.store.rows("""SELECT 1 FROM organizer_files WHERE scope=?
            AND state IN ('waiting','planned','moving','uncertain','review')
            AND source>=? AND source<? LIMIT 1""", (scope, folder + '/', folder + '0')))

    async def cleanup_residual_folders(self, drive, scope, config, folders, run=None, *,
                                       discovered_ids: dict[str, str | None] | None = None,
                                       target_names: set[str] | None = None, native_source=None):
        discovered = discovered_ids is not None
        target_dir = config['retired' if discovered else 'processed_dir']
        mount = '/' + target_dir.split('/')[1] if target_dir else ''
        moved_folders = set()
        handled_empty_folders = set()
        for folder in folders:
            if run:
                run.check()
            prefix = folder + '/'
            top = self._source_top_folder(config['source'], folder)
            if not top or top in moved_folders or folder in handled_empty_folders:
                continue
            nested = folder != top
            empty_only = discovered or nested
            label = '扫描发现的空目录' if discovered else ('整理后空目录' if nested else '整理后残留父目录')
            if self.has_unfinished_files(scope, folder):
                continue
            expected_id = discovered_ids.get(folder) if discovered else None
            try:
                async with self.operation_lock:
                    if run:
                        run.check()
                    if self.active_deletion(prefix + '_'):
                        continue
                    if discovered and self.is_transfer_destination(folder):
                        continue
                    empty_folders = []
                    residue = [] if native_source is not None else None
                    if not empty_only:
                        can_move, empty_folders = await self._inspect_residual_folder(drive, folder, run, residue)
                        if not can_move:
                            if run and residue is not None:
                                self.note(run, f'目录含视频、受保护内容或无法核实，已保留：{folder}')
                            continue
                    elif native_source is not None:
                        empty = await drive.empty_directory(folder)
                        if empty:
                            empty_folders.append(empty)
                    if native_source is not None:
                        if not self.directory_clear:
                            continue
                        if residue and not empty_folders:
                            root = await drive.stat(folder)
                            if root and root.directory:
                                empty_folders.append(root)
                        else:
                            residue = None
                        for empty in empty_folders:
                            handled_empty_folders.add(empty.path)
                            if run and not empty.read_only and not self.is_transfer_destination(empty.path):
                                run.check()
                                if not self.directory_clear.queue_organizer_empty(
                                        run.id, empty.path, empty.id, native_source, scope, config['cd2_url'],
                                        after_organizing=True, residue=residue):
                                    self.note(run, f'无法登记整理后目录的原生回收任务 · {empty.path}', 'warning')
                        continue
                    await self.require_folder(drive, mount, False)
                    await self.folder(drive, mount, target_dir, create=True, run=run)
                    name = basename(folder)
                    move_target = target_dir
                    destination = f'{move_target}/{name}'
                    if discovered and target_names is not None:
                        exists = name.casefold() in target_names
                    elif discovered:
                        exists = await drive.stat(destination) is not None
                    else:
                        exists = find_exact(await drive.children(target_dir, refresh=True), name) is not None
                    if exists and discovered:
                        checked_empty = await drive.empty_directory(folder)
                        if checked_empty is None or (expected_id is not None and checked_empty.id != expected_id):
                            continue
                        expected_id = checked_empty.id
                        suffix = hashlib.sha256(f'{folder}\0{checked_empty.id}'.encode()).hexdigest()[:16]
                        bucket = f'同名空目录-{suffix}'
                        move_target = f'{target_dir}/{bucket}'
                        if await drive.stat(move_target) is None:
                            if run:
                                run.check()
                            await drive.mkdir(target_dir, bucket)
                        await self.require_folder(drive, move_target, False)
                        destination = f'{move_target}/{name}'
                        exists = await drive.stat(destination) is not None
                    if exists:
                        if run:
                            self.note(run, f'{label}目标已存在同名项目，跳过移动：{folder}', 'warning')
                        continue
                    source_directory = None
                    if empty_only:
                        source_directory = await drive.empty_directory(folder)
                        if source_directory is None or (expected_id is not None and source_directory.id != expected_id):
                            continue
                    if target_names is not None and move_target == target_dir:
                        # Reserve attempted names too, since an unconfirmed move may already occupy the destination.
                        target_names.add(name.casefold())
                    moved = await drive.move(folder, move_target, before_send=run.check if run else None)
                    if moved and source_directory is not None:
                        with cd2_read_lane('receipt'):
                            relocated = await drive.stat(destination)
                        moved = bool(relocated and relocated.directory and relocated.id == source_directory.id)
                    if moved:
                        moved_folders.add(folder)
                    if run:
                        if moved:
                            self.note(run, f'已移走{label} {folder} → {destination}')
                        else:
                            self.note(run, f'{label}移动未确认：{folder}', 'warning')
            except (DriveError, Review) as error:
                if run:
                    self.note(run, f'{label}处理未确认 {folder} · {error}', 'warning')
        return moved_folders

    @staticmethod
    async def require_folder(drive, path, preview):
        folder = await drive.stat(path)
        if not folder or not folder.directory:
            raise DriveError(f'CD2 找不到目录 {path}')
        if folder.read_only and not preview:
            raise DriveError(f'CD2 将目录标记为只读 {path}')
        return folder

    def walk(self, drive, root, run=None, concurrency=1, *, before_listing=None, on_empty=None, index=None):
        return walk(drive, root, run, concurrency, before_listing=before_listing, on_empty=on_empty,
                    note=self.note, index=index)

    walk_targeted = staticmethod(walk_targeted)

    def discover(self, scope, entry, profile_id=1, *, ambiguous=False):
        # A changing timestamp does not release an outstanding write on this file ID.
        if entry.id:
            pending = self.store.rows("""SELECT * FROM organizer_files
                WHERE profile_id=? AND scope=? AND source=? AND file_id=?
                AND state IN ('moving','uncertain','planned') LIMIT 1""",
                (profile_id, scope, entry.path, entry.id))
            if pending:
                return pending[0]
        identity = (scope, entry.path, *entry.fingerprint)
        query = """SELECT * FROM organizer_files
            WHERE scope=? AND source=? AND file_id=? AND size=? AND modified=?"""
        existing = self.store.rows(query, identity)
        if existing:
            return existing[0]
        now = time.time()
        with self.store.db:
            inserted = self.store.db.execute("""INSERT OR IGNORE INTO organizer_files(scope,source,file_id,size,modified,profile_id,created,updated)
                VALUES (?,?,?,?,?,?,?,?)""", (*identity, profile_id, now, now))
            row = self.store.rows(query, identity)[0]
            if inserted.rowcount and not ambiguous:
                self.store.db.execute("""UPDATE organizer_files SET state='skipped',message='源文件已变化，使用新记录',updated=?
                    WHERE scope=? AND source=? AND state='waiting' AND id!=?""", (now, scope, entry.path, row['id']))
        return row

    @staticmethod
    async def returned_to_source(drive, entry, record):
        if not record['destination'] or record['destination'] == NATIVE_RECYCLE:
            # A recycled ID may still appear in a stale CD2 listing. Never replay its deletion.
            return False
        identity = {'id': entry.id, 'size': entry.size}
        archived = await drive.stat(record['destination'])
        return not matches(archived, identity) and matches(await drive.stat(entry.path), identity)

    def update(self, jid, **changes):
        if 'cursor' in changes or ('state' in changes and changes['state'] != 'uncertain'):
            changes.update(retry_at=0, retry_count=0)
        changes['updated'] = time.time()
        self.store.execute('UPDATE organizer_files SET ' + ','.join(k + '=?' for k in changes) + ' WHERE id=?',
                           (*changes.values(), jid))

    async def folder(self, drive, root, path, create=False, run=None, *, fresh_dirs=None):
        if path == root:
            return await self.require_folder(drive, path, not create)
        if not path.startswith(root + '/'):
            raise Review('目标超出已配置的 CD2 目录')
        current = root
        result = None
        for name in path[len(root)+1:].split('/'):
            checked = fresh_dirs is not None and current in fresh_dirs
            entries = fresh_dirs[current] if checked else await drive.children(current)
            result = find_exact(entries, name)
            if result is None and not checked and (create or fresh_dirs is not None):
                entries = await drive.children(current, refresh=True)
                if fresh_dirs is not None:
                    fresh_dirs[current] = entries
                result = find_exact(entries, name)
            if result is None:
                if not create:
                    return None
                if run:
                    run.check()
                if fresh_dirs is not None:
                    fresh_dirs.pop(current, None)
                await drive.mkdir(current, name)
                result = find_exact(await drive.children(current, refresh=True), name)
            result = await confirm_indexed_folder(drive, result)
            if not result or not result.directory or (create and result.read_only):
                raise DriveError(f'CD2 无法确认可用目录 {current}/{name}')
            current = result.path
        return result

    async def archive_path(self, drive, archive, relative, clues):
        path = archive + '/' + relative
        tail = SEASON.fullmatch(basename(path)) if clues.kind == 'tv' else None
        resource = dirname(path) if tail else path
        if str(clues.tmdb) not in TMDB_TAG.findall(basename(resource)):
            return path
        parent = dirname(resource)
        if not await self.folder(drive, archive, parent):
            return path
        category = DirectorySnapshot.of(await drive.children(parent))
        candidates = category.by_tmdb.get(str(clues.tmdb), ())
        if len(candidates) > 1:
            raise Review('分类目录下存在多个同 TMDB 编号的资源目录')
        if not candidates:
            return path
        if not tail:
            return candidates[0].path
        series = DirectorySnapshot.of(await drive.children(candidates[0].path))
        seasons = series.by_season.get(clues.season, ())
        if len(seasons) > 1:
            raise Review('已有多个同季目录，请先确认归档位置')
        return seasons[0].path if seasons else candidates[0].path + '/' + basename(path)

    async def identify_candidate(self, lookup, rules, config, entry, *, refresh_identity=False):
        # Manual retries bypass cached title identities, not content verification.
        if config.get('mode') != 'mp_wash':
            check_special(splitext(entry.name)[0])
            hints = self.duplicate_paths(config, entry)
            if hints:
                # The writer will verify these under operation_lock before any decision.
                return IdentifiedCandidate(Clues(), {}, '', '', '', {}, hints, refresh_identity=refresh_identity)
        return await self._identify_media(lookup, rules, config, entry, refresh_identity=refresh_identity)

    async def _identify_media(self, lookup, rules, config, entry, *, refresh_identity=False):
        facts = filename_quality(entry.name, rules)
        facts['file_size'] = entry.size
        if config.get('mode') == 'mp_wash':
            clues, media, relative, final_name, category = mp_handoff_plan(config, entry)
        else:
            fingerprint = _trusted_sha1(entry.optical_hash)
            if self.om_cache is not None and fingerprint and fingerprint_sha1(*fingerprint, entry.size):
                resource = miss = None
                if not refresh_identity:
                    try:
                        if isinstance(lookup, LocalPreview):
                            resource = self.om_cache.lookup_resource(*fingerprint, entry.size)
                        else:
                            resource, miss = await self.om_cache.resolve_for_archive(*fingerprint, entry.size, name=entry.name)
                    except (sqlite3.Error, ValueError, TypeError):
                        logger.warning('Unable to look up OM archive metadata', exc_info=True)
                clues, media = await lookup.recognize(entry, cached_resource=resource, archive_cache=True)
                if miss:
                    media['om_miss'] = miss
            else:
                clues, media = await lookup.recognize(entry)
            relative, final_name, category = rules.destination(config['naming'], clues.kind, media, clues, entry.name, facts, config['rename'])
        return IdentifiedCandidate(clues, media, relative, final_name, category, facts)

    def indexed_exports(self, entry):
        """Local hints only. Match the partial index predicate even on a miss."""
        fp = _trusted_sha1(entry.optical_hash)
        if not fp or not fingerprint_sha1(*fp, entry.size):
            return
        keys = [json.dumps([fp[0], digest], separators=(sep, ':'))
                for digest in (fp[1], fp[1].upper()) for sep in (', ', ',')]
        rows = self.store.db.execute("""SELECT source,fingerprint,plan_id FROM strm_items
            WHERE state='done' AND om_hash IS NOT NULL AND om_hash!=''
              AND om_hash IN (?,?,?,?) LIMIT 32""", keys)
        for path, raw, plan_id in rows:
            try:
                revision = json.loads(raw)
            except (TypeError, ValueError, RecursionError):
                continue
            if isinstance(revision, list) and len(revision) >= 2 and revision[1] == entry.size:
                yield path, plan_id

    def cached_duration(self, entry):
        """Lazy AI context only. No remote calls, probe or playback reads."""
        fp = _trusted_sha1(entry.optical_hash)
        if not fp or not fingerprint_sha1(*fp, entry.size):
            return None
        try:
            for path, plan_id in self.indexed_exports(entry):
                row = self.store.db.execute("""SELECT probe_result FROM strm_items
                    WHERE plan_id=? AND source=? AND probe_status='ready'""", (plan_id, path)).fetchone()
                if row and row[0]:
                    try:
                        ticks = json.loads(row[0]).get('ticks')
                    except (ValueError, TypeError, AttributeError, RecursionError):
                        continue
                    if type(ticks) is int and 0 < ticks < 2**63:
                        return round(ticks / 10_000_000)
            if self.om_cache:
                raw = self.om_cache.lookup_mediainfo(*fp, entry.size)
                if raw:
                    source = json.loads(raw)[0]['MediaSourceInfo']
                    ticks = source.get('RunTimeTicks')
                    if source.get('Size') == entry.size and type(ticks) is int and 0 < ticks < 2**63:
                        return round(ticks / 10_000_000)
        except (sqlite3.Error, OSError, ValueError, KeyError, IndexError, TypeError, AttributeError, RecursionError):
            return None

    def duplicate_paths(self, config, entry):
        if not entry.id:
            return ()
        prefix = config['archive'].rstrip('/') + '/'
        paths = []
        for path, _ in self.indexed_exports(entry):
            if not path.startswith(prefix):
                continue
            if any(config.get(key) and overlaps(path, config[key]) for key in ('retired', 'processed_dir')):
                continue
            if (path == entry.path or path in paths or '\\' in path
                    or any(part in ('', '.', '..') for part in path[len(prefix):].split('/'))):
                continue
            paths.append(path)
            if len(paths) == 3:
                break
        return tuple(paths)

    @staticmethod
    def duplicate_copy(entry, resident):
        return (resident and video(resident) and entry.id and resident.id and resident.id != entry.id
                and resident.path != entry.path and entry.size == resident.size
                and same_trusted_sha1(resident, entry) is True)

    def duplicate_plan(self, config, rules, entry, resident, children):
        message = f'归档库已存在相同 SHA-1 文件：{resident.path}'
        if not config['wash']:
            raise Review(message)
        destination = self.retirement_target(config, entry.path)
        move = {'source': entry.path, 'destination': destination}
        rule = config['quality']
        return dict(title=entry.name, tmdb=None, incoming=asdict(entry), destination=destination,
                    settings={k: config[k] for k in PLAN_SETTINGS}, retired=[move],
                    steps=[dict(move, mode='recycle' if self.native_recycle(entry.path) else 'move',
                                entry=asdict(entry), retire=True)],
                    wash_rule=wash_rule_key(rule, rules.quality.get(rule)), wash_rejection='duplicate_sha1',
                    duplicate_copy=asdict(resident),
                    wash_basis={'folder': dirname(resident.path), 'videos': archive_video_key(children)},
                    message='重复文件淘汰 · ' + message)

    async def indexed_duplicate(self, drive, config, rules, entry, paths, fresh_dirs):
        for path in paths:
            try:
                children = await self.fresh_children(drive, dirname(path), fresh_dirs)
            except DriveError as exc:
                if exc.operation == 'GetSubFiles' and exc.grpc_code == 'NOT_FOUND':
                    continue
                raise
            resident = find_exact(children, basename(path))
            if self.duplicate_copy(entry, resident) and resident.path == path:
                return self.duplicate_plan(config, rules, entry, resident, children)
        return None

    def verify_duplicate(self, plan, entries, current):
        if guard := plan.get('local_winner'):
            verify_generation(self.store.db, guard)
            resident = find_exact(entries, basename(guard['path']))
            if (not resident or not video(resident) or resident.path != guard['path']
                    or resident.id != guard['file_id'] or resident.size != guard['size']
                    or same_trusted_sha1(resident, guard) is not True or self.active_deletion(resident.path)
                    or not current or current.id == resident.id
                    or same_trusted_sha1(current, plan['incoming']) is not True):
                raise Review('本地预选的源文件或归档优胜版本身份变化，保留源文件')
        if plan.get('wash_rejection') != 'duplicate_sha1':
            return
        copy = plan.get('duplicate_copy')
        if not copy or not current or same_trusted_sha1(current, plan['incoming']) is not True:
            raise Review('重复文件指纹无法核实，保留源文件')
        resident = find_exact(entries, basename(copy['path']))
        if (not matches(resident, copy) or resident.path != copy['path']
                or not self.duplicate_copy(current, resident) or self.active_deletion(resident.path)):
            raise Review('归档副本已变化或正在清理，保留源文件')

    async def plan(self, drive, lookup, rules, config, entry, scope, *, identified=None, fresh_dirs=None, lookahead=False, defer_fallback=False):
        if identified is None:
            identified = await self.identify_candidate(lookup, rules, config, entry)
        guard = getattr(identified, 'local_winner', None)
        if guard and identified.duplicate_paths:
            raise Review('预选后出现新的归档指纹提示，请重新核对')
        checked_hints = bool(identified.duplicate_paths)
        if checked_hints:
            duplicate = await self.indexed_duplicate(drive, config, rules, entry, identified.duplicate_paths,
                                                     fresh_dirs if fresh_dirs is not None else {})
            if duplicate:
                duplicate['skipped_recognition'] = True
                return duplicate
            if lookahead:
                # The queued item owns its fallback lookup. Never run it twice.
                raise Review('指纹提示未通过复核，留在队列中单独识别')
            if defer_fallback:
                raise StaleArchiveHint
            identified = await self._identify_media(lookup, rules, config, entry,
                                                    refresh_identity=identified.refresh_identity)
        clues, media, facts = identified.clues, identified.media, identified.facts
        archive = config['archive']
        folder_path = await self.archive_path(drive, archive, identified.relative, clues)
        if config['retired'] and overlaps(folder_path, config['retired']):
            raise Review('归档结果与淘汰目录重叠')
        existing = await self.folder(drive, archive, folder_path)
        children = []
        if existing:
            if isinstance(fresh_dirs, NativePlanReads) and folder_path not in fresh_dirs:
                children = await fresh_dirs.target(drive, entry, existing)
            elif fresh_dirs is not None:
                children = await self.fresh_children(drive, folder_path, fresh_dirs)
            else:
                children = await drive.children(folder_path)
        if guard:
            self.verify_duplicate({'local_winner': guard, 'incoming': asdict(entry)}, children, entry)
        old = []
        for resident in filter(video, children):
            if clues.kind == 'tv':
                old_episodes = resident_episodes(resident.name, basename(folder_path))
                if old_episodes != clues.episodes:
                    if set(old_episodes) & set(clues.episodes):
                        raise Review('已有连集文件与候选部分重叠，需核对')
                    continue
            tags = {int(value) for value in TMDB_TAG.findall(resident.name)}
            if tags and tags != {clues.tmdb}:
                continue
            old.append(resident)

        if clues.kind == 'tv' and clues.season and old:
            # Older scans could assign a special to a regular slot. Never
            # resolve that collision by comparing quality or replacing a file.
            for resident in old:
                history = self.store.rows("""SELECT source FROM organizer_files INDEXED BY organizer_archive_lookup
                    WHERE scope=? AND destination=? AND file_id=? AND size=? AND state='done'
                    ORDER BY id DESC LIMIT 1""", (scope, resident.path, resident.id, resident.size))
                if history and unmapped_special(splitext(basename(history[0]['source']))[0]):
                    raise Review('正片集号已被历史番外或特别篇占用，保留两份文件，请核对季集')

        retired = []
        score_notes = []
        if guard and not any(resident.id == guard['file_id'] for resident in old):
            raise Review('归档优胜版本与重新核实的作品或季集不一致，保留源文件')
        if config.get('organizer_strategy') == 'local_index' and old and self.store.rows("""
                SELECT 1 FROM organizer_files WHERE scope=?
                AND state IN ('planned','moving','uncertain')
                AND file_id IN (SELECT value FROM json_each(?)) LIMIT 1""",
                (scope, json.dumps([resident.id for resident in old]))):
            raise Review('同一归档版本仍有未完成的操作，保留候选视频')
        plan = {'title': media['title'], 'tmdb': clues.tmdb, 'kind': clues.kind, 'year': media.get('year'),
                'incoming': asdict(entry), 'settings': {k: config[k] for k in PLAN_SETTINGS}, 'quality': facts}
        if 'om_archive_metadata' in media:
            plan['om_archive'] = {
                'identity': identity_key(clues.kind, clues.tmdb, clues.season if clues.kind == 'tv' else None, clues.episodes),
                'metadata': media['om_archive_metadata'],
                'miss': media.get('om_miss'),
            }
        if media.get('reused_evidence'):
            plan['reused_evidence'] = media['reused_evidence']
        for key in ('memory_hit', 'identity_alias', 'alias_sample', 'om_identity'):
            if media.get(key):
                plan[key] = media[key]
        if config['wash'] or config.get('guangya_native'):
            plan['wash_basis'] = {'folder': folder_path, 'videos': archive_video_key(children)}
        incoming_fp = _trusted_sha1(entry.optical_hash)
        if incoming_fp and fingerprint_sha1(*incoming_fp, entry.size):
            for resident in children:
                if self.duplicate_copy(entry, resident):
                    duplicate = self.duplicate_plan(config, rules, entry, resident, children)
                    if guard:
                        duplicate['local_winner'] = guard
                    return duplicate
            if not checked_hints and not guard:
                paths = [p for p in self.duplicate_paths(config, entry) if dirname(p) != folder_path]
                duplicate = await self.indexed_duplicate(drive, config, rules, entry, paths,
                                                         fresh_dirs if fresh_dirs is not None else {})
                if duplicate:
                    return duplicate
        if config['wash'] and old:
            facts = self.wash_facts(entry, facts)
            plan['quality'] = facts
            if not (facts.get('hdr') or facts.get('dynamicRange')):
                plan['wash_assumed_sdr'] = True
            facts = wash_scoring_facts(facts)
            quality = rules.quality_rule(config['quality'])
            plan['wash_rule'] = wash_rule_key(config['quality'], quality)

            def reject(reason):
                destination = self.retirement_target(config, entry.path)
                move = {'source': entry.path, 'destination': destination}
                if guard:
                    plan['local_winner'] = guard
                if config.get('guangya_native'):
                    plan['native_residents'] = [asdict(resident) for resident in old]
                return {**plan, 'destination': destination, 'retired': [move],
                        'steps': [{**move, 'mode': 'recycle' if self.native_recycle(entry.path) else 'move', 'entry': plan['incoming'], 'retire': True}],
                        'wash_rejection': plan['wash_rule'],
                        'message': f'洗版未通过 · {quality.get("name", config["quality"])} · {reason}'}

            if not rules.eligible(quality, facts):
                resolution, codec, hdr = (facts.get(k) or '未知' for k in ('resolution', 'video_codec', 'hdr'))
                if plan.get('wash_assumed_sdr'):
                    hdr += '（默认）'
                return reject(f'{WASH_EXCLUDED} · {resolution} / {codec} / {hdr}')
            version = rules.version(quality, facts)
            if version is None:
                hdr = 'SDR（默认）' if plan.get('wash_assumed_sdr') else facts['hdr']
                return reject(f'{WASH_NO_SLOT} · 分辨率 {facts["resolution"] or "未知"} · 动态范围 {hdr}')
            existing_slots = set()
            for resident in old:
                resident_facts = self.recorded_quality(scope, resident) or filename_quality(resident.name, rules)
                resident_facts = wash_scoring_facts(self.wash_facts(resident, resident_facts))
                resident_facts['file_size'] = resident.size
                if resident_facts.get('om_fields'):
                    plan.setdefault('om_residents', []).append(resident.name)
                old_version = rules.version(quality, resident_facts)
                existing_slots.add(old_version)
                if version != old_version:
                    continue
                comparison = rules.compare(quality, facts, resident_facts)
                if not comparison.accepted:
                    return reject(WASH_SCORE + ' · ' + comparison.reason)
                score_notes.append(comparison.reason)
                retired.append((resident, self.retirement_target(config, resident.path)))
            max_versions = (quality.get('version') or {}).get('max_versions')
            if max_versions and version not in existing_slots and len(existing_slots) >= max_versions:
                return reject(f'{WASH_SLOT_LIMIT} · 上限 {max_versions} 个')
        elif old:
            raise Review('已存在同一作品或季集的版本')

        final = folder_path + '/' + identified.final_name
        occupying = find_exact(children, identified.final_name)
        if occupying and occupying not in [old_file for old_file, _ in retired]:
            raise Review('归档文件名与目标中的其他文件冲突')
        steps = []

        def step(mode, source, destination, identity, retire=False):
            if source != destination:
                steps.append({'mode': mode, 'source': source, 'destination': destination,
                              'entry': asdict(identity), 'retire': retire})

        incoming = entry.path
        incoming_name = entry.name
        if find_exact(children, entry.name):
            suffix = splitext(entry.name)[1]
            key = hashlib.sha256(json.dumps([entry.path, *entry.fingerprint]).encode()).hexdigest()[:24]
            incoming_name = '.sbtg-organize-' + key + suffix
            incoming = dirname(entry.path) + '/' + incoming_name
            step('rename', entry.path, incoming, entry)
        landed = folder_path + '/' + incoming_name
        step('move', incoming, landed, entry)
        if occupying is None:
            step('rename', landed, final, entry)
        for resident, target in retired:
            step('recycle' if self.native_recycle(resident.path) else 'move', resident.path, target, resident, retire=True)
        if occupying is not None:
            step('rename', landed, final, entry)
        naming = rules.naming[config['naming']].get('name', config['naming']) if config['rename'] else '保留原文件名'
        message = f'分类 {identified.category} · 命名 {naming}'
        if retired:
            message += ' · ' + quality.get('name', config['quality']) + ' · ' + '；'.join(score_notes)
        return {**plan, 'destination': final, 'steps': steps,
                'replacement': landed if occupying is not None else final,
                'retired': [{'source': old_file.path, 'destination': target} for old_file, target in retired],
                'message': message}

    def wash_facts(self, entry, facts):
        sha = _trusted_sha1(entry.optical_hash)
        if not self.om_cache or not sha or not fingerprint_sha1(*sha, entry.size):
            return facts
        try:
            raw = self.om_cache.lookup_mediainfo(*sha, entry.size)
            measured = measured_quality(raw, entry.size) if raw else {}
        except (sqlite3.Error, OSError, ValueError, KeyError, IndexError, TypeError, AttributeError):
            return facts
        for key in ('resolution', 'video_codec'):
            if measured.get(key) and facts.get(key) and measured[key] != facts[key]:
                raise Review(f"OM 实测与文件标注冲突，暂停洗版：{entry.name} · {facts[key]} / {measured[key]}")
        additions = {k: v for k, v in measured.items() if not facts.get(k)}
        return {**facts, **additions, 'om_fields': sorted(additions)} if additions else facts

    def recorded_quality(self, scope, entry):
        # A new library has no statistics yet. Seeking the exact destination avoids
        # walking every completed row in reverse order on a miss.
        rows = self.store.rows("""SELECT plan FROM organizer_files INDEXED BY organizer_archive_lookup
            WHERE scope=? AND destination=?
            AND file_id=? AND size=? AND state='done' ORDER BY id DESC LIMIT 1""", (scope, entry.path, entry.id, entry.size))
        return json.loads(rows[0]['plan']).get('quality') if rows else None

    def cloud_busy(self, folder, include_uncertain=False):
        rows = self.store.rows("""SELECT target_name AS name FROM jobs
            WHERE status IN ('submitting','submitted') OR cleanup_state IN ('deleting','submitted')
            OR (? AND cleanup_state='uncertain')
            UNION SELECT parent_name AS name FROM directory_clears
            WHERE organizer_run_id IS NULL AND (state IN ('queued','running') OR (? AND state='uncertain'))""",
                               (include_uncertain, include_uncertain))
        return any(overlaps(folder, row['name']) for row in rows)

    def active_deletion(self, path):
        mount = self.guangya_mount()
        return path.startswith(mount + '/') and self.cloud_busy(
            dirname(path[len(mount):]), include_uncertain=True)

    def suspend_cleanup(self, step, *, transaction=None):
        if step['source'].startswith(self.guangya_mount() + '/'):
            writer = self.store if transaction is None else transaction
            writer.execute("""UPDATE jobs SET cleanup_state='blocked', cleanup_error='原文件已由自动整理登记移动'
                WHERE cleanup_state='pending' AND id IN (SELECT job_id FROM cleanup_claims WHERE file_id=?)""",
                (step['entry']['id'],))

    @staticmethod
    async def fresh_children(drive, path, fresh_dirs):
        if path not in fresh_dirs:
            fresh_dirs[path] = await drive.children(path, refresh=True)
        return fresh_dirs[path]

    async def applying_entries(self, drive, step, reused_dirs=None):
        source, destination = step['source'], step['destination']
        fresh_dirs = {} if reused_dirs is None else reused_dirs
        current_entries = await self.fresh_children(drive, dirname(source), fresh_dirs)
        next_entries = await self.fresh_children(drive, dirname(destination), fresh_dirs)
        return find_exact(current_entries, basename(source)), find_exact(next_entries, basename(destination))

    async def applying_entries_fresh(self, drive, step):
        fresh_dirs = {}
        current, target = await self.applying_entries(drive, step, reused_dirs=fresh_dirs)
        return current, target, fresh_dirs

    def current_wash_rule(self, config, plan):
        if plan.get('manual_remove') or not plan.get('retired'):
            return True
        rule_id = config['quality']
        # Legacy accepted upgrades lack a rule hash. Replan untouched operations,
        # but never retire an old copy based on an unverifiable partial upgrade.
        if plan.get('wash_rejection') == 'duplicate_sha1' and not plan.get('duplicate_copy'):
            return False
        snapshot = plan.get('wash_rule') or plan.get('wash_rejection')
        return snapshot == wash_rule_key(rule_id, self.rules(config).quality.get(rule_id))

    def memory_conflict(self, plan):
        hit = plan.get('memory_hit')
        if hit and (hit.get('mode') != 'exact' or not self.store.rows(
                """SELECT 1 FROM organizer_name_memory WHERE id=? AND version=?
                   AND (source_kind='manual' OR verified_count>=2)""", (hit['id'], hit.get('version')))):
            return True
        alias = plan.get('identity_alias')
        if not alias:
            return False
        manual = self.store.recall_name_memory([alias], kind_hint=plan.get('kind'),
                                               year_hint=plan.get('year'), manual_only=True)
        return bool((manual and manual['tmdb_id'] != plan['tmdb'])
                    or self.store.rejected(alias, plan.get('kind'), plan.get('tmdb')))

    def remember_archive(self, plan, config):
        try:
            if hit := plan.get('memory_hit'):
                self.store.touch_name_memory(hit['id'], hit['version'])
            if sample := plan.get('alias_sample'):
                incoming = plan['incoming']
                sha = _trusted_sha1(incoming.get('optical_hash'))
                # Store an opaque deduplication key only. OM owns the file metadata.
                evidence = (['sha1', sha[1], incoming['size']] if sha else
                            ['cd2', config['cd2_url'], incoming['id']])
                if sha or incoming['id']:
                    self.store.learn_alias(sample, hashlib.sha256(json.dumps(evidence).encode()).hexdigest())
        except sqlite3.Error:
            logger.warning('归档成功，片名记忆保存失败', exc_info=True)

    def record_om_archive(self, plan, archive):
        if self.om_cache is None or not archive:
            return
        incoming = plan['incoming']
        fingerprint = _trusted_sha1(incoming.get('optical_hash'))
        if fingerprint:
            try:
                self.om_cache.record_archive(
                    (*fingerprint, incoming['size'], archive['identity']),
                    basename(plan['destination']), archive['metadata'], miss=archive.get('miss'),
                )
            except (OSError, sqlite3.Error, ValueError, TypeError):
                logger.warning('Unable to save confirmed OM archive metadata', exc_info=True)

    async def submit_moves(self, context, group, ticket=None):
        drive, state, db = context.write_drive, context.state, self.store.db
        folder = dirname(group[0][1]['destination'])
        sources = [move.entry.path for move, _ in group]
        indexed = bool(group[0][0].write_generation)
        flags = {'batch_move': True}
        if indexed:
            flags['indexed_move'] = True
        payloads = [json.dumps({**plan, **flags}, ensure_ascii=False) for _, plan in group]
        sent = False

        def reserve():
            nonlocal sent
            state.check()
            latest = self.config(state.profile_id)
            if not latest['enabled'] or any(latest[k] != context.config[k] for k in PLAN_SETTINGS):
                raise BatchChanged
            with db:
                reserve_members(db, context, group, payloads)
                for move, plan in group:
                    if (self.memory_conflict(plan) or self.active_deletion(move.entry.path)
                            or self.active_deletion(plan['destination'])):
                        raise BatchChanged
                    self.suspend_cleanup(plan['steps'][0], transaction=db)
            if ticket:
                ticket.start_landing(sources[0], group[0][1]['destination'])
            sent = True
            state.progress.metrics['move_batches'] += 1
            state.progress.metrics['move_slots'] += INDEXED_MOVE_LIMIT if indexed else MOVE_BATCH_LIMIT
            state.progress.metrics['move_files'] += len(group)
            state.set_stage('applying', f'正在批量移动 {len(group)} 集到 {folder}')

        try:
            if ticket:
                async with ticket.gate.sending:
                    await drive.move_many(sources, folder, before_send=reserve)
            else:
                await drive.move_many(sources, folder, before_send=reserve)
        except BatchChanged:
            # No RPC was sent. Leave the first plan for normal reconciliation and
            # the remaining queue untouched, including any new manual review.
            return None
        except DriveError:
            if not sent:
                raise
            # A transport timeout can still have moved some or all of the inputs.
        if not sent:
            raise RuntimeError('批量移动未登记提交状态')

        state.set_stage('checking_receipt', f'正在核对 {len(group)} 集的移动回执')
        recorded, snapshots = await self.confirm_archive_steps(context, group, payloads, cursor=0)
        for move, plan in group[1:]:
            self.note_identification(context.run, move.entry, plan)
        return ArchiveBatch(tuple(move for move, _ in group), frozenset(recorded),
                            ArchiveBatch.snapshot(snapshots, dirname(sources[0])), ArchiveBatch.snapshot(snapshots, folder),
                            ticket.gate.epoch if ticket else 0,
                            {move.record['id']: (plan['destination'], payload)
                             for (move, plan), payload in zip(group, payloads, strict=True)})

    async def confirm_archive_steps(self, ctx, group, payloads, *, cursor, recovering=False):
        """One forced read per directory under the current gate, one verdict per file."""
        snapshots, confirmed = {}, set()
        with cd2_read_lane('receipt'):
            for move, plan in group:
                step = plan['steps'][cursor]
                try:
                    current, target = await self.applying_entries(ctx.write_drive, step, reused_dirs=snapshots)
                except Review:
                    continue
                except DriveError:
                    break
                if (current is None and matches(target, step['entry']) and target.path == step['destination']
                        and batch_hash_matches(target, move.entry, move.write_generation or plan.get('indexed_move'))):
                    confirmed.add(move.record['id'])
        recorded = record_receipts(self.store.db, group, payloads, confirmed, cursor=cursor,
                                   defer_recheck=self.defer_recheck if recovering else None)
        return recorded, snapshots

    async def recover_archive_batch(self, ctx, prefix, gate):
        """Rejoin the normal batch finisher without submitting a move or replaying a rename."""
        first = prefix[0][0]
        folder, source = dirname(first['destination']), dirname(first['source'])
        group = [(ReadyMove(entry, row, None, '', asyncio.Event()), plan) for row, plan, entry in prefix]
        payloads = [row['plan'] for row, _, _ in prefix]
        async with gate.resume(first['source'], first['destination']):
            ctx.state.check()
            if first['state'] == 'planned':
                # These landings are already confirmed. No permission to skip any rename preflight.
                cursor, accepted, snapshots = 1, {row['id'] for row, _, _ in prefix}, {}
            else:
                cursor = first['cursor'] + 1
                accepted, snapshots = await self.confirm_archive_steps(
                    ctx, group, payloads, cursor=first['cursor'], recovering=True)
                ctx.state.index_counts['local_receipt_files'] += len(group)
                ctx.state.index_counts['local_receipt_batches'] += 1
            if accepted and source not in snapshots:
                with cd2_read_lane('receipt'), suppress(DriveError):
                    snapshots[source] = await ctx.write_drive.children(source, refresh=True)
            batch = ArchiveBatch(tuple(move for move, _ in group), frozenset(accepted),
                                 ArchiveBatch.snapshot(snapshots, source), ArchiveBatch.snapshot(snapshots, folder), gate.epoch,
                                 {row['id']: (row['destination'], row['plan']) for row, _, _ in prefix})
        await self.finish_archive_batch(ctx, batch, None, gate, cursor=cursor)

    async def finish_archive_batch(self, ctx, batch, finish_move, gate, *, cursor=1):
        """Only combine receipts. Each rename still obtains its own fresh preflight."""
        state = ctx.state
        deferred = []
        empty = batch.source_entries is None or all(is_subtitle(e) for e in batch.source_entries)
        subtitles = BatchSubtitles(batch)
        if batch.source_entries is None:
            subtitles.invalidate()

        def finish(member, outcome=None):
            if outcome:
                self.note_touched_folder(state, ctx.config, member.entry.path, empty and outcome.may_be_empty)
            self.log_result(ctx.run, member.record['id'])
            if finish_move is not None:
                state.processed += 1
                finish_move(member)

        def confirmed_slices(members, confirmed, *, single_first=False):
            entries = iter(members)
            head = (tuple(islice(entries, 1)),) if single_first else ()
            for group in chain(head, batched(entries, ARCHIVE_SLICE)):
                state.check()
                ready = []
                for member in group:
                    if member.record['id'] in confirmed:
                        ready.append(member)
                    else:
                        finish(member)
                if ready:
                    yield ready

        # Each slice shares a reservation, never a rename preflight. Re-check
        # each member after admission so a stale plan cannot change the locked path.
        async def apply_slice(ready, step):
            first = ready[0]
            target, _ = batch.reservations[first.record['id']]
            async with gate.resume(first.entry.path, target) as owner:
                subtitles.check_epoch(gate.epoch)
                for member in ready:
                    state.check()
                    row = batch.current(self.store, member, step)
                    if not row:
                        raise ScanStopped
                    state.progress.moving_file = member.entry.name
                    with cd2_read_lane('status', borrow_idle=True):
                        result = await self.apply(ctx.write_drive, row, ctx.config, ctx.run, lookup=ctx.lookup,
                                                  defer_rename=step == 1, owner=owner, subtitles=subtitles)
                    if result.awaiting_rename:
                        deferred.append((member, row))
                    else:
                        finish(member, result)

        async def confirm_pending():
            first, row = deferred[0]
            async with gate.resume(first.entry.path, row['destination']):
                state.check()
                confirmed, snapshots = await self.confirm_archive_steps(
                    ctx, [(m, json.loads(r['plan'])) for m, r in deferred],
                    [r['plan'] for _, r in deferred], cursor=1)
                entries = snapshots.get(dirname(row['destination']))
                subtitles.check_epoch(gate.epoch)
                if entries is not None and not subtitles.refresh:
                    subtitles.names = {e.name.casefold() for e in entries}
            for ready in confirmed_slices((member for member, _ in deferred), confirmed):
                await apply_slice(ready, 2)
            deferred.clear()

        # Use the existing early receipt for just the first mixed-pack episode.
        # Other batches and resumed intents retain their original slice size.
        def early_receipt_due():
            return (len(batch.moves) > MOVE_BATCH_LIMIT and not state.progress.metrics['archived']
                    and not state.index_counts['local_first_receipt'])

        single_first = cursor == 1 and batch.moves[0].mixed_pack and early_receipt_due()
        for ready in confirmed_slices(batch.moves, batch.confirmed, single_first=single_first):
            await apply_slice(ready, cursor)
            # Larger local batches must not hold the first STRM handoff behind
            # 32 serial rename preflights. Claim this one early read before awaiting.
            if deferred and early_receipt_due():
                state.index_counts['local_first_receipt'] += 1
                await confirm_pending()
        if deferred:
            await confirm_pending()

    async def archive_siblings(self, batch, first_plan, fresh_dirs):
        """Plan only a contiguous group whose landings and final names are independent."""
        ctx = batch.context
        folder = dirname(first_plan['destination'])
        source = dirname(batch.first.entry.path)
        if (not batch.queue.upcoming() or not ctx.write_drive.supports_move_many
                or not self.native_recycle(source) or not self.native_recycle(folder)
                or source == folder or source not in fresh_dirs or folder not in fresh_dirs):
            return None
        # Let already running same-show checks publish without another RPC.
        # Never wait for new discovery or hold the planning turn behind a slow lookup.
        if len(batch.queue.upcoming()) < batch.queue.batch_limit - 1:
            try:
                async with asyncio.timeout(.01):
                    for check in ctx.state.progress.active_checks:
                        if check.series == batch.first.series:
                            await check.published.wait()
            except TimeoutError:
                pass
        ctx.state.check()
        group, reserved = [], set()
        for move in batch_prefix(batch):
            entry = move.entry
            try:
                current = find_exact(fresh_dirs[source], entry.name)
                if not self.recyclable_video(current, asdict(entry)):
                    break
                if move.write_generation and same_trusted_sha1(current, entry) is not True:
                    break
                plan = first_plan if not group else await self.plan(
                    ctx.write_drive, ctx.lookup, ctx.rules, ctx.config, entry, ctx.scope,
                    identified=move.identified, fresh_dirs=fresh_dirs)
                if not simple_move(plan, entry, folder) or self.memory_conflict(plan):
                    break
                names = {entry.name, basename(plan['destination'])}
                folded = {name.casefold() for name in names}
                if (len(folded) != len(names) or reserved.intersection(folded)
                        or any(find_exact(fresh_dirs[folder], name) for name in names)):
                    break
            except TMDBUnavailable:
                raise
            except (Review, DriveError, LookupError, ValueError):
                break
            reserved.update(folded)
            group.append((move, plan))
        return group if len(group) > 1 else None

    async def collect_wash_siblings(self, batch, fresh_dirs, *, late=False):
        """Plan candidates only. Their source identities must be checked after native paging."""
        ctx = batch.context
        ids = {move.entry.id for move, _ in batch.members}
        planned = {(m.identified.relative, m.identified.clues.tmdb) for m, _ in batch.members} if late else None
        for move in batch.queue.upcoming(recycle=True)[len(batch.members) - 1:]:
            if not eligible_sibling(batch.first, move, ids, action=batch.first.record['review_action']):
                break
            # New arrivals can reuse any archive already planned for this batch.
            # Each of those folders still needs its own final identity check.
            if planned is not None and (
                    (move.identified.relative, move.identified.clues.tmdb) not in planned
                    or any(dirname(path) not in fresh_dirs for path in move.identified.duplicate_paths)):
                break
            ctx.state.check()
            try:
                if self.store.rows('SELECT 1 FROM directory_clear_claims WHERE file_id=?', (move.entry.id,)):
                    break
                other = await self.plan(ctx.write_drive, ctx.lookup, ctx.rules, ctx.config, move.entry,
                                        ctx.scope, identified=move.identified, fresh_dirs=fresh_dirs, lookahead=True)
            except TMDBUnavailable:
                raise
            except (Review, DriveError, LookupError, ValueError):
                break
            if (not other.get('wash_rejection') or self.memory_conflict(other)
                    or len(other['steps']) != 1 or other['steps'][0]['mode'] != 'recycle'
                    or other['steps'][0]['source'] != move.entry.path):
                break
            if move.record['review_action'] and not other.get('duplicate_copy'):
                break
            ids.add(move.entry.id)
            batch.members.append((move, other))

    @staticmethod
    def manual_batch(context, first, remaining):
        """Only an uninterrupted FIFO prefix of independently authorized removals."""
        rows = []
        for row in (first, *islice(remaining, RECYCLE_BATCH_LIMIT - 1)):
            plan = json.loads(row['plan'])
            steps = plan.get('steps', ())
            if (dirname(row['source']) != dirname(first['source']) or not plan.get('manual_remove')
                    or plan.get('auto_clip') or len(steps) != 1 or steps[0]['mode'] != 'recycle'
                    or steps[0]['source'] != row['source'] or steps[0]['destination'] != NATIVE_RECYCLE
                    or plan['destination'] != NATIVE_RECYCLE or steps[0].get('clear_id')
                    or any(plan['settings'].get(k) != context.config[k] for k in PLAN_SETTINGS)):
                break
            entry = Entry(**steps[0]['entry'])
            if entry.path != row['source'] or entry.fingerprint != (row['file_id'], row['size'], row['modified']):
                break
            rows.append((ReadyMove(entry, row, None, '', asyncio.Event()), plan))
        if len(rows) > 1:
            return MoveBatchContext(context, None, rows[0][0], manual_rows=tuple(rows[1:]))

    def verify_removal_batch(self, batch, entries, files, items, parent_id):
        ids = {parent_id, batch.first.entry.id}
        siblings = batch.manual_rows or ((move, None) for move in batch.queue.upcoming(recycle=True))
        for move, plan in siblings:
            if not move or move.identified is not None or dirname(move.entry.path) != dirname(batch.first.entry.path):
                break
            entry = move.entry
            try:
                current = find_exact(entries, entry.name)
                if not plan:
                    if (move.record['review_action'] or not current or current.fingerprint != entry.fingerprint
                            or same_trusted_sha1(current, asdict(entry)) is False):
                        break
                    plan = self.clip_plan(current, batch.context.config)
                    if plan['clip_owner'] != batch.members[0][1]['clip_owner']:
                        break
                if (entry.id in ids or not self.recyclable_video(current, plan['steps'][0]['entry'])
                        or current.account != entry.account or self.active_deletion(entry.path)
                        or self.store.rows('SELECT 1 FROM directory_clear_claims WHERE file_id=?', (entry.id,))):
                    break
                item = self.native_video(files, entry)
            except Review:
                break
            items.append(item)
            ids.add(entry.id)
            batch.members.append((move, plan))

    async def verify_wash_batch(self, batch, entries, files, items, parent_id):
        """Use a separate final archive snapshot per folder, never the planning cache."""
        ctx = batch.context
        first_folder = batch.members[0][1]['wash_basis']['folder']
        verified = {}
        for move, plan in batch.members[1:]:
            ctx.state.check()
            basis = plan['wash_basis']
            folder = basis['folder']
            try:
                if move.entry.id == parent_id:
                    break
                current = find_exact(entries, move.entry.name)
                if not self.recyclable_candidate(current, plan['steps'][0]['entry'], plan):
                    break
                item = self.native_video(files, current)
                if folder != first_folder:
                    if folder not in verified:
                        verified[folder] = await ctx.write_drive.children(folder, refresh=True)
                    self.verify_duplicate(plan, verified[folder], current)
                    if archive_video_key(verified[folder]) != basis['videos']:
                        break
                elif basis != batch.members[0][1]['wash_basis']:
                    break
            except (Review, DriveError):
                break
            items.append(item)
        # Leave the entire unverified suffix queued. The first folder is
        # checked by recycle_video immediately before the transaction.
        del batch.members[len(items):]

    @staticmethod
    def recyclable_video(current, identity):
        return (matches(current, identity) and current.id and not current.read_only and video(current)
                and current.path == identity['path'] and current.modified == identity['modified']
                and same_trusted_sha1(current, identity) is not False)

    def recyclable_candidate(self, current, identity, plan):
        require_hash = plan.get('duplicate_copy') or plan.get('local_winner')
        return self.recyclable_video(current, identity) and (
            not require_hash or same_trusted_sha1(current, identity) is True)

    async def recycle_page_hints(self, batch, plan, identity, parent_path, fresh_dirs):
        """Locate relevant pages only. Earlier snapshots never authorize a delete."""
        wanted = {identity['id']}
        if batch:
            batch.members.append((batch.first, plan))
            if not plan.get('manual_remove'):
                await self.collect_wash_siblings(batch, fresh_dirs)
                wanted.update(m.entry.id for m, _ in batch.members)
            elif batch.manual_rows:
                wanted.update(m.entry.id for m, _ in batch.manual_rows)
            else:
                for move in batch.queue.upcoming(recycle=True):
                    if move.identified is not None:
                        break
                    wanted.add(move.entry.id)
            batch.context.state.check()
        elif not (plan.get('manual_remove') or plan.get('wash_rejection')):
            # After a restart there may be no preceding move receipt. In that
            # case read the entire native listing so subtitles are not omitted.
            if not fresh_dirs or parent_path not in fresh_dirs:
                return set()
            wanted.add(plan['incoming']['id'])
            wanted.update(e.id for e in fresh_dirs[parent_path] if is_subtitle(e)
                          and subtitle_suffix_for_video(basename(identity['path']), e.name))
        return wanted

    @staticmethod
    def native_video(files, entry):
        found = [f for f in files if f['name'] == entry.name or f['id'] == entry.id]
        if (len(found) != 1 or found[0]['id'] != entry.id or found[0]['name'] != entry.name
                or found[0]['kind'] != 1 or str(found[0]['size']) != str(entry.size)):
            raise Review('光鸭与 CD2 文件身份不一致，未提交回收')
        return found[0]

    async def confirm_wash_batch(self, batch):
        ctx = batch.context
        step = batch.members[0][1]['steps'][0]
        token = step['clear_id']
        parent = dirname(step['source'])
        progress = ctx.state.progress
        progress.awaiting_recycle += len(batch.members)
        started = time.monotonic()
        try:
            try:
                confirmed = await self.directory_clear.file_receipt(token, step['owner'])
                outcome = 'retired' if confirmed else 'uncertain'
            except TaskFailed:
                outcome = 'review'
        finally:
            progress.receipt_seconds += time.monotonic() - started
            progress.awaiting_recycle -= len(batch.members)
        async with self.operation_lock:
            hold = outcome == 'uncertain' and self.store.rows("""SELECT 1 FROM directory_clear_parts
                WHERE clear_id=? AND state IN ('deleting','uncertain') AND task=''""", (token,))
            with self.store.db as db:
                for move, plan in batch.members:
                    if hold:
                        plan['receipt_hold'] = True
                        message = '光鸭回收已记录提交但未取得任务 ID，请人工核对回收站，不重复删除'
                    elif outcome == 'review':
                        message = '光鸭原生回收失败，请核对原任务'
                    elif outcome == 'uncertain':
                        message = '光鸭原生回收结果待核对，不重复删除'
                    else:
                        message = plan['message']
                    db.execute("""UPDATE organizer_files SET state=?,cursor=?,plan=?,message=?,updated=?
                        WHERE id=? AND state='moving' AND cursor=0 AND json_extract(plan,'$.steps[0].clear_id')=?""",
                        (outcome, int(outcome == 'retired'), json.dumps(plan, ensure_ascii=False), message,
                         time.time(), move.record['id'], token))
            if outcome == 'retired':
                try:
                    await ctx.write_drive.children(parent, refresh=True)
                except DriveError:
                    if ctx.run:
                        self.note(ctx.run, f'光鸭已回收，CD2 父目录刷新失败：{parent}', 'warning')
        for move, plan in batch.members:
            if ctx.run and outcome == 'retired':
                self.note(ctx.run, f'已移入光鸭原生回收站：{move.entry.path}')
            self.note_touched_folder(ctx.state, ctx.config, move.entry.path, outcome == 'retired')
            ctx.state.processed += 1
            self.log_result(ctx.run, move.record['id'])

    @detail_work('retained')
    async def confirm_retained_version(self, drive, plan, config):
        """A delayed final recycle receipt is not proof the winner still exists."""
        path = plan['destination']
        if not path.startswith(config['archive'] + '/') or path != plan.get('replacement'):
            raise Review('洗版保留版本路径不符，暂停归档')
        winner = find_exact(await drive.children(dirname(path), refresh=True), basename(path))
        if (not matches(winner, plan['incoming']) or winner.read_only
                or same_trusted_sha1(winner, plan['incoming']) is False):
            raise Review('回收回执已确认，归档保留版本已变化，暂停归档')
        if config.get('guangya_native'):
            landing = plan.get('native_landing')
            if (not landing or landing != dict(path=path, modified=winner.modified)
                    or same_trusted_sha1(winner, plan['incoming']) is not True):
                raise Review('回收回执已确认，光鸭保留版本指纹或时间不符')
            await drive._inner.verify_file(winner)

    @detail_work('recycle')
    async def recycle_video(self, drive, record, config, plan, cursor, run, unknown, batch=None, fresh_dirs=None,
                            recovery_receipts=None, *, defer_poll=False):
        """The caller holds the shared cloud write lock across verification and submission."""
        clear = self.directory_clear
        step = plan['steps'][cursor]
        jid, path = record['id'], step['source']
        parent_path = dirname(path)
        owner = self.store.get('cloud_cache_owner')
        incoming = plan.get('manual_remove') or plan.get('wash_rejection')
        root = config['source' if incoming else 'archive']
        native = drive._inner if config.get('guangya_native') else None
        last_members = None
        if (not clear or not owner or not self.native_recycle(root) or not path.startswith(root + '/')
                or (incoming and path != record['source'])):
            self.update(jid, message='光鸭未登录或回收路径无法核实，保留文件')
            return False
        if run:
            run.set_stage('checking_receipt' if unknown else 'applying',
                          f'正在核对光鸭原生回收{"回执" if unknown else "目标"}：{path}', basename(path))
        if not unknown:
            if native:
                # The parent can be the inbox itself, whose parent is outside
                # the authorized tree. children() attests it before listing.
                parent, _ = await native.parent(path)
            else:
                parent = find_exact(await drive.children(dirname(parent_path), refresh=True), basename(parent_path))
                parent = await confirm_indexed_folder(drive, parent)
            if not parent or not parent.directory or not parent.id or parent.read_only:
                raise Review('无法核实光鸭父目录')
            identity = step['entry']
            if native and incoming:
                # Select the single source by the persisted revision. The
                # independent detail and *complete* final listing below must
                # both prove that exact identity before we can claim it.
                candidate = checkpoint_entry(identity)
                if candidate.path != path or candidate.fingerprint != (record['file_id'], record['size'], record['modified']):
                    raise Review('回收源件与原任务不一致，保留原件')
                entries = [candidate]
            elif native:
                # Selection only. The landing list can never authorize a deletion.
                entries = (fresh_dirs or {}).get(parent_path)
                if entries is None:
                    entries = await drive.children(parent_path, refresh=True)
            else:
                wanted = await self.recycle_page_hints(batch, plan, identity, parent_path, fresh_dirs)
                try:
                    files = await clear.native_pages.lookup(clear.cloud, owner, parent.id, wanted)
                except Exception as error:
                    raise Review('光鸭目录读取失败，未提交回收') from error
                # Recheck CD2 after potentially long native pagination.
                entries = await drive.children(parent_path, refresh=True)
            current = find_exact(entries, basename(path))
            if not self.recyclable_candidate(current, identity, plan):
                raise Review('待回收视频身份已变化，保留原文件')
            expected_account = identity.get('account', '')
            if native:
                if (expected_account != account_key(owner) or current.path != identity['path']
                        or current.modified != identity['modified'] or same_trusted_sha1(current, identity) is not True):
                    raise Review('光鸭回收账号或指纹不符，保留原件')
            if plan.get('manual_remove') and current.account != expected_account:
                raise Review('回收源账号已变化，保留原文件')
            if plan.get('auto_clip') and (
                    owner != plan.get('clip_owner')
                    or clip_kind(current, root, self.cached_duration) != plan['auto_clip']):
                raise Review('非影视片段身份或分类改变，未提交回收')
            targets = [current]
            retained = []
            if not incoming:
                replacement = find_exact(entries, basename(plan['replacement']))
                if (not matches(replacement, plan['incoming']) or replacement.id == current.id
                        or same_trusted_sha1(replacement, plan['incoming']) is False):
                    raise Review('新版本在归档目录中无法核实，旧版本需保留')
                if native:
                    landing = plan.get('native_landing')
                    if (replacement.path != plan['replacement'] or
                            (landing and (landing['path'] != replacement.path
                                          or landing['modified'] != replacement.modified)) or
                            same_trusted_sha1(replacement, plan['incoming']) is not True):
                        raise Review('新版本的完整路径或指纹无法核实，旧版本需保留')
                    retained.append(replacement)
                # A subtitle shared with another version must remain available to that version.
                others = [e.name for e in entries if video(e) and e.id != current.id]
                if native:
                    # The winning file can still have its temporary landing
                    # name until this recycle releases the final name.
                    others.append(basename(plan['destination']))
                targets.extend(e for e in entries if is_subtitle(e) and not e.read_only
                               and subtitle_suffix_for_video(current.name, e.name)
                               and not any(subtitle_suffix_for_video(name, e.name) for name in others))
            ids = {e.id for e in targets}
            if (len(ids) != len(targets) or len(ids) > 100 or not all(ids) or parent.id in ids
                    or any(self.store.rows('SELECT 1 FROM directory_clear_claims WHERE file_id=?', (fid,))
                           for fid in ids)):
                raise Review('光鸭回收目标重复或已有提交记录，请核对原回执')
            if native:
                if plan.get('wash_rejection'):
                    folder = plan['wash_basis']['folder']
                    residents = (fresh_dirs or {}).get(folder)
                    if residents is None:
                        residents = await drive.children(folder, refresh=True)
                    self.verify_duplicate(plan, residents, current)
                    keep = [plan['duplicate_copy']] if plan.get('duplicate_copy') else plan.get('native_residents')
                    if not keep:
                        raise Review('缺少可核对的保留版本，保留原件')
                    for expected in keep:
                        resident = find_exact(residents, basename(expected['path']))
                        if (not matches(resident, expected) or resident.path != expected['path']
                                or resident.modified != expected['modified'] or self.active_deletion(resident.path)
                                or same_trusted_sha1(resident, expected) is not True):
                            raise Review('归档保留版本已变化，保留原件')
                        retained.append(resident)
                verification_started = time.monotonic()
                files, last_members = await native.verify_recycle(
                    parent, targets, retained, companions=entries if not incoming and len(targets) > 1 else None)
            items = []
            for entry in targets + ([] if incoming else [replacement]):
                item = self.native_video(files, entry)
                if entry.id in ids:
                    items.append(item)
            if batch:
                if plan.get('manual_remove'):
                    self.verify_removal_batch(batch, entries, files, items, parent.id)
                else:
                    await self.collect_wash_siblings(batch, fresh_dirs, late=True)
                    await self.verify_wash_batch(batch, entries, files, items, parent.id)
                batch.context.state.check()
            if plan.get('wash_rejection'):
                basis = plan['wash_basis']
                final = await drive.children(basis['folder'], refresh=True)
                self.verify_duplicate(plan, final, current)
                if native and any(find_exact(final, kept.name) != kept for kept in retained):
                    raise Review('归档保留版本指纹已变化，保留候选视频')
                if batch:
                    for i, (move, other) in enumerate(batch.members[1:], 1):
                        if other['wash_basis']['folder'] == basis['folder']:
                            try:
                                self.verify_duplicate(other, final, find_exact(entries, move.entry.name))
                            except Review:
                                # Only consume the proven prefix. Leave the rest in the original queue.
                                del batch.members[i:]
                                del items[i:]
                                break
                if archive_video_key(final) != basis['videos']:
                    raise Review('归档版本已变化，保留候选视频')
            if run:
                run.check()
            latest = self.config(record['profile_id'])
            if (not latest['enabled'] or any(latest[k] != config[k] for k in PLAN_SETTINGS)
                    or owner != self.store.get('cloud_cache_owner') or self.active_deletion(path)
                    or not self.current_wash_rule(latest, plan) or self.memory_conflict(plan)):
                raise Review('整理方案、账号或清理状态已变化，未提交回收')
            expected_plan = json.dumps(plan, ensure_ascii=False) if native else (record['plan'] if batch else None)
            step.update(clear_id=uuid.uuid4().hex, owner=owner)

            def verify_auto_recycle():
                if not native or not incoming or not run or len(items) != 1 or batch:
                    raise Review('识别失败自动回收缺少独立源件授权，保留原件')
                if plan.get('title_reply_version') != TITLE_REPLY_VERSION:
                    raise Review('旧计划缺少完整的片名识别证据，保留原件')
                run.check()
                native.check(path)
                live = self.config(record['profile_id'])
                if (not live['enabled'] or any(live[k] != config[k] for k in PLAN_SETTINGS)
                        or owner != self.store.get('cloud_cache_owner') or self.active_deletion(path)
                        or record['scope'] != organizer_scope(live, native.source, record['profile_id'])
                        or plan.get('native_retirement') != native.policy['seal']
                        or not self.can_recycle_unidentified(live, current, record)):
                    raise Review('识别失败自动回收授权或源件状态已变化，保留原件')
                if not self.store.rows("""SELECT 1 FROM organizer_files f
                        JOIN organizer_runs r ON r.profile_id=f.profile_id
                        WHERE r.id=? AND r.state='running' AND f.id=? AND f.profile_id=? AND f.scope=?
                          AND f.state='planned' AND f.cursor=0 AND f.plan=? AND f.updated=?
                          AND f.source=? AND f.file_id=? AND f.size=? AND f.modified=?
                          AND f.review_action='' AND f.depends_on_id IS NULL""",
                        (run.id, jid, record['profile_id'], record['scope'], expected_plan, record['updated'],
                         path, *current.fingerprint)):
                    raise Review('整理任务或回收计划已变化，保留原件')
                if time.monotonic() - verification_started >= 10:
                    raise Review('识别失败自动回收核验已过期，保留原件')

            def stage_recycle():
                if plan.get('auto_unidentified'):
                    verify_auto_recycle()
                if native:
                    native.check(path)
                    if (not latest.get('guangya_native') or latest.get('native_account') != native.account
                            or any(self.active_deletion(e.path) for e in targets + retained)):
                        raise Review('原生回收授权或保留版本状态已变化，未提交回收')
                if guard := plan.get('local_winner'):
                    verify_generation(self.store.db, guard)
                if batch and batch.manual_rows and not self.store.rows(
                        """SELECT 1 FROM organizer_files WHERE id=? AND updated=? AND review_action='remove'
                           AND source=? AND file_id=? AND size=? AND modified=? AND scope=? AND profile_id=?""",
                        (jid, record['updated'], path, *current.fingerprint, record['scope'], record['profile_id'])):
                    raise Review('首条人工回收记录已变化，未提交回收')
                moved = self.store.db.execute("""UPDATE organizer_files SET state='moving',plan=?,
                    message='等待光鸭原生回收回执',retry_at=0,retry_count=0,updated=?
                    WHERE id=? AND state='planned' AND cursor=? AND (? IS NULL OR plan=?)""",
                    (json.dumps(plan, ensure_ascii=False), time.time(), jid, cursor,
                     expected_plan, expected_plan))
                if not moved.rowcount:
                    raise Review('回收步骤已变化，未提交删除')
                if batch:
                    for member, other in batch.members[1:]:
                        if guard := other.get('local_winner'):
                            verify_generation(self.store.db, guard)
                        if (not self.current_wash_rule(latest, other) or self.memory_conflict(other)
                                or self.active_deletion(member.entry.path) or self.active_deletion(other['destination'])):
                            raise Review('同批回收条件已变化，未提交回收')
                        other['steps'][0].update(clear_id=step['clear_id'], owner=owner)
                        if batch.manual_rows:
                            row = member.record
                            changed = self.store.db.execute("""UPDATE organizer_files SET state='moving',plan=?,
                                message='等待光鸭原生回收回执',retry_at=0,retry_count=0,updated=?
                                WHERE id=? AND profile_id=? AND scope=? AND state='planned' AND cursor=0
                                  AND review_action='remove' AND plan=? AND updated=? AND source=?
                                  AND file_id=? AND size=? AND modified=?""",
                                (json.dumps(other, ensure_ascii=False), time.time(), row['id'], record['profile_id'],
                                 record['scope'], row['plan'], row['updated'], member.entry.path, *member.entry.fingerprint))
                            if not changed.rowcount:
                                raise Review('人工回收计划已变化，未提交回收')
                            continue
                        changed = self.store.db.execute("""UPDATE organizer_files SET state='moving',plan=?,
                            destination=?,message='等待光鸭原生回收回执',retry_at=0,retry_count=0,updated=?
                            WHERE id=? AND state='waiting' AND cursor=0 AND profile_id=? AND scope=? AND source=?
                              AND file_id=? AND size=? AND modified=? AND review_action=? AND updated=?""",
                            (json.dumps(other, ensure_ascii=False), other['destination'], time.time(), member.record['id'],
                             record['profile_id'], record['scope'], member.entry.path, *member.entry.fingerprint,
                             member.record['review_action'], member.record['updated']))
                        if not changed.rowcount:
                            raise Review('同批回收步骤已变化，未提交回收')
                clear.queue_files(step['clear_id'], parent.id, parent_path[len(self.guangya_mount()):],
                                  items, run.id if run else None)

            try:
                auto = bool(plan.get('auto_unidentified'))
                if auto:
                    # Reject already revoked plans before queuing. The final
                    # check and claims run together inside the send callback.
                    verify_auto_recycle()
                await clear.submit_part({'id': step['clear_id']}, 0, [item['id'] for item in items],
                                        organizer_owner=owner, stage=stage_recycle, reserve_on_send=auto)
            except ValueError as error:
                raise Review(str(error)) from error
            if batch:
                progress = batch.context.state.progress
                if run:
                    run.duplicate_skipped += sum(bool(other.get('skipped_recognition')) for _, other in batch.members[1:])
                progress.recycle_batches += 1
                progress.recycle_files += len(items)
                return batch
        elif clear.unsent_files(step['clear_id']):
            # Older builds could crash before committing the submission marker.
            with self.store.db as db:
                db.execute("""UPDATE directory_clears SET state='blocked',error='提交前中断'
                    WHERE id=? AND state='organizer_files'""", (step['clear_id'],))
                db.execute("""UPDATE organizer_files SET state='review',message='回收提交前中断，请重新确认',
                    plan=CASE WHEN cursor=0 THEN '' ELSE plan END, retry_at=0,retry_count=0,updated=?
                    WHERE id=? AND state IN ('moving','uncertain') AND cursor=?""", (time.time(), jid, record['cursor']))
            return False
        if defer_poll and native and self.store.rows(
                """SELECT 1 FROM directory_clear_parts WHERE clear_id=? AND part=0
                   AND state IN ('submitted','done','blocked') AND task<>''""", (step['clear_id'],)):
            native.invalidate(parent_path, path)
            drive._invalidate(parent_path, path)
            if not unknown:
                self.update(jid, state='uncertain', message='已提交旧版回收，等待光鸭回执')
            return ApplyResult(pending_wash=True)
        # A recovered batch may span multiple rows. Poll its task once per
        # scan, including a still-pending result. Never reuse across accounts.
        shared = recovery_receipts if unknown and (plan.get('wash_rejection') or plan.get('manual_remove')) and owner == step['owner'] else None
        key = step['clear_id'], step['owner'], parent_path
        reused = shared is not None and key in shared
        if reused:
            confirmed = shared[key]
        else:
            try:
                confirmed = await clear.file_receipt(step['clear_id'], step['owner'])
            except TaskFailed:
                confirmed = None
            if shared is not None:
                shared[key] = confirmed
        if confirmed is None:
            raise Review('光鸭原生回收失败，请核对原任务')
        if not confirmed:
            if self.store.rows("""SELECT 1 FROM directory_clear_parts
                    WHERE clear_id=? AND state IN ('deleting','uncertain') AND task=''""", (step['clear_id'],)):
                plan['receipt_hold'] = True
                self.update(jid, state='uncertain', plan=json.dumps(plan, ensure_ascii=False),
                            message='光鸭回收已记录提交但未取得任务 ID，请人工核对回收站，不重复删除')
                return False
            self.update(jid, state='uncertain', message='光鸭原生回收结果待核对，不重复删除')
            if (unknown and record['state'] == 'uncertain' and step['owner'] == owner
                    and self.store.rows("SELECT 1 FROM directory_clear_parts WHERE clear_id=? AND state='submitted'",
                                        (step['clear_id'],))):
                with self.store.db:
                    self.defer_recheck(record, 'uncertain', time.time())
            return False
        if run:
            self.note(run, f'已移入光鸭原生回收站：{path}')
        if reused:
            return True
        if native:
            # Invalidate both views. A subsequent rename rechecks its target
            # itself. Only an inbox suspected to be empty needs a cleanup job.
            native.invalidate(parent_path, path)
            drive._invalidate(parent_path, path)
            if incoming and last_members is not False and parent_path != native.source.path:
                try:
                    folder = await native.source_folder(parent_path)
                    if last_members or await clear.native_empty_page(native, folder):
                        self.queue_native_empty(run, record['scope'], native, folder)
                except DriveError:
                    if run:
                        self.note(run, f'光鸭已回收，父目录刷新失败：{parent_path}', 'warning')
            return True
        with cd2_read_lane('receipt'):
            try:
                await drive.children(parent_path, refresh=True)
            except DriveError:
                if run:
                    self.note(run, f'光鸭已回收，父目录刷新失败：{parent_path}', 'warning')
                if not incoming:
                    raise
        return True

    async def apply_queued(self, context, record, **options):
        # A live writer can resume a confirmed wash, including after a restart
        # or when the plan has more than one old version to retire.
        run = context.run
        if run and run is self.active_run and run.progress.queues and context.config.get('guangya_native'):
            options['defer_wash'] = True
        outcome = await self.apply(context.write_drive, record, context.config, run,
                                   lookup=context.lookup, **options)
        if outcome.pending_wash:
            # The directory remains reserved, but the write gate is free.
            await self.receipts.step(submitted=record['id'])
        return outcome

    async def apply(self, drive, record, config, run=None, lookup=None, refreshed_parents=None, *,
                    prepare=None, batch=None, recovery_receipts=None, defer_rename=False, owner=None,
                    subtitles=None, defer_wash=False) -> ApplyResult:
        jid = record['id']
        checked_receipt = False
        profile_id = record['profile_id']

        async def get_english_title(filename):
            if plan.get('en_title'):
                return plan['en_title']
            kind = plan.get('kind') or ('tv' if SEASON.fullmatch(basename(dirname(plan['destination']))) else 'movie')
            tmdb = plan.get('tmdb')
            if not tmdb:
                return ''
            active_lookup = lookup or TMDB(
                self.http, config, self.rules(config), store=self.store, profile_id=profile_id,
                run_id=run.id if run else None, preview=False, pool=self.tmdb_pool,
            )
            try:
                title = _safe_name(await active_lookup.english_title(kind, tmdb, filename))
            except LookupError:
                return ''
            if title:
                plan['en_title'] = title
            return title

        try:
            gate = batch.queue.gate if batch and isinstance(batch.queue, DirectoryPrefix) else None
            if owner is not None and (owner not in owner.gate.active or owner.gate.external is not self.operation_lock):
                raise RuntimeError('批量归档的目录写入权限已失效')
            guard = gate.enter(recycle=recycle_hint(batch.first)) if gate else self.operation_lock
            async with (nullcontext(owner) if owner else guard) as acquired:
                ticket = acquired if gate else None
                fresh_dirs = NativePlanReads(batch, ticket) if prepare and config.get('guangya_native') else {}
                details = Counter() if isinstance(fresh_dirs, NativePlanReads) else None
                # Read the archive for a new decision and its first write under the same lock.
                if prepare is not None:
                    holds = run.archive_holds if run and config['organizer_strategy'] == 'local_index' else None
                    with archive_planning(holds), measuring_details(details):
                        record = await prepare(fresh_dirs, ticket)
                    if record is None:
                        return ApplyResult()
                if (not record['plan'] and record['state'] == 'planned' and not record['cursor']
                        and record.get('review_action') == 'remove'):
                    self.store.execute("""UPDATE organizer_files SET state='review',destination='',retry_at=0,
                        retry_count=0,message='丢弃计划为空，请重新确认',updated=?
                        WHERE id=? AND updated=? AND state='planned' AND cursor=0 AND plan='' AND review_action='remove'""",
                        (time.time(), jid, record['updated']))
                    return ApplyResult()
                if prepare is None and record['state'] == 'uncertain':
                    # The receipt worker can settle or defer a queued recovery while it waits for the lock.
                    if not self.store.rows('''SELECT 1 FROM organizer_files WHERE id=? AND state='uncertain'
                            AND cursor=? AND plan=? AND retry_count=?''',
                            (jid, record['cursor'], record['plan'], record['retry_count'])):
                        return ApplyResult()
                plan = json.loads(record['plan'])
                if config.get('guangya_native'):
                    native = drive._inner
                    if not isinstance(native, NativeDrive) or record['scope'] != organizer_scope(config, native.source, profile_id):
                        raise IncompleteDirectory('原生整理账号或源目录已发生变化')
                    if not retirement(plan):
                        if (prepare is None and record['state'] == 'planned' and not record['cursor']
                                and plan.get('native_archive') and not plan['native_archive'].get('pending')
                                and (basis := plan.get('wash_basis'))):
                            folder = await native.locate(basis['folder'])
                            entries = await native.children(folder.path, refresh=True) if folder else []
                            if archive_video_key(entries) != basis['videos']:
                                self.store.execute("""UPDATE organizer_files SET state='waiting',plan='',destination='',
                                    message='归档版本已变化，重新规划原生入库',updated=?,retry_at=0,retry_count=0
                                    WHERE id=? AND state='planned' AND cursor=0 AND plan=? AND updated=?""",
                                    (time.time(), jid, record['plan'], record['updated']))
                                return ApplyResult()
                        context = ScanContext(native, drive, native.source, lookup, None, config,
                                              record['scope'], run or ScanRun(0, profile_id))
                        result = dict(record)
                        with measuring_details(details):
                            departure, results, completed = await execute_archive(self, context, result, plan, fresh_dirs)
                        if departure and not departure.entries and all(r['state'] == 'done' for r, _ in results):
                            self.queue_native_empty(run, record['scope'], native, departure.parent)
                        for member, decision in results:
                            if member['state'] != 'done':
                                continue
                            if details is not None and decision.get('kind') == 'tv':
                                # Only fresh, completed ordinary episodes. Aggregate before
                                # dropping the turn's IDs. Never count directories or upgrades.
                                calls = details[member['file_id']]
                                bucket = ('unobserved', 'once', 'twice', 'three_plus')[min(calls, 3)]
                                native.index_counts['ordinary_tv_' + bucket] += 1
                                native.index_counts['ordinary_tv_details'] += calls
                            self.remember_archive(decision, config)
                            if lookup and decision.get('tmdb'):
                                lookup.record_confirmed_evidence(series_directory(member['source'], config['source']),
                                    member['id'], member['source'], decision.get('kind') or 'movie',
                                    decision['tmdb'], decision['destination'])
                        return ApplyResult(batch=completed)
                    if (plan.get('native_archive') or plan.get('native_recovery')
                            or plan.get('native_retirement') != native.policy['seal']):
                        raise IncompleteDirectory('原生淘汰计划与当前账号或目录不符，保留原件')
                    batch = None
                elif plan.get('native_archive') or plan.get('native_recovery') or plan.get('native_retirement'):
                    raise IncompleteDirectory('原生归档回执不可交给 CD2 重发')
                if (prepare is None and any(s['mode'] == 'recycle' for s in plan['steps'])
                        and not self.store.rows("""SELECT 1 FROM organizer_files
                            WHERE id=? AND cursor=? AND state=? AND plan=?
                              AND state IN ('planned','moving','uncertain')""",
                            (jid, record['cursor'], record['state'], record['plan']))):
                    raise ValueError('回收步骤已变化，请重新读取当前回执')
                rejection = plan.get('wash_rejection')
                manual_remove = plan.get('manual_remove', False)
                incoming_retirement = rejection or manual_remove
                cursor = record['cursor']
                unsubmitted = record['state'] == 'planned' and not cursor
                if ((unsubmitted and plan.get('auto_unidentified') and not config.get('recycle_unidentified'))
                        or any(plan['settings'][k] != config[k] for k in PLAN_SETTINGS)
                        or (unsubmitted and not self.current_wash_rule(config, plan))):
                    if unsubmitted:
                        if run and not manual_remove:
                            run.replanned += 1
                        self.update(jid, state='review' if manual_remove else 'waiting', plan='', destination='',
                                    message='方案已变化，请重新确认淘汰' if manual_remove else '整理配置有变化，将重新识别')
                    else:
                        self.update(jid, message='整理目录或洗版设置已有变化，请按记录核对原操作')
                    return ApplyResult()
                retired_folder = config['retired']
                if unsubmitted and any(step['retire'] and step['mode'] != 'recycle' and dirname(step['destination']) != retired_folder
                                       for step in plan['steps']):
                    self.update(jid, state='review' if manual_remove else 'waiting', plan='', destination='',
                                message='淘汰目录已变化，请重新确认' if manual_remove else '淘汰目录规则已变化，将重新核对')
                    return ApplyResult()
                if unsubmitted and self.memory_conflict(plan):
                    self.update(jid, state='waiting' if plan.get('memory_hit') else 'review',
                                plan='', destination='', message='片名记忆已变化或冲突，请重新核对')
                    return ApplyResult()
                basis = plan.get('wash_basis')
                if basis and unsubmitted and prepare is None and basis['folder'] not in fresh_dirs:
                    if rejection:
                        folder = await drive.stat(basis['folder'])
                    else:
                        folder = await self.folder(drive, config['archive'], basis['folder'], fresh_dirs=fresh_dirs)
                    entries = await self.fresh_children(drive, folder.path, fresh_dirs) if folder and folder.directory else []
                    if archive_video_key(entries) != basis['videos']:
                        self.update(jid, state='waiting', plan='', destination='', message='归档目录的版本已变化，将重新核对')
                        return ApplyResult()
                reserved_retire_names = set()
                latest_src_entries = None
                verified_handoff = None
                src_dir = dirname(record['source'])
                if (prepare is None and not incoming_retirement and cursor == len(plan['steps'])
                        and cursor and plan['steps'][-1]['mode'] == 'recycle'):
                    await self.confirm_retained_version(drive, plan, config)
                while cursor < len(plan['steps']):
                    step = plan['steps'][cursor]
                    if run:
                        run.check()
                    latest = self.config(profile_id)
                    if not latest['enabled'] or any(latest[k] != config[k] for k in PLAN_SETTINGS):
                        return ApplyResult()
                    unknown = cursor == record['cursor'] and record['state'] in ('moving', 'uncertain')
                    # Confirm in-flight operations regardless of newer rules. Once the cursor
                    # advances, re-check authorization before any further replacement writes.
                    if not unknown and cursor and any(s['retire'] for s in plan['steps'][cursor:]):
                        if self.memory_conflict(plan) or not self.current_wash_rule(latest, plan):
                            raise Review('移动后片名记忆或洗版规则已变化，保留旧版，请核对')
                    source, destination = step['source'], step['destination']
                    if not unknown and (self.active_deletion(source) or self.active_deletion(destination)):
                        self.update(jid, message='相关目录仍有云端转存或清理任务，稍后继续')
                        return ApplyResult()
                    if step['retire'] and step['mode'] != 'recycle' and not incoming_retirement and not unknown:
                        replacement_path = plan['replacement']
                        replacement_parent = dirname(replacement_path)
                        children = await self.fresh_children(drive, replacement_parent, fresh_dirs)
                        if not matches(find_exact(children, basename(replacement_path)), plan['incoming']):
                            raise Review('新版本在归档目录中无法核实，旧版本需保留')
                    if step['mode'] == 'recycle':
                        grouped = batch if (rejection and unsubmitted and len(plan['steps']) == 1
                                            and (not record['review_action'] or rejection == 'duplicate_sha1')) else None
                        if manual_remove and unsubmitted and batch and (batch.manual_rows or plan.get('auto_clip')):
                            grouped = batch
                        started = time.monotonic()
                        try:
                            result = await self.recycle_video(drive, record, config, plan, cursor, run, unknown,
                                                              grouped, fresh_dirs, recovery_receipts,
                                                              defer_poll=defer_wash and not incoming_retirement and cursor > 0)
                        finally:
                            if grouped:
                                grouped.context.state.progress.recycle_submit_seconds += time.monotonic() - started
                        if isinstance(result, MoveBatchContext):
                            return ApplyResult(batch=result)
                        if isinstance(result, ApplyResult):
                            return result
                        if not result:
                            return ApplyResult()
                        fresh_dirs.clear()
                        if unknown and not incoming_retirement and cursor + 1 == len(plan['steps']):
                            await self.confirm_retained_version(drive, plan, config)
                        if incoming_retirement:
                            latest_src_entries = None
                            if refreshed_parents is not None:
                                refreshed_parents.pop(src_dir, None)
                        cursor += 1
                        self.update(jid, state='planned', cursor=cursor, plan=json.dumps(plan, ensure_ascii=False),
                                    message=plan['message'])
                        continue
                    if step['retire'] and self.native_recycle(source) and not unknown:
                        if unsubmitted and not manual_remove and cursor == 0:
                            self.update(jid, state='waiting', plan='', destination='', message='淘汰方式已变化，将重新核对')
                        else:
                            raise Review('旧版移动计划未执行，请核对后重新确认回收')
                        return ApplyResult()
                    if config.get('guangya_native'):
                        if (step['retire'] or step['entry'] != plan['incoming']
                                or step['entry']['id'] != record['file_id']
                                or not source.startswith((config['source']+'/', config['archive']+'/'))):
                            raise Review('原生洗版只能移动或改名已核实的新版本')
                        if unknown:
                            await native.check_task(step)
                    elif step['mode'] == 'move' and not unknown:
                        if step['retire']:
                            await self.require_folder(drive, '/' + config['retired'].split('/')[1], False)
                            await self.folder(drive, '/' + config['retired'].split('/')[1], dirname(destination), create=True, run=run)
                            retired_entries = await self.fresh_children(drive, dirname(destination), fresh_dirs)
                            identity = step['entry']
                            same_case_conflict = [
                                item for item in retired_entries
                                if item.name.casefold() == basename(destination).casefold()
                                and not matches(item, identity)
                            ]
                            if same_case_conflict:
                                conflict_path = destination
                                source_entries = await self.fresh_children(drive, dirname(source), fresh_dirs)
                                new_name = resolve_retire_name(
                                    basename(source), jid, source_entries, retired_entries, reserved_retire_names,
                                )
                                renamed_source = dirname(source) + '/' + new_name
                                new_destination = dirname(destination) + '/' + new_name
                                rename_step = {
                                    'mode': 'rename', 'source': source, 'destination': renamed_source,
                                    'entry': identity, 'retire': True, 'conflict_path': conflict_path,
                                }
                                move_step = {
                                    'mode': 'move', 'source': renamed_source, 'destination': new_destination,
                                    'entry': identity, 'retire': True, 'conflict_path': conflict_path,
                                }
                                plan['steps'][cursor:cursor + 1] = [rename_step, move_step]
                                if plan.get('destination') == conflict_path:
                                    plan['destination'] = new_destination
                                for item in plan.get('retired', []):
                                    if item.get('destination') == conflict_path:
                                        item['destination'] = new_destination
                                        item['conflict_path'] = conflict_path
                                self.update(jid, state='planned', cursor=cursor,
                                            destination=plan['destination'], plan=json.dumps(plan, ensure_ascii=False))
                                if run:
                                    self.note(
                                        run,
                                        f'淘汰重名自动加后缀：原淘汰原因 {plan["message"]} · 冲突路径 {conflict_path} · 最终路径 {new_destination}',
                                    )
                                continue
                            reserved_retire_names.add(basename(destination).casefold())
                        else:
                            try:
                                await self.folder(drive, config['archive'], dirname(destination),
                                                  create=True, run=run, fresh_dirs=fresh_dirs)
                            except DriveError as error:
                                if not (error.is_name_rejected and error.operation == 'CreateFolder'):
                                    raise
                                old_dir = dirname(destination)
                                season_seg = basename(old_dir) if SEASON.fullmatch(basename(old_dir)) else ''
                                resource_dir = dirname(old_dir) if season_seg else old_dir
                                category_dir = dirname(resource_dir)
                                old_res_name = basename(resource_dir)
                                if plan.get('fallback_dir_tried'):
                                    raise Review(f'CreateFolder 光鸭 166 回退仍失败（目录：{old_res_name}，上游：{error.detail or error}）') from None
                                plan['fallback_dir_tried'] = True
                                reused = None
                                if plan.get('tmdb') and await self.folder(drive, config['archive'], category_dir):
                                    category = DirectorySnapshot.of(await drive.children(category_dir, refresh=True))
                                    matches_tmdb = category.by_tmdb.get(str(plan['tmdb']), ())
                                    if len(matches_tmdb) > 1:
                                        raise Review(f'CreateFolder 光鸭 166 回退冲突：分类下已有多个 TMDB {plan["tmdb"]} 目录') from None
                                    if len(matches_tmdb) == 1:
                                        reused = matches_tmdb[0]
                                if reused is not None:
                                    new_resource_dir, en_res_name = reused.path, reused.name
                                else:
                                    en_title = await get_english_title(basename(source))
                                    en_res_name = _replace_title_in_name(old_res_name, plan.get('title', ''), en_title) if en_title else ''
                                    if not en_res_name or en_res_name.casefold() == old_res_name.casefold():
                                        raise Review(
                                            f'CreateFolder 光鸭 166 拒绝（原名：{old_res_name}，无可用英文名，上游：{error.detail or error}）'
                                        ) from None
                                    new_resource_dir = category_dir + '/' + en_res_name
                                new_dir = (new_resource_dir + '/' + season_seg) if season_seg else new_resource_dir
                                if config['retired'] and overlaps(new_dir, config['retired']):
                                    raise Review(f'CreateFolder 英文回退目录与淘汰目录重叠（原名：{old_res_name}，备用名：{en_res_name}）') from None
                                _rewrite_plan_dir(plan, old_dir, new_dir)
                                source, destination = step['source'], step['destination']
                                self.update(jid, plan=json.dumps(plan, ensure_ascii=False), destination=plan['destination'])
                                try:
                                    await self.folder(drive, config['archive'], new_dir, create=True, run=run)
                                except DriveError as retry_error:
                                    if not retry_error.is_name_rejected:
                                        raise
                                    raise Review(
                                        f'CreateFolder 光鸭 166 英文回退仍失败（原名：{old_res_name}，备用名：{en_res_name}，'
                                        f'上游：{retry_error.detail or retry_error}）'
                                    ) from None
                                if run:
                                    self.note(run, f'光鸭 166 目录回退英文名：{old_res_name} → {en_res_name}')
                    departure = None
                    provider = '光鸭原生' if config.get('guangya_native') else 'CD2'
                    if unknown and run:
                        run.set_stage('checking_receipt', f'正在核对已提交的 {provider} 操作：{destination}', basename(source))
                    with cd2_read_lane('receipt' if unknown else 'status', borrow_idle=not unknown):
                        checked_receipt = unknown and record['state'] == 'uncertain'
                        if config.get('guangya_native') and not unknown:
                            change = await native.prepare_replacement(step, fresh_dirs, plan.get('native_landing'))
                            current, target = change.entry, None
                        elif config.get('guangya_native'):
                            current, target, fresh_dirs, departure = await native.replacement_entries(step)
                        else:
                            current, target = await self.applying_entries(drive, step, reused_dirs=fresh_dirs if not unknown else None)
                    if batch and not record['review_action'] and unsubmitted and not cursor and step['mode'] == 'move' and not step['retire']:
                        group = await self.archive_siblings(batch, plan, fresh_dirs)
                        if group:
                            return ApplyResult(batch=await self.submit_moves(batch.context, group, ticket))
                    fresh_dirs = {}
                    identity = step['entry']
                    if not (matches(target, identity) and current is None and
                            (not plan.get('batch_move') or batch_hash_matches(target, identity, plan.get('indexed_move')))):
                        if unknown:
                            self.update(jid, state='uncertain', message=f'{provider} 操作结果待核对：{destination}')
                            return ApplyResult()
                        if step['retire'] and target is not None:
                            raise Review('淘汰目录已存在同名文件')
                        if not matches(current, identity) or current.read_only or target is not None:
                            raise Review('源文件已经变化或目标名称被占用')
                        if rejection == 'duplicate_sha1' or (step['retire'] and plan.get('local_winner')):
                            final = await drive.children(plan['wash_basis']['folder'], refresh=True)
                            self.verify_duplicate(plan, final, current)
                        if ((plan.get('om_archive') or plan.get('batch_move')) and not step['retire']
                                and not batch_hash_matches(current, identity, plan.get('indexed_move'))):
                            raise Review('核对后源文件 SHA-1 已变化，文件可能已被替换')
                        if source == identity['path'] and current.modified != identity['modified']:
                            sha_check = same_trusted_sha1(current, identity)
                            if cursor == 0 and not step['retire'] and sha_check is True:
                                try:
                                    self.update(
                                        jid, state='waiting', modified=current.modified, plan='', destination='',
                                        cursor=0, created=time.time(),
                                        message='等待文件稳定（CD2 写入时间同步中，已核实 ID、大小与 SHA-1 一致）',
                                    )
                                except sqlite3.IntegrityError:
                                    self.update(jid, state='skipped', message='已有更新快照记录')
                                if run:
                                    run.stability_due[source] = time.time() + config.get('stable_seconds', STABLE_SECONDS)
                                    self.note(run, f'{source} · 仅写入时间变化（ID/大小/SHA-1 一致），等待稳定后重新核对')
                                return ApplyResult()
                            if sha_check is False:
                                raise Review('核对后源文件 SHA-1 已变化，文件可能已被替换')
                            raise Review('核对后源文件写入时间变化，且缺少可信 SHA-1 无法确认内容一致')
                        if run:
                            run.check()
                        latest = self.config(profile_id)
                        if not latest['enabled'] or any(latest[k] != config[k] for k in PLAN_SETTINGS):
                            return ApplyResult()
                        if not self.current_wash_rule(latest, plan) and any(s['retire'] for s in plan['steps'][cursor:]):
                            if cursor:
                                raise Review('洗版评分规则已变化，保留旧版，请核对')
                            self.update(jid, state='waiting', plan='', destination='', message='洗版评分规则已变化，将重新核对')
                            return ApplyResult()
                        action = '移动' if step['mode'] == 'move' else '重命名'
                        if run:
                            run.set_stage('applying', f'等待提交 {provider} {action}：{destination}', basename(source))

                        def record_submission():
                            if run:
                                run.check()
                                run.set_stage('applying', f'正在提交 {provider} {action}：{destination}', basename(source))
                            if config.get('guangya_native'):
                                native.check()
                                live = self.config(profile_id)
                                if (not live['enabled'] or not live.get('guangya_native')
                                        or live.get('native_account') != native.account
                                        or any(live[k] != config[k] for k in PLAN_SETTINGS)
                                        or self.memory_conflict(plan) or not self.current_wash_rule(live, plan)
                                        or self.active_deletion(source) or self.active_deletion(destination)):
                                    raise Review('原生洗版授权条件已变化，保留原件')
                                with self.store.db as db:
                                    changed = db.execute("""UPDATE organizer_files SET state='moving',updated=?,
                                        message='等待光鸭原生洗版回执' WHERE id=? AND state='planned' AND cursor=? AND plan=?""",
                                        (time.time(), jid, cursor, json.dumps(plan, ensure_ascii=False)))
                                    if changed.rowcount != 1:
                                        raise ScanStopped
                                    self.suspend_cleanup(step, transaction=db)
                                return
                            if step['retire'] and plan.get('local_winner'):
                                verify_generation(self.store.db, plan['local_winner'])
                            if step['retire'] and (self.memory_conflict(plan)
                                    or not self.current_wash_rule(self.config(profile_id), plan)):
                                raise Review('片名记忆或洗版规则已变化，停止淘汰，请核对')
                            if defer_rename and not plan.get('fallback_name_tried'):
                                with self.store.db as db:
                                    changed = db.execute('''UPDATE organizer_files SET state='moving',message=?,updated=?
                                        WHERE id=? AND state='planned' AND cursor=1 AND plan=? AND destination=?''',
                                        (f'等待 CD2 确认：{destination}', time.time(), jid, record['plan'], destination))
                                    if changed.rowcount != 1:
                                        raise ScanStopped
                            else:
                                self.update(jid, state='moving', message=f'等待 CD2 确认：{destination}')
                            self.suspend_cleanup(step)

                        if config.get('guangya_native'):
                            await native.replace_step(step, change, record_submission)
                            if step.get('native_task'):
                                self.update(jid, plan=json.dumps(plan, ensure_ascii=False))
                                await native.check_task(step)
                            drive._invalidate(dirname(source), dirname(destination), source, destination)
                            accepted = True
                        elif step['mode'] == 'move':
                            if ticket and not cursor and simple_move(plan, batch.first.entry, dirname(destination)):
                                async with gate.sending:
                                    def reserve_single():
                                        record_submission()
                                        ticket.start_landing(source, destination)

                                    accepted = await drive.move(source, dirname(destination), before_send=reserve_single)
                            else:
                                accepted = await drive.move(source, dirname(destination), before_send=record_submission)
                        else:
                            try:
                                accepted = await drive.rename(source, basename(destination), before_send=record_submission)
                            except DriveError as error:
                                if not (error.is_name_rejected and error.operation == 'RenameFile') or step['retire']:
                                    raise
                                old_name = basename(destination)
                                with cd2_read_lane('receipt'):
                                    check_cur, check_tgt = await self.applying_entries(drive, step)
                                if not matches(check_cur, identity) or check_tgt is not None:
                                    self.update(jid, state='uncertain', message=f'RenameFile 166 后状态待核对：{destination}')
                                    return ApplyResult()
                                if plan.get('fallback_name_tried'):
                                    raise Review(f'RenameFile 光鸭 166 回退仍失败（原名：{old_name}，上游：{error.detail or error}）') from None
                                plan['fallback_name_tried'] = True
                                en_title = await get_english_title(basename(source))
                                en_name = _replace_title_in_name(old_name, plan.get('title', ''), en_title) if en_title else ''
                                if not en_name or en_name.casefold() == old_name.casefold():
                                    raise Review(
                                        f'RenameFile 光鸭 166 拒绝（原名：{old_name}，无可用英文名，上游：{error.detail or error}）'
                                    ) from None
                                new_dest = dirname(destination) + '/' + en_name
                                existing_dest = find_exact(await drive.children(dirname(destination), refresh=True), en_name)
                                if existing_dest is not None and not matches(existing_dest, identity):
                                    raise Review(
                                        f'RenameFile 光鸭 166 英文回退冲突（原名：{old_name}，备用名：{en_name}，目标已存在同名文件）'
                                    ) from None
                                old_dest = destination
                                step['destination'] = new_dest
                                if plan.get('destination') == old_dest:
                                    plan['destination'] = new_dest
                                if plan.get('replacement') == old_dest:
                                    plan['replacement'] = new_dest
                                destination = new_dest
                                self.update(jid, state='planned', plan=json.dumps(plan, ensure_ascii=False),
                                            destination=plan['destination'], message=f'光鸭 166 重命名回退英文名：{en_name}')
                                try:
                                    accepted = await drive.rename(source, en_name, before_send=record_submission)
                                except DriveError as retry_error:
                                    if not retry_error.is_name_rejected:
                                        raise
                                    raise Review(
                                        f'RenameFile 光鸭 166 英文回退仍失败（原名：{old_name}，备用名：{en_name}，'
                                        f'上游：{retry_error.detail or retry_error}）'
                                    ) from None
                                if run:
                                    self.note(run, f'光鸭 166 文件名回退英文名：{old_name} → {en_name}')
                        if (defer_rename and accepted and plan.get('batch_move') and cursor == 1
                                and step['mode'] == 'rename' and len(plan['steps']) == 2
                                and not plan.get('fallback_name_tried')):
                            # Keep the durable moving cursor. A restart must reconcile, never replay.
                            return ApplyResult(awaiting_rename=True)
                        if run:
                            run.set_stage('checking_receipt', f'正在核对 {provider} 操作结果：{destination}', basename(source))
                        with cd2_read_lane('receipt'):
                            if config.get('guangya_native'):
                                current, target, fresh_dirs, departure = await native.replacement_entries(step)
                            else:
                                current, target, fresh_dirs = await self.applying_entries_fresh(drive, step)
                        if src_dir in fresh_dirs:
                            latest_src_entries = fresh_dirs[src_dir]
                            if refreshed_parents is not None:
                                refreshed_parents[src_dir] = latest_src_entries
                        if (not matches(target, identity) or current is not None
                                or (plan.get('indexed_move') and same_trusted_sha1(target, identity) is not True)):
                            if not accepted and matches(current, identity) and target is None:
                                raise Review(f'CD2 拒绝操作，文件仍位于 {source}')
                            self.update(jid, state='uncertain', message=f'{provider} 操作结果待核对：{destination}')
                            return ApplyResult()
                    if config.get('guangya_native'):
                        parent = await native.verify_replacement_landing(target, step, plan)
                        if not step['retire'] and target.path == plan['destination']:
                            verified_handoff = parent, target
                        if departure and departure.parent.path == src_dir:
                            native.confirmed_departure(departure)
                            if not departure.entries and src_dir != native.source.path:
                                # A delayed recycle may finish in another run. Keep only
                                # the candidate ID. The cleanup worker must recheck emptiness.
                                plan['native_empty_parent'] = departure.parent.id
                    cursor += 1
                    self.update(jid, state='planned', cursor=cursor, destination=plan['destination'],
                                plan=json.dumps(plan, ensure_ascii=False), message=plan['message'])
                    if run and step['retire'] and not incoming_retirement:
                        self.note(run, f'淘汰 {source} → {destination}')
            om_archive = plan.pop('om_archive', None)
            with self.store.db as db:
                db.execute("""UPDATE organizer_files SET state=?,destination=?,plan=?,message=?,updated=?
                              WHERE id=?""", ('retired' if incoming_retirement else 'done', plan['destination'],
                                              json.dumps(plan, ensure_ascii=False), plan['message'], time.time(), jid))
                if not incoming_retirement:
                    strm_queue.handoff(db, profile_id, plan['destination'])
            if verified_handoff and not incoming_retirement:
                native.guard.archive_hints.remember(native.archive, *verified_handoff, handoff=True)
                folder, landed = verified_handoff
                if plan.get('kind') == 'tv' and landed in fresh_dirs.get(folder.path, ()):
                    native.remember_season(folder, fresh_dirs[folder.path])
                    native.index_counts['inventory_season_updates'] += 1
            if not incoming_retirement and lookup is not None and plan.get('tmdb'):
                sfolder = series_directory(record['source'], config['source'])
                lookup.record_confirmed_evidence(sfolder, jid, record['source'], plan.get('kind') or 'movie', plan['tmdb'], plan.get('destination', ''))
            if not incoming_retirement:
                self.record_om_archive(plan, om_archive)
                self.remember_archive(plan, config)
                if config.get('retired') and plan.get('retired'):
                    for retired_item in plan['retired']:
                        old_path = retired_item.get('source', '')
                        if old_path and not self.native_recycle(old_path):
                            await self.retire_companion_subtitles(
                                drive, old_path, config['retired'], jid, run=run,
                                archive_entries=fresh_dirs.pop(dirname(old_path), None),
                                retired_entries=fresh_dirs.pop(config['retired'], None),
                            )
                subtitles_added = not config.get('guangya_native') and await self.archive_companion_subtitles(
                    drive, record['source'], plan['destination'], plan, run=run, src_entries=latest_src_entries,
                    dest_entries=fresh_dirs.get(dirname(plan['destination'])) if not plan.get('retired') else None,
                    inventory=subtitles,
                )
                if subtitles_added:
                    # STRM may already have consumed the video while CD2 moved its subtitles.
                    with self.store.db as db:
                        strm_queue.handoff(db, profile_id, plan['destination'])
            if config.get('guangya_native') and plan.get('native_empty_parent'):
                folder = Entry(src_dir, plan['native_empty_parent'], True, account=native.account)
                self.queue_native_empty(run, record['scope'], native, folder)
            # A completed move with an empty receipt or only companion subtitles may leave an empty folder.
            return ApplyResult(may_be_empty=latest_src_entries is None or
                               all(is_subtitle(item) for item in latest_src_entries))
        except Review as error:
            if record['state'] == 'planned' and not record['cursor'] and saved_object(record.get('plan')).get('auto_unidentified'):
                # Never turn a newer decision or an already sent request into
                # an unsubmitted review when a queued auto-recycle is vetoed.
                self.store.execute("""UPDATE organizer_files SET state='review',plan='',destination='',message=?,updated=?
                    WHERE id=? AND state='planned' AND cursor=0 AND plan=? AND updated=?""",
                                   (str(error), time.time(), jid, record['plan'], record['updated']))
            elif record.get('review_action') == 'remove' and self.store.rows(
                "SELECT 1 FROM organizer_files WHERE id=? AND state='planned' AND cursor=0", (jid,)
            ):
                self.update(jid, state='review', plan='', destination='', message=str(error))
            else:
                self.update(jid, state='review', message=str(error))
        except DriveError as error:
            if prepare is not None and record['state'] == 'waiting':
                raise
            state = self.store.rows('SELECT state FROM organizer_files WHERE id=?', (jid,))[0]['state']
            if (state == 'planned' and not record['cursor'] and not record.get('review_action')
                    and isinstance(error, IncompleteDirectory) and isinstance(drive, CachedDrive)
                    and drive.directories and config.get('organizer_strategy') == 'local_index'):
                with self.store.db:
                    self.defer_recheck(record, 'planned', time.time())
                    self.update(jid, message=str(error))
            else:
                self.update(jid, state='uncertain' if state in ('moving', 'uncertain') else 'planned',
                            message=str(error))
        finally:
            if checked_receipt:
                with self.store.db:
                    self.defer_recheck(record, 'uncertain', time.time())
        return ApplyResult()

    async def retire_companion_subtitles(self, drive, old_video_path, retired_dir, job_id, run=None, *,
                                        archive_entries=None, retired_entries=None):
        """Move stem-matched companion subtitles of a wash-retired video to retired root (best-effort)."""
        archive_dir = dirname(old_video_path)
        old_video_name = basename(old_video_path)
        if not archive_dir or not retired_dir or archive_dir == retired_dir:
            return
        if archive_entries is None:
            try:
                archive_entries = await drive.children(archive_dir, refresh=True)
            except DriveError:
                return
        matched = [e for e in archive_entries if is_subtitle(e) and subtitle_suffix_for_video(old_video_name, e.name)]
        if not matched:
            return
        if retired_entries is None:
            try:
                retired_entries = await drive.children(retired_dir, refresh=True)
            except DriveError:
                return
        reserved = set()
        retired_names = []
        for sub in matched:
            try:
                target_name = resolve_retire_name(sub.name, job_id, archive_entries, retired_entries, reserved)
                sub_path = sub.path
                if target_name != sub.name:
                    if not await drive.rename(sub_path, target_name):
                        continue
                    sub_path = archive_dir + '/' + target_name
                if await drive.move(sub_path, retired_dir):
                    retired_names.append(target_name)
            except DriveError as error:
                logger.warning('Subtitle retire failed (%s -> %s): %s', sub.path, retired_dir, error)
        if retired_names and run:
            self.note(run, f'随旧版本淘汰字幕 {len(retired_names)} 个：{", ".join(retired_names[:4])}'
                           + (' 等' if len(retired_names) > 4 else ''))

    async def archive_companion_subtitles(self, drive, source_path, final_dest_path, plan, run=None,
                                          src_entries=None, dest_entries=None, inventory=None):
        """Move and rename companion subtitles alongside an archived video (best-effort, never fails main video)."""
        src_dir = dirname(source_path)
        dest_dir = dirname(final_dest_path)
        if not src_dir or not dest_dir or src_dir == dest_dir:
            return
        if inventory is not None:
            src_entries = inventory.source
        if src_entries is not None:
            dir_entries = src_entries
        else:
            try:
                dir_entries = await drive.children(src_dir, refresh=bool(inventory and inventory.refresh))
                if inventory is not None:
                    inventory.source = dir_entries
            except DriveError:
                return
        has_sub_candidate = any(
            is_subtitle(item) or (item.directory and item.name.casefold() in SUBTITLE_DIR_NAMES)
            for item in dir_entries
        )
        if not has_sub_candidate:
            return
        sub_dir_entries = []
        for item in dir_entries:
            if item.directory and item.name.casefold() in SUBTITLE_DIR_NAMES:
                try:
                    children = (await inventory.children(drive, item.path) if inventory is not None
                                else await drive.children(item.path, refresh=False))
                    sub_dir_entries.extend(children)
                except DriveError:
                    continue
        pairs = match_source_subtitles(basename(source_path), dir_entries, sub_dir_entries, plan, basename(final_dest_path))
        if not pairs:
            return
        if inventory is not None and inventory.names is not None:
            existing_lower = inventory.names
        else:
            try:
                if dest_entries is None:
                    dest_entries = await drive.children(dest_dir, refresh=True)
            except DriveError:
                return
            existing_lower = {e.name.casefold() for e in dest_entries}
            if inventory is not None:
                inventory.names = existing_lower
                inventory.refresh = False
        archived_names = []
        for sub, target_name in pairs:
            if inventory is not None and inventory.refresh:
                break
            if target_name.casefold() in existing_lower:
                continue
            succeeded = False
            try:
                moved_name = sub.name
                if moved_name.casefold() in existing_lower:
                    # Rename in source before moving if raw subtitle name collides in destination
                    if moved_name != target_name:
                        if not await drive.rename(sub.path, target_name):
                            continue
                        sub_path = dirname(sub.path) + '/' + target_name
                        moved_name = target_name
                    else:
                        continue
                else:
                    sub_path = sub.path
                if not await drive.move(sub_path, dest_dir):
                    continue
                moved_dest = dest_dir + '/' + moved_name
                if moved_name != target_name:
                    try:
                        if not await drive.rename(moved_dest, target_name):
                            existing_lower.add(moved_name.casefold())
                            archived_names.append(moved_name)
                            continue
                    except DriveError as error:
                        logger.warning('Subtitle rename failed (%s -> %s): %s', moved_dest, target_name, error)
                        existing_lower.add(moved_name.casefold())
                        archived_names.append(moved_name)
                        continue
                existing_lower.add(target_name.casefold())
                archived_names.append(target_name)
                succeeded = True
            except DriveError as error:
                logger.warning('Subtitle archive failed (%s -> %s/%s): %s', sub.path, dest_dir, target_name, error)
            finally:
                if inventory is not None:
                    if succeeded:
                        inventory.consumed(sub.path)
                    else:
                        inventory.invalidate()
        if archived_names and run:
            self.note(run, f'随视频归档字幕 {len(archived_names)} 个：{", ".join(archived_names[:4])}'
                           + (f' 等' if len(archived_names) > 4 else ''))
        return bool(archived_names)
