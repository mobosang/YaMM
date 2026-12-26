import asyncio
import hashlib
import json
import logging
import os
import re
import sqlite3
import stat
import tempfile
import time
from collections import Counter
from collections.abc import Sequence
from contextlib import suppress
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path, PurePosixPath
from types import SimpleNamespace
from typing import Literal
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, Field

from . import strm_io, strm_queue
from .cd2 import CD2, DirectoryPhase, DriveError, IncompleteDirectory, drive_path, path_segment
from .guangya_directory import HOLD_SECONDS
from .guangya_reader import NativeArchiveReader, native_archive
from .organizer import SUBTITLE_EXTENSIONS, VIDEO_EXTENSIONS, subtitle_suffix_for_video
from .organizer_lookup import LookupError
from .organizer_rules import Review
from .om_cache import MAX_ASSET_BYTES, SHARED_ROLES, BlobRef, OMCache
from .playback_ranges import ByteSpan, ProbeSource, content_key, startup_enabled
from .strm_queue import INBOX_BATCH_SIZE, enqueue_paths, ready_paths, scan_scopes
from .strm_metadata import Probe, ProbeResult, StrmMetadata, guangya_source, mediainfo
from .strm_probes import ProbeCoordinator


log = logging.getLogger(__name__)
MAX_SUBTITLE_BYTES = 64 * 1024 * 1024
SUBTITLE_HEADERS = {'user-agent', 'referer', 'origin', 'cookie'}
SECRET_FIELDS = ('push_token', 'emby_token')
PROBE_RETRY_DELAYS = (60, 300, 1800)
FLAG_FIELDS = ('EnableRealtimeMonitor', 'EnableChapterImageExtraction', 'ExtractChapterImagesDuringLibraryScan',
               'EnableMarkerDetection', 'EnableMarkerDetectionDuringLibraryScan')


_URL_QUERY_RE = re.compile(r'(https?://[^\s?#"\'<>]+)\?[^\s"\'<>]+')


class _PlaybackItemChanged(Exception):
    """The STRM item was removed or changed while a sidecar was being written."""


class _SourceChanged(Review):
    """A fresh scan may see a stable version of this file."""


def _review_key(entry, config):
    # The published fingerprint and OM identity belong to the last successful
    # export, even when a replacement at the same path has failed.
    identity = (entry.fingerprint, entry.optical_hash, entry.account, config['profile_id'],
                config['source'], config['mount'], config['output'], config['mode'])
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()


@dataclass
class StrmProgress:
    directory: str
    phase: str = 'checking_source'
    resource: str = ''
    directories: int = 0
    videos: int = 0
    started: float = field(default_factory=time.monotonic)
    phase_started: float = field(default_factory=time.monotonic)
    counts: Counter = field(default_factory=Counter)
    drive: CD2 | None = None
    run_id: int | None = None
    stop_requested: bool = False
    manual: bool = False

    def set_stage(self, phase, *, directory=None, resource=''):
        self.phase, self.resource = phase, resource
        if directory is not None:
            self.directory = directory
        self.phase_started = time.monotonic()

    def status(self):
        now = time.monotonic()
        phase = self.phase
        if phase == 'listing':
            read_phase = getattr(self.drive, 'directory_phase', None)
            directory_phase = read_phase(self.directory) if read_phase else None
            if directory_phase is DirectoryPhase.QUEUED:
                phase = 'directory_queue'
            elif directory_phase is DirectoryPhase.RESPONSE:
                phase = 'directory_response'
        return {
            'phase': phase, 'directory': self.directory, 'resource': self.resource,
            'directories': self.directories, 'videos': self.videos, 'elapsed': int(now - self.started),
            'step_elapsed': int(now - self.phase_started), 'generated': self.counts['generated'],
            'unchanged': self.counts['unchanged'],
        }


def _sanitize_error_urls(text):
    return _URL_QUERY_RE.sub(r'\1', str(text))


class StrmSettings(BaseModel):
    name: str = Field(min_length=1, max_length=100)
    profile_id: int = Field(1, ge=1)
    source: str = Field(max_length=4096)
    mount: str = Field(max_length=4096)
    output: str = Field(max_length=4096)
    mode: Literal['manual', 'poll', 'push'] = 'manual'
    poll_minutes: int = Field(30, ge=1, le=1440)
    push_rescan_enabled: bool = Field(False, strict=True)
    push_delay: int = Field(30, ge=1, le=600)
    push_token: str = Field('', max_length=8192)
    probe: bool = Field(False, strict=True)
    probe_mib: int = Field(5, ge=1, le=128)
    emby_notify: bool = Field(False, strict=True)
    notify_target: Literal['emby', 'novaemby'] = 'emby'
    emby_url: str = Field('', max_length=2048)
    emby_token: str = Field('', max_length=8192)
    emby_root: str = Field('', max_length=4096)
    nova_series_index: str = Field('', max_length=4096)
    emby_delay: int = Field(10, ge=0, le=600)


def under(path, base):
    return path == base or path.startswith(base + '/')


def full_scan_interval(config):
    mode = config.get('mode')
    if mode == 'poll' or (mode == 'push' and config.get('push_rescan_enabled', False)):
        return config.get('poll_minutes', 30) * 60
    return None


def checksum(path):
    with path.open('rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


class StrmDirectory:
    """Index one CD2 listing once, even when a season has hundreds of episodes."""
    def __init__(self, entries):
        self.entries = entries
        self.subtitles = []
        self.video_count = 0
        for entry in entries:
            if entry.directory:
                continue
            suffix = PurePosixPath(entry.path).suffix.lower()
            if suffix in SUBTITLE_EXTENSIONS:
                self.subtitles.append(entry)
            if suffix in VIDEO_EXTENSIONS:
                self.video_count += 1


class Exports:
    def __init__(self, root):
        if not root.is_absolute() or '..' in root.parts:
            raise Review('本地输出目录必须是规范的绝对路径')
        self.root = root
        # Cache path strings only. Recheck every component on every operation.
        self._ancestors = tuple(os.fspath(p) for p in reversed(root.parents))

    def file(self, rel):
        return self.inspect(rel)[0]

    def inspect(self, rel):
        parts = tuple(path_segment(part) for part in rel.split('/'))
        path = self.root.joinpath(*parts)
        if os.name != 'posix' and (not path.is_relative_to(self.root) or path.resolve() != path):
            raise Review('本地输出路径包含符号链接')
        try:
            for ancestor in self._ancestors:
                self._lstat(ancestor)
            current = os.fspath(self.root)
            info = self._lstat(current)
            device = info.st_dev
            for part in parts:
                current = os.path.join(current, part)
                info = self._lstat(current)
                if info.st_dev != device:
                    raise Review('本地输出路径跨越了挂载点')
        except FileNotFoundError:
            return path, None
        return path, info

    @staticmethod
    def _lstat(path):
        info = os.lstat(path)
        if stat.S_ISLNK(info.st_mode):
            raise Review('本地输出路径包含符号链接')
        return info

    def is_file(self, rel):
        _, info = self.inspect(rel)
        return info is not None and stat.S_ISREG(info.st_mode)

    def read_for_update(self, rel, expected) -> tuple[bool, bytes | None]:
        """Return whether an asset may be written and its original bytes for rollback."""
        path, info = self.inspect(rel)
        if info is None:
            return True, None
        if not expected or not stat.S_ISREG(info.st_mode) or info.st_size > MAX_ASSET_BYTES:
            return False, None
        with path.open('rb') as stream:
            data = stream.read(MAX_ASSET_BYTES + 1)
        if len(data) > MAX_ASSET_BYTES or hashlib.sha256(data).hexdigest() != expected:
            return False, None
        return True, data

    def matches(self, owned, pointer, target):
        path, info = self.inspect(pointer)
        return (info is not None and stat.S_ISREG(info.st_mode) and info.st_size == len(target)
                and all(self.is_file(name) for name in owned if name != pointer)
                and path.read_bytes() == target)

    def mkdir(self, directory):
        if directory.is_dir():
            return
        if directory != self.root:
            self.mkdir(directory.parent)
        try:
            directory.mkdir()
        except FileExistsError:
            if directory.is_dir():
                return
            raise
        directory.chmod(0o755)

    def write(self, rel, content, *, expected=None, shared=False, max_bytes=8 * 1024 * 1024, strict=False):
        path, current = self.inspect(rel)
        if current is not None:
            if not stat.S_ISREG(current.st_mode):
                raise Review('本地输出位置被同名目录占用')
            if shared:
                return None
            if current.st_size > max_bytes:
                raise Review('本地同名文件不属于本次生成')
        prepared = isinstance(content, strm_io.PreparedFile)
        if isinstance(content, BlobRef):
            if content.data is None:
                raise Review('OM 缓存素材尚未读取')
            next_hash, content = content.digest, content.data
        else:
            next_hash = content.digest if prepared else hashlib.sha256(content).hexdigest()
        if current is not None:
            old_hash = checksum(path)
            if old_hash == next_hash and (not strict or old_hash == expected):
                return expected
            if old_hash != expected:
                raise Review('本地同名文件已有其他内容，请核对输出目录')
        self.mkdir(path.parent)
        if prepared:
            temp = content.path
        else:
            fd, temp = tempfile.mkstemp(prefix='.sbtg-strm-', dir=path.parent)
        try:
            if not prepared:
                with os.fdopen(fd, 'wb') as stream:
                    stream.write(content)
                    # Let Emby read the completed sidecars through the shared local mount.
                    os.chmod(temp, 0o644)
            if strict and expected:
                # A playback probe may have waited on the network. Do not
                # recreate or overwrite a file changed while staging its bytes.
                if not self.is_file(rel) or checksum(path) != expected:
                    raise Review('本地媒体信息已被修改，请核对后再同步')
                os.replace(temp, path)
            elif expected and current is not None and path.exists():
                os.replace(temp, path)
            else:
                os.link(temp, path)
        finally:
            with suppress(FileNotFoundError):
                os.unlink(temp)
        return next_hash

    def remove(self, rel, expected):
        path = self.file(rel)
        limit = MAX_SUBTITLE_BYTES if PurePosixPath(rel).suffix.lower() in SUBTITLE_EXTENSIONS else 8 * 1024 * 1024
        if path.is_file() and path.stat().st_size <= limit and checksum(path) == expected:
            path.unlink()
            return True
        return False


@dataclass(frozen=True, kw_only=True)
class ReadOptions:
    """Per-consumer budget and accounting, independent of the shared read."""
    limit: int
    media_kind: str
    run_id: int | None = None
    plan_id: int | None = None
    counts: dict[str, int] | None = None
    spans: Sequence[ByteSpan] = ()
    background: bool = False


class Strm:
    def __init__(self, store, organizer, root, output_mounts=(), om_directory=None, dataplane=None):
        self.store, self.organizer = store, organizer
        self.dataplane = dataplane
        self._go_watcher_specs = None
        self.root = Path(root).resolve()
        self.env_output_mounts = tuple(Path(p).resolve() for p in output_mounts)
        index = os.environ.get('STRM_NOVA_SERIES_INDEX')
        self.nova_index = Path(index) if index else None
        self.om = None
        if om_directory is not None:
            try:
                self.om = OMCache(om_directory, legacy_partials=store.partial_strm_media)
            except (OSError, sqlite3.Error):
                log.warning('Unable to open OM cache', exc_info=True)
        self.probe = Probe()
        self.playback = None
        self.active_export = None
        self.probing_plan = None
        self._probing = ProbeCoordinator()
        self.playback_ranges = None
        self.http = httpx.AsyncClient(timeout=15, trust_env=False)
        self.running = None
        self.plan_running = None
        self.current_resource = ''
        self.scan_progress = None
        self.preview_progress = {}
        self.next_full = {}
        self._go_watcher_instance = None
        self.watchers = {}
        self.connections = {}

    @property
    def output_roots(self):
        saved = self.store.get('strm_output_mounts', [])
        extras = []
        if isinstance(saved, list):
            for raw in saved:
                if isinstance(raw, str) and raw.strip():
                    try:
                        extras.append(Path(raw.strip()).resolve())
                    except OSError:
                        continue
        default_mount = Path('/strm')
        if os.name != 'nt' and default_mount.is_dir():
            try:
                extras.append(default_mount.resolve())
            except OSError:
                pass
        return tuple(dict.fromkeys([self.root, *self.env_output_mounts, *extras]))

    def save_mounts(self, paths):
        cleaned = []
        for raw in paths:
            if not isinstance(raw, str):
                continue
            val = raw.strip()
            if not val:
                continue
            if '\x00' in val or any(ord(c) < 32 for c in val):
                raise ValueError('本地 STRM 挂载目录包含无效字符')
            p = Path(val)
            if not p.is_absolute():
                raise ValueError(f'本地 STRM 挂载目录必须是绝对路径：{val}')
            if len(p.parts) <= 1:
                raise ValueError('不能将系统根目录作为 STRM 挂载目录')
            if not p.is_dir():
                raise ValueError(f'容器内找不到该目录，请先在 Docker 中挂载：{val}')
            if p.resolve() != p:
                raise ValueError(f'本地 STRM 挂载目录不能包含符号链接：{val}')
            norm = p.as_posix()
            if norm not in cleaned:
                cleaned.append(norm)
        self.store.set('strm_output_mounts', cleaned)
        return cleaned

    def plans(self):
        return {r['id']: json.loads(r['settings']) for r in self.store.rows('SELECT * FROM strm_plans ORDER BY id')}

    def plan(self, plan_id):
        rows = self.store.rows('SELECT settings FROM strm_plans WHERE id=?', (plan_id,))
        if not rows:
            raise ValueError('STRM 方案不存在')
        return json.loads(rows[0]['settings'])

    def output_path(self, value):
        path = Path(value)
        return path if path.is_absolute() else self.root / path

    def local_output(self, value):
        value = value.strip()
        if not value or '\x00' in value or value == '.':
            raise ValueError('请选择本地输出目录')
        path = self.output_path(value)
        base = max((p for p in self.output_roots if path.is_relative_to(p)), key=lambda p: len(p.parts), default=None)
        if base is None:
            raise ValueError('输出目录须位于应用挂载的本地 STRM 目录中')
        if base != self.root and not base.is_dir():
            raise ValueError('本地 STRM 挂载目录不可访问')
        relative = path.relative_to(base)
        try:
            if base.resolve() != base:
                raise Review('本地输出路径包含符号链接')
            return base, Exports(base).file(relative.as_posix()) if relative.parts else base
        except (OSError, Review, RuntimeError) as error:
            message = str(error) if isinstance(error, Review) else '本地输出目录不可访问'
            raise ValueError(message) from None

    def output_folders(self, value=None):
        def folder(path, name):
            writable_at = path.parent if path == self.root and not path.exists() else path
            return {'name': name, 'path': path.as_posix(), 'writable': os.access(writable_at, os.W_OK | os.X_OK)}

        if value is None:
            return {'path': None, 'parent': None, 'folders': [
                folder(p, p.as_posix()) for p in self.output_roots if p == self.root or p.is_dir()]}
        if not Path(value).is_absolute():
            raise ValueError('请从本地 STRM 挂载目录开始浏览')
        base, path = self.local_output(value)
        result = folder(path, path.name)
        result['parent'] = path.parent.as_posix() if path != base else None
        result['folders'] = []
        if path == self.root and not path.exists():
            return result
        try:
            device = path.stat().st_dev
            for child in sorted(path.iterdir(), key=lambda p: (p.name.casefold(), p.name)):
                try:
                    if (not child.is_symlink() and child.is_dir() and child.stat().st_dev == device
                            and os.access(child, os.R_OK | os.X_OK)):
                        result['folders'].append(folder(child, child.name))
                except OSError:
                    continue
        except OSError:
            raise ValueError('容器无法浏览这个本地目录') from None
        return result

    def save(self, settings, plan_id=None):
        current = self.plan(plan_id) if plan_id is not None else {}
        if self.plan_running == plan_id and plan_id is not None:
            raise ValueError('生成任务运行中，请完成后修改方案')
        config = settings.model_dump()
        for key in ('poll_minutes', 'push_rescan_enabled'):
            if key not in settings.model_fields_set and key in current:
                config[key] = current[key]
        config['name'] = config['name'].strip()
        if not config['name']:
            raise ValueError('请填写 STRM 方案名称')
        for key in ('source', 'mount'):
            config[key] = drive_path(config[key])
        base, output_path = self.local_output(config['output'])
        config['output'] = (output_path.relative_to(base).as_posix() if base == self.root and output_path != base
                            else output_path.as_posix())
        if output_path.exists() and not output_path.is_dir():
            raise ValueError('本地输出路径被文件占用')
        for i, other in self.plans().items():
            existing = self.output_path(other['output'])
            if i != plan_id and (output_path.is_relative_to(existing) or existing.is_relative_to(output_path)):
                raise ValueError('本地输出目录与其他 STRM 方案重叠')
        if (current and any(config[k] != current[k] for k in ('profile_id', 'source', 'output'))
                and self.store.rows('SELECT 1 FROM strm_items WHERE plan_id=? LIMIT 1', (plan_id,))):
            raise ValueError('已有生成记录，请为其他来源或输出新建方案')
        drive = self.organizer.config(config['profile_id'])
        if not self.organizer.recognition_config()['tmdb_token']:
            raise ValueError('请先配置共享 TMDB 凭据')
        if not native_archive(drive, config['source']) and (not drive['cd2_url'] or not drive['cd2_token']):
            raise ValueError('请先配置对应的 CD2 访问和共享 TMDB 凭据')
        for key in SECRET_FIELDS:
            config[key] = config[key].strip() or current.get(key, '')
            if any(ord(char) < 32 for char in config[key]):
                raise ValueError('API 令牌包含无效字符')
        config['emby_url'] = config['emby_url'].strip().rstrip('/')
        if config['emby_url']:
            url = urlsplit(config['emby_url'])
            if (url.scheme not in ('http', 'https') or not url.hostname or url.username or url.password or url.port == 0
                    or url.query or url.fragment or any(ord(char) <= 32 for char in config['emby_url'])):
                raise ValueError('媒体库服务地址格式错误')
            if config['notify_target'] == 'novaemby':
                config['emby_url'] = config['emby_url'].removesuffix('/emby')
            elif not url.path.endswith('/emby'):
                config['emby_url'] += '/emby'
        config['emby_root'] = drive_path(config['emby_root']) if config['emby_root'].strip() else ''
        raw_index = config.get('nova_series_index', '').strip()
        if raw_index:
            if '\x00' in raw_index or any(ord(c) < 32 for c in raw_index):
                raise ValueError('NovaEmby 剧名索引路径包含无效字符')
            idx_path = Path(raw_index)
            if not idx_path.is_absolute() or len(idx_path.parts) <= 1:
                raise ValueError('NovaEmby 剧名索引必须填写容器内绝对路径，例如 /series-index/guangya')
            config['nova_series_index'] = idx_path.as_posix()
        else:
            config['nova_series_index'] = ''
        if (current.get('emby_token') and not settings.emby_token.strip()
                and (current.get('notify_target', 'emby'), current.get('emby_url'))
                != (config['notify_target'], config['emby_url'])):
            # Do not carry a saved token across endpoints, even while notifications are off.
            if config['emby_notify']:
                raise ValueError('媒体库服务已切换，请重新填写 API 令牌')
            config['emby_token'] = ''
        if config['emby_notify']:
            if not (config['emby_url'] and config['emby_token'] and config['emby_root']):
                raise ValueError('通知媒体库需要填写服务地址、令牌和容器内 STRM 路径')
            if config['notify_target'] == 'novaemby':
                effective_index = Path(config['nova_series_index']) if config['nova_series_index'] else self.nova_index
                if effective_index and (effective_index.is_relative_to(output_path)
                                        or output_path.is_relative_to(effective_index)):
                    raise ValueError('NovaEmby 剧名索引须使用独立的本地挂载目录')
            elif not config['probe']:
                raise ValueError('通知 Emby 需要启用媒体流 JSON')
            if under(config['emby_root'], config['mount']) or under(config['mount'], config['emby_root']):
                raise ValueError('媒体库通知路径必须对应本地 STRM 输出目录')
        if plan_id is None:
            # A bookmarked card or an old confirmation dialog must never target a replacement plan.
            plan_id = self.store.execute('''INSERT INTO strm_plans(id,settings)
                SELECT max(coalesce(max(id),0),?)+1,? FROM strm_plans''',
                (self.store.get('strm_max_deleted_id', 0), json.dumps(config, ensure_ascii=False))).lastrowid
        else:
            self.store.execute('UPDATE strm_plans SET settings=? WHERE id=?',
                               (json.dumps(config, ensure_ascii=False), plan_id))
            old_index = (current.get('nova_series_index') or '').strip()
            new_index = (config.get('nova_series_index') or '').strip()
            if (config['notify_target'] != current.get('notify_target', 'emby')
                    or old_index != new_index
                    or any(config.get(k) != current.get(k) for k in ('emby_notify', 'emby_url', 'emby_token', 'emby_root', 'mount'))):
                self.store.execute("""UPDATE strm_items SET notice_due=NULL,notice_status='配置已变化，已取消'
                    WHERE plan_id=? AND notice_due IS NOT NULL""", (plan_id,))
        interval = full_scan_interval(config)
        if interval is None or interval != full_scan_interval(current) or config['mode'] != current.get('mode'):
            self.next_full.pop(plan_id, None)
        return plan_id

    def next_full_scan(self, plan_id, config):
        interval = full_scan_interval(config)
        if interval is None:
            return None
        if plan_id not in self.next_full:
            last = self.store.rows("""SELECT finished FROM strm_runs WHERE plan_id=?
                AND trigger IN ('manual','poll') AND state IN ('done','failed','stopped') AND finished IS NOT NULL
                ORDER BY id DESC LIMIT 1""", (plan_id,))
            if last:
                self.next_full[plan_id] = last[0]['finished'] + interval
            else:
                self.next_full[plan_id] = time.time() + interval if config['mode'] == 'push' else 0
        return self.next_full[plan_id]

    def delete(self, plan_id):
        self.plan(plan_id)
        if self.plan_running == plan_id:
            raise ValueError('该 STRM 方案正在生成，请完成后再删除')
        watcher, _ = self.watchers.pop(plan_id, (None, None))
        if watcher is not None and not watcher.done():
            watcher.cancel()
        self.next_full.pop(plan_id, None)
        self.connections.pop(plan_id, None)
        with self.store.db:
            if plan_id > self.store.get('strm_max_deleted_id', 0):
                self.store.db.execute('INSERT OR REPLACE INTO settings VALUES (?,?)',
                                      ('strm_max_deleted_id', json.dumps(plan_id)))
            self.store.db.execute('DELETE FROM strm_events WHERE plan_id=?', (plan_id,))
            self.store.db.execute('DELETE FROM organizer_lookup_calls WHERE strm_plan_id=?', (plan_id,))
            self.store.db.execute(
                'DELETE FROM strm_onemedia_reads WHERE plan_id=? OR run_id IN (SELECT id FROM strm_runs WHERE plan_id=?)',
                (plan_id, plan_id),
            )
            self.store.db.execute('DELETE FROM strm_runs WHERE plan_id=?', (plan_id,))
            self.store.db.execute('DELETE FROM strm_items WHERE plan_id=?', (plan_id,))
            self.store.db.execute('DELETE FROM strm_plans WHERE id=?', (plan_id,))

    def strm_counts(self):
        now = datetime.now().astimezone()
        day_start = now.replace(hour=0, minute=0, second=0, microsecond=0).timestamp()
        month_start = now.replace(day=1, hour=0, minute=0, second=0, microsecond=0).timestamp()
        rows = self.store.rows('''
            SELECT plan_id,
                   COUNT(*) AS total,
                   COALESCE(SUM(CASE WHEN updated >= ? THEN 1 ELSE 0 END), 0) AS today,
                   COALESCE(SUM(CASE WHEN updated >= ? THEN 1 ELSE 0 END), 0) AS month
            FROM strm_items
            WHERE state = 'done'
            GROUP BY plan_id
        ''', (day_start, month_start))
        by_plan = {r['plan_id']: {'today': r['today'], 'month': r['month'], 'total': r['total']} for r in rows}
        totals = {
            'today': sum(v['today'] for v in by_plan.values()),
            'month': sum(v['month'] for v in by_plan.values()),
            'total': sum(v['total'] for v in by_plan.values()),
        }
        return totals, by_plan

    def status(self, plan_id=None, page=1):
        profiles = self.organizer.profiles()
        plans = self.plans()
        stats, by_plan = self.strm_counts()
        latest = {r['plan_id']: r for r in self.store.rows('''
            SELECT r.plan_id,r.id,r.trigger,r.state,r.started,r.finished,r.generated,r.unchanged,r.issues
            FROM strm_plans p JOIN strm_runs r ON r.id=(
                SELECT id FROM strm_runs WHERE plan_id=p.id ORDER BY id DESC LIMIT 1)''')}
        pending = strm_queue.queue_counts(self.store.db)
        summary = [{'id': i, 'name': c['name'], 'mode': c['mode'], 'source': c['source'], 'output': c['output'],
                    'output_path': self.output_path(c['output']).as_posix(),
                    'profile_id': c['profile_id'], 'poll_minutes': c.get('poll_minutes', 30),
                    'push_rescan_enabled': c.get('push_rescan_enabled', False),
                    'next_full': self.next_full.get(i), 'last_run': latest.get(i),
                    **pending[i], 'probing': self.probing_plan == i,
                    'connection': self.connections.get(i, ''), 'running': i == self.plan_running,
                    **by_plan.get(i, {'today': 0, 'month': 0, 'total': 0})}
                   for i, c in plans.items()]
        saved_mounts = self.store.get('strm_output_mounts', [])
        public = {'root': str(self.root), 'probe_available': self.probe.available(),
                  'mounts': saved_mounts if isinstance(saved_mounts, list) else [],
                  'effective_mounts': [p.as_posix() for p in self.output_roots if p == self.root or p.is_dir()],
                  'default_nova_series_index': self.nova_index.as_posix() if self.nova_index else '',
                  'stats': stats,
                  'profiles': [{'id': p['id'], 'name': p['name'], 'archive': p['archive'],
                                'guangya_native': bool(p.get('guangya_native'))} for p in profiles],
                  'plans': summary}
        if plan_id is not None:
            config = self.plan(plan_id)
            settings = {k: v for k, v in config.items() if k not in SECRET_FIELDS}
            settings.setdefault('push_rescan_enabled', False)
            settings['output_path'] = self.output_path(config['output']).as_posix()
            settings.update({k + '_saved': bool(config[k]) for k in SECRET_FIELDS})
            public.update(settings=settings, runs=self.store.rows(
                'SELECT * FROM strm_runs WHERE plan_id=? ORDER BY id DESC LIMIT 10', (plan_id,)),
                items=self.store.rows('''SELECT source,state,probe_status,probe_bytes,om_status,notice_status,message,updated
                    FROM strm_items WHERE plan_id=? ORDER BY updated DESC,source LIMIT 25 OFFSET ?''',
                                      (plan_id, (page - 1) * 25)),
                total=self.store.rows('SELECT COUNT(*) n FROM strm_items WHERE plan_id=?', (plan_id,))[0]['n'])
        return public

    def logs(self, plan_id, before=None):
        self.plan(plan_id)
        where, params = 'plan_id=?', (plan_id,)
        if before is not None:
            where += ' AND id<?'
            params += (before,)
        events = self.store.rows(f'''SELECT id,run_id,created,state,source,output,message FROM strm_events
            WHERE {where} ORDER BY id DESC LIMIT 26''', params)
        runs = self.store.rows('''SELECT id,trigger,state,started,finished,generated,unchanged,removed,issues,message
            FROM strm_runs WHERE plan_id=? ORDER BY id DESC LIMIT 1''', (plan_id,))
        run = runs[0] if runs else None
        if run and run['state'] == 'running' and self.plan_running == plan_id and self.scan_progress is not None:
            if self.scan_progress.stop_requested:
                run['state'] = 'stopping'
            for key in ('generated', 'unchanged', 'removed', 'issues'):
                run[key] = self.scan_progress.counts[key]
        return {'run': run, 'events': events[:25], 'before': before,
                'next_before': events[24]['id'] if len(events) > 25 else None}

    def live_status(self, preview_id=None):
        if not self.running or self.running.done():
            status = {'plan_id': None, 'resource': ''}
        else:
            status = {'plan_id': self.plan_running, 'resource': self.current_resource}
            if self.scan_progress is not None:
                status.update(run_id=self.scan_progress.run_id, stopping=self.scan_progress.stop_requested)
                status['step'] = self.scan_progress.status()
        if preview_id is not None:
            progress = self.preview_progress.get(preview_id)
            status['preview'] = {'id': preview_id, **progress.status()} if progress else None
        return status

    def drive(self, config, push=False):
        base = self.organizer.config(config['profile_id'])
        if not push and native_archive(base, config['source']):
            return NativeArchiveReader(self.organizer.directory_guard, base, config['source'])
        return self._cd2_drive(config, base, push)

    def _cd2_drive(self, config, base, push=False):
        token = (config['push_token'] if push else '') or base['cd2_token']
        return CD2(base['cd2_url'], token, guangya_mount=self.store.guangya_mount(),
                   directory_guard=self.organizer.directory_guard)

    async def _bind_root(self, plan_id, config, drive, root):
        """Change provider on an existing plan only with both live root identities."""
        identity = json.dumps([root.id, root.account])
        bound = self.store.rows('SELECT source_identity FROM strm_plans WHERE id=?', (plan_id,))[0]['source_identity']
        if identity == bound:
            return
        if bound:
            from .organizer_guangya import account_key
            mismatch = DriveError('归档目录身份已变化，无法确认原方案，保留本地文件')
            old_id, old_account = json.loads(bound)
            if not root.id or root.id != old_id or not old_account or not root.account:
                raise mismatch
            profile = self.organizer.config(config['profile_id'])
            native = account_key(self.store.get('cloud_cache_owner', ''))
            if isinstance(drive, NativeArchiveReader) and root.account == native:
                if old_account.startswith('native-') or not profile['cd2_token'] or not profile['cd2_url']:
                    raise mismatch
                prior = self._cd2_drive(config, profile)
            elif native and old_account == native and not profile.get('guangya_native'):
                prior = NativeArchiveReader(self.organizer.directory_guard,
                                            dict(profile, guangya_native=True, native_account=native), root.path)
            else:
                raise mismatch
            async with prior as previous:
                old = await previous.stat(root.path)
            if (not old or not old.directory or old.read_only or old.path != root.path
                    or (old.id, old.account) != (old_id, old_account) or await drive.stat(root.path) != root):
                raise mismatch
        with self.store.db as db:
            if not db.execute('UPDATE strm_plans SET source_identity=? WHERE id=? AND source_identity=?',
                              (identity, plan_id, bound)).rowcount:
                raise DriveError('归档目录绑定已变化，保留本地文件')

    async def walk(self, drive, entry, dir_cache=None, progress=None):
        async for batch in self.walk_batches(drive, entry, dir_cache, progress, size=1):
            yield batch[0]

    async def walk_batches(self, drive, entry, dir_cache, progress, *, size=strm_io.BATCH_SIZE, protected=None):
        # Drain siblings before the next network request. Keep DFS and preview order.
        stack = [entry]
        batch = []
        while stack:
            item = stack.pop()
            if item.directory:
                if batch:
                    yield batch
                    batch = []
                if progress is not None:
                    progress.set_stage('listing', directory=item.path)
                try:
                    children = await drive.children(item.path)
                except IncompleteDirectory as error:
                    if protected is None:
                        raise
                    protected.append(str(error))
                    continue
                if progress is not None:
                    progress.directories += 1
                if dir_cache is not None:
                    dir_cache[item.path] = StrmDirectory(children)
                for child in reversed(children):
                    if str(PurePosixPath(child.path).parent) != item.path:
                        raise DriveError('CD2 目录条目越界')
                    stack.append(child)
            elif PurePosixPath(item.path).suffix.lower() in VIDEO_EXTENSIONS:
                if batch and item.path.rpartition('/')[0] != batch[-1].path.rpartition('/')[0]:
                    yield batch
                    batch = []
                if progress is not None:
                    progress.videos += 1
                batch.append(item)
                if len(batch) == size:
                    yield batch
                    batch = []
        if batch:
            yield batch

    @staticmethod
    def match_archive_subtitles(config, entry, directory):
        prefix = config['source'] + '/'
        matched = {}
        for sub in directory.subtitles:
            if not sub.path.startswith(prefix):
                continue
            if subtitle_suffix_for_video(entry.name, sub.name) or directory.video_count <= 1:
                matched[sub.path[len(prefix):]] = sub
        return matched

    async def _subtitle_download_target(self, drive, entry):
        if entry.size < 0 or entry.size > MAX_SUBTITLE_BYTES:
            raise ValueError(f'字幕文件超过大小上限（{MAX_SUBTITLE_BYTES // (1024 * 1024)} MB）')
        link = (await drive.download_entry(entry) if isinstance(drive, NativeArchiveReader)
                else await drive.download_link(entry.path))
        headers = {}
        url = ''
        direct = getattr(link, 'directUrl', '') or ''
        rel_url = getattr(link, 'downloadUrlPath', '') or ''
        if direct:
            parsed = urlsplit(direct)
            if parsed.scheme not in ('http', 'https') or not parsed.hostname:
                raise DriveError('CD2 返回的字幕直链地址无效')
            url = direct
            for k, v in (getattr(link, 'additionalHeaders', None) or {}).items():
                if k.lower() in SUBTITLE_HEADERS and '\r' not in v and '\n' not in v:
                    headers[k.lower()] = v
            ua = getattr(link, 'userAgent', '') or ''
            if ua and '\r' not in ua and '\n' not in ua:
                headers.setdefault('user-agent', ua)
        elif rel_url and getattr(drive, 'address', ''):
            url = drive.address.rstrip('/') + '/' + rel_url.lstrip('/')
            for key, val in getattr(drive, 'metadata', ()) or ():
                if key.lower() == 'authorization':
                    headers['authorization'] = val
        else:
            raise DriveError('CD2 未返回字幕下载链接')
        return url, headers

    async def download_subtitle(self, drive, entry):
        if entry.size < 0 or entry.size > MAX_SUBTITLE_BYTES:
            raise ValueError(f'字幕文件超过大小上限（{MAX_SUBTITLE_BYTES // (1024 * 1024)} MB）')
        if entry.size == 0:
            return b''
        url, headers = await self._subtitle_download_target(drive, entry)
        buf = bytearray()
        async with self.http.stream('GET', url, headers=headers, follow_redirects=True) as response:
            if response.status_code != 200:
                raise DriveError(f'字幕下载失败（HTTP {response.status_code}）')
            async for chunk in response.aiter_bytes(65536):
                buf.extend(chunk)
                if len(buf) > MAX_SUBTITLE_BYTES:
                    raise ValueError(f'字幕文件超过大小上限（{MAX_SUBTITLE_BYTES // (1024 * 1024)} MB）')
        return bytes(buf)

    async def write_subtitle_entry(self, drive, exports, sub_rel, sub_entry, expected_sha):
        if self.dataplane is not None and self.dataplane.active and sub_entry.size > 0:
            url, headers = await self._subtitle_download_target(drive, sub_entry)
            dest = exports.file(sub_rel)
            result = await asyncio.to_thread(
                self.dataplane.post,
                '/control/strm/download-to-file',
                {
                    'url': url,
                    'headers': headers,
                    'root_path': exports.root.as_posix(),
                    'dest_path': dest.as_posix(),
                    'expected_sha256': expected_sha or '',
                    'max_bytes': MAX_SUBTITLE_BYTES,
                },
                timeout=120.0,
            )
            return result.get('sha256') or None
        content = await self.download_subtitle(drive, sub_entry)
        return exports.write(sub_rel, content, expected=expected_sha, max_bytes=MAX_SUBTITLE_BYTES)

    async def sync_subtitles(self, plan_id, config, drive, exports, entry, source, owned, prev_subs, dir_cache):
        parent = str(PurePosixPath(source).parent)
        dir_entries = dir_cache.get(parent)
        if dir_entries is None:
            try:
                dir_entries = StrmDirectory(await drive.children(parent))
                dir_cache[parent] = dir_entries
            except DriveError:
                return dict(prev_subs), False
        matched = self.match_archive_subtitles(config, entry, dir_entries)
        next_subs = dict(prev_subs)
        changed = False
        for old_rel in list(next_subs):
            if old_rel not in matched:
                if old_rel in owned:
                    if exports.remove(old_rel, owned[old_rel]) or not exports.file(old_rel).exists():
                        del owned[old_rel]
                del next_subs[old_rel]
                changed = True
        for sub_rel, sub_entry in sorted(matched.items()):
            fp = list(sub_entry.fingerprint)
            if next_subs.get(sub_rel) == fp and exports.file(sub_rel).is_file():
                continue
            try:
                sha = await self.write_subtitle_entry(drive, exports, sub_rel, sub_entry, owned.get(sub_rel))
                if sha:
                    owned[sub_rel] = sha
                next_subs[sub_rel] = fp
                changed = True
            except (DriveError, Review, ValueError, OSError, httpx.HTTPError) as error:
                log.warning('Subtitle download failed for %s: %s', sub_entry.path, _sanitize_error_urls(error))
        return next_subs, changed

    async def preview(self, plan_id, preview_id=None):
        config = self.plan(plan_id)
        _, output = self.local_output(config['output'])
        paths = []
        progress = StrmProgress(config['source'])
        if preview_id is not None:
            if preview_id in self.preview_progress:
                raise ValueError('这次预览已经开始')
            self.preview_progress[preview_id] = progress
        try:
            async with self.drive(config) as drive:
                progress.drive = drive
                root = await drive.stat(config['source'])
                if not root or not root.directory:
                    raise DriveError('CD2 归档目录不可读取')
                async for item in self.walk(drive, root, progress=progress):
                    rel = item.path[len(config['source']) + 1:]
                    paths.append({'path': config['mount'] + '/' + rel,
                                  'output': (output / Path(rel).with_suffix('.strm')).as_posix()})
                    if len(paths) == 20:
                        break
        finally:
            if preview_id is not None:
                self.preview_progress.pop(preview_id, None)
        return {'items': paths}

    def start(self, plan_id, trigger='manual', paths=()):
        if self.running and not self.running.done():
            raise ValueError('已有 STRM 方案正在生成')
        if trigger == 'push' and not paths:
            raise ValueError('增量同步需要指定路径')
        config = self.plan(plan_id)
        run_id = self.store.execute("INSERT INTO strm_runs(plan_id,trigger,state,started) VALUES (?,?,'running',?)",
                                    (plan_id, trigger, time.time())).lastrowid
        self.plan_running = plan_id
        self.scan_progress = StrmProgress(config['source'], phase='checking_output', run_id=run_id,
                                          manual=trigger == 'manual')
        self.running = asyncio.create_task(self.scan(plan_id, config, run_id, paths, push=trigger == 'push'))
        return run_id

    def stop(self, plan_id, run_id):
        progress = self.scan_progress
        if self.plan_running != plan_id or progress is None or progress.run_id != run_id:
            return False
        if not progress.stop_requested:
            progress.stop_requested = True
            # Finish an in-flight resource, including subtitle writes delegated to Go.
            if progress.phase in ('checking_source', 'listing', 'pruning'):
                self.running.cancel()
        return True

    @staticmethod
    def _record_generation(records, plan_id, source, values, generation):
        run_id, state, output = generation
        records.insert_event(plan_id, run_id, values['updated'], state, source, output,
                             _sanitize_error_urls(values.get('message', '')))

    def update(self, plan_id, source, *, generation=None, push_retry=None, **fields):
        values = {**fields, 'updated': time.time()}
        if values.get('state') in ('done', 'removed'):
            values.update(review_key='', review_attempts=0, review_due=None)
        records = self.store.strm_records
        with self.store.db:
            records.update(plan_id, source, values)
            if push_retry is not None:
                strm_queue.schedule_retry(self.store.db, plan_id, source, *push_retry)
            if generation is not None:
                self._record_generation(records, plan_id, source, values, generation)

    def catalog_for(self, config, entry, rel, metadata):
        recorded = self.store.rows("""SELECT plan FROM organizer_files WHERE profile_id=? AND destination=?
            AND file_id=? AND size=? AND state='done' ORDER BY id DESC LIMIT 1""",
                                   (config['profile_id'], entry.path, entry.id, entry.size))
        fid = json.loads(recorded[0]['plan']).get('tmdb') if recorded else None
        return metadata.identify(rel, fid, config['source'])

    def om_key(self, entry, catalog):
        if self.om is not None and entry.optical_hash and entry.size > 0:
            return (*entry.optical_hash, entry.size, catalog.key)
        return None

    async def fill_om(self, key, name, *, need_media):
        peer = self.om.remote
        return bool(peer and await peer.fill(key, name, need_media=need_media))

    def om_assets(self, key, exports, locations, *, references=False):
        if key is None:
            return None, False
        try:
            manifest = self.om.manifest(key)
            if not isinstance(manifest.assets, dict) or not manifest.assets:
                return None, False
            present = {role for role in SHARED_ROLES.intersection(manifest.assets, locations)
                       if exports.is_file(locations[role])}
            return self.om.read(manifest.assets, existing_shared=present, references=references), manifest.incomplete
        except (OSError, sqlite3.Error, ValueError, TypeError):
            log.warning('Unable to read OM cache entry', exc_info=True)
            return None, False

    def om_mediainfo(self, entry):
        if self.om is None or not entry.optical_hash or entry.size <= 0:
            return None, False
        try:
            return self.om.media_with_state(*entry.optical_hash, entry.size)
        except (OSError, sqlite3.Error, ValueError, TypeError):
            log.warning('Unable to read OM cached mediainfo', exc_info=True)
            return None, False

    def om_shared(self, kind, tmdb_id, roles, *, references=False):
        if self.om is None or not roles:
            return {}
        try:
            return self.om.lookup_shared(kind, tmdb_id, roles=roles, references=references)
        except (OSError, sqlite3.Error, ValueError, TypeError):
            log.warning('Unable to read OM shared artwork', exc_info=True)
            return {}

    def cache_exports(self, key, pointer, exports, locations, owned, *, layout=None, incomplete=None, head_tail_hash=None):
        assets = {}
        shared_paths = {}
        try:
            for role, relative in locations.items():
                expected = owned.get(relative)
                if role in ('nfo', 'mediainfo') and not expected:
                    continue
                path = exports.file(relative)
                if role in SHARED_ROLES and not expected:
                    shared_paths[role] = path
                    continue
                if not path.is_file() or path.stat().st_size > MAX_ASSET_BYTES:
                    continue
                with path.open('rb') as stream:
                    value = stream.read(MAX_ASSET_BYTES + 1)
                if expected and hashlib.sha256(value).hexdigest() != expected:
                    continue
                if role == 'mediainfo' and self.om.is_supplement(key, expected):
                    # Do not advertise an imported sidecar as a OneMedia probe.
                    continue
                assets[role] = value
            return self.om.put(key, PurePosixPath(pointer).name, assets, shared_paths=shared_paths,
                               layout=layout, incomplete=incomplete, head_tail_hash=head_tail_hash)
        except (OSError, Review, sqlite3.Error, ValueError):
            log.warning('Unable to save OM cache entry', exc_info=True)
            return False

    def seed_existing(self, key, pointer, exports, locations, owned, *, incomplete=False):
        try:
            manifest = self.om.lookup(key)
            if manifest and ('mediainfo' in manifest or locations['mediainfo'] not in owned):
                return False
        except (sqlite3.Error, ValueError):
            log.warning('Unable to check OM cache during backfill', exc_info=True)
            return False
        return self.cache_exports(key, pointer, exports, locations, owned, incomplete=incomplete or None)

    def probe_busy(self):
        return self.plan_running is not None or bool(self.preview_progress)

    @staticmethod
    def pointer_data(config, rel):
        return (config['mount'] + '/' + rel.as_posix() + '\n').encode()

    def probe_key(self, entry, config):
        return json.dumps([entry.fingerprint, config['probe_mib'], self.probe.available()])

    @staticmethod
    def notice_fields(config, *, existed, notify, skipped=''):
        return dict(notice_type='Modified' if existed else 'Created',
                    notice_due=time.time() + config['emby_delay'] if notify else None,
                    notice_status='等待通知' if notify else skipped)

    def playback_item(self, source: ProbeSource):
        """Resolve an existing, probe-enabled STRM with its exact source identity."""
        rows = self.store.rows("""SELECT p.settings,i.plan_id,i.source,i.fingerprint,i.om_hash,i.updated,
                                         i.artifacts,i.probe_result,i.probe_status
            FROM strm_items i JOIN strm_plans p ON i.plan_id=p.id
            WHERE i.plan_id=? AND i.source=? AND i.state='done' AND i.fingerprint=? AND i.om_hash=?""",
                               source)
        if not rows:
            return
        row = rows[0]
        config = json.loads(row['settings'])
        if (config.get('probe') and source.path.startswith(config['source'].rstrip('/') + '/')
                and source.path.startswith(self.store.guangya_mount().rstrip('/') + '/')):
            return dict(row, settings=config)

    def commit_playback_export(self, item, key, manifest, *, new_media, entry, result, artifacts, output,
                               digest=None, head_tail_hash=None):
        """Apply the same conditional export to cached and newly probed media."""
        config = item['settings']
        fields = dict(probe_status='ready', probe_result=json.dumps(result) if result else '',
                      probe_key=self.probe_key(entry, config), probe_bytes=result.get('bytes', 0),
                      probe_due=None, om_status='stored' if key else item.get('om_status', ''),
                      artifacts=json.dumps(artifacts, ensure_ascii=False))
        if config['emby_notify'] and config['notify_target'] == 'emby':
            fields.update(self.notice_fields(config, existed=item.get('notice_type') != 'Created',
                                             notify=True))

        def record():
            values = {**fields, 'updated': time.time()}
            if not records.update_playback(item, values):
                raise _PlaybackItemChanged
            self._record_generation(records, item['plan_id'], item['source'], values, (0, 'updated', output))

        try:
            if not key:
                # A source without an optical hash owns only a local sidecar.
                with self.store.db:
                    records = self.store.strm_records
                    record()
                return True
            # OM holds the manifest stable until the STRM item and event commit.
            with self.store.attached_to(self.om.db) as records:
                if new_media is None:
                    return self.om.record_cached_export(key, manifest, record, digest=digest)
                return self.om.complete_media(key, new_media, manifest.get('mediainfo'), result.get('mkvLayout'),
                                              head_tail_hash=head_tail_hash,
                                              record_export=record, incomplete=result.get('metadataIncomplete') is True)
        except _PlaybackItemChanged:
            # Let the connection roll back before converting the conflict to a stale result.
            return False

    async def read_media(self, drive, entry, options: ReadOptions) -> ProbeResult:
        # One in-flight read per trusted content identity. Each consumer still
        # checks its own source before exporting and owns its metadata.
        key = content_key(entry.optical_hash, entry.size)
        if not key:
            return await self._read_media(drive, entry, options, export_ranges=False)
        # Capture the caller's setting before waiting for another reader or a URL.
        router = self.store.get('nova_play_router', {}) if self.playback_ranges else {}
        export_ranges = startup_enabled(router) and bool(self.store.get('nova_cd2_compat', {}).get('enabled'))
        return await self._probing.run(
            key, options.limit, export_ranges=export_ranges,
            read=lambda: self._read_media(drive, entry, options, export_ranges=export_ranges))

    async def _read_media(self, drive, entry, options: ReadOptions, *, export_ranges):
        # Zero denotes playback or asynchronous work outside a foreground STRM run.
        run_id = options.run_id if options.run_id is not None else 0
        read_id = self.store.execute('''INSERT INTO strm_onemedia_reads(run_id,cd2_address,source,started,media_kind,plan_id)
            VALUES (?,?,?,?,?,?)''', (run_id, drive.address, entry.path, time.time(),
                                      options.media_kind, options.plan_id)).lastrowid
        measured = None
        try:
            spans = options.spans if export_ranges else ()
            if export_ranges and guangya_source(drive, entry.path):
                with suppress(sqlite3.Error, OSError):
                    spans = await asyncio.to_thread(self.playback_ranges.probe_spans, entry.optical_hash, entry.size, spans)
            result = await self.probe.read(drive, entry, options.limit, spans=spans, background=options.background,
                                           export_ranges=export_ranges)
            measured = result.metadata.get('bytes')
            return result
        finally:
            self.store.execute('UPDATE strm_onemedia_reads SET finished=?,bytes=? WHERE id=?',
                               (time.time(), measured, read_id))
            if options.counts is not None:
                options.counts['probe_bytes'] += measured or 0
                options.counts['probe_unknown'] += int(measured is None)

    @staticmethod
    def transient_probe(result):
        return (result.get('state') in ('link_error', 'timeout', 'unavailable')
                or (result.get('state') == 'failed' and result.get('errorKind') != 'parse_error'))

    def previous_owner(self, plan_id, source, pointer, digest=None):
        # A.mkv and A.mp4 map to the same STRM. Bound the lookup to siblings
        # with this exact stem using the (plan_id,source) primary key.
        stem = str(PurePosixPath(source).with_suffix(''))
        rows = self.store.rows("""SELECT source,artifacts,subtitle_state FROM strm_items
            WHERE plan_id=? AND source>=? AND source<? AND source!=? AND state!='removed'""",
            (plan_id, stem + '.', stem + '/', source))
        owners = [r for r in rows if str(PurePosixPath(r['source']).with_suffix('')) == stem
                  and (saved := json.loads(r['artifacts']).get(pointer)) and (digest is None or saved == digest)]
        return owners[0] if len(owners) == 1 else None

    async def transfer_ownership(self, plan_id, config, drive, previous, source):
        root = await drive.stat(config['source'])
        bound = self.store.rows('SELECT source_identity FROM strm_plans WHERE id=?', (plan_id,))[0]
        if not root or not root.directory or json.dumps([root.id, root.account]) != bound['source_identity']:
            raise DriveError('CD2 归档目录已变化，本地文件保留')
        if await drive.stat(previous['source']):
            raise Review('两个源视频对应同名 STRM，已保留原文件')
        # Keep the old hashes as write preconditions and prevent subsequent
        # pruning of the old source from removing the replacement's files.
        with self.store.db as db:
            db.execute("""UPDATE strm_items SET state='removed',artifacts='{}',subtitle_state='{}',
                probe_due=NULL,notice_due=NULL,notice_status='',updated=? WHERE plan_id=? AND source=?""",
                (time.time(), plan_id, previous['source']))
            db.execute("UPDATE strm_items SET artifacts=?,subtitle_state=? WHERE plan_id=? AND source=?",
                       (previous['artifacts'], previous['subtitle_state'], plan_id, source))

    async def generate(self, plan_id, config, drive, metadata, exports, entry, counts, run_id, dir_cache=None,
                       *, verified_artifacts=None, revision=None):
        source = entry.path
        rel = PurePosixPath(source[len(config['source']) + 1:])
        pointer = str(rel.with_suffix('.strm'))
        output = (exports.root / pointer).as_posix()
        probe_file = str(rel.with_name(rel.stem + '-mediainfo.json'))
        fingerprint = json.dumps(entry.fingerprint)
        if verified_artifacts is None:
            self.store.execute('INSERT OR IGNORE INTO strm_items(plan_id,source,updated) VALUES (?,?,?)',
                               (plan_id, source, time.time()))
        row = self.store.rows('SELECT * FROM strm_items WHERE plan_id=? AND source=?', (plan_id, source))[0]
        manual = self.scan_progress is not None and self.scan_progress.manual
        failures = 0
        if not manual and row['state'] == 'review' and row['review_key'] == _review_key(entry, config):
            failures = row['review_attempts']
            due = row['review_due']
            if due is None:
                return
            if due > time.time():
                # An early echo or parent scan can consume the original retry.
                if config['mode'] == 'push':
                    with self.store.db as db:
                        strm_queue.schedule_retry(db, plan_id, source, due, revision)
                return
        owned = json.loads(row['artifacts'])
        prev_subs = json.loads(row.get('subtitle_state') or '{}')
        dir_cache = dir_cache if dir_cache is not None else {}
        previous_probe = json.loads(row['probe_result'] or '{}')
        probe_key = self.probe_key(entry, config)
        optical_hash = json.dumps(entry.optical_hash) if entry.optical_hash else ''
        hash_changed = bool(row['om_hash'] and optical_hash and row['om_hash'] != optical_hash)
        same_probe = not hash_changed and (row['probe_key'] == probe_key or
                      row['probe_status'] == 'ready' and json.loads(row['probe_key'])[0] == list(entry.fingerprint))
        automatic = self.scan_progress is not None and not manual and config['mode'] in ('push', 'poll')
        if manual and row['probe_due'] is not None:
            same_probe = False
        attempts = 0
        if same_probe and config['probe'] and self.transient_probe(previous_probe) and row['probe_due'] is None:
            attempts = 0 if manual else previous_probe.get('attempts', 0)
            remaining = previous_probe.get('retry_at', 0) - time.time()
            if manual or (attempts <= len(PROBE_RETRY_DELAYS) and remaining <= 0):
                same_probe = False
            elif config['mode'] == 'push' and remaining > 0:
                # An intervening CD2 event can replace the queued retry with an earlier due time.
                self.defer_path(plan_id, source, delay=remaining)
        same = row['fingerprint'] == fingerprint and not hash_changed
        pointer_data = self.pointer_data(config, rel)
        startup_ranges = None
        head_tail_hash = None
        analysis = None
        layout = None
        staging = None
        try:
            if (row['state'] == 'done' and same and (same_probe or not config['probe'])
                    and (verified_artifacts == row['artifacts'] or exports.matches(owned, pointer, pointer_data))):
                if optical_hash and self.om is not None and not row['om_status']:
                    try:
                        catalog = self.catalog_for(config, entry, rel, metadata)
                        key = self.om_key(entry, catalog)
                        seeded = key and self.seed_existing(key, pointer, exports, catalog.locations(rel), owned,
                                                            incomplete=previous_probe.get('metadataIncomplete'))
                        self.update(plan_id, source, om_hash=optical_hash, om_status='stored' if seeded else 'known')
                    except (Review, ValueError):
                        pass
                next_subs, sub_changed = await self.sync_subtitles(
                    plan_id, config, drive, exports, entry, source, owned, prev_subs, dir_cache,
                )
                if sub_changed:
                    self.update(plan_id, source, artifacts=json.dumps(owned, ensure_ascii=False),
                                subtitle_state=json.dumps(next_subs, ensure_ascii=False),
                                generation=(run_id, 'updated', output))
                    counts['generated'] += 1
                else:
                    counts['unchanged'] += 1
                return
            # Check name collisions before starting any video reads.
            path, info = exports.inspect(pointer)
            previous = None
            if info is not None:
                if not stat.S_ISREG(info.st_mode) or info.st_size > 16384:
                    raise Review('本地同名 STRM 无法核对')
                old_pointer = path.read_bytes()
                digest = hashlib.sha256(old_pointer).hexdigest()
                if old_pointer != pointer_data and digest != owned.get(pointer):
                    previous = self.previous_owner(plan_id, source, pointer, digest) if not owned else None
                    if not previous:
                        raise Review('已存在指向其他视频的同名 STRM')
            elif not owned and (path.with_suffix('.nfo').exists() or exports.file(probe_file).exists()):
                # Missing pointer, but the previous source may still own the shared sidecars.
                previous = self.previous_owner(plan_id, source, pointer)
            if previous and (isinstance(drive, NativeArchiveReader) or await drive.stat(previous['source'])):
                raise Review('两个源视频对应同名 STRM，已保留原文件')
            self.current_resource = rel.as_posix()
            if self.scan_progress is not None:
                self.scan_progress.set_stage('generating', resource=self.current_resource)
            catalog = self.catalog_for(config, entry, rel, metadata)
            locations = catalog.locations(rel)
            key = self.om_key(entry, catalog)
            use_go = strm_io.available(self.dataplane)
            images = {}
            assets, incomplete = self.om_assets(key, exports, locations, references=use_go)
            if key and (assets is None or (config['probe'] and ('mediainfo' not in assets or incomplete))):
                if await self.fill_om(key, rel.with_suffix('.strm').name, need_media=assets is not None):
                    assets, incomplete = self.om_assets(key, exports, locations, references=use_go)
            cached = assets is not None
            cached_probe = cached and 'mediainfo' in assets
            if cached and use_go and assets['nfo'].data is not None:
                # No image downloads and the cache has already supplied all bytes.
                use_go = False
                await asyncio.sleep(0)
            if not cached:
                video_nfo, show_nfo, artwork = await metadata.describe(rel, catalog)
                missing = {role: options for role, options in artwork.items()
                           if options[1] and not exports.is_file(locations[role])}
                shared = self.om_shared(catalog.kind, catalog.tmdb, SHARED_ROLES.intersection(missing),
                                        references=use_go)
                assets = {'nfo': video_nfo}
                if show_nfo:
                    assets['tvshow'] = show_nfo
                for role, options in missing.items():
                    if use_go and role not in shared:
                        if isinstance(options[1], str):
                            images[role] = options[1]
                        continue
                    content = shared.get(role) if role in shared else await metadata.image(*options)
                    if content:
                        assets[role] = content
            data = assets.get('mediainfo')
            if not cached_probe or incomplete:
                reused_media, incomplete = self.om_mediainfo(entry)
                if reused_media:
                    data = reused_media
                    cached_probe = True
            deferred = {'probe_due': None}
            if cached_probe:
                # A rename creates a fresh STRM row. Reuse the content-bound
                # probe state even when this path has never had a sidecar.
                retained = ''
                if incomplete:
                    digest = data.digest if isinstance(data, BlobRef) else hashlib.sha256(data).hexdigest()
                    same_export = same_probe and digest == owned.get(probe_file)
                    retained = (row['probe_result'] if same_export and previous_probe.get('metadataIncomplete')
                                else json.dumps({'metadataIncomplete': True}))
                self.update(plan_id, source, probe_key=probe_key, probe_status='ready',
                            probe_result=retained, probe_bytes=0)
            elif automatic and config['probe'] and entry.id and entry.size > 0 and (
                    not same_probe or row['probe_due'] is not None or not previous_probe.get('state')):
                # Publish the pointer and queue its probe in the same transaction.
                keeping = same_probe and row['probe_due'] is not None
                deferred = dict(probe_key=probe_key, probe_status=row['probe_status'] if keeping else 'queued',
                                probe_due=row['probe_due'] if keeping else time.time(),
                                probe_result=row['probe_result'] if keeping else '',
                                probe_bytes=row['probe_bytes'] if keeping else None)
            elif config['probe']:
                if same_probe and row['probe_status'] in ('reading', 'interrupted'):
                    result = {'state': 'interrupted', 'bytes': None}
                elif same_probe and previous_probe.get('state'):
                    result = previous_probe
                else:
                    self.update(plan_id, source, probe_key=probe_key, probe_status='reading', probe_bytes=None, probe_result='')
                    options = ReadOptions(run_id=run_id, limit=config['probe_mib'], counts=counts, media_kind=catalog.kind)
                    probe = await self.read_media(drive, entry, options)
                    result, startup_ranges, analysis, head_tail_hash = (
                        probe.metadata, probe.spans, probe.analysis, probe.head_tail_hash
                    )
                    if self.transient_probe(result):
                        result = {**result, 'attempts': attempts + 1}
                        if attempts < len(PROBE_RETRY_DELAYS):
                            delay = PROBE_RETRY_DELAYS[attempts]
                            result['retry_at'] = time.time() + delay
                            if config['mode'] == 'push':
                                self.defer_path(plan_id, source, delay=delay)
                if result.get('state') == 'ok':
                    layout = result.get('mkvLayout')
                data = mediainfo(result, entry.size) if result.get('state') == 'ok' else None
                if data:
                    incomplete = result.get('metadataIncomplete') is True
                probe_state = ('ready' if data else 'incomplete') if result.get('state') == 'ok' else result.get('state', 'failed')
                self.update(plan_id, source, probe_key=probe_key, probe_status=probe_state,
                            probe_result=json.dumps(result), probe_bytes=result.get('bytes'))
            if use_go:
                staging = tempfile.TemporaryDirectory(prefix='.sbtg-strm-', dir=exports.root)
                if data:
                    assets['mediainfo'] = data
                assets['pointer'] = pointer_data
                assets = await strm_io.prepare(self.dataplane, Path(staging.name), assets, images,
                                               self.om.blobs if self.om is not None else None)
                pointer_data = assets.pop('pointer')
                data = assets.get('mediainfo')
            check = await drive.stat(source)
            if check is None and revision is not None and not isinstance(drive, NativeArchiveReader):
                from .organizer_recovery import handoff_entry
                check = await handoff_entry(self.store, drive, config['profile_id'], source, config['source'])
            if (not check or check.fingerprint != entry.fingerprint
                    or (entry.optical_hash and check.optical_hash and check.optical_hash != entry.optical_hash)):
                raise _SourceChanged('源文件在生成期间发生变化')
            if ((startup_ranges or analysis) and self.playback_ranges and entry.optical_hash
                    and check.optical_hash == entry.optical_hash and check.size == entry.size):
                with suppress(sqlite3.Error, OSError):
                    await asyncio.to_thread(self.playback_ranges.store_probe, entry.optical_hash, entry.size,
                                            analysis, startup_ranges, layout)
            if previous:
                await self.transfer_ownership(plan_id, config, drive, previous, source)
                owned = json.loads(previous['artifacts'])
                prev_subs = json.loads(previous['subtitle_state'])
                same = False

            def write(relname, content):
                sha = exports.write(relname, content, expected=owned.get(relname))
                if sha:
                    owned[relname] = sha
                    self.update(plan_id, source, artifacts=json.dumps(owned, ensure_ascii=False))

            for role, relative in locations.items():
                if role in ('nfo', 'still') and role in assets:
                    write(relative, assets[role])
                if role not in ('nfo', 'still', 'mediainfo') and role in assets:
                    exports.write(relative, assets[role], shared=True)
            if data:
                write(probe_file, data)
            elif not same and probe_file in owned:
                if not exports.remove(probe_file, owned[probe_file]) and exports.file(probe_file).exists():
                    raise Review('本地媒体信息已被修改，请核对后再同步')
                del owned[probe_file]
            if not config['probe'] and not cached_probe and not same:
                self.update(plan_id, source, probe_key='', probe_status='', probe_result='', probe_bytes=None)
            existed = path.is_file()
            write(pointer, pointer_data)
            next_subs, _ = await self.sync_subtitles(
                plan_id, config, drive, exports, entry, source, owned, prev_subs, dir_cache,
            )
            om_status = ''
            if key:
                if cached:
                    with suppress(sqlite3.Error):
                        self.om.hit(key)
                    counts['om_hits'] += 1
                    om_status = 'hit' if cached_probe else 'partial'
                if not cached or (data and not cached_probe):
                    same_optical = check.optical_hash == entry.optical_hash
                    saved = self.cache_exports(key, pointer, exports, locations, owned, incomplete=incomplete,
                                               layout=layout if same_optical else None,
                                               head_tail_hash=head_tail_hash if same_optical else None)
                    if not cached:
                        om_status = 'stored' if saved else 'unavailable'
            nova = config.get('notify_target') == 'novaemby'
            notice_path = ''
            if nova and catalog.artwork_dir.parts:
                notice_path = str(catalog.artwork_dir) if catalog.episodes else f"{config['emby_root']}/{catalog.artwork_dir}"
            notify = config['emby_notify'] and (bool(notice_path) if nova else data is not None and probe_file in owned)
            skipped = ''
            if config['emby_notify'] and not notify:
                skipped = ('缺少独立的资源目录，已跳过' if nova else
                           '等待媒体信息' if deferred['probe_due'] is not None else '缺少有效媒体流 JSON，已跳过')
            self.update(plan_id, source, fingerprint=fingerprint, artifacts=json.dumps(owned, ensure_ascii=False),
                        subtitle_state=json.dumps(next_subs, ensure_ascii=False),
                        state='done', message='', om_hash=optical_hash, om_status=om_status,
                        **deferred,
                        generation=(run_id, 'updated' if existed else 'generated', output),
                        notice_path=notice_path,
                        **self.notice_fields(config, existed=existed, notify=notify, skipped=skipped))
            counts['generated'] += 1
        except (DriveError, LookupError, Review, ValueError, OSError) as error:
            retryable = isinstance(error, (DriveError, LookupError, OSError, _SourceChanged))
            delays = strm_queue.GENERATION_RETRY_DELAYS
            due = (time.time() + delays[failures] if config['mode'] != 'manual' and retryable
                   and failures < len(delays) else None)
            self.update(plan_id, source, state='review',
                        review_key=_review_key(entry, config), review_attempts=failures + 1,
                        review_due=due, push_retry=(due, revision) if due and config['mode'] == 'push' else None,
                        message='本地写入或校验失败' if isinstance(error, OSError) else _sanitize_error_urls(error),
                        generation=(run_id, 'review', output),
                        notice_due=None, probe_due=None)
            counts['issues'] += 1
        finally:
            self.current_resource = ''
            if staging is not None:
                staging.cleanup()

    async def prune(self, plan_id, config, drive, exports, root, scope, seen, counts, claimed):
        # BINARY collation: '0' immediately follows '/', so this range covers
        # descendants without applying substr() to every item in the plan.
        prefix = scope + '/'
        known = self.store.rows("""SELECT source,artifacts,notice_status,fingerprint,updated FROM strm_items WHERE plan_id=? AND state!='removed'
            AND (source=? OR (source>=? AND source<?))""", (plan_id, scope, prefix, scope + '0'))
        missing = [row for row in known if row['source'] not in seen and row['artifacts'] != '{}']
        if not missing:
            return
        if isinstance(drive, NativeArchiveReader):
            # Cloud recycle is not permission to unlink a local pointer. In
            # particular a missing page cannot establish a successful delete.
            raise IncompleteDirectory(f'原生目录缺少 {len(missing)} 项，保留本地 STRM 待复核 · {scope}')
        check_root = await drive.stat(config['source'])
        if not check_root or check_root.fingerprint[0] != root.fingerprint[0] or check_root.account != root.account:
            raise DriveError('CD2 归档目录已变化，本地文件保留')
        guard = getattr(drive, 'directory_guard', None) if under(root.path, self.store.guangya_mount()) else None
        if guard and len(missing) >= 16 and 2 * len(missing) >= len(known):
            raise IncompleteDirectory(f'归档目录疑似大量缺失，保留全部 {len(missing)} 条 STRM · {scope}')
        for row in missing:
            source = row['source']
            artifacts = json.loads(row['artifacts'])
            if not artifacts or source in seen or await drive.stat(source):
                continue
            if guard:
                binding = await guard.confirm_missing(drive, root, source, row['fingerprint'])
                # Both checks can wait behind playback or native pagination.
                # A replacement or a different mount must survive that wait.
                check_root = await drive.stat(root.path)
                if not check_root or (check_root.id, check_root.account) != (root.id, root.account):
                    raise IncompleteDirectory('归档根目录身份已变化')
                if await drive.stat(source):
                    continue
                if binding != guard.key(drive, root.path):
                    raise IncompleteDirectory('光鸭账号已变化')
                if not self.store.rows("""SELECT 1 FROM strm_items WHERE plan_id=? AND source=?
                        AND updated=? AND fingerprint=? AND artifacts=? AND state!='removed'""",
                        (plan_id, source, row['updated'], row['fingerprint'], row['artifacts'])):
                    continue
            # A parent scan cannot consume or prune another batch's missing
            # handoff, including a revision that arrived during the last stat.
            if self.store.rows("""SELECT 1 FROM strm_push_pending
                    WHERE plan_id=? AND path=? AND revision IS NOT ?""", (plan_id, source, claimed.get(source))):
                continue
            pointer = next((name for name in artifacts if name.endswith('.strm')), None)
            removed_pointer = False
            conflict = False
            for path, sha in artifacts.items():
                removed = exports.remove(path, sha)
                if removed and path == pointer:
                    removed_pointer = True
                if not removed and exports.file(path).exists():
                    conflict = True
            notify = removed_pointer and config['emby_notify'] and row['notice_status'] == 'Emby 已接收通知'
            self.update(plan_id, source, artifacts='{}', subtitle_state='{}', state='removed', probe_due=None, notice_type='Deleted', notice_path='',
                        notice_due=time.time() + config['emby_delay'] if notify else None,
                        notice_status='等待通知' if notify else '', message='本地有手动改过的文件，已保留' if conflict else '')
            counts['removed'] += int(removed_pointer)

    async def scope_node(self, drive, root, scope, plan_id, dir_cache, siblings, grouped, folded):
        if scope == root.path:
            return root
        parent = str(PurePosixPath(scope).parent)
        if PurePosixPath(scope).suffix.lower() not in VIDEO_EXTENSIONS:
            return await drive.stat(scope)
        # Several video changes in one directory can share a fresh listing
        # with subtitle matching. Only requested paths enter generate().
        if parent in grouped and parent not in dir_cache:
            echoes = strm_queue.echo_candidates(self.store.db, plan_id, parent)
            try:
                entries = await drive.children(parent, refresh=True)
            except DriveError as error:
                if error.grpc_code != 'NOT_FOUND':
                    raise
                grouped.discard(parent)
            else:
                if any(e.path.rpartition('/')[0] != parent for e in entries):
                    raise DriveError('CD2 目录条目越界')
                if echoes:
                    with self.store.db as db:
                        folded.update(strm_queue.fold_rename_echoes(
                            db, plan_id, self.plan(plan_id)['profile_id'], echoes, entries))
                dir_cache[parent] = StrmDirectory(entries)
        if scope in folded:
            return None
        if parent in dir_cache:
            if parent not in siblings:
                siblings[parent] = {e.path: e for e in dir_cache[parent].entries if not e.directory}
            node = siblings[parent].get(scope)
            # Ordinary cached listings only serve new items. Missing entries
            # always require a direct lookup, and writes still verify the file.
            if node and (parent in grouped or not self.store.rows(
                    'SELECT 1 FROM strm_items WHERE plan_id=? AND source=?', (plan_id, scope))):
                return node
        return await drive.stat(scope)

    async def scan(self, plan_id, config, run_id, paths, *, push=False):
        progress = self.scan_progress or StrmProgress(config['source'])
        counts = progress.counts
        state, message = 'done', ''
        claimed = {}
        scope = None
        try:
            # A notification arriving after this snapshot must survive completion of the older scan.
            now = time.time()
            # A due range combined with IN can make SQLite scan the whole
            # backlog per batch. Seek the selected keys first, then check due.
            targets = tuple(paths) if push else (now,)
            restrict = 'p.path IN (' + ','.join('?' for _ in targets) + ')' if push else 'p.due<=?'
            pending = self.store.rows("""SELECT path,revision,due,(
                    SELECT MAX(updated) FROM organizer_files WHERE destination=p.path AND profile_id=?
                    AND state='done') AS archived_at
                FROM strm_push_pending p WHERE plan_id=? AND """ + restrict,
                (config['profile_id'], plan_id, *targets))
            if push:
                pending = [r for r in pending if r['due'] <= now]
            claimed = {r['path']: r['revision'] for r in pending}
            handoffs = {r['path']: r['archived_at'] for r in pending if r['archived_at'] is not None}
            if progress.stop_requested:
                return
            metadata = StrmMetadata(self.http, self.organizer.recognition_config(), self.store, config['profile_id'],
                                    pool=self.organizer.tmdb_pool, plan_id=plan_id)
            base, directory = self.local_output(config['output'])
            Exports(base).mkdir(directory)
            if not os.access(directory, os.W_OK | os.X_OK):
                raise Review('容器没有本地输出目录的写入权限')
            exports = Exports(directory)
            async with self.drive(config) as drive:
                progress.drive = drive
                progress.set_stage('checking_source', directory=config['source'])
                # Opening the native reader has just attested this exact root.
                # Migration and pruning below still take their own live proofs.
                root = drive.root if isinstance(drive, NativeArchiveReader) else await drive.stat(config['source'])
                if not root or not root.directory:
                    raise DriveError('CD2 归档目录不可读取，本地文件保留')
                await self._bind_root(plan_id, config, drive, root)
                dir_cache, siblings, folded = {}, {}, set()
                scopes = scan_scopes(paths) if paths else [config['source']]
                parents = Counter(p.rpartition('/')[0] for p in scopes if push and PurePosixPath(p).suffix.lower() in VIDEO_EXTENSIONS)
                grouped = {parent for parent, n in parents.items() if n > 1 and parent != root.path}
                for scope in scopes:
                    if scope != root.path:
                        progress.set_stage('checking_source', directory=scope)
                    protected = []
                    try:
                        node = await self.scope_node(drive, root, scope, plan_id, dir_cache, siblings, grouped, folded)
                        if (node is None and scope in handoffs and scope not in folded
                                and not isinstance(drive, NativeArchiveReader)):
                            from .organizer_recovery import handoff_entry
                            node = await handoff_entry(self.store, drive, config['profile_id'], scope, root.path,
                                                       root_id=root.id)
                    except IncompleteDirectory as error:
                        protected.append(str(error))
                        node = None
                    if scope in folded:
                        claimed.pop(scope, None)
                        continue
                    if node is None and scope in handoffs and handoffs[scope] > now - 60:
                        # Allow CD2 visibility to catch up before pruning any old local copy.
                        self.finish_paths(plan_id, claimed, scope, retry=True)
                        continue
                    seen = set()
                    if node:
                        async for batch in self.walk_batches(drive, node, dir_cache, progress, protected=protected):
                            progress.set_stage('checking_video', directory=str(PurePosixPath(batch[0].path).parent),
                                               resource=batch[0].name)
                            verified = await strm_io.verify_existing(self.dataplane, self.store, plan_id, config,
                                                                     exports.root, batch)
                            for entry in batch:
                                if progress.stop_requested:
                                    return
                                seen.add(entry.path)
                                if push and strm_queue.renaming(self.store.db, config['profile_id'], entry):
                                    self.defer_path(plan_id, entry.path, delay=config['push_delay'])
                                    continue
                                unchanged_before = counts['unchanged']
                                progress.set_stage('checking_video', directory=str(PurePosixPath(entry.path).parent),
                                                   resource=entry.name)
                                self.active_export = (plan_id, PurePosixPath(entry.path).with_suffix('.strm'))
                                try:
                                    await self.generate(plan_id, config, drive, metadata, exports, entry, counts, run_id,
                                                        dir_cache=dir_cache, verified_artifacts=verified.get(entry.path),
                                                        revision=claimed.get(entry.path))
                                finally:
                                    self.active_export = None
                                if counts['unchanged'] == unchanged_before:
                                    # A rebuild or ownership transfer can invalidate later checks.
                                    verified.clear()
                                if progress.stop_requested:
                                    return
                    progress.set_stage('pruning', directory=scope)
                    # A stale parent listing is not an exact negative lookup, even
                    # when the handoff spent the whole visibility window in a queue.
                    missing = {p: claimed.pop(p) for p in handoffs
                               if p != scope and p in claimed and p not in seen and under(p, scope)}
                    if missing:
                        seen.update(missing)
                        self.finish_paths(plan_id, missing, scope, retry=True)
                    try:
                        if protected:
                            # Discovery did not cover this scope. Even a successful
                            # sibling scan cannot make it safe to prune.
                            raise IncompleteDirectory(protected[0])
                        await self.prune(plan_id, config, drive, exports, root, scope, seen, counts, claimed)
                    except IncompleteDirectory as error:
                        counts['issues'] += 1
                        message = f'已保护本地 STRM · {error}'
                        with self.store.db:
                            self.store.strm_records.insert_event(plan_id, run_id, time.time(), 'review',
                                                                 source=scope, message=message)
                        self.finish_paths(plan_id, claimed, scope, retry=True, delay=HOLD_SECONDS)
                    else:
                        self.finish_paths(plan_id, claimed, scope)
                    scope = None
        except asyncio.CancelledError:
            state = 'interrupted'
            if not progress.stop_requested:
                raise
        except (DriveError, Review, ValueError, OSError) as error:
            state = 'failed'
            message = '本地输出目录不可访问' if isinstance(error, OSError) else _sanitize_error_urls(error)
        except Exception:
            log.exception('STRM plan %d failed', plan_id)
            state, message = 'failed', '运行发生错误，请查看服务日志'
        finally:
            if progress.stop_requested and state in ('done', 'interrupted'):
                state = 'stopped'
            directory_bytes = progress.drive.directory_bytes if progress.drive is not None else 0
            self.plan_running = None
            self.scan_progress = None
            finished = time.time()
            with self.store.db:
                self.store.db.execute('''UPDATE strm_runs SET finished=?,state=?,message=?,generated=?,unchanged=?,
                    removed=?,issues=?,probe_bytes=?,probe_unknown=?,om_hits=?,directory_bytes=? WHERE id=?''',
                                      (finished, state, message, counts['generated'], counts['unchanged'], counts['removed'],
                                       counts['issues'], counts['probe_bytes'], counts['probe_unknown'], counts['om_hits'],
                                       directory_bytes, run_id))
                if state == 'failed':
                    self.store.strm_records.insert_event(plan_id, run_id, finished, state,
                                                         message=_sanitize_error_urls(message))
            if state != 'done' and claimed:
                # A bad subtree should not hold up other ready paths on the next tick.
                self.finish_paths(plan_id, claimed, scope or config['source'], retry=True)
            interval = full_scan_interval(config)
            if not paths and interval is not None:
                self.next_full[plan_id] = finished + interval

    @property
    def pending(self):
        result = {}
        for row in self.store.rows('SELECT plan_id,path,due FROM strm_push_pending'):
            result.setdefault(row['plan_id'], {})[row['path']] = row['due']
        return result

    def finish_paths(self, plan_id, claimed, scope, *, retry=False, delay=60):
        keys = [(plan_id, p, rev) for p, rev in claimed.items() if under(p, scope)]
        if not keys:
            return
        with self.store.db as db:
            if retry:
                db.executemany('UPDATE strm_push_pending SET due=? WHERE plan_id=? AND path=? AND revision=?',
                               [(time.time() + delay, *key) for key in keys])
            else:
                db.executemany('DELETE FROM strm_push_pending WHERE plan_id=? AND path=? AND revision=?', keys)
        for _, path, _ in keys:
            claimed.pop(path)

    def defer_path(self, plan_id, path, delay=60):
        source = self.plan(plan_id)['source']
        with self.store.db:
            enqueue_paths(self.store.db, plan_id, source, [path], time.time() + delay)

    @staticmethod
    def change_paths(source, change):
        for path in (change.path, change.newPath):
            if path and under(path.rstrip('/'), source):
                try:
                    path = drive_path(path)
                except ValueError:
                    continue
                suffix = PurePosixPath(path).suffix.lower()
                if change.isDirectory or suffix in VIDEO_EXTENSIONS:
                    yield path
                elif suffix in SUBTITLE_EXTENSIONS:
                    parent = str(PurePosixPath(path).parent)
                    if under(parent, source):
                        yield parent

    def queue(self, plan_id, source, change, delay):
        with self.store.db:
            enqueue_paths(self.store.db, plan_id, source, self.change_paths(source, change), time.time() + delay, event=True)

    def import_push_events(self, plans):
        # Go appends to the same WAL. Only remove the exact rows transferred to the
        # persistent work queue; another writer may append while we read.
        rows = self.store.rows("""SELECT e.* FROM strm_push_inbox e JOIN strm_plans p
            ON p.id=e.plan_id AND p.push_epoch=e.epoch ORDER BY e.id LIMIT ?""", (INBOX_BATCH_SIZE,))
        if not rows:
            return
        grouped = {}
        for row in rows:
            pid = row['plan_id']
            config = plans.get(pid)
            if config and config['mode'] == 'push':
                change = SimpleNamespace(path=row['path'], newPath=row['new_path'], isDirectory=row['directory'])
                grouped.setdefault(pid, set()).update(self.change_paths(config['source'], change))
        with self.store.db as db:
            for pid, paths in grouped.items():
                config = plans[pid]
                enqueue_paths(db, pid, config['source'], paths, time.time() + config['push_delay'], event=True)
            db.executemany('DELETE FROM strm_push_inbox WHERE id=? AND epoch=?',
                           [(row['id'], row['epoch']) for row in rows])

    async def listen(self, plan_id, config):
        while True:
            self.connections[plan_id] = '连接 CD2，等待消息'
            try:
                async with self.drive(config, push=True) as cd2:
                    async for change in cd2.changes():
                        self.connections[plan_id] = 'CD2 消息已接通'
                        if change is not None:
                            if self.plans().get(plan_id) != config:
                                return
                            self.queue(plan_id, config['source'], change, config['push_delay'])
                self.connections[plan_id] = 'CD2 消息已断开，等待重连'
            except (DriveError, ValueError) as error:
                self.connections[plan_id] = str(error) + '，等待重连'
            await asyncio.sleep(30)

    @staticmethod
    def emby_library(libraries, path):
        matches = []
        for library in libraries:
            for root in library.get('Locations', []):
                if isinstance(root, str) and under(path, root.rstrip('/')):
                    matches.append((len(root), library))
        if not matches:
            return 'Emby 中找不到该 STRM 路径对应的媒体库'
        library = max(matches, key=lambda result: result[0])[1]
        opt = library.get('LibraryOptions') or {}
        if any(opt.get(flag) is not False for flag in FLAG_FIELDS):
            return 'Emby 实时监控、章节截图或片头检测尚未全部关闭'
        types = {'movies': {'Movie'}, 'tvshows': {'Series', 'Season', 'Episode'}}.get(library.get('CollectionType'))
        if any(any('capture' in str(fetcher).lower() for fetcher in row.get('ImageFetchers', []))
               for row in opt.get('TypeOptions', []) if types is None or row.get('Type') in types):
            return 'Emby 媒体库仍启用了视频截图提供器'
        return ''

    def nova_index_dir(self, config=None):
        configured = (config or {}).get('nova_series_index', '').strip() if isinstance(config, dict) else ''
        index = Path(configured) if configured else self.nova_index
        if (index is None or not index.is_absolute() or not index.is_dir() or index.resolve() != index
                or not os.access(index, os.W_OK | os.X_OK)):
            raise Review('NovaEmby 剧名索引未挂载或不可写')
        return index

    @staticmethod
    def nova_alias(index, aliases, target):
        if target in aliases:
            return aliases[target]
        name = PurePosixPath(target).name
        for alias in (name, 'series-' + hashlib.sha256(target.encode()).hexdigest()):
            path = index / alias
            try:
                path.symlink_to(target, target_is_directory=True)
            except FileExistsError:
                if not path.is_symlink() or os.readlink(path) != target:
                    continue
            aliases[target] = path.as_posix()
            return aliases[target]
        raise Review('NovaEmby 剧名索引有同名冲突')

    @staticmethod
    def nova_library_id(libraries, kind, path):
        candidates = []
        for library in libraries:
            if not isinstance(library, dict) or library.get('type') != kind or not isinstance(library.get('paths'), list):
                continue
            roots = {root.rstrip('/') for root in library['paths'] if isinstance(root, str) and root.rstrip('/')}
            if kind == 'tvshows':
                matches = path in roots
            else:
                matches = path not in roots and any(under(path, root) for root in roots)
            if matches:
                candidates.append(library)
        if len(candidates) != 1:
            label = '剧名索引' if kind == 'tvshows' else '该电影目录对应的'
            raise Review(f'NovaEmby 找不到唯一的{label}媒体库')
        library, = candidates
        options = library.get('options')
        if (not isinstance(options, dict) or options.get('metadataMode') != 'readonly'
                or options.get('scanRepair') is not False or options.get('markerDetection')):
            raise Review('NovaEmby 媒体库需使用只读模式并关闭扫描修复和片头检测')
        library_id = str(library.get('id', ''))
        if not library_id.isascii() or not library_id.isdecimal():
            raise Review('NovaEmby 媒体库编号无效')
        return library_id

    def nova_notice_failed(self, plan_id, items, message, retry=None):
        next_due = time.time() + retry if retry else None
        for row in items:
            self.notice_done(plan_id, row, message + ('，稍后重试' if retry else ''), next_due)

    async def notify_nova(self, plan_id, config, items):
        headers = {'X-Emby-Token': config['emby_token']}
        endpoint = config['emby_url'] + '/api/v1/admin/libraries'
        try:
            _, directory = self.local_output(config['output'])
            exports = Exports(directory)
            response = await self.http.get(endpoint, headers=headers)
            if not response.is_success:
                retry = 30 if response.status_code in (409, 429) or response.status_code >= 500 else None
                self.nova_notice_failed(plan_id, items, f'NovaEmby 媒体库读取失败（HTTP {response.status_code}）', retry)
                return
            payload = response.json()
            if not isinstance(payload, dict) or not isinstance(payload.get('items'), list):
                raise Review('NovaEmby 媒体库接口响应格式不受支持')
        except (OSError, httpx.HTTPError, ValueError, RuntimeError, Review) as error:
            message = str(error) if isinstance(error, Review) else 'NovaEmby 媒体库读取未确认'
            self.nova_notice_failed(plan_id, items, message, 30 if isinstance(error, (OSError, httpx.HTTPError)) else None)
            return

        libraries = payload['items']
        groups = {}
        aliases = None
        if self.plan(plan_id) != config:
            return
        for row in items:
            try:
                folder = PurePosixPath(row['notice_path'])
                relative = PurePosixPath(row['source']).relative_to(config['source'])
                if not exports.file(str(relative.with_suffix('.strm'))).is_file():
                    raise Review('本地 STRM 不完整，已跳过刷新')
                if folder.is_absolute():
                    if (not relative.parent.parts or folder != PurePosixPath(config['emby_root']) / relative.parent
                            or not exports.file(str(relative.with_suffix('.nfo'))).is_file()):
                        raise Review('电影目录或 NFO 不完整，已跳过刷新')
                    label, path = '电影', str(folder)
                    library_id = self.nova_library_id(libraries, 'movies', path)
                else:
                    if (not folder.parts or folder == relative or not relative.is_relative_to(folder)
                            or not exports.file(str(folder / 'tvshow.nfo')).is_file()):
                        raise Review('剧集的 STRM 或 tvshow.nfo 不完整')
                    index = self.nova_index_dir(config)
                    library_id = self.nova_library_id(libraries, 'tvshows', index.as_posix())
                    if aliases is None:
                        aliases = {}
                        for entry in sorted(index.iterdir()):
                            if entry.is_symlink():
                                with suppress(FileNotFoundError):
                                    aliases.setdefault(os.readlink(entry), entry.as_posix())
                    label, path = '剧集', self.nova_alias(index, aliases, config['emby_root'] + '/' + str(folder))
                groups.setdefault((library_id, label), []).append((row, path))
            except Review as error:
                self.notice_done(plan_id, row, str(error))
            except (RuntimeError, ValueError):
                self.notice_done(plan_id, row, 'NovaEmby 本地刷新路径未核实')
            except OSError:
                self.nova_notice_failed(plan_id, [row], 'NovaEmby 本地刷新路径未核实', 30)

        for (library_id, label), ready in groups.items():
            if self.plan(plan_id) != config:
                return
            rows = [row for row, _ in ready]
            try:
                response = await self.http.post(f'{endpoint}/{library_id}/scan', headers=headers, params={'mode': 'full'},
                                                json={'paths': sorted({path for _, path in ready})})
            except httpx.HTTPError:
                self.nova_notice_failed(plan_id, rows, f'NovaEmby {label}刷新未确认', 30)
                continue
            if not response.is_success:
                retry = 3 if response.status_code == 409 else (
                    30 if response.status_code == 429 or response.status_code >= 500 else None)
                self.nova_notice_failed(plan_id, rows, f'NovaEmby {label}刷新失败（HTTP {response.status_code}）', retry)
                continue
            for row in rows:
                self.notice_done(plan_id, row, f'NovaEmby 已接收{label}刷新')

    async def notify(self, plan_id, config):
        items = self.store.rows('''SELECT source,artifacts,notice_type,notice_due,notice_path FROM strm_items
            WHERE plan_id=? AND notice_due<=? ORDER BY notice_due LIMIT 25''', (plan_id, time.time()))
        if not items or not config['emby_notify']:
            return
        if config.get('notify_target') == 'novaemby':
            await self.notify_nova(plan_id, config, items)
            return
        url = config['emby_url']
        headers = {'X-Emby-Token': config['emby_token']}
        ready = []
        try:
            response = await self.http.get(url + '/Library/VirtualFolders/Query', headers=headers)
            if not response.is_success:
                raise LookupError(f'Emby 媒体库配置读取失败（HTTP {response.status_code}）')
            library = response.json()['Items']
            for row in items:
                relative = PurePosixPath(row['source'][len(config['source']) + 1:])
                path = config['emby_root'] + '/' + str(relative.with_suffix('.strm'))
                reason = self.emby_library(library, path)
                if not reason and row['notice_type'] != 'Deleted':
                    owned = json.loads(row['artifacts'])
                    sidecar = str(relative.with_name(relative.stem + '-mediainfo.json'))
                    _, directory = self.local_output(config['output'])
                    exports = Exports(directory)
                    file = exports.file(sidecar)
                    if not file.is_file() or file.stat().st_size > 8 * 1024 * 1024 or checksum(file) != owned.get(sidecar):
                        reason = '有效媒体流 JSON 已变化，已跳过通知'
                if reason:
                    self.notice_done(plan_id, row, reason)
                else:
                    ready.append((row, {'Path': path, 'UpdateType': row['notice_type']}))
            if ready and self.plan(plan_id) == config:
                response = await self.http.post(url + '/Library/Media/Updated', headers=headers,
                                                json={'Updates': [update for _, update in ready]})
                if not response.is_success:
                    raise LookupError(f'Emby 通知失败（HTTP {response.status_code}）')
                for row, _ in ready:
                    self.notice_done(plan_id, row, 'Emby 已接收通知')
        except (OSError, httpx.HTTPError, LookupError, ValueError, KeyError, TypeError, Review) as error:
            message = str(error) if isinstance(error, (LookupError, Review)) else 'Emby 通知未确认，请核对服务与路径'
            for row in items:
                self.notice_done(plan_id, row, message)

    def notice_done(self, plan_id, row, message, next_due=None):
        self.store.execute('UPDATE strm_items SET notice_due=?,notice_status=? WHERE plan_id=? AND source=? AND notice_due=?',
                           (next_due, message, plan_id, row['source'], row['notice_due']))

    def _build_go_watcher_specs(self, plans):
        specs = []
        instance = getattr(self.dataplane, 'instance_id', None)
        if instance != self._go_watcher_instance:
            self._go_watcher_instance = instance
            self._go_watcher_specs = None
        epochs = {r['id']: r['push_epoch'] for r in self.store.rows('SELECT id,push_epoch FROM strm_plans')}
        for plan_id, config in sorted(plans.items()):
            if config.get('mode') != 'push':
                continue
            try:
                base = self.organizer.config(config['profile_id'])
            except ValueError:
                continue
            if native_archive(base, config.get('source', '')):
                continue
            token = (config.get('push_token') or '').strip() or (base.get('cd2_token') or '').strip()
            cd2_url = (base.get('cd2_url') or '').strip()
            if cd2_url and token and config.get('source'):
                specs.append({
                    'plan_id': plan_id, 'epoch': epochs[plan_id],
                    'cd2_url': cd2_url,
                    'cd2_token': token,
                    'source': config['source'],
                })
        return specs

    def _apply_go_watcher_events(self, plans, data, *, snapshot=None):
        conns = data.get('connections') or {}
        for plan_id in list(self.connections):
            if plan_id not in plans or (str(plan_id) not in conns and plan_id not in conns):
                self.connections.pop(plan_id, None)
        for pid_raw, label in conns.items():
            try:
                pid = int(pid_raw)
            except (TypeError, ValueError):
                continue
            cfg = plans.get(pid)
            if not cfg or cfg.get('mode') != 'push':
                self.connections.pop(pid, None)
                continue
            self.connections[pid] = str(label)
        for pid_raw, ev_list in (data.get('events') or {}).items():
            try:
                plan_id = int(pid_raw)
            except (TypeError, ValueError):
                continue
            config = plans.get(plan_id)
            if not config or config.get('mode') != 'push':
                continue
            if snapshot is not None:
                old = snapshot.get(plan_id)
                if not old or old.get('source') != config.get('source') or old.get('mode') != 'push':
                    continue
            for ev in ev_list or ():
                change = SimpleNamespace(
                    path=ev.get('path') or '',
                    newPath=ev.get('new_path') or '',
                    isDirectory=bool(ev.get('is_directory')),
                )
                self.queue(plan_id, config['source'], change, config['push_delay'])

    def _sync_go_watchers(self, plans):
        specs = self._build_go_watcher_specs(plans)
        if self._go_watcher_specs is None and not specs:
            self._go_watcher_specs = []
        elif specs != self._go_watcher_specs:
            try:
                self.dataplane.post('/control/strm/watchers', {'watchers': specs})
                self._go_watcher_specs = specs
            except Exception as exc:
                log.warning('Failed to sync Go STRM push watchers: %s', exc)
        if not specs and not self.connections:
            return
        try:
            data = self.dataplane.get('/control/strm/events')
        except Exception:
            return
        live_plans = self.plans()
        self._apply_go_watcher_events(live_plans, data, snapshot=plans)

    async def _async_sync_go_watchers(self, plans):
        specs = self._build_go_watcher_specs(plans)
        if self._go_watcher_specs is None and not specs:
            self._go_watcher_specs = []
        elif specs != self._go_watcher_specs:
            try:
                await asyncio.to_thread(self.dataplane.post, '/control/strm/watchers', {'watchers': specs})
                self._go_watcher_specs = specs
            except Exception as exc:
                log.warning('Failed to sync Go STRM push watchers: %s', exc)
        if not specs and not self.connections:
            return
        try:
            data = await asyncio.to_thread(self.dataplane.get, '/control/strm/events')
        except Exception:
            return
        live_plans = self.plans()
        self._apply_go_watcher_events(live_plans, data, snapshot=plans)

    async def run(self):
        from .strm_enrichment import enrich_loop
        enrichment = asyncio.create_task(enrich_loop(self))
        last_started = None
        try:
            while True:
                plans = self.plans()
                go_push = self.dataplane is not None and self.dataplane.active
                if go_push:
                    for pid in list(self.watchers):
                        watcher, _ = self.watchers.pop(pid, (None, None))
                        if watcher is None:
                            continue
                        watcher.cancel()
                        await asyncio.gather(watcher, return_exceptions=True)
                    await self._async_sync_go_watchers(plans)
                    # Re-read plans after awaiting Go control API so deleted/modified plans are not scheduled.
                    plans = self.plans()
                self.import_push_events(plans)
                for stale_pid in list(self.next_full):
                    if stale_pid not in plans:
                        self.next_full.pop(stale_pid, None)
                # Give the next plan first choice after each bounded batch.
                order = list(plans)
                if last_started in plans:
                    pivot = order.index(last_started) + 1
                    order = order[pivot:] + order[:pivot]
                for plan_id in order:
                    config = plans[plan_id]
                    try:
                        native = native_archive(self.organizer.config(config['profile_id']), config['source'])
                    except ValueError:
                        continue
                    if not go_push:
                        watcher, old = self.watchers.get(plan_id, (None, None))
                        if watcher and (native or watcher.done() or config != old or config['mode'] != 'push'):
                            watcher.cancel()
                            await asyncio.gather(watcher, return_exceptions=True)
                            self.watchers.pop(plan_id, None)
                            self.connections.pop(plan_id, None)
                            watcher = None
                        if not native and config['mode'] == 'push' and not watcher:
                            # A prior await can race deletion or replacement of the plan.
                            if self.plans().get(plan_id) != config:
                                continue
                            self.watchers[plan_id] = (asyncio.create_task(self.listen(plan_id, config)), config)
                    if native and config['mode'] == 'push':
                        self.connections[plan_id] = '光鸭原生 · 监听整理入库'
                    elif self.connections.get(plan_id) == '光鸭原生 · 监听整理入库':
                        self.connections.pop(plan_id, None)
                    if self.plan_running is not None and config.get('notify_target') != 'novaemby':
                        continue
                    try:
                        await self.notify(plan_id, config)
                    except ValueError:
                        continue
                    # Re-verify plan still exists and keeps the same source/mode after await points.
                    live = self.plans().get(plan_id)
                    if not live or live.get('source') != config.get('source') or live.get('mode') != config.get('mode'):
                        continue
                    if self.plan_running is not None or live['mode'] == 'manual':
                        continue
                    now = time.time()
                    due = self.next_full_scan(plan_id, live)
                    if due is not None and now >= due:
                        try:
                            self.start(plan_id, 'poll')
                            last_started = plan_id
                        except ValueError:
                            continue
                    elif live['mode'] == 'push':
                        ready = ready_paths(self.store.db, plan_id, now)
                        if ready:
                            try:
                                self.start(plan_id, 'push', ready)
                                last_started = plan_id
                            except ValueError:
                                continue
                if self.running and not self.running.done():
                    # Wake as soon as the batch exits. Keep servicing notifications
                    # and watcher changes during a long scan.
                    await asyncio.wait((self.running,), timeout=1)
                else:
                    await asyncio.sleep(1)
        finally:
            tasks = [enrichment, *(task for task, _ in self.watchers.values())]
            if self.running:
                tasks.append(self.running)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if hasattr(self.probe, 'close'):
                await self.probe.close()
            await self.http.aclose()
            if self.om is not None:
                self.om.close()
