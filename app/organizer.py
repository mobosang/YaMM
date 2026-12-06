import asyncio
import hashlib
import json
import logging
import re
import sqlite3
import time
from collections import Counter
from contextlib import aclosing, asynccontextmanager
from dataclasses import asdict, dataclass, field, replace
from posixpath import basename, dirname, splitext
from typing import Literal
from urllib.parse import urlsplit

import httpx
from pydantic import BaseModel, Field

from .cd2 import CD2, DriveError, cd2_address, drive_path
from .cleanup import cleanup_file_paths
from .organizer_lookup import AI_TIMEOUT_REVIEW, LookupError, TMDB
from .organizer_retirement import next_retirement_cleanup, retirement_status
from .organizer_rules import RULE_SIZE, RULE_URLS, SEASON, TMDB_TAG, Review, Rules, filename_quality, parse_name


logger = logging.getLogger(__name__)
VIDEO_EXTENSIONS = {'.mkv', '.mp4', '.m4v', '.avi', '.mov', '.webm', '.ts', '.m2ts', '.wmv', '.iso'}
SUBTITLE_EXTENSIONS = {'.srt', '.ass', '.ssa', '.vtt', '.sub', '.idx', '.sup', '.smi', '.lrc'}
SUBTITLE_DIR_NAMES = {'sub', 'subs', 'subtitle', 'subtitles', '字幕'}
SUBTITLE_TAG_RE = re.compile(
    r'^(?:zh|zh-cn|zh-tw|zh-hk|zh-hans|zh-hant|chs|cht|sc|tc|cn|tw|hk|en|eng|jp|jpn|ja|ko|kor|'
    r'chs&eng|cht&eng|sc&en|tc&en|chs\.eng|cht\.eng|default|forced|sdh|hi|cc|commentary|'
    r'简体|繁体|简中|繁中|简英|繁英|双语|中英|特效|国语|粤语)$',
    re.I,
)
GUANGYA_MOUNT = '/光鸭云盘'
SYNC_INTERVAL = 6 * 3600
STABLE_SECONDS = 30
SECRET_KEYS = ('cd2_token', 'tmdb_token', 'ai_token')
RECOGNITION_KEYS = ('tmdb_token', 'ai_url', 'ai_model', 'ai_token', 'ai_providers', 'ai_timeout')
PLAN_SETTINGS = ('cd2_url', 'source', 'archive', 'retired', 'wash', 'mode')
WASH_EXCLUDED = '候选文件命中评分规则的排除条件'
WASH_NO_SLOT = '候选文件未命中洗版版本槽位'
WASH_SCORE = '未达到 MediaTidy 洗版条件'
WASH_SLOT_LIMIT = '已经达到评分规则的版本数量上限'
RETIRE_CONFLICT_ERROR = '淘汰目录已存在同名文件'
WAITING_CLOUD = '同目录暂停提交新转存，等待在途转存或清理完成后优先整理'


class AIProvider(BaseModel):
    name: str = Field(default='', max_length=100)
    url: str = Field(default='', max_length=2048)
    model: str = Field(default='', max_length=200)
    token: str | None = Field(default=None, max_length=8192)


class OrganizerRecognition(BaseModel):
    tmdb_token: str | None = Field(default=None, max_length=8192)
    ai_url: str = Field(default='', max_length=2048)
    ai_model: str = Field(default='', max_length=200)
    ai_token: str | None = Field(default=None, max_length=8192)
    ai_providers: list[AIProvider] | None = Field(default=None, max_length=10)
    ai_timeout: int = Field(default=30, ge=5, le=300)


class OrganizerSettings(OrganizerRecognition):
    enabled: bool = Field(default=False, strict=True)
    mode: Literal['builtin', 'mp_wash', 'external'] = Field(default='builtin')
    cd2_url: str = Field(default='', max_length=2048)
    cd2_token: str | None = Field(default=None, max_length=8192)
    source: str = Field(default='', max_length=4096)
    archive: str = Field(default='', max_length=4096)
    retired: str = Field(default='', max_length=4096)
    processed_dir: str = Field(default='', max_length=4096)
    retired_cleanup: bool = Field(default=False, strict=True)
    retired_keep_days: int = Field(default=7, ge=0, le=365, strict=True)
    retired_cleanup_time: str = Field(default='03:00', pattern=r'^(?:[01][0-9]|2[0-3]):[0-5][0-9]$')
    minutes: int = Field(default=5, ge=1, le=1440, strict=True)
    stable_seconds: int = Field(default=30, ge=0, le=300, strict=True)
    scan_concurrency: int = Field(default=4, ge=1, le=16, strict=True)
    naming: str = Field(default='standard', max_length=200)
    quality: str = Field(default='balanced', max_length=200)
    rename: bool = Field(default=False, strict=True)
    wash: bool = Field(default=False, strict=True)
    auto_sync: bool = Field(default=True, strict=True)
    categories: str = Field(default='', max_length=RULE_SIZE)


class ScanStopped(Exception):
    pass


RUN_PHASE_LABELS = {
    'scanning': '扫描目录',
    'resuming': '续跑未完成任务',
    'planning': '识别与规划',
    'applying': '移动与重命名',
    'backfill': '同批补核',
    'cleanup': '清理残留目录',
    'waiting_stable': '等待文件稳定',
}


@dataclass
class ScanRun:
    id: int
    profile_id: int
    stop: asyncio.Event = field(default_factory=asyncio.Event)
    results: dict = field(default_factory=dict)
    unstable: int = 0
    unstable_paths: set = field(default_factory=set)
    started: float = field(default_factory=time.time)
    phase: str = 'scanning'
    scanned: int = 0
    processed: int = 0
    current_file: str = ''
    current_action: str = ''
    recent: list = field(default_factory=list)

    def check(self):
        if self.stop.is_set():
            raise ScanStopped

    def set_stage(self, phase, action='', file=''):
        self.phase = phase
        self.current_action = action
        self.current_file = file

    def push_event(self, level, message):
        self.recent.append({'at': time.time(), 'level': level, 'message': message})
        if len(self.recent) > 8:
            del self.recent[:-8]


class CachedDrive:
    """Per-scan CD2 wrapper caching non-forced directory listings and stats with mutation invalidation."""

    def __init__(self, inner):
        self._inner = inner
        self._children = {}
        self._stats = {}

    @property
    def directory_bytes(self):
        return getattr(self._inner, 'directory_bytes', 0)

    def _invalidate(self, *paths):
        for path in paths:
            if not path:
                continue
            self._children.pop(path, None)
            self._stats.pop(path, None)

    async def children(self, path, refresh=False):
        if not refresh and path in self._children:
            return self._children[path]
        entries = await self._inner.children(path, refresh=refresh)
        self._children[path] = entries
        for entry in entries:
            self._stats[entry.path] = entry
        return entries

    async def stat(self, path):
        if path in self._stats:
            return self._stats[path]
        entry = await self._inner.stat(path)
        if entry is not None:
            self._stats[path] = entry
        return entry

    async def mkdir(self, parent, name):
        try:
            return await self._inner.mkdir(parent, name)
        finally:
            self._invalidate(parent, parent.rstrip('/') + '/' + name)

    async def move(self, source, dest_dir):
        try:
            return await self._inner.move(source, dest_dir)
        finally:
            self._invalidate(dirname(source), dest_dir, source, dest_dir.rstrip('/') + '/' + basename(source))

    async def rename(self, source, new_name):
        try:
            return await self._inner.rename(source, new_name)
        finally:
            parent = dirname(source)
            self._invalidate(parent, source, parent.rstrip('/') + '/' + new_name)

    def __getattr__(self, name):
        return getattr(self._inner, name)


def overlaps(a, b):
    a, b = a.rstrip('/'), b.rstrip('/')
    return a == b or a.startswith(b + '/') or b.startswith(a + '/')


def video(entry):
    return (not entry.directory and entry.size > 0 and not entry.name.startswith('.')
            and splitext(entry.name)[1].lower() in VIDEO_EXTENSIONS)


def find_exact(entries, name):
    found = [entry for entry in entries if entry.name.casefold() == name.casefold()]
    if not found:
        return None
    if len(found) != 1 or found[0].name != name:
        raise Review(f'存在重名或大小写冲突：{name}')
    return found[0]


def matches(entry, identity):
    return bool(entry and not entry.directory and entry.id == identity['id'] and entry.size == identity['size'])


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


def wash_rule_key(rule_id, rule):
    return hashlib.sha256(json.dumps([rule_id, rule], sort_keys=True).encode()).hexdigest()


def archive_video_key(entries):
    files = sorted((entry.path, *entry.fingerprint) for entry in entries if video(entry))
    return hashlib.sha256(json.dumps(files).encode()).hexdigest()


class Organizer:
    def __init__(self, store, operation_lock, drive=CD2, http=None):
        self.store, self.operation_lock, self.drive = store, operation_lock, drive
        self.http = http or httpx.AsyncClient(timeout=15, trust_env=False, follow_redirects=False)
        self.lock, self.sync_lock, self.wake = asyncio.Lock(), asyncio.Lock(), asyncio.Event()
        self.next_sync = 0
        self.active_run = None
        self.rule_cache = None
        legacy = {**OrganizerSettings().model_dump(), **self.store.get('organizer', {})}
        due = time.time() + legacy['minutes'] * 60 if legacy['enabled'] else None
        with self.store.db:
            self.store.db.execute('INSERT OR IGNORE INTO organizer_profiles(id,name,settings,next_scan) VALUES (1,?,?,?)',
                                  ('现有整理配置', self.profile_json(legacy), due))
            self.store.db.execute('INSERT OR IGNORE INTO settings VALUES (?,?)',
                                  ('organizer_recognition', json.dumps({k: legacy[k] for k in RECOGNITION_KEYS})))
            self.store.db.execute("""UPDATE organizer_profiles SET next_scan=? WHERE next_scan IS NOT NULL
                AND instr(json_extract(settings,'$.source'),?)=1
                AND id IN (SELECT profile_id FROM organizer_runs WHERE state='running')""",
                                  (time.time(), self.guangya_mount() + '/'))
            self.store.db.execute("""UPDATE organizer_runs SET state='interrupted',finished=?,
                message='服务重启，已提交的 CD2 操作将在下次运行时核对'
                WHERE state IN ('running','stopping')""", (time.time(),))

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
        return {**OrganizerSettings().model_dump(), **json.loads(profile['settings'])}

    @staticmethod
    def profile_json(config):
        return json.dumps({k: v for k, v in config.items() if k not in RECOGNITION_KEYS})

    def recognition_config(self):
        saved = self.store.get('organizer_recognition', {})
        config = {**OrganizerRecognition().model_dump(), **saved}
        if not config.get('ai_providers'):
            if config.get('ai_url'):
                config['ai_providers'] = [{
                    'name': 'AI #1',
                    'url': config['ai_url'],
                    'model': config.get('ai_model', ''),
                    'token': config.get('ai_token') or '',
                }]
            else:
                config['ai_providers'] = []
        return config

    def config(self, profile_id=1):
        return {**self.profile_config(self.profile(profile_id)), **self.recognition_config()}

    def guangya_mount(self):
        return self.store.guangya_mount()

    def cloud_sources(self, holding=False):
        mount = self.guangya_mount()
        profiles = self.store.rows("""SELECT settings FROM organizer_profiles p WHERE ?=0 OR next_scan<=?
            OR EXISTS (SELECT 1 FROM organizer_runs r WHERE r.profile_id=p.id AND r.state IN ('queued','running','stopping'))""",
                                  (int(holding), time.time()))
        sources = set()
        for row in profiles:
            config = json.loads(row['settings'])
            if holding and config.get('mode') == 'external':
                continue
            source = config.get('source', '')
            if config.get('enabled') and source.startswith(mount + '/'):
                sources.add(source[len(mount):].rstrip('/'))
        return sorted(sources)

    def holds_transfer(self, target):
        return any(overlaps(target, root) for root in self.cloud_sources(holding=True))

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

    def validate_recognition(self, config, existing_providers=None):
        config = {k: config.get(k) for k in RECOGNITION_KEYS}
        config['tmdb_token'] = self.token(config.get('tmdb_token'))
        raw_providers = config.get('ai_providers')
        if raw_providers is not None:
            previous = existing_providers or []
            cleaned = []
            for idx, entry in enumerate(raw_providers):
                item = entry.model_dump() if isinstance(entry, AIProvider) else dict(entry)
                name = (item.get('name') or '').strip()[:100]
                url = (item.get('url') or '').strip()
                model = (item.get('model') or '').strip()
                raw_token = item.get('token')
                if not url and not model:
                    continue
                if raw_token is None or raw_token == '':
                    prev_match = previous[idx] if idx < len(previous) and previous[idx].get('url') == url else next(
                        (p for p in previous if p.get('url') == url and p.get('model') == model), None
                    )
                    raw_token = prev_match.get('token', '') if prev_match else ''
                url, model, token = self._validate_ai_endpoint(url, model, raw_token, label=name or f'第 {idx + 1} 级 AI')
                cleaned.append({'name': name or f'AI #{len(cleaned) + 1}', 'url': url, 'model': model, 'token': token})
            config['ai_providers'] = cleaned
            primary = cleaned[0] if cleaned else {'url': '', 'model': '', 'token': ''}
            config['ai_url'], config['ai_model'], config['ai_token'] = primary['url'], primary['model'], primary['token']
        else:
            url, model, token = self._validate_ai_endpoint(config.get('ai_url'), config.get('ai_model'), config.get('ai_token'))
            config['ai_url'], config['ai_model'], config['ai_token'] = url, model, token
            config['ai_providers'] = [{'name': 'AI #1', 'url': url, 'model': model, 'token': token}] if url else []
        raw_timeout = config.get('ai_timeout')
        if raw_timeout is None:
            raw_timeout = 30
        if isinstance(raw_timeout, bool) or not isinstance(raw_timeout, int) or not 5 <= raw_timeout <= 300:
            raise ValueError('AI 请求超时须为 5～300 秒之间的整数')
        config['ai_timeout'] = raw_timeout
        return config

    def save_recognition(self, values):
        current = self.recognition_config()
        merged = {**current, **{k: v for k, v in values.items() if v is not None}}
        if 'ai_providers' not in values and any(k in values for k in ('ai_url', 'ai_model', 'ai_token')):
            merged['ai_providers'] = None
        config = self.validate_recognition(merged, existing_providers=current.get('ai_providers'))
        if config != current:
            self.store.set('organizer_recognition', config)
            if self.active_run:
                self.stop(self.active_run.profile_id)

    def validate(self, config):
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
        config.update(self.validate_recognition(config))
        mode = config.get('mode', 'builtin')
        if config['enabled']:
            if mode == 'external':
                if any(not config[k] for k in ('archive', 'cd2_url', 'cd2_token')):
                    raise ValueError('外部整理模式启用前请填写归档目录和 CD2 凭据')
            elif mode == 'mp_wash':
                if any(not config[k] for k in ('source', 'archive', 'cd2_url', 'cd2_token')):
                    raise ValueError('MoviePilot 协同洗版模式启用前请填写待入库目录、归档目录和 CD2 凭据')
            elif any(not config[k] for k in ('source', 'archive', 'cd2_url', 'cd2_token', 'tmdb_token')):
                raise ValueError('启用前请填写待整理和归档目录，以及 CD2 和 TMDB 凭据')
        if config['wash'] and not config['retired']:
            raise ValueError('开启洗版前请指定淘汰目录')
        if config['retired_cleanup'] and not config['retired'].startswith(self.guangya_mount() + '/'):
            raise ValueError(f'开启计划清理前请指定光鸭云盘（{self.guangya_mount()}）下的淘汰目录')
        self.rules(config)
        return config

    def checked_config(self, current, values, profile_id=None):
        config = {**current, **{k: v for k, v in values.items() if k in current and v is not None}}
        address = cd2_address(config['cd2_url']) if config['cd2_url'].strip() else ''
        if address != current['cd2_url'] and not values.get('cd2_token'):
            config['cd2_token'] = ''
        config = self.validate(config)
        if config['enabled'] and config['source']:
            for profile in self.store.rows('SELECT * FROM organizer_profiles WHERE id!=?', (profile_id or 0,)):
                other = self.profile_config(profile)
                if (other['enabled'] and other['source'] and config['cd2_url'] == other['cd2_url']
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
        config = self.checked_config(base, {**values, **self.recognition_config(), 'enabled': False, 'retired_cleanup': False})
        return self.store.execute('INSERT INTO organizer_profiles(name,settings) VALUES (?,?)',
                                  (self.profile_name(name), self.profile_json(config))).lastrowid

    def delete(self, profile_id):
        self.profile(profile_id)
        if len(self.store.rows('SELECT id FROM organizer_profiles')) <= 1:
            raise ValueError('至少保留一个整理方案')
        if self.store.rows(
            "SELECT 1 FROM organizer_runs WHERE profile_id=? AND state IN ('queued','running','stopping') LIMIT 1",
            (profile_id,),
        ):
            raise ValueError('该整理方案正在运行或排队中，请先停止后再删除')
        for row in self.store.rows('SELECT id, settings FROM strm_plans'):
            if json.loads(row['settings']).get('profile_id') == profile_id:
                raise ValueError('仍有 STRM 方案绑定此整理方案，请先删除或修改对应 STRM 方案')
        with self.store.db:
            self.store.db.execute(
                'DELETE FROM organizer_events WHERE run_id IN (SELECT id FROM organizer_runs WHERE profile_id=?)',
                (profile_id,),
            )
            self.store.db.execute('DELETE FROM organizer_lookup_calls WHERE profile_id=?', (profile_id,))
            self.store.db.execute('DELETE FROM organizer_runs WHERE profile_id=?', (profile_id,))
            self.store.db.execute('DELETE FROM organizer_files WHERE profile_id=?', (profile_id,))
            self.store.db.execute('DELETE FROM organizer_retirement_runs WHERE profile_id=?', (profile_id,))
            self.store.db.execute('DELETE FROM organizer_retirement_schedule WHERE profile_id=?', (profile_id,))
            self.store.db.execute('DELETE FROM organizer_profiles WHERE id=?', (profile_id,))
        self.wake.set()

    def save(self, values, profile_id=1, name=None):
        profile = self.profile(profile_id)
        current = self.config(profile_id)
        config = self.checked_config(current, values, profile_id)
        due = profile['next_scan']
        if not config['enabled'] or config.get('mode') == 'external':
            due = None
        elif due is None or config['minutes'] != current['minutes']:
            due = time.time() + config['minutes'] * 60
        next_retirement = profile['next_retired_cleanup']
        if not config['retired_cleanup']:
            next_retirement = None
        elif next_retirement is None or any(config[k] != current[k] for k in ('retired', 'retired_cleanup_time', 'retired_keep_days')):
            next_retirement = next_retirement_cleanup(time.time(), config['retired_cleanup_time'])
        recognition = {k: config[k] for k in RECOGNITION_KEYS}
        recognition_changed = any(config[k] != current[k] for k in RECOGNITION_KEYS)
        with self.store.db:
            self.store.db.execute('UPDATE organizer_profiles SET name=?,settings=?,next_scan=? WHERE id=?',
                                  (profile['name'] if name is None else self.profile_name(name),
                                   self.profile_json(config), due, profile_id))
            if next_retirement is None:
                self.store.db.execute('DELETE FROM organizer_retirement_schedule WHERE profile_id=?', (profile_id,))
            else:
                self.store.db.execute('''INSERT INTO organizer_retirement_schedule VALUES (?,?)
                    ON CONFLICT(profile_id) DO UPDATE SET next_at=excluded.next_at''', (profile_id, next_retirement))
            if recognition_changed:
                self.store.db.execute('UPDATE settings SET value=? WHERE key=?', (json.dumps(recognition), 'organizer_recognition'))
        if recognition_changed and self.active_run and self.active_run.profile_id != profile_id:
            self.stop(self.active_run.profile_id)
        if not config['enabled'] or (config != current and self.active_run and self.active_run.profile_id == profile_id):
            self.stop(profile_id)
        self.wake.set()

    def profiles(self):
        profiles = self.store.rows('''SELECT p.*,s.next_at AS next_retired_cleanup,r.id AS run_id,r.state AS run_state,r.message AS run_message,
            (SELECT MAX(started) FROM organizer_runs WHERE profile_id=p.id) AS last_scan
            FROM organizer_profiles p LEFT JOIN organizer_retirement_schedule s ON s.profile_id=p.id LEFT JOIN organizer_runs r
            ON r.id=(SELECT MAX(id) FROM organizer_runs WHERE profile_id=p.id) ORDER BY p.id''')
        for item in profiles:
            config = self.profile_config(item)
            del item['settings']
            item.update({key: config[key] for key in ('source', 'archive', 'enabled', 'minutes', 'retired_cleanup', 'mode')})
        return profiles

    def status(self, page=1, profile_id=1):
        profiles = self.profiles()
        if not profiles:
            raise ValueError('整理配置不存在')
        if not any(item['id'] == profile_id for item in profiles):
            profile_id = profiles[0]['id']
        config = self.config(profile_id)
        public = {k: v for k, v in config.items() if k not in SECRET_KEYS}
        for key in SECRET_KEYS:
            public[key + '_set'] = bool(config.get(key))
        public['ai_providers'] = [
            {'name': p.get('name', ''), 'url': p.get('url', ''), 'model': p.get('model', ''), 'token_set': bool(p.get('token'))}
            for p in (config.get('ai_providers') or [])
        ]
        rules = self.rules(config)
        profile = next(item for item in profiles if item['id'] == profile_id)
        count = self.store.rows('SELECT COUNT(*) AS n FROM organizer_files WHERE profile_id=?', (profile_id,))[0]['n']
        items = self.store.rows("""SELECT id,source,destination,state,message,updated,plan,cursor FROM organizer_files
            WHERE profile_id=? ORDER BY updated DESC,id DESC LIMIT 20 OFFSET ?""", (profile_id, (page-1)*20))
        for item in items:
            raw_plan = item.pop('plan') or ''
            cursor = item.pop('cursor', 0)
            plan = json.loads(raw_plan) if raw_plan else {}
            item['retired'] = plan.get('retired', [])
            item['title'] = plan.get('title', '')
            item['tmdb'] = plan.get('tmdb')
            item['retryable'] = (
                item['state'] == 'review'
                and (not raw_plan or (cursor == 0 and item['message'] == RETIRE_CONFLICT_ERROR))
            )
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

    def retry(self, job_id, profile_id=1):
        changed = self.store.execute("""UPDATE organizer_files
            SET state='waiting',plan='',destination='',cursor=0,message='',updated=?
            WHERE id=? AND profile_id=? AND state='review'
              AND (plan='' OR (cursor=0 AND message=?))""",
            (time.time(), job_id, profile_id, RETIRE_CONFLICT_ERROR)).rowcount
        if not changed:
            raise ValueError('只有尚未提交移动的记录可以重新识别')
        self.store.execute('UPDATE organizer_profiles SET next_scan=? WHERE id=? AND next_scan IS NOT NULL',
                           (time.time(), profile_id))
        self.wake.set()

    def start(self, profile_id, trigger='manual'):
        config = self.config(profile_id)
        if config.get('mode') == 'external':
            raise ValueError('当前方案为 MoviePilot V3 外部整理模式，由 MoviePilot 执行整理')
        if not config['enabled']:
            raise ValueError('请先启用这条整理配置')
        if self.store.rows("""SELECT 1 FROM organizer_runs WHERE profile_id=?
            AND state IN ('queued','running','stopping')""", (profile_id,)):
            raise ValueError('这条配置已在排队或运行')
        run_id = self.store.execute("""INSERT INTO organizer_runs(profile_id,trigger,state,created,message)
            VALUES (?,?,'queued',?,'等待整理')""", (profile_id, trigger, time.time())).lastrowid
        self.wake.set()
        return run_id

    def stop(self, profile_id):
        config = self.config(profile_id)
        now = time.time()
        with self.store.db:
            self.store.db.execute("""UPDATE organizer_runs SET state='stopped',finished=?,message='排队时已停止'
                WHERE profile_id=? AND state='queued'""", (now, profile_id))
            self.store.db.execute('UPDATE organizer_profiles SET next_scan=? WHERE id=?',
                                  (now + config['minutes'] * 60 if config['enabled'] else None, profile_id))
            if self.active_run and self.active_run.profile_id == profile_id:
                self.active_run.stop.set()
                self.store.db.execute("""UPDATE organizer_runs SET state='stopping',message='正在等待当前步骤结束'
                    WHERE id=?""", (self.active_run.id,))
        self.wake.set()

    def live_status(self, profiles=None):
        profiles = profiles if profiles is not None else self.profiles()
        by_id = {p['id']: p for p in profiles}
        running = None
        run = self.active_run
        if run is not None:
            prof = by_id.get(run.profile_id, {})
            counts = Counter(run.results.values())
            running = {
                'run_id': run.id,
                'profile_id': run.profile_id,
                'profile_name': prof.get('name', f'方案 #{run.profile_id}'),
                'source': prof.get('source', ''),
                'archive': prof.get('archive', ''),
                'state': 'stopping' if run.stop.is_set() else 'running',
                'phase': run.phase,
                'phase_label': RUN_PHASE_LABELS.get(run.phase, run.phase),
                'started': run.started,
                'elapsed': max(0, int(time.time() - run.started)),
                'scanned': run.scanned,
                'processed': run.processed,
                'current_file': run.current_file,
                'current_action': run.current_action,
                'counts': {
                    'done': counts['done'],
                    'retired': counts['retired'],
                    'review': counts['review'] + counts['uncertain'],
                    'waiting': counts['waiting'] + counts['planned'],
                    'unstable': run.unstable,
                },
                'recent': list(reversed(run.recent)),
            }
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
        return {'running': running, 'queued': queued}

    def note(self, run, message, level='info'):
        run.push_event(level, message)
        self.store.execute('INSERT INTO organizer_events(run_id,created,level,message) VALUES (?,?,?,?)',
                           (run.id, time.time(), level, message))

    def log_result(self, run, job_id):
        if run is None:
            return
        item = self.store.rows('SELECT source,destination,state,message,plan FROM organizer_files WHERE id=?', (job_id,))[0]
        state = item['state']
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
        self.active_run = run
        self.store.execute("UPDATE organizer_runs SET state='running',started=?,message='' WHERE id=?", (time.time(), run.id))
        state, message = 'done', ''
        try:
            config = self.config(run.profile_id)
            guangya = config['source'].startswith(self.guangya_mount() + '/')
            self.note(run, '立即开始 · 开始扫描' if record['trigger'] == 'manual' else '定时整理 · 开始扫描')
            await self.scan(profile_id=run.profile_id, run=run)
            run.check()
            settle_wait = config.get('stable_seconds', STABLE_SECONDS)
            if settle_wait == 30 and STABLE_SECONDS != 30:
                settle_wait = STABLE_SECONDS
            if run.unstable and (record['trigger'] == 'manual' or guangya):
                target_paths = set(run.unstable_paths)
                if settle_wait > 0:
                    wait_msg = f'{run.unstable} 个文件等待稳定，{settle_wait} 秒后复查'
                    run.set_stage('waiting_stable', wait_msg)
                    self.note(run, wait_msg)
                    settle_at = time.time() + settle_wait
                    while (remaining := settle_at - time.time()) > 0:
                        try:
                            await asyncio.wait_for(run.stop.wait(), timeout=remaining)
                        except TimeoutError:
                            continue
                        run.check()
                await self.scan(profile_id=run.profile_id, run=run, only_paths=target_paths or None)
                run.check()
            counts = Counter(run.results.values())
            pending = sum(counts[k] for k in ('review', 'uncertain', 'planned', 'waiting')) + run.unstable
            message = f'已整理 {counts["done"]} 个'
            if counts['retired']:
                message += f' · 已淘汰 {counts["retired"]} 个'
            message += f' · 待处理 {pending} 个'
        except ScanStopped:
            state, message = 'stopped', '已停止，本次未完成的文件留待下次运行核对'
        except asyncio.CancelledError:
            state, message = 'interrupted', '服务正在停止，已提交的 CD2 操作将在下次运行时核对'
            raise
        except (ValueError, Review, DriveError, LookupError) as error:
            state, message = 'failed', str(error)
        except Exception:
            state, message = 'failed', '整理任务发生内部异常'
            logger.exception('Organizer scan failed')
        finally:
            config = self.config(run.profile_id)
            with self.store.db:
                now = time.time()
                recover = state == 'interrupted' and config['source'].startswith(self.guangya_mount() + '/') and not run.stop.is_set()
                due = now if recover else now + config['minutes'] * 60
                self.store.db.execute('UPDATE organizer_runs SET state=?,finished=?,message=? WHERE id=?',
                                      (state, now, message, run.id))
                self.store.db.execute('UPDATE organizer_profiles SET next_scan=? WHERE id=?',
                                      (due if config['enabled'] else None, run.profile_id))
                self.store.db.execute('INSERT INTO organizer_events(run_id,created,level,message) VALUES (?,?,?,?)',
                                      (run.id, now, 'error' if state == 'failed' else 'info', message))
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

    async def run(self):
        while True:
            self.wake.clear()
            now = time.time()
            if not self.lock.locked():
                queued = self.ready_run()
                if queued:
                    await self.execute_run(queued)
                    continue
                due = self.store.rows("""SELECT id FROM organizer_profiles p WHERE next_scan<=? AND NOT EXISTS
                    (SELECT 1 FROM organizer_runs r WHERE r.profile_id=p.id AND r.state IN ('queued','running','stopping'))
                    ORDER BY next_scan,id LIMIT 1""", (now,))
                if due:
                    self.start(due[0]['id'], 'scheduled')
                    continue
                if now >= self.next_sync:
                    self.next_sync = now + 5
                    profiles = self.store.rows('SELECT settings FROM organizer_profiles WHERE next_scan IS NOT NULL')
                    if any(self.profile_config(p)['auto_sync'] for p in profiles):
                        last = self.store.get('organizer_remote_rules', {}).get('at', 0)
                        self.next_sync = max(last + SYNC_INTERVAL, now + 300)
                        try:
                            if now >= last + SYNC_INTERVAL:
                                await self.sync_rules()
                        except ValueError as error:
                            logger.warning('Organizer rule sync: %s', error)
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=5)
            except TimeoutError:
                pass

    @asynccontextmanager
    async def scan_drive(self, config, run):
        async with self.drive(config['cd2_url'], config['cd2_token']) as raw_drive:
            drive = CachedDrive(raw_drive)
            before = getattr(raw_drive, 'directory_bytes', 0)
            try:
                yield drive
            finally:
                if run:
                    received = getattr(raw_drive, 'directory_bytes', 0) - before
                    self.store.execute('''UPDATE organizer_runs SET cd2_metadata_bytes=COALESCE(cd2_metadata_bytes,0)+?
                        WHERE id=?''', (received, run.id))

    async def scan(self, preview=False, profile_id=1, run=None, only_paths=None):
        if self.lock.locked():
            raise ValueError('已有一次整理扫描正在进行')
        async with self.lock:
            if run:
                run.check()
            config = self.validate(self.config(profile_id))
            mode = config.get('mode', 'builtin')
            if mode == 'external':
                raise ValueError('当前方案为 MoviePilot V3 外部整理模式，由 MoviePilot 执行整理')
            required = ('cd2_url', 'cd2_token', 'source', 'archive') if mode == 'mp_wash' else ('cd2_url', 'cd2_token', 'source', 'archive', 'tmdb_token')
            if not all(config[k] for k in required):
                raise ValueError('请先保存 CD2 和整理目录配置' if mode == 'mp_wash' else '请先保存 CD2、TMDB 和整理目录配置')
            if not preview and not config['enabled']:
                if run:
                    raise ScanStopped
                return []
            rules = self.rules(config)
            if mode == 'builtin' and config['naming'] not in rules.naming:
                raise ValueError('请先同步 MediaTidy 规则并选择命名规则')
            started = time.time()
            settle_wait = config.get('stable_seconds', STABLE_SECONDS)
            if settle_wait == 30 and STABLE_SECONDS != 30:
                settle_wait = STABLE_SECONDS
            if run:
                run.unstable = 0
                run.unstable_paths.clear()
            lookup = None if mode == 'mp_wash' else TMDB(
                self.http, config, rules, store=self.store, profile_id=profile_id,
                run_id=run.id if run else None, preview=preview)
            async with self.scan_drive(config, run) as drive:
                source = await self.require_folder(drive, config['source'], preview)
                if run:
                    run.check()
                archive = await self.require_folder(drive, config['archive'], preview)
                if source.account and archive.account and source.account != archive.account:
                    raise ValueError('待整理和归档目录对应不同的 CD2 账号')
                identity = [config['cd2_url'], source.path, source.id, source.account]
                if profile_id != 1:
                    identity.append(profile_id)
                scope = hashlib.sha256(json.dumps(identity).encode()).hexdigest()
                result = []
                touched_folders = set()
                ai_timeout_entries = []
                refreshed_parents = {}
                if not preview and not only_paths:
                    pending_rows = self.store.rows("""SELECT * FROM organizer_files WHERE scope=?
                        AND state IN ('planned','moving','uncertain') ORDER BY id""", (scope,))
                    for row in pending_rows:
                        if run:
                            run.set_stage('resuming', f'续跑未完成移动：{basename(row["source"])}', basename(row['source']))
                        await self.apply(drive, row, config, run, lookup=lookup, refreshed_parents=refreshed_parents)
                        self.log_result(run, row['id'])
                        top = self._source_top_folder(config['source'], row['source'])
                        if top:
                            touched_folders.add(top)
                if run:
                    run.set_stage('scanning', f'正在定向复查 {len(only_paths)} 个文件' if only_paths else f'正在扫描 {config["source"]}')
                targeted_failures = []
                scan_concurrency = int(config.get('scan_concurrency') or 4)
                walker = (
                    self.walk_targeted(drive, source, only_paths, run, failures=targeted_failures, refreshed_parents=refreshed_parents)
                    if only_paths else self.walk(drive, source, run, concurrency=scan_concurrency, yield_dir_end=not preview)
                )

                async def _process_batch(batch_items):
                    if not batch_items:
                        return False
                    prefetched = {}
                    if not preview and lookup is not None and len(batch_items) > 1:
                        seen_folders = set()
                        prefetch_targets = []
                        for b_entry, _ in batch_items:
                            pdir = dirname(b_entry.path)
                            pname = basename(pdir)
                            ancestor_name = basename(dirname(pdir))
                            sfolder = dirname(pdir) if SEASON.fullmatch(TMDB_TAG.sub('', pname).strip()) else pdir
                            try:
                                clues_probe = rules.name_rules(splitext(b_entry.name)[0], pname, ancestor_name)
                                has_episodes = bool(sfolder.count('/') >= 3 and clues_probe.episodes)
                            except (Review, ValueError):
                                # Defer malformed episode/name entries to per-file handling so one bad file never aborts the run.
                                continue
                            if has_episodes:
                                if sfolder in seen_folders:
                                    continue
                                seen_folders.add(sfolder)
                            prefetch_targets.append(b_entry)
                        if len(prefetch_targets) > 1:
                            if run:
                                run.set_stage('planning', f'正在并发预识别 {len(prefetch_targets)} 个作品')
                            sem = asyncio.Semaphore(4)

                            async def _prefetch_one(ent):
                                async with sem:
                                    if run:
                                        run.check()
                                    try:
                                        prefetched[ent.path] = ('ok', await lookup.recognize(ent))
                                    except (Review, ValueError, LookupError) as exc:
                                        prefetched[ent.path] = ('err', exc)
                                    except ScanStopped:
                                        raise
                                    except asyncio.CancelledError:
                                        raise
                                    except Exception:
                                        pass

                            tasks = [asyncio.create_task(_prefetch_one(ent)) for ent in prefetch_targets]
                            stop_task = asyncio.create_task(run.stop.wait()) if run else None
                            try:
                                if stop_task is not None:
                                    pending = set(tasks) | {stop_task}
                                    while tasks and any(not t.done() for t in tasks):
                                        done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                                        if stop_task in done:
                                            raise ScanStopped
                                        for t in done:
                                            if t is not stop_task and not t.cancelled() and t.exception() is not None:
                                                raise t.exception()
                                else:
                                    await asyncio.gather(*tasks)
                            finally:
                                if stop_task is not None and not stop_task.done():
                                    stop_task.cancel()
                                for t in tasks:
                                    if not t.done():
                                        t.cancel()
                                await asyncio.gather(*tasks, *([stop_task] if stop_task is not None else []), return_exceptions=True)
                            if run:
                                run.check()

                    for b_entry, b_record in batch_items:
                        if run:
                            run.check()
                        item = {'source': b_entry.path, 'title': '', 'tmdb': None, 'destination': '', 'retired': []}
                        try:
                            if run:
                                run.set_stage('planning', f'正在识别与规划：{b_entry.name}', b_entry.name)
                                self.note(run, f'核对 {b_entry.path}')
                            plan = await self.plan(drive, lookup, rules, config, b_entry, scope,
                                                   prefetched=prefetched.get(b_entry.path))
                            item.update({k: plan[k] for k in ('title', 'tmdb', 'destination', 'retired')})
                            item.update(state='planned', message=plan['message'])
                            if plan.get('wash_rejection'):
                                item['retire_candidate'] = True
                            if b_record:
                                if run:
                                    run.check()
                                if run and plan.get('reused_evidence'):
                                    ev = plan['reused_evidence']
                                    refs = ', '.join(f'#{rid}' for rid in ev['records'][:6])
                                    eps = '-'.join(f'E{ep:02d}' for ep in (ev['episodes'][0], ev['episodes'][-1])) if len(ev['episodes']) > 1 else f'E{ev["episodes"][0]:02d}'
                                    self.note(run, f'复用同批已确认记录 {refs} 的 TMDB {ev["tmdb"]} 核对 S{ev["season"]:02d}{eps} · {b_entry.path}')
                                if run and plan.get('memory_hit'):
                                    mh = plan['memory_hit']
                                    mode_text = '模糊召回' if mh.get('mode') == 'fuzzy' else '精确命中'
                                    self.note(run, f'命中识别记忆库（{mode_text}）：「{mh["raw_alias"]}」→《{mh["title"]}》(TMDB {mh["tmdb"]}) · {b_entry.path}')
                                self.update(b_record['id'], state='planned', message=plan['message'],
                                            destination=plan['destination'], plan=json.dumps(plan, ensure_ascii=False))
                                if run:
                                    run.set_stage('applying', f'正在移动至 {basename(plan["destination"])}', b_entry.name)
                                await self.apply(drive, {**b_record, 'state': 'planned', 'plan': json.dumps(plan)},
                                                 config, run, lookup=lookup, refreshed_parents=refreshed_parents)
                                top = self._source_top_folder(config['source'], b_entry.path)
                                if top:
                                    touched_folders.add(top)
                        except (Review, ValueError) as error:
                            item.update(state='review', message=str(error))
                            if b_record:
                                self.update(b_record['id'], state='review', message=str(error))
                                if str(error) == AI_TIMEOUT_REVIEW and lookup is not None:
                                    ai_timeout_entries.append((b_record['id'], b_entry))
                        except (DriveError, LookupError) as error:
                            item.update(state='waiting', message=str(error))
                            if b_record:
                                self.update(b_record['id'], message=str(error))
                                self.log_result(run, b_record['id'])
                                if run:
                                    raise
                            else:
                                result.append(item)
                            return True
                        if b_record:
                            if run:
                                run.processed += 1
                            self.log_result(run, b_record['id'])
                        if preview:
                            result.append(item)
                            if len(result) >= 10:
                                return True
                    return False

                STREAM_BATCH_SIZE = 20
                ready_items = []
                early_return = False
                async with aclosing(walker):
                    async for entry in walker:
                        if entry is None:
                            # Directory finished: flush immediately if we already have enough ready items
                            # without waiting for the next directory's CD2 response.
                            if not preview and len(ready_items) >= STREAM_BATCH_SIZE:
                                batch = ready_items
                                ready_items = []
                                if await _process_batch(batch):
                                    early_return = True
                                    break
                            continue
                        if run:
                            run.check()
                            if not only_paths:
                                run.scanned += 1
                            if run.processed > 0:
                                run.set_stage('scanning', f'已发现 {run.scanned} 个视频（已整理 {run.processed} 个），继续扫描', entry.name)
                            else:
                                run.set_stage('scanning', f'已发现 {run.scanned} 个视频，正在核对', entry.name)
                        if not preview and not self.config(profile_id)['enabled']:
                            raise ScanStopped
                        record = None if preview else self.discover(scope, entry, profile_id)
                        if record:
                            if record['state'] in ('done', 'retired') and await self.returned_to_source(drive, entry, record):
                                action = '已淘汰' if record['state'] == 'retired' else '已整理'
                                self.store.execute('UPDATE organizer_files SET scope=? WHERE id=?',
                                                   (scope + ':completed:' + str(record['id']), record['id']))
                                record = self.discover(scope, entry, profile_id)
                                if run:
                                    self.note(run, f'{action}文件重新进入待整理目录 · {entry.path}')
                            if config['wash'] and record['state'] == 'review' and not record['plan']:
                                reason = record['message']
                                if reason in (WASH_EXCLUDED, WASH_NO_SLOT, WASH_SLOT_LIMIT) or reason.startswith(WASH_SCORE + ' · '):
                                    self.update(record['id'], state='waiting')
                                    record['state'] = 'waiting'
                            if record['state'] != 'waiting':
                                continue
                            if settle_wait > 0 and (record['created'] >= started or time.time() - record['created'] < settle_wait):
                                if run:
                                    run.unstable += 1
                                    run.unstable_paths.add(entry.path)
                                continue
                        parent_dir = dirname(entry.path)
                        if parent_dir != source.path:
                            if parent_dir not in refreshed_parents:
                                refreshed_parents[parent_dir] = await drive.children(parent_dir, refresh=True)
                            fresh = find_exact(refreshed_parents[parent_dir], entry.name)
                            if not fresh or not video(fresh):
                                continue
                            if fresh.fingerprint != entry.fingerprint:
                                if (fresh.id == entry.id and fresh.size == entry.size
                                        and same_trusted_sha1(fresh, entry) is True):
                                    entry = fresh
                                    if record:
                                        try:
                                            self.update(record['id'], modified=fresh.modified)
                                            record = {**record, 'modified': fresh.modified}
                                        except sqlite3.IntegrityError:
                                            self.update(record['id'], state='skipped', message='已有更新快照记录')
                                            continue
                                else:
                                    if not preview:
                                        self.discover(scope, fresh, profile_id)
                                        if run:
                                            run.unstable += 1
                                            run.unstable_paths.add(fresh.path)
                                    continue
                        # Stream-flush completed folder batches so organizing begins immediately without waiting for full tree walk.
                        if not preview and ready_items:
                            folder_changed = dirname(entry.path) != dirname(ready_items[-1][0].path)
                            if (folder_changed and len(ready_items) >= STREAM_BATCH_SIZE) or len(ready_items) >= STREAM_BATCH_SIZE * 2:
                                batch = ready_items
                                ready_items = []
                                if await _process_batch(batch):
                                    early_return = True
                                    break
                        ready_items.append((entry, record))
                        if preview and len(ready_items) >= 10:
                            break

                if early_return:
                    return result
                if ready_items and await _process_batch(ready_items):
                    return result
                if not preview and ai_timeout_entries and lookup is not None:
                    if run:
                        run.set_stage('backfill', f'正在对 {len(ai_timeout_entries)} 条 AI 超时记录同批补核')
                    await self.backfill_ai_timeouts(drive, lookup, rules, config, scope, ai_timeout_entries, touched_folders, run)
                if not preview and config.get('processed_dir') and touched_folders:
                    if run:
                        run.set_stage('cleanup', f'正在检查 {len(touched_folders)} 个残留源目录')
                    await self.move_residual_folders(drive, scope, config, sorted(touched_folders), run)
                if targeted_failures:
                    for failed_dir, failed_paths, reason in targeted_failures:
                        if run:
                            run.unstable += len(failed_paths)
                            run.unstable_paths.update(failed_paths)
                            self.note(run, f'定向复查目录刷新失败：{failed_dir} · {reason}', 'warning')
                        for fp in failed_paths:
                            self.store.execute(
                                "UPDATE organizer_files SET message=?,updated=? WHERE scope=? AND source=? AND state='waiting'",
                                (reason, time.time(), scope, fp),
                            )
                    summary = '；'.join(f'{d}（{r}）' for d, _, r in targeted_failures[:3])
                    raise DriveError(f'定向复查部分目录刷新失败：{summary}')
            return result

    async def backfill_ai_timeouts(self, drive, lookup, rules, config, scope, entries, touched_folders, run=None):
        """Targeted one-shot recheck for AI-timeout items when later sibling episodes confirmed the show's TMDB ID."""
        for record_id, entry in entries:
            if run:
                run.check()
            rows = self.store.rows(
                "SELECT * FROM organizer_files WHERE id=? AND state='review' AND plan='' AND cursor=0 AND message=?",
                (record_id, AI_TIMEOUT_REVIEW),
            )
            if not rows:
                continue
            parent_dir = dirname(entry.path)
            parent = basename(parent_dir)
            series_folder = dirname(parent_dir) if SEASON.fullmatch(TMDB_TAG.sub('', parent).strip()) else parent_dir
            if lookup.sibling_series_evidence(series_folder, entry.path) is None:
                continue
            record = rows[0]
            try:
                self.update(record_id, state='waiting', message='')
                plan = await self.plan(drive, lookup, rules, config, entry, scope)
                if run and plan.get('reused_evidence'):
                    ev = plan['reused_evidence']
                    refs = ', '.join(f'#{rid}' for rid in ev['records'][:6])
                    eps = '-'.join(f'E{ep:02d}' for ep in (ev['episodes'][0], ev['episodes'][-1])) if len(ev['episodes']) > 1 else f'E{ev["episodes"][0]:02d}'
                    self.note(run, f'本轮定向补核：复用同批已确认记录 {refs} 的 TMDB {ev["tmdb"]} 核对 S{ev["season"]:02d}{eps} · {entry.path}')
                self.update(record_id, state='planned', message=plan['message'],
                            destination=plan['destination'], plan=json.dumps(plan, ensure_ascii=False))
                await self.apply(drive, {**record, 'state': 'planned', 'plan': json.dumps(plan)}, config, run, lookup=lookup)
                self.log_result(run, record_id)
                top = self._source_top_folder(config['source'], entry.path)
                if top:
                    touched_folders.add(top)
            except (Review, ValueError) as error:
                self.update(record_id, state='review', message=str(error))
                self.log_result(run, record_id)
            except (DriveError, LookupError) as error:
                self.update(record_id, state='review', message=str(error))
                self.log_result(run, record_id)

    @staticmethod
    def _source_top_folder(source_root, file_path):
        prefix = source_root.rstrip('/') + '/'
        if not file_path.startswith(prefix):
            return None
        rest = file_path[len(prefix):]
        if '/' not in rest:
            return None
        return prefix + rest.split('/', 1)[0]

    async def _folder_has_video(self, drive, folder_path, run=None):
        entry = await drive.stat(folder_path)
        if not entry or not entry.directory:
            return None
        visited = {entry.id}
        pending = [folder_path]
        while pending:
            if run:
                run.check()
            current = pending.pop()
            for child in await drive.children(current, refresh=True):
                if child.directory and child.id not in visited and not child.name.startswith('.'):
                    visited.add(child.id)
                    pending.append(child.path)
                elif video(child):
                    return True
        return False

    async def move_residual_folders(self, drive, scope, config, folders, run=None):
        target_dir = config['processed_dir']
        mount = '/' + target_dir.split('/')[1]
        for folder in folders:
            if run:
                run.check()
            prefix = folder + '/'
            unfinished = self.store.rows(
                """SELECT 1 FROM organizer_files WHERE scope=?
                   AND state IN ('waiting','planned','moving','uncertain','review')
                   AND substr(source, 1, ?)=? LIMIT 1""",
                (scope, len(prefix), prefix),
            )
            if unfinished:
                continue
            if self.active_deletion(folder + '/_'):
                continue
            try:
                async with self.operation_lock:
                    has_video = await self._folder_has_video(drive, folder, run)
                    if has_video is not False:
                        continue
                    await self.require_folder(drive, mount, False)
                    await self.folder(drive, mount, target_dir, create=True, run=run)
                    name = basename(folder)
                    existing = find_exact(await drive.children(target_dir, refresh=True), name)
                    if existing is not None:
                        if run:
                            self.note(run, f'残留父目录目标已存在同名文件夹，跳过移动：{folder}', 'warning')
                        continue
                    moved = await drive.move(folder, target_dir)
                    if run:
                        if moved:
                            self.note(run, f'已移走整理后残留父目录 {folder} → {target_dir}/{name}')
                        else:
                            self.note(run, f'残留父目录移动未确认，已保留：{folder}', 'warning')
            except (DriveError, Review) as error:
                if run:
                    self.note(run, f'移动残留父目录失败 {folder} · {error}', 'warning')

    @staticmethod
    async def require_folder(drive, path, preview):
        folder = await drive.stat(path)
        if not folder or not folder.directory:
            raise DriveError(f'CD2 找不到目录 {path}')
        if folder.read_only and not preview:
            raise DriveError(f'CD2 将目录标记为只读 {path}')
        return folder

    async def walk(self, drive, root, run=None, concurrency=1, *, yield_dir_end=False):
        limit = max(1, int(concurrency or 1))
        visited = {root.id}
        pending = [root.path]
        if limit == 1:
            while pending:
                if run:
                    run.check()
                directory = pending.pop()
                for entry in await drive.children(directory, refresh=directory == root.path):
                    if entry.directory and entry.id not in visited and not entry.name.startswith('.'):
                        visited.add(entry.id)
                        pending.append(entry.path)
                    elif video(entry):
                        yield entry
                if yield_dir_end:
                    yield None
            return

        # Concurrent prefetch with strictly deterministic DFS yield order (identical to serial walk)
        # so wash/max_versions decisions never depend on CD2 response timing.
        stop_task = asyncio.create_task(run.stop.wait()) if run else None
        tasks = {}  # path -> asyncio.Task
        current_task = None

        async def _fetch_dir(directory):
            return await drive.children(directory, refresh=(directory == root.path))

        def _schedule_prefetch():
            # Prefetch from the top of the DFS stack (end of pending list) up to concurrency limit.
            for directory in reversed(pending):
                if len(tasks) >= limit:
                    break
                if directory not in tasks:
                    tasks[directory] = asyncio.create_task(_fetch_dir(directory))

        try:
            while pending:
                if run:
                    run.check()
                _schedule_prefetch()
                directory = pending.pop()
                task = tasks.pop(directory, None)
                if task is None:
                    task = asyncio.create_task(_fetch_dir(directory))
                current_task = task
                if stop_task is not None:
                    done, _ = await asyncio.wait({task, stop_task}, return_when=asyncio.FIRST_COMPLETED)
                    if stop_task in done:
                        raise ScanStopped
                entries = await task
                current_task = None
                for entry in entries:
                    if entry.directory and entry.id not in visited and not entry.name.startswith('.'):
                        visited.add(entry.id)
                        pending.append(entry.path)
                    elif video(entry):
                        yield entry
                # Start prefetching newly discovered subdirectories before yielding dir_end,
                # so next dirs fetch in background while any flushed batch is being organized.
                _schedule_prefetch()
                if yield_dir_end:
                    yield None
        finally:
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

    async def walk_targeted(self, drive, root, only_paths, run=None, failures=None, refreshed_parents=None):
        by_parent = {}
        for p in only_paths:
            if p.startswith(root.path + '/'):
                by_parent.setdefault(dirname(p), []).append(p)
        for directory in sorted(by_parent):
            if run:
                run.check()
            try:
                entries = await drive.children(directory, refresh=True)
            except DriveError as error:
                if failures is None:
                    raise
                failures.append((directory, sorted(by_parent[directory]), str(error)))
                continue
            if refreshed_parents is not None:
                refreshed_parents[directory] = entries
            target_set = set(by_parent[directory])
            for entry in entries:
                if entry.path in target_set and video(entry):
                    yield entry

    def discover(self, scope, entry, profile_id=1):
        now = time.time()
        identity = (scope, entry.path, *entry.fingerprint)
        with self.store.db:
            inserted = self.store.db.execute("""INSERT OR IGNORE INTO organizer_files(scope,source,file_id,size,modified,profile_id,created,updated)
                VALUES (?,?,?,?,?,?,?,?)""", (*identity, profile_id, now, now))
            row = self.store.rows("""SELECT * FROM organizer_files
                WHERE scope=? AND source=? AND file_id=? AND size=? AND modified=?""", identity)[0]
            if inserted.rowcount:
                self.store.db.execute("""UPDATE organizer_files SET state='skipped',message='源文件已变化，使用新记录',updated=?
                    WHERE scope=? AND source=? AND state='waiting' AND id!=?""", (now, scope, entry.path, row['id']))
        return row

    @staticmethod
    async def returned_to_source(drive, entry, record):
        if not record['destination']:
            return False
        identity = {'id': entry.id, 'size': entry.size}
        archived = await drive.stat(record['destination'])
        return not matches(archived, identity) and matches(await drive.stat(entry.path), identity)

    def update(self, jid, **changes):
        changes['updated'] = time.time()
        self.store.execute('UPDATE organizer_files SET ' + ','.join(k + '=?' for k in changes) + ' WHERE id=?',
                           (*changes.values(), jid))

    async def folder(self, drive, root, path, create=False, run=None):
        if path == root:
            return await self.require_folder(drive, path, not create)
        if not path.startswith(root + '/'):
            raise Review('目标超出已配置的 CD2 目录')
        current = root
        result = None
        for name in path[len(root)+1:].split('/'):
            result = find_exact(await drive.children(current), name)
            if result is None:
                if not create:
                    return None
                result = find_exact(await drive.children(current, refresh=True), name)
                if result is None:
                    if run:
                        run.check()
                    await drive.mkdir(current, name)
                    result = find_exact(await drive.children(current, refresh=True), name)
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
        candidates = [entry for entry in await drive.children(parent) if entry.directory
                      and TMDB_TAG.findall(entry.name) == [str(clues.tmdb)]]
        if len(candidates) > 1:
            raise Review('分类目录下存在多个同 TMDB 编号的资源目录')
        if not candidates:
            return path
        if not tail:
            return candidates[0].path
        seasons = []
        for entry in await drive.children(candidates[0].path):
            match = SEASON.fullmatch(entry.name)
            if entry.directory and match and int(match[1] or match[2]) == clues.season:
                seasons.append(entry.path)
        if len(seasons) > 1:
            raise Review('已有多个同季目录，请先确认归档位置')
        return seasons[0] if seasons else candidates[0].path + '/' + basename(path)

    async def plan(self, drive, lookup, rules, config, entry, scope, prefetched=None):
        facts = filename_quality(entry.name, rules)
        facts['file_size'] = entry.size
        if config.get('mode') == 'mp_wash':
            clues, media, relative, final_name, category = mp_handoff_plan(config, entry)
        else:
            if prefetched is not None:
                kind_tag, payload = prefetched
                if kind_tag == 'err':
                    # If sibling evidence arrived after prefetch failed with a transient Review, retry recognition once.
                    pdir = dirname(entry.path)
                    pname = basename(pdir)
                    sfolder = dirname(pdir) if SEASON.fullmatch(TMDB_TAG.sub('', pname).strip()) else pdir
                    can_retry = (
                        isinstance(payload, Review)
                        and str(payload) != AI_TIMEOUT_REVIEW
                        and sfolder.count('/') >= 3
                        and (sfolder in lookup.series_cache or lookup.sibling_series_evidence(sfolder, entry.path) is not None)
                    )
                    if can_retry:
                        clues, media = await lookup.recognize(entry)
                    else:
                        raise payload
                else:
                    clues, media = payload
            else:
                clues, media = await lookup.recognize(entry)
            relative, final_name, category = rules.destination(config['naming'], clues.kind, media, clues, entry.name, facts, config['rename'])
        archive = config['archive']
        folder_path = await self.archive_path(drive, archive, relative, clues)
        if config['retired'] and overlaps(folder_path, config['retired']):
            raise Review('归档结果与淘汰目录重叠')
        existing = await self.folder(drive, archive, folder_path)
        children = await drive.children(folder_path) if existing else []
        old = []
        for resident in filter(video, children):
            if clues.kind == 'tv':
                old_episodes = parse_name(splitext(resident.name)[0], basename(folder_path)).episodes
                if old_episodes != clues.episodes:
                    if set(old_episodes) & set(clues.episodes):
                        raise Review('已有连集文件与候选部分重叠，需核对')
                    continue
            tags = {int(value) for value in TMDB_TAG.findall(resident.name)}
            if tags and tags != {clues.tmdb}:
                continue
            old.append(resident)

        retired = []
        score_notes = []
        plan = {'title': media['title'], 'tmdb': clues.tmdb, 'kind': clues.kind, 'year': media.get('year'),
                'incoming': asdict(entry), 'settings': {k: config[k] for k in PLAN_SETTINGS}, 'quality': facts}
        if media.get('reused_evidence'):
            plan['reused_evidence'] = media['reused_evidence']
        if media.get('memory_hit'):
            plan['memory_hit'] = media['memory_hit']
        if config['wash']:
            plan['wash_basis'] = {'folder': folder_path, 'videos': archive_video_key(children)}
        if config['wash'] and old:
            quality = rules.quality_rule(config['quality'])
            retired_folder = config['retired']
            retired_mount = '/' + retired_folder.split('/')[1]

            def reject(reason):
                destination = retired_folder + '/' + entry.name
                move = {'source': entry.path, 'destination': destination}
                return {**plan, 'destination': destination, 'retired': [move],
                        'steps': [{**move, 'mode': 'move', 'entry': plan['incoming'], 'retire': True}],
                        'wash_rejection': wash_rule_key(config['quality'], quality),
                        'message': f'洗版未通过 · {quality.get("name", config["quality"])} · {reason}'}

            if not rules.eligible(quality, facts):
                resolution, codec, hdr = (facts.get(k) or '未知' for k in ('resolution', 'video_codec', 'hdr'))
                return reject(f'{WASH_EXCLUDED} · {resolution} / {codec} / {hdr}')
            version = rules.version(quality, facts)
            if version is None:
                return reject(f'{WASH_NO_SLOT} · 分辨率 {facts["resolution"] or "未知"} · 动态范围 {facts["hdr"] or "未知"}')
            existing_slots = set()
            for resident in old:
                resident_facts = self.recorded_quality(scope, resident) or filename_quality(resident.name, rules)
                resident_facts['file_size'] = resident.size
                old_version = rules.version(quality, resident_facts)
                existing_slots.add(old_version)
                if version != old_version:
                    continue
                comparison = rules.compare(quality, facts, resident_facts)
                if not comparison.accepted:
                    return reject(WASH_SCORE + ' · ' + comparison.reason)
                score_notes.append(comparison.reason)
                retired.append((resident, retired_folder + '/' + resident.name))
            max_versions = (quality.get('version') or {}).get('max_versions')
            if max_versions and version not in existing_slots and len(existing_slots) >= max_versions:
                return reject(f'{WASH_SLOT_LIMIT} · 上限 {max_versions} 个')
        elif old:
            raise Review('已存在同一作品或季集的版本')

        final = folder_path + '/' + final_name
        occupying = find_exact(children, final_name)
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
            step('move', resident.path, target, resident, retire=True)
        if occupying is not None:
            step('rename', landed, final, entry)
        naming = rules.naming[config['naming']].get('name', config['naming']) if config['rename'] else '保留原文件名'
        message = f'分类 {category} · 命名 {naming}'
        if retired:
            message += ' · ' + quality.get('name', config['quality']) + ' · ' + '；'.join(score_notes)
        return {**plan, 'destination': final, 'steps': steps,
                'replacement': landed if occupying is not None else final,
                'retired': [{'source': old_file.path, 'destination': target} for old_file, target in retired],
                'message': message}

    def recorded_quality(self, scope, entry):
        rows = self.store.rows("""SELECT plan FROM organizer_files WHERE scope=? AND destination=?
            AND file_id=? AND size=? AND state='done' ORDER BY id DESC LIMIT 1""", (scope, entry.path, entry.id, entry.size))
        return json.loads(rows[0]['plan']).get('quality') if rows else None

    def cloud_busy(self, folder, include_uncertain=False):
        rows = self.store.rows("""SELECT target_name AS name FROM jobs
            WHERE status IN ('submitting','submitted') OR cleanup_state IN ('deleting','submitted')
            OR (? AND cleanup_state='uncertain')
            UNION SELECT parent_name AS name FROM directory_clears
            WHERE state IN ('queued','running') OR (? AND state='uncertain')""", (include_uncertain, include_uncertain))
        return any(overlaps(folder, row['name']) for row in rows)

    def active_deletion(self, path):
        mount = self.guangya_mount()
        return path.startswith(mount + '/') and self.cloud_busy(
            dirname(path[len(mount):]), include_uncertain=True)

    def suspend_cleanup(self, step):
        if step['source'].startswith(self.guangya_mount() + '/'):
            self.store.execute("""UPDATE jobs SET cleanup_state='blocked', cleanup_error='原文件已由自动整理登记移动'
                WHERE cleanup_state='pending' AND id IN (SELECT job_id FROM cleanup_claims WHERE file_id=?)""",
                (step['entry']['id'],))

    async def applying_entries(self, drive, step, reused_dirs=None):
        source, destination = step['source'], step['destination']
        parent = dirname(source)
        dest_parent = dirname(destination)
        if reused_dirs is not None and parent in reused_dirs:
            current_entries = reused_dirs[parent]
        else:
            current_entries = await drive.children(parent, refresh=True)
        if dest_parent == parent:
            next_entries = current_entries
        elif reused_dirs is not None and dest_parent in reused_dirs:
            next_entries = reused_dirs[dest_parent]
        else:
            next_entries = await drive.children(dest_parent, refresh=True)
        return find_exact(current_entries, basename(source)), find_exact(next_entries, basename(destination))

    async def applying_entries_fresh(self, drive, step):
        source, destination = step['source'], step['destination']
        parent = dirname(source)
        dest_parent = dirname(destination)
        current_entries = await drive.children(parent, refresh=True)
        next_entries = current_entries if dest_parent == parent else await drive.children(dest_parent, refresh=True)
        return (
            find_exact(current_entries, basename(source)),
            find_exact(next_entries, basename(destination)),
            {parent: current_entries, dest_parent: next_entries},
        )

    def current_wash_rule(self, config, rejection):
        if not rejection:
            return True
        rule_id = config['quality']
        return rejection == wash_rule_key(rule_id, self.rules(config).quality.get(rule_id))

    async def apply(self, drive, record, config, run=None, lookup=None, refreshed_parents=None):
        jid = record['id']
        profile_id = record['profile_id']
        plan = json.loads(record['plan'])
        rejection = plan.get('wash_rejection')
        unsubmitted = record['state'] == 'planned' and not record['cursor']
        if (any(plan['settings'][k] != config[k] for k in PLAN_SETTINGS)
                or (unsubmitted and not self.current_wash_rule(config, rejection))):
            if unsubmitted:
                self.update(jid, state='waiting', plan='', destination='', message='整理配置有变化，将重新识别')
            else:
                self.update(jid, message='整理目录或洗版设置已有变化，请按记录核对原操作')
            return
        retire_steps = [step for step in plan['steps'] if step['retire']]
        retired_folder = config['retired']
        if unsubmitted and any(dirname(step['destination']) != retired_folder for step in retire_steps):
            self.update(jid, state='waiting', plan='', destination='', message='淘汰目录规则已变化，将重新核对')
            return

        async def get_english_title(filename):
            if plan.get('en_title'):
                return plan['en_title']
            kind = plan.get('kind') or ('tv' if SEASON.fullmatch(basename(dirname(plan['destination']))) else 'movie')
            tmdb = plan.get('tmdb')
            if not tmdb:
                return ''
            active_lookup = lookup or TMDB(
                self.http, config, self.rules(config), store=self.store, profile_id=profile_id,
                run_id=run.id if run else None, preview=False,
            )
            try:
                title = _safe_name(await active_lookup.english_title(kind, tmdb, filename))
            except LookupError:
                return ''
            if title:
                plan['en_title'] = title
            return title

        cursor = record['cursor']
        try:
            async with self.operation_lock:
                basis = plan.get('wash_basis')
                if basis and unsubmitted:
                    folder = await drive.stat(basis['folder'])
                    entries = await drive.children(basis['folder'], refresh=True) if folder and folder.directory else []
                    if archive_video_key(entries) != basis['videos']:
                        self.update(jid, state='waiting', plan='', destination='', message='归档目录的版本已变化，将重新核对')
                        return
                reserved_retire_names = set()
                fresh_dirs = {}
                latest_src_entries = None
                src_dir = dirname(record['source'])
                while cursor < len(plan['steps']):
                    step = plan['steps'][cursor]
                    if run:
                        run.check()
                    latest = self.config(profile_id)
                    if not latest['enabled'] or any(latest[k] != config[k] for k in PLAN_SETTINGS):
                        return
                    unknown = cursor == record['cursor'] and record['state'] in ('moving', 'uncertain')
                    source, destination = step['source'], step['destination']
                    if not unknown and (self.active_deletion(source) or self.active_deletion(destination)):
                        self.update(jid, message='相关目录仍有云端转存或清理任务，稍后继续')
                        return
                    if step['retire'] and not rejection and not unknown:
                        replacement_path = plan['replacement']
                        children = await drive.children(dirname(replacement_path), refresh=True)
                        if not matches(find_exact(children, basename(replacement_path)), plan['incoming']):
                            raise Review('新版本在归档目录中无法核实，旧版本需保留')
                    if step['mode'] == 'move' and not unknown:
                        if step['retire']:
                            await self.require_folder(drive, '/' + config['retired'].split('/')[1], False)
                            await self.folder(drive, '/' + config['retired'].split('/')[1], dirname(destination), create=True, run=run)
                            retired_entries = await drive.children(dirname(destination), refresh=True)
                            identity = step['entry']
                            same_case_conflict = [
                                item for item in retired_entries
                                if item.name.casefold() == basename(destination).casefold()
                                and not matches(item, identity)
                            ]
                            if same_case_conflict:
                                conflict_path = destination
                                source_entries = await drive.children(dirname(source), refresh=True)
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
                                await self.folder(drive, config['archive'], dirname(destination), create=True, run=run)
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
                                    matches_tmdb = [
                                        entry for entry in await drive.children(category_dir, refresh=True)
                                        if entry.directory and TMDB_TAG.findall(entry.name) == [str(plan['tmdb'])]
                                    ]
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
                                    raise Review(
                                        f'CreateFolder 光鸭 166 英文回退仍失败（原名：{old_res_name}，备用名：{en_res_name}，'
                                        f'上游：{retry_error.detail or retry_error}）'
                                    ) from None
                                if run:
                                    self.note(run, f'光鸭 166 目录回退英文名：{old_res_name} → {en_res_name}')
                    current, target = await self.applying_entries(drive, step, reused_dirs=fresh_dirs if not unknown else None)
                    fresh_dirs = {}
                    identity = step['entry']
                    if not (matches(target, identity) and current is None):
                        if unknown:
                            self.update(jid, state='uncertain', message=f'CD2 操作结果待核对：{destination}')
                            return
                        if step['retire'] and target is not None:
                            raise Review('淘汰目录已存在同名文件')
                        if not matches(current, identity) or current.read_only or target is not None:
                            raise Review('源文件已经变化或目标名称被占用')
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
                                    run.unstable += 1
                                    run.unstable_paths.add(source)
                                    self.note(run, f'{source} · 仅写入时间变化（ID/大小/SHA-1 一致），等待稳定后重新核对')
                                return
                            if sha_check is False:
                                raise Review('核对后源文件 SHA-1 已变化，文件可能已被替换')
                            raise Review('核对后源文件写入时间变化，且缺少可信 SHA-1 无法确认内容一致')
                        if run:
                            run.check()
                        latest = self.config(profile_id)
                        if not latest['enabled'] or any(latest[k] != config[k] for k in PLAN_SETTINGS):
                            return
                        if not self.current_wash_rule(latest, rejection):
                            self.update(jid, state='waiting', plan='', destination='', message='洗版评分规则已变化，将重新核对')
                            return
                        self.update(jid, state='moving', message=f'等待 CD2 确认：{destination}')
                        self.suspend_cleanup(step)
                        if step['mode'] == 'move':
                            accepted = await drive.move(source, dirname(destination))
                        else:
                            try:
                                accepted = await drive.rename(source, basename(destination))
                            except DriveError as error:
                                if not (error.is_name_rejected and error.operation == 'RenameFile') or step['retire']:
                                    raise
                                old_name = basename(destination)
                                check_cur, check_tgt = await self.applying_entries(drive, step)
                                if not matches(check_cur, identity) or check_tgt is not None:
                                    self.update(jid, state='uncertain', message=f'RenameFile 166 后状态待核对：{destination}')
                                    return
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
                                self.update(jid, state='moving', plan=json.dumps(plan, ensure_ascii=False),
                                            destination=plan['destination'], message=f'光鸭 166 重命名回退英文名：{en_name}')
                                try:
                                    accepted = await drive.rename(source, en_name)
                                except DriveError as retry_error:
                                    raise Review(
                                        f'RenameFile 光鸭 166 英文回退仍失败（原名：{old_name}，备用名：{en_name}，'
                                        f'上游：{retry_error.detail or retry_error}）'
                                    ) from None
                                if run:
                                    self.note(run, f'光鸭 166 文件名回退英文名：{old_name} → {en_name}')
                        current, target, fresh_dirs = await self.applying_entries_fresh(drive, step)
                        if src_dir in fresh_dirs:
                            latest_src_entries = fresh_dirs[src_dir]
                            if refreshed_parents is not None:
                                refreshed_parents[src_dir] = latest_src_entries
                        if not matches(target, identity) or current is not None:
                            if not accepted and matches(current, identity) and target is None:
                                raise Review(f'CD2 拒绝操作，文件仍位于 {source}')
                            self.update(jid, state='uncertain', message=f'CD2 操作结果待核对：{destination}')
                            return
                    cursor += 1
                    self.update(jid, state='planned', cursor=cursor, destination=plan['destination'],
                                plan=json.dumps(plan, ensure_ascii=False), message=plan['message'])
                    if run and step['retire'] and not rejection:
                        self.note(run, f'淘汰 {source} → {destination}')
            self.update(jid, state='retired' if rejection else 'done', destination=plan['destination'],
                        plan=json.dumps(plan, ensure_ascii=False), message=plan['message'])
            if lookup is not None and plan.get('tmdb'):
                pdir = dirname(record['source'])
                pname = basename(pdir)
                sfolder = dirname(pdir) if SEASON.fullmatch(TMDB_TAG.sub('', pname).strip()) else pdir
                lookup.record_confirmed_evidence(sfolder, jid, record['source'], plan.get('kind') or 'movie', plan['tmdb'])
            if not rejection:
                if config.get('retired') and plan.get('retired'):
                    for retired_item in plan['retired']:
                        old_path = retired_item.get('source', '')
                        if old_path:
                            await self.retire_companion_subtitles(drive, old_path, config['retired'], jid, run=run)
                await self.archive_companion_subtitles(
                    drive, record['source'], plan['destination'], plan, run=run, src_entries=latest_src_entries,
                )
        except Review as error:
            self.update(jid, state='review', message=str(error))
        except DriveError as error:
            state = self.store.rows('SELECT state FROM organizer_files WHERE id=?', (jid,))[0]['state']
            self.update(jid, state='uncertain' if state in ('moving', 'uncertain') else 'planned',
                        message=str(error))

    async def retire_companion_subtitles(self, drive, old_video_path, retired_dir, job_id, run=None):
        """Move stem-matched companion subtitles of a wash-retired video to retired root (best-effort)."""
        archive_dir = dirname(old_video_path)
        old_video_name = basename(old_video_path)
        if not archive_dir or not retired_dir or archive_dir == retired_dir:
            return
        try:
            archive_entries = await drive.children(archive_dir, refresh=True)
        except DriveError:
            return
        matched = [e for e in archive_entries if is_subtitle(e) and subtitle_suffix_for_video(old_video_name, e.name)]
        if not matched:
            return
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

    async def archive_companion_subtitles(self, drive, source_path, final_dest_path, plan, run=None, src_entries=None):
        """Move and rename companion subtitles alongside an archived video (best-effort, never fails main video)."""
        src_dir = dirname(source_path)
        dest_dir = dirname(final_dest_path)
        if not src_dir or not dest_dir or src_dir == dest_dir:
            return
        if src_entries is not None:
            dir_entries = src_entries
        else:
            try:
                dir_entries = await drive.children(src_dir, refresh=False)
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
                    sub_dir_entries.extend(await drive.children(item.path, refresh=False))
                except DriveError:
                    continue
        pairs = match_source_subtitles(basename(source_path), dir_entries, sub_dir_entries, plan, basename(final_dest_path))
        if not pairs:
            return
        try:
            dest_entries = await drive.children(dest_dir, refresh=True)
        except DriveError:
            return
        existing_lower = {e.name.casefold() for e in dest_entries}
        archived_names = []
        for sub, target_name in pairs:
            if target_name.casefold() in existing_lower:
                continue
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
                        await drive.rename(moved_dest, target_name)
                    except DriveError as error:
                        logger.warning('Subtitle rename failed (%s -> %s): %s', moved_dest, target_name, error)
                        existing_lower.add(moved_name.casefold())
                        archived_names.append(moved_name)
                        continue
                existing_lower.add(target_name.casefold())
                archived_names.append(target_name)
            except DriveError as error:
                logger.warning('Subtitle archive failed (%s -> %s/%s): %s', sub.path, dest_dir, target_name, error)
        if archived_names and run:
            self.note(run, f'随视频归档字幕 {len(archived_names)} 个：{", ".join(archived_names[:4])}'
                           + (f' 等' if len(archived_names) > 4 else ''))
