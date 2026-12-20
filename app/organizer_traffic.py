import asyncio
from calendar import monthrange
from datetime import datetime, timedelta
import hashlib
import logging
import math
import re
import sqlite3
import time

from pydantic import BaseModel, Field

from .cd2 import CD2, DriveError, drive_path
from .store import TRANSFER_DAY_TIMEZONE


SAMPLE_SECONDS = 5
PROBE_PROCESS = re.compile(r'(?:^|[/\\(])(?:ffprobe|mediainfo)(?:\.exe)?(?=\)|\s|$)', re.I)
logger = logging.getLogger(__name__)


class TrafficSettings(BaseModel):
    enabled: bool = Field(default=False, strict=True)
    profile_id: int = Field(default=1, ge=1, strict=True)
    monitor_token: str | None = Field(default=None, max_length=8192)
    cloud_path: str = Field(default='/光鸭云盘', max_length=4096)
    reset_time: str = Field(default='00:00', pattern=r'^(?:[01][0-9]|2[0-3]):[0-5][0-9]$')
    reset_day: int = Field(default=1, ge=1, le=31, strict=True)


def traffic_periods(now, config):
    current = datetime.fromtimestamp(now, TRANSFER_DAY_TIMEZONE)
    hour, minute = (int(value) for value in config['reset_time'].split(':'))
    today = current.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if today > current:
        today -= timedelta(days=1)

    def monthly(first):
        day = min(config['reset_day'], monthrange(first.year, first.month)[1])
        return first.replace(day=day)

    first = current.replace(day=1, hour=hour, minute=minute, second=0, microsecond=0)
    if monthly(first) > current:
        first = (first - timedelta(days=1)).replace(day=1)
    next_month = (first + timedelta(days=32)).replace(day=1)
    return {'day': (today.timestamp(), (today + timedelta(days=1)).timestamp()),
            'month': (monthly(first).timestamp(), monthly(next_month).timestamp())}


def download_rates(items, root):
    total = probe = 0.0
    for item in items:
        if item.filePath != root and not item.filePath.startswith(root + '/'):
            continue
        speed = item.bytesPerSecond
        if not math.isfinite(speed) or speed <= 0:
            continue
        total += speed
        if item.process and all(PROBE_PROCESS.search(process) for process in item.process):
            probe += speed
    return total, probe


class OrganizerTraffic:
    def __init__(self, store, organizer, drive=CD2, dataplane=None):
        self.store, self.organizer, self.drive = store, organizer, drive
        self.dataplane = dataplane
        self.wake = asyncio.Event()
        self.source = None
        self.previous = None
        self.current = None
        self.error = ''
        self._config_ver = 1
        self._go_source = None
        self._go_config_hash = None
        self._go_instance_id = None

    def bump_version(self):
        self._config_ver += 1
        return self._config_ver

    def config(self):
        defaults = TrafficSettings().model_dump()
        defaults['cloud_path'] = self.store.guangya_mount()
        return {**defaults, **self.store.get('organizer_traffic', {})}

    def _clear_cursor(self, *sources):
        self.previous = None
        for src in set(filter(None, sources)):
            try:
                with self.store.db:
                    self.store.db.execute('DELETE FROM organizer_cd2_traffic_cursor WHERE source=?', (src,))
            except sqlite3.OperationalError:
                pass

    def save(self, values):
        prev_cfg = self.config()
        config = {**prev_cfg, **{k: v for k, v in values.items() if v is not None}}
        config['cloud_path'] = drive_path(config['cloud_path'])
        profile = self.organizer.config(config['profile_id'])
        if 'monitor_token' in values and values['monitor_token'] is not None:
            config['monitor_token'] = self.organizer.token(config['monitor_token'])
            config['monitor_address'] = profile['cd2_url']
        address, token, root = self.target(config)
        if config['enabled'] and not (address and token):
            raise ValueError('请先在所选整理方案保存 CD2 地址和令牌')
        if prev_cfg != config:
            self.store.set('organizer_traffic', config)
            ver = self.bump_version()
            if not config['enabled']:
                old_addr, _, old_root = self.target(prev_cfg)
                self._clear_cursor(
                    self.key(address, root) if address else None,
                    self.key(old_addr, old_root) if old_addr else None,
                )
            self.sync_dataplane(config_ver=ver)
            if not config['enabled'] and ver == self._config_ver and not self.config()['enabled']:
                old_addr, _, old_root = self.target(prev_cfg)
                self._clear_cursor(
                    self.key(address, root) if address else None,
                    self.key(old_addr, old_root) if old_addr else None,
                )
            self.wake.set()

    def _dataplane_payload(self, *, config_ver=None):
        config = self.config()
        address, token, root = self.target(config)
        return {
            'enabled': bool(config['enabled'] and address and token),
            'cd2_url': address or '',
            'cd2_token': token or '',
            'cloud_path': root or self.store.guangya_mount(),
            'config_version': int(self._config_ver if config_ver is None else config_ver),
        }

    @staticmethod
    def config_hash(address, root, token):
        return hashlib.sha256((address + '\n' + root + '\n' + token).encode()).hexdigest()

    def _current_go_owner_id(self):
        if self.dataplane is None:
            return None
        pid = getattr(self.dataplane, 'pid', None)
        return f'go-{pid}' if pid else None

    def _go_lease_active(self, source, cfg_hash=None):
        """Return True if the CURRENT live Go dataplane process holds an unexpired lease for source."""
        if not source or self.dataplane is None or not self.dataplane.active:
            return False
        try:
            rows = self.store.rows(
                'SELECT owner, owner_id, config_hash, expires_at FROM organizer_cd2_traffic_lease WHERE source=?',
                (source,),
            )
        except sqlite3.OperationalError:
            return False
        if not rows:
            return False
        row = rows[0]
        if row.get('owner') != 'go' or float(row.get('expires_at') or 0) <= time.time():
            return False
        expected_owner = self._current_go_owner_id()
        row_owner = row.get('owner_id') or ''
        if expected_owner and row_owner and not (row_owner == expected_owner or row_owner.startswith(expected_owner + '-')):
            # Stale lease left behind by a previously crashed Go process; ignore immediately.
            return False
        if cfg_hash is not None and row.get('config_hash') != cfg_hash:
            return False
        return True

    def _go_source_owned(self, source):
        """Source-level mutual exclusion: True if the current live Go process is sampling this source (any token)."""
        if not source or self.dataplane is None or not self.dataplane.active:
            return False
        inst = getattr(self.dataplane, 'instance_id', 0)
        if self._go_source == source and self._go_instance_id == inst:
            return True
        return self._go_lease_active(source)

    def _go_ready_for(self, source, cfg_hash=None):
        if not source or self.dataplane is None or not self.dataplane.active:
            return False
        inst = getattr(self.dataplane, 'instance_id', 0)
        if (self._go_source == source
                and self._go_instance_id == inst
                and (cfg_hash is None or self._go_config_hash == cfg_hash)):
            return True
        if cfg_hash is not None and self._go_lease_active(source, cfg_hash):
            self._go_source = source
            self._go_config_hash = cfg_hash
            self._go_instance_id = inst
            return True
        return False

    def _record_go_sync(self, payload, inst, resp):
        if isinstance(resp, dict) and payload.get('enabled') and resp.get('running') and not resp.get('error'):
            expected_source = self.key(payload['cd2_url'], payload['cloud_path'])
            expected_hash = self.config_hash(payload['cd2_url'], payload['cloud_path'], payload['cd2_token'])
            remote_hash = resp.get('config_hash') or ''
            remote_source = resp.get('source') or ''
            if remote_source and remote_source != expected_source:
                return False
            if remote_hash and remote_hash != expected_hash:
                return False
            # Real Go responses include 'current' (null until first fetch completes); do not yield
            # ownership before Go's first sample succeeds and acquires the lease.
            if 'current' in resp and resp.get('current') is None and not self._go_lease_active(expected_source, expected_hash):
                if inst == getattr(self.dataplane, 'instance_id', 0):
                    self._go_source = None
                    self._go_config_hash = None
                    self._go_instance_id = None
                return False
            if inst == getattr(self.dataplane, 'instance_id', 0):
                self._go_source = expected_source
                self._go_config_hash = expected_hash
                self._go_instance_id = inst
                return True
        if inst == getattr(self.dataplane, 'instance_id', 0):
            self._go_source = None
            self._go_config_hash = None
            self._go_instance_id = None
        return False

    def _probe_go_traffic(self, payload, inst):
        """Verify whether Go already accepted and started sampling for payload when POST outcome is uncertain."""
        if not payload.get('enabled') or self.dataplane is None or not self.dataplane.active:
            return False
        expected_source = self.key(payload['cd2_url'], payload['cloud_path'])
        expected_hash = self.config_hash(payload['cd2_url'], payload['cloud_path'], payload['cd2_token'])
        try:
            st = self.dataplane.get('/control/status')
            remote = (st or {}).get('traffic') or {}
            remote_hash = remote.get('config_hash') or ''
            if (remote.get('running')
                    and not remote.get('error')
                    and remote.get('source') == expected_source
                    and (not remote_hash or remote_hash == expected_hash)):
                return self._record_go_sync(payload, inst, remote)
        except Exception:
            pass
        return False

    def sync_dataplane(self, *, config_ver=None):
        if self.dataplane is None or not self.dataplane.active:
            self._go_source = None
            self._go_config_hash = None
            self._go_instance_id = None
            return False
        ver = self._config_ver if config_ver is None else config_ver
        if ver < self._config_ver:
            return False
        inst = getattr(self.dataplane, 'instance_id', 0)
        payload = self._dataplane_payload(config_ver=ver)
        try:
            resp = self.dataplane.post('/control/traffic', payload)
            return self._record_go_sync(payload, inst, resp)
        except Exception as exc:
            if self._probe_go_traffic(payload, inst):
                return True
            if payload.get('enabled'):
                expected_source = self.key(payload['cd2_url'], payload['cloud_path'])
                expected_hash = self.config_hash(payload['cd2_url'], payload['cloud_path'], payload['cd2_token'])
                if self._go_lease_active(expected_source, expected_hash):
                    self._go_source = expected_source
                    self._go_config_hash = expected_hash
                    self._go_instance_id = inst
                    return True
            self._go_source = None
            self._go_config_hash = None
            self._go_instance_id = None
            self.error = f'Go 流量采样配置同步失败：{exc}'
            return False

    async def async_dataplane(self, *, config_ver=None):
        if self.dataplane is None or not self.dataplane.active:
            self._go_source = None
            self._go_config_hash = None
            self._go_instance_id = None
            return False
        ver = self._config_ver if config_ver is None else config_ver
        if ver < self._config_ver:
            return False
        inst = getattr(self.dataplane, 'instance_id', 0)
        payload = self._dataplane_payload(config_ver=ver)
        try:
            resp = await asyncio.to_thread(self.dataplane.post, '/control/traffic', payload)
            return self._record_go_sync(payload, inst, resp)
        except Exception as exc:
            if await asyncio.to_thread(self._probe_go_traffic, payload, inst):
                return True
            if payload.get('enabled'):
                expected_source = self.key(payload['cd2_url'], payload['cloud_path'])
                expected_hash = self.config_hash(payload['cd2_url'], payload['cloud_path'], payload['cd2_token'])
                if self._go_lease_active(expected_source, expected_hash):
                    self._go_source = expected_source
                    self._go_config_hash = expected_hash
                    self._go_instance_id = inst
                    return True
            self._go_source = None
            self._go_config_hash = None
            self._go_instance_id = None
            self.error = f'Go 流量采样配置同步失败：{exc}'
            return False

    async def asave(self, values):
        prev_cfg = self.config()
        config = {**prev_cfg, **{k: v for k, v in values.items() if v is not None}}
        config['cloud_path'] = drive_path(config['cloud_path'])
        profile = self.organizer.config(config['profile_id'])
        if 'monitor_token' in values and values['monitor_token'] is not None:
            config['monitor_token'] = self.organizer.token(config['monitor_token'])
            config['monitor_address'] = profile['cd2_url']
        address, token, root = self.target(config)
        if config['enabled'] and not (address and token):
            raise ValueError('请先在所选整理方案保存 CD2 地址和令牌')
        if prev_cfg != config:
            self.store.set('organizer_traffic', config)
            ver = self.bump_version()
            if not config['enabled']:
                old_addr, _, old_root = self.target(prev_cfg)
                self._clear_cursor(
                    self.key(address, root) if address else None,
                    self.key(old_addr, old_root) if old_addr else None,
                )
            await self.async_dataplane(config_ver=ver)
            if not config['enabled'] and ver == self._config_ver and not self.config()['enabled']:
                old_addr, _, old_root = self.target(prev_cfg)
                self._clear_cursor(
                    self.key(address, root) if address else None,
                    self.key(old_addr, old_root) if old_addr else None,
                )
            self.wake.set()

    def target(self, config):
        profile = self.organizer.config(config['profile_id'])
        address = profile['cd2_url']
        monitor = config['monitor_token'] if address == config.get('monitor_address') else None
        return address, monitor or profile['cd2_token'], config['cloud_path']

    @staticmethod
    def key(address, root):
        return hashlib.sha256((address + '\n' + root).encode()).hexdigest()

    def record(self, source, now, rates):
        self.store.db.execute('''CREATE TABLE IF NOT EXISTS organizer_cd2_traffic_cursor (
            source TEXT PRIMARY KEY, sampled_at REAL NOT NULL, total_bps REAL NOT NULL, probe_bps REAL NOT NULL
        )''')
        if self.store.db.in_transaction:
            self.store.db.commit()
        # Use BEGIN IMMEDIATE so lease check, cursor read, integration, and cursor update are atomic across Go & Python.
        self.store.db.execute('BEGIN IMMEDIATE')
        try:
            if self._go_source_owned(source) or not self.config()['enabled']:
                self.store.db.rollback()
                return
            row = self.store.db.execute(
                'SELECT sampled_at, total_bps, probe_bps FROM organizer_cd2_traffic_cursor WHERE source=?',
                (source,),
            ).fetchone()
            if row is not None:
                previous = (float(row[0]), (float(row[1]), float(row[2])))
            else:
                previous = self.previous
            if previous is not None and now <= previous[0]:
                # Newer or equal sample already committed; never double-count or rewind cursor.
                self.previous = previous
                self.store.db.commit()
                return
            self.previous = (now, rates)
            if previous is not None:
                start, old = previous
                if 0 < now - start <= 3 * SAMPLE_SECONDS:
                    average, probes = ((old[i] + rates[i]) / 2 for i in range(2))
                    cur = start
                    while cur < now:
                        minute = int(cur // 60) * 60
                        stop = min(now, minute + 60)
                        duration = stop - cur
                        self.store.db.execute('''INSERT INTO organizer_cd2_traffic VALUES (?,?,?,?,?)
                            ON CONFLICT(source,minute) DO UPDATE SET bytes=bytes+excluded.bytes,
                            probe_bytes=probe_bytes+excluded.probe_bytes,sampled_seconds=sampled_seconds+excluded.sampled_seconds''',
                            (source, minute, average * duration, probes * duration, duration))
                        cur = stop
            self.store.db.execute('''INSERT INTO organizer_cd2_traffic_cursor(source, sampled_at, total_bps, probe_bps)
                VALUES (?,?,?,?)
                ON CONFLICT(source) DO UPDATE SET
                    sampled_at=excluded.sampled_at,
                    total_bps=excluded.total_bps,
                    probe_bps=excluded.probe_bps
                WHERE excluded.sampled_at > organizer_cd2_traffic_cursor.sampled_at''',
                (source, now, rates[0], rates[1]))
            self.store.db.commit()
        except Exception:
            if self.store.db.in_transaction:
                self.store.db.rollback()
            raise

    async def wait(self):
        try:
            await asyncio.wait_for(self.wake.wait(), timeout=SAMPLE_SECONDS)
        except TimeoutError:
            pass
        finally:
            self.wake.clear()

    async def run(self):
        while True:
            config = self.config()
            address, token, root = self.target(config)
            if self.dataplane is not None and self.dataplane.active:
                if not config['enabled'] or not address or not token:
                    await self.async_dataplane()
                    await self.wait()
                    continue
                if await self.async_dataplane():
                    self.previous, self.current = None, None
                    await self.wait()
                    continue
                # Source-level mutual exclusion: if live Go already holds a lease for this source
                # (e.g. still running with previous valid token while new token POST failed), do not double-count.
                if self._go_source_owned(self.key(address, root)):
                    self.previous, self.current = None, None
                    await self.wait()
                    continue
                # Go control call failed and Go holds no live lease for this source: fall back to Python sampling.
            self.source, self.current, self.previous, self.error = None, None, None, ''
            if not config['enabled'] or not address or not token:
                await self.wait()
                continue
            source = self.key(address, root)
            cfg_hash = self.config_hash(address, root, token)
            async with self.drive(address, token) as drive:
                while True:
                    if self.dataplane is not None and self.dataplane.active:
                        if self._go_source_owned(source) or await self.async_dataplane():
                            self.previous, self.current = None, None
                            break
                    live = self.config()
                    sample_ver = self._config_ver
                    if not live['enabled'] or self.target(live) != (address, token, root):
                        break
                    self.source = source
                    try:
                        rates = download_rates(await drive.downloads(), root)
                        if sample_ver != self._config_ver or not self.config()['enabled'] or self._go_source_owned(source):
                            self.previous, self.current = None, None
                            break
                        seen = time.time()
                        self.record(source, seen, rates)
                        self.current = (seen, *rates)
                        self.error = ''
                    except DriveError as error:
                        self.previous, self.current = None, None
                        self.error = str(error)
                    except Exception:
                        self.previous, self.current = None, None
                        self.error = 'CD2 流量采样失败'
                        logger.exception('CD2 traffic sample failed')
                    await self.wait()

    def onemedia_usage(self, address, root, start, end):
        prefix = root + '/'
        # Older runs only have byte totals. Older per-read rows can use the movie directory.
        return self.store.rows('''
            SELECT COALESCE(SUM(bytes),0) AS onemedia_bytes, COALESCE(SUM(unknown),0) AS onemedia_unknown,
                   COALESCE(SUM(movie_read),0) AS onemedia_movie_reads,
                   COALESCE(SUM(tv_read),0) AS onemedia_tv_reads,
                   COALESCE(SUM(total_read),0) AS onemedia_reads
            FROM (
              SELECT COALESCE(bytes,0) AS bytes, bytes IS NULL AS unknown,
                     CASE WHEN bytes>0 AND (media_kind='movie' OR (media_kind='' AND instr(source,'/电影/')>0))
                          THEN 1 ELSE 0 END AS movie_read,
                     CASE WHEN bytes>0 AND (media_kind='tv' OR (media_kind='' AND instr(source,'/电影/')=0))
                          THEN 1 ELSE 0 END AS tv_read,
                     CASE WHEN bytes>0 THEN 1 ELSE 0 END AS total_read
              FROM strm_onemedia_reads
              WHERE cd2_address=? AND finished>=? AND finished<?
                AND (source=? OR substr(source,1,?)=?)
              UNION ALL
              SELECT r.probe_bytes, r.probe_unknown, 0, 0, 0
              FROM strm_runs r
              JOIN strm_plans p ON p.id=r.plan_id
              JOIN organizer_profiles o ON o.id=json_extract(p.settings,'$.profile_id')
              WHERE (r.probe_bytes>0 OR r.probe_unknown>0) AND r.finished>=? AND r.finished<?
                AND json_extract(o.settings,'$.cd2_url')=?
                AND (json_extract(p.settings,'$.source')=?
                  OR substr(json_extract(p.settings,'$.source'),1,?)=?)
                AND NOT EXISTS (SELECT 1 FROM strm_onemedia_reads a WHERE a.run_id=r.id)
            )
        ''', (address, start, end, root, len(prefix), prefix, start, end, address, root, len(prefix), prefix))[0]

    def _status_base(self):
        config = self.config()
        address, token, root = self.target(config)
        source = self.key(address, root)
        now = time.time()
        periods = {}
        for label, (start, end) in traffic_periods(now, config).items():
            totals = self.store.rows('''SELECT SUM(bytes) AS bytes,SUM(probe_bytes) AS probe_bytes,
                COALESCE(SUM(sampled_seconds),0) AS seconds FROM organizer_cd2_traffic
                WHERE source=? AND minute>=? AND minute<?''', (source, start, end))[0]
            directory = self.store.rows('''SELECT COALESCE(SUM(cd2_metadata_bytes), 0) AS bytes FROM organizer_runs
                WHERE finished>=? AND finished<?''', (start, end))[0]['bytes']
            onemedia = self.onemedia_usage(address, root, start, end)
            periods[label] = {**totals, **onemedia, 'starts': start, 'resets': end, 'directory_bytes': directory}
        return config, address, token, source, periods

    def _finish_status(self, config, address, token, source, periods, *, remote=None, remote_error=None, use_go=False):
        current = self.current if config['enabled'] and source == self.source else None
        error = self.error if config['enabled'] and source == self.source else ''
        engine = 'go' if use_go else 'python'
        if use_go:
            if remote_error is not None:
                error = remote_error
            elif remote is not None and config['enabled'] and remote.get('source') == source:
                cur = remote.get('current')
                if isinstance(cur, dict):
                    current = (cur.get('timestamp', 0), cur.get('total_bps', 0), cur.get('probe_bps', 0))
                else:
                    current = None
                error = remote.get('error') or ''
        public = {key: value for key, value in config.items() if key not in ('monitor_token', 'monitor_address')}
        public['monitor_token_set'] = address == config.get('monitor_address') and bool(config['monitor_token'])
        return {'settings': public, 'periods': periods, 'current': current, 'error': error, 'engine': engine,
                'configured': bool(address and token), 'sample_seconds': SAMPLE_SECONDS}

    def status(self):
        config, address, token, source, periods = self._status_base()
        if self.dataplane is not None and self.dataplane.active:
            try:
                remote = self.dataplane.get('/control/status').get('traffic') or {}
                return self._finish_status(config, address, token, source, periods, remote=remote, use_go=True)
            except Exception as exc:
                return self._finish_status(
                    config, address, token, source, periods,
                    remote_error=f'Go 流量采样状态读取失败：{exc}', use_go=True,
                )
        return self._finish_status(config, address, token, source, periods)

    async def astatus(self):
        config, address, token, source, periods = self._status_base()
        if self.dataplane is not None and self.dataplane.active:
            try:
                data = await asyncio.to_thread(self.dataplane.get, '/control/status')
                remote = data.get('traffic') or {}
                return self._finish_status(config, address, token, source, periods, remote=remote, use_go=True)
            except Exception as exc:
                return self._finish_status(
                    config, address, token, source, periods,
                    remote_error=f'Go 流量采样状态读取失败：{exc}', use_go=True,
                )
        return self._finish_status(config, address, token, source, periods)

    def resource_audit(self, link_cache=None, *, page=1, page_size=20, query=''):
        """Per-resource end-to-end Guangya direct-link traffic audit:
        Auto-Organize (0 B) -> STRM / OneMedia (exact bytes) -> NovaEmby Refresh (link fetch audit).
        """
        page = max(1, int(page))
        page_size = max(1, min(100, int(page_size)))
        q = (query or '').strip().lower()
        where = "WHERE state != 'removed'"
        params = []
        if q:
            where += ' AND instr(lower(source), ?) > 0'
            params.append(q)
        total = self.store.rows(f'SELECT COUNT(*) AS n FROM strm_items {where}', params)[0]['n']
        pages = max(1, (total + page_size - 1) // page_size)
        page = min(page, pages)
        rows = self.store.rows(
            f'''SELECT plan_id, source, state, probe_status, probe_bytes, om_status, notice_status, updated
                FROM strm_items {where} ORDER BY updated DESC, source, plan_id LIMIT ? OFFSET ?''',
            (*params, page_size, (page - 1) * page_size),
        )
        paths = [row['source'] for row in rows]
        organized_map = {}
        onemedia_map = {}
        if paths:
            placeholders = ','.join('?' for _ in paths)
            for rec in self.store.rows(
                f"""SELECT f.destination, p.id AS plan_id, MAX(f.updated) AS organized_at
                    FROM organizer_files f JOIN strm_plans p
                      ON f.profile_id=json_extract(p.settings,'$.profile_id')
                    WHERE f.state='done' AND f.destination IN ({placeholders})
                    GROUP BY p.id,f.destination""", paths,
            ):
                organized_map[rec['plan_id'], rec['destination']] = rec['organized_at']
            for rec in self.store.rows(
                f"""SELECT COALESCE(a.plan_id,r.plan_id) AS plan_id, a.source, COALESCE(SUM(a.bytes), 0) AS bytes, COUNT(*) AS reads,
                    SUM(a.bytes IS NULL) AS unknown
                    FROM strm_onemedia_reads a LEFT JOIN strm_runs r ON r.id=a.run_id
                    WHERE a.source IN ({placeholders}) GROUP BY COALESCE(a.plan_id,r.plan_id),a.source""", paths,
            ):
                onemedia_map[rec['plan_id'], rec['source']] = rec
        link_cache_available = link_cache is not None
        link_events = {}
        if link_cache is not None and paths:
            try:
                link_events = link_cache.events_for_paths(paths)
            except (OSError, sqlite3.Error):
                link_cache_available = False
        items = []
        for row in rows:
            source = row['source']
            key = row['plan_id'], source
            om_rec = onemedia_map.get(key)
            if om_rec:
                onemedia_bytes = int(om_rec['bytes'] or 0)
                onemedia_reads = int(om_rec['reads'] or 0)
                onemedia_unknown = int(om_rec['unknown'] or 0)
            else:
                onemedia_bytes = int(row['probe_bytes'] or 0)
                onemedia_reads = 1 if row['probe_bytes'] else 0
                onemedia_unknown = 0
            ev = link_events.get(source)
            if not link_cache_available:
                nova_verdict = 'unavailable'
                nova_total = nova_after = nova_direct = nova_cached = 0
                nova_last_at = None
                nova_last_ua = ''
            elif ev:
                nova_total = ev['total']
                nova_direct = ev['direct']
                nova_cached = ev['cached']
                nova_after = sum(1 for ts in ev['timestamps'] if ts >= (row['updated'] or 0) - 5)
                nova_last_at = ev['last_at']
                nova_last_ua = ev['last_ua']
                nova_verdict = 'fetched'
            else:
                nova_verdict = 'zero'
                nova_total = nova_after = nova_direct = nova_cached = 0
                nova_last_at = None
                nova_last_ua = ''
            items.append({
                'source': source,
                'name': source.rsplit('/', 1)[-1],
                'updated': row['updated'],
                'plan_id': row['plan_id'],
                'organized_at': organized_map.get(key),
                'organize_bytes': 0,
                'om_status': row['om_status'] or '',
                'probe_status': row['probe_status'] or '',
                'onemedia_bytes': onemedia_bytes,
                'onemedia_reads': onemedia_reads,
                'onemedia_unknown': onemedia_unknown,
                'notice_status': row['notice_status'] or '',
                'nova_verdict': nova_verdict,
                'nova_total_count': nova_total,
                'nova_after_count': nova_after,
                'nova_direct_count': nova_direct,
                'nova_cached_count': nova_cached,
                'nova_last_at': nova_last_at,
                'nova_last_ua': nova_last_ua,
                'total_direct_bytes': onemedia_bytes,
            })
        return {
            'total': total,
            'page': page,
            'pages': pages,
            'page_size': page_size,
            # CD2 link events carry a path only and must not be summed across plans.
            'nova_event_scope': 'path',
            'link_cache_available': link_cache_available,
            'items': items,
        }
