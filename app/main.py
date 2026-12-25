import asyncio
import base64
import io
import logging
import os
import sqlite3
import time
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlsplit
from typing import Annotated, Literal

import httpx
import qrcode
from fastapi import FastAPI, HTTPException, Request, Response, Query
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from .cloud import Cloud, CloudError
from .store import BYTES_PER_GB, Store
from .organizer_local.overview import PlanAction, PlanStatus, PlanView, plan_page
from .extract import extract
from .telegram import Telegram
from .worker import Worker
from .cleanup import history_preview, queue_history
from .archive_dedup import scan_duplicates, delete_duplicates, clean_recommended_duplicates
from .directory_clear import DirectoryClear
from .cd2 import DriveError
from .cd2_link_cache import CD2LinkCache
from .playback_ranges import MAX_MIB, PlaybackRanges
from .playback_probes import PlaybackProbes
from .startup_backfill import BackfillScope, StartupBackfill
from .strm_reconcile import reconcile_loop
from .dataplane_client import GoDataplaneClient
from .nova_cd2_service import NovaCD2CompatService, NovaCD2CompatSettings
from .nova_play_router import NovaPlayRouterService, NovaPlayRouterSettings
from .organizer import Organizer, OrganizerRecognition, OrganizerSettings
from .organizer_lookup import LookupError
from .organizer_retirement import OrganizerRetirement
from .organizer_rules import RULE_SIZE
from .name_memory import memory_key, usable_alias
from .organizer_traffic import OrganizerTraffic, TrafficSettings
from .om_center import OMCenter, Connection as OMConnection, ClientAction as OMClientAction
from .shenyi_admin import ShenyiAction
from .strm import Strm, StrmSettings
from .version import display_version

DATA = Path(os.environ.get('DATA_DIR', './data'))
STATIC = Path(__file__).parent / 'static'
log = logging.getLogger(__name__)
for name in ('httpx', 'httpcore'):
    logging.getLogger(name).setLevel(logging.WARNING)


def qr_image(url):
    if not url:
        return None
    buffer = io.BytesIO()
    qrcode.make(url).save(buffer, format='PNG')
    return 'data:image/png;base64,' + base64.b64encode(buffer.getvalue()).decode()


@asynccontextmanager
async def lifespan(app):
    os.umask(0o077)
    store = Store(DATA)
    cloud = Cloud(store)
    tg = Telegram(store, DATA)
    app.state.store, app.state.cloud, app.state.tg = store, cloud, tg
    app.state.directory_clear = DirectoryClear(store, cloud)
    app.state.cloud_qr = {'state': 'idle'}
    app.state.cloud_qr_lock = asyncio.Lock()
    app.state.cloud_login_task = None
    app.state.organizer = Organizer(store, cloud.operation_lock, directory_clear=app.state.directory_clear)
    app.state.worker = Worker(store, cloud, app.state.directory_clear, organizer=app.state.organizer)
    app.state.dataplane = GoDataplaneClient(DATA / 'nova-link-cache' / 'links.sqlite3', state_db_path=DATA / 'state.sqlite3')
    app.state.dataplane.start()
    strm_mounts = tuple(filter(None, os.environ.get('STRM_OUTPUT_MOUNTS', '').split(os.pathsep)))
    app.state.strm = Strm(store, app.state.organizer, os.environ.get('STRM_OUTPUT_ROOT') or DATA / 'strm',
                         strm_mounts, DATA / 'om-cache', dataplane=app.state.dataplane)
    app.state.om_cache = app.state.organizer.om_cache = app.state.strm.om
    app.state.om_center = OMCenter(store, app.state.om_cache)
    app.state.organizer_traffic = OrganizerTraffic(store, app.state.organizer, dataplane=app.state.dataplane)
    app.state.organizer_retirement = OrganizerRetirement(store, cloud, app.state.organizer, app.state.directory_clear)
    try:
        app.state.link_cache = CD2LinkCache(DATA / 'nova-link-cache' / 'links.sqlite3')
    except (OSError, sqlite3.Error) as error:
        log.warning('CD2 link cache is unavailable (%s)', type(error).__name__)
        app.state.link_cache = None
    app.state.nova_cd2 = NovaCD2CompatService(store, app.state.organizer, app.state.link_cache,
                                            dataplane=app.state.dataplane, cloud=cloud)
    startup_connection = None
    playback = app.state.nova_cd2.playback
    if playback:
        app.state.strm.playback = playback
        app.state.strm.probe.native_link = playback.probe_link
    # Layout observations belong to the local OM library even when the
    # playback worker is unavailable. Only a live signer can serve bytes.
    if app.state.om_cache or (playback and playback.port):
        try:
            ranges = PlaybackRanges(DATA / 'nova-link-cache' / 'startup.sqlite3')
            # Keep WAL open across short-lived playback requests. A connection
            # per worker still owns each query and no transaction stays open.
            startup_connection = ranges.connect()
            app.state.strm.playback_ranges = ranges
            if playback and playback.port:
                playback.ranges = ranges
        except (OSError, sqlite3.Error) as error:
            log.warning('Local playback ranges unavailable (%s)', type(error).__name__)
    app.state.nova_cd2.apply()
    app.state.nova_router = NovaPlayRouterService(store, app.state.strm, dataplane=app.state.dataplane,
                                                 playback=app.state.nova_cd2.playback)
    await app.state.nova_router.apply()
    app.state.startup_backfill = None
    app.state.startup_control = asyncio.Lock()
    if app.state.strm.playback_ranges and app.state.om_cache and playback and playback.port:
        playback.probes = PlaybackProbes(app.state.strm, playback, app.state.nova_router)
        try:
            app.state.startup_backfill = StartupBackfill(DATA, app.state.strm, app.state.nova_cd2.playback,
                                                        app.state.nova_router)
        except (sqlite3.Error, OSError) as error:
            log.warning('Startup backfill unavailable (%s)', type(error).__name__)
    async def recover_dataplane():
        await app.state.nova_cd2.aapply()
        await app.state.nova_router.apply()
        await app.state.organizer_traffic.async_dataplane()
        app.state.organizer_traffic.wake.set()
        app.state.strm._go_watcher_specs = None

    async def reconcile_dataplane():
        dp = app.state.dataplane
        if not dp.active:
            return
        inst = getattr(dp, 'instance_id', 0)
        cd2_ver_before = app.state.nova_cd2._config_ver
        rt_ver_before = app.state.nova_router._config_ver
        try:
            st = await asyncio.to_thread(dp.get, '/control/status')
        except Exception:
            if inst == getattr(dp, 'instance_id', 0):
                cd2_cfg_now = app.state.nova_cd2.config()
                rt_cfg_now = app.state.nova_router.config()
                if cd2_cfg_now.get('enabled') and app.state.nova_cd2._config_ver == cd2_ver_before:
                    app.state.nova_cd2._dp_running = False
                    app.state.nova_cd2._dp_instance_id = inst
                    app.state.nova_cd2._dp_bound_target = None
                if rt_cfg_now.get('enabled') and app.state.nova_router._config_ver == rt_ver_before:
                    app.state.nova_router._dp_running = False
                    app.state.nova_router._dp_instance_id = inst
                    app.state.nova_router._dp_bound_target = None
            return
        if inst != getattr(dp, 'instance_id', 0):
            return
        cd2_st = st.get('cd2_compat') or {}
        rt_st = st.get('play_router') or {}

        # Re-read live config & version AFTER awaiting /control/status so a concurrent save is never overwritten.
        cd2_ver_now = app.state.nova_cd2._config_ver
        if cd2_ver_now == cd2_ver_before:
            cd2_cfg = app.state.nova_cd2.config()
            cd2_on = bool(cd2_cfg.get('enabled'))
            cd2_running = bool(cd2_st.get('running'))
            cd2_applied_ver = int(cd2_st.get('config_version') or 0)
            cd2_stale_status = (
                app.state.nova_cd2._dp_instance_id == inst
                and cd2_applied_ver < app.state.nova_cd2._dp_applied_ver
            )
            if cd2_stale_status:
                pass
            elif cd2_on:
                cd2_expected_port = int(cd2_cfg.get('listen_port') or 19799)
                cd2_expected_roots = list(app.state.nova_cd2.effective_source_roots(cd2_cfg))
                cd2_expected_up = (app.state.nova_cd2.effective_upstream(cd2_cfg) or '').rstrip('/')
                cd2_actual_up = (cd2_st.get('upstream_cd2_url') or '').rstrip('/')
                cd2_actual_roots = list(cd2_st.get('source_roots') or [])
                cd2_port_ok = cd2_running and int(cd2_st.get('bound_port') or 0) == cd2_expected_port
                cd2_ver_ok = cd2_applied_ver == cd2_ver_now
                cd2_ok = cd2_port_ok and cd2_ver_ok and cd2_actual_roots == cd2_expected_roots and cd2_actual_up == cd2_expected_up
                app.state.nova_cd2._dp_running = cd2_ok
                app.state.nova_cd2._dp_instance_id = inst
                app.state.nova_cd2._dp_applied_ver = cd2_applied_ver if cd2_port_ok else 0
                app.state.nova_cd2._dp_bound_target = app.state.nova_cd2._target_bind(cd2_cfg) if cd2_port_ok else None
                if not cd2_ok:
                    await app.state.nova_cd2.aapply(cd2_cfg, config_ver=cd2_ver_now)
            elif cd2_running:
                await app.state.nova_cd2.aapply(cd2_cfg, config_ver=cd2_ver_now)

        rt_ver_now = app.state.nova_router._config_ver
        if rt_ver_now == rt_ver_before:
            rt_cfg = app.state.nova_router.config()
            router_on = bool(rt_cfg.get('enabled'))
            rt_running = bool(rt_st.get('running'))
            rt_applied_ver = int(rt_st.get('config_version') or 0)
            rt_stale_status = (
                app.state.nova_router._dp_instance_id == inst
                and rt_applied_ver < app.state.nova_router._dp_applied_ver
            )
            if rt_stale_status:
                pass
            elif router_on:
                rt_expected_port = int(rt_cfg.get('listen_port') or 29991)
                rt_expected_prefixes = list(app.state.nova_router.effective_prefixes(rt_cfg))
                rt_expected_direct = (app.state.nova_router.effective_direct_upstream(rt_cfg) or '').rstrip('/')
                rt_expected_default = (rt_cfg.get('default_upstream') or '').rstrip('/')
                rt_actual_direct = (rt_st.get('direct_upstream') or '').rstrip('/')
                rt_actual_default = (rt_st.get('default_upstream') or '').rstrip('/')
                rt_actual_prefixes = list(rt_st.get('direct_prefixes') or [])
                rt_port_ok = rt_running and int(rt_st.get('bound_port') or 0) == rt_expected_port
                rt_ver_ok = rt_applied_ver == rt_ver_now
                rt_ok = (rt_port_ok and rt_ver_ok and rt_actual_prefixes == rt_expected_prefixes
                         and rt_actual_direct == rt_expected_direct and rt_actual_default == rt_expected_default)
                app.state.nova_router._dp_running = rt_ok
                app.state.nova_router._dp_instance_id = inst
                app.state.nova_router._dp_applied_ver = rt_applied_ver if rt_port_ok else 0
                app.state.nova_router._dp_bound_target = app.state.nova_router._target_bind(rt_cfg) if rt_port_ok else None
                # A replacement socket needs a newer revision even with unchanged settings.
                # Keep the main router healthy while the optional worker is backing off.
                if app.state.nova_router.edge115.needs_apply(rt_cfg, rt_st.get('edge115_socket', '')):
                    await app.state.nova_router.arefresh_runtime()
                elif not rt_ok:
                    await app.state.nova_router.apply(rt_cfg, config_ver=rt_ver_now)
            elif rt_running:
                await app.state.nova_router.apply(rt_cfg, config_ver=rt_ver_now)

    tasks = [asyncio.create_task(cloud.monitor_auth(tg)), asyncio.create_task(tg.run()), asyncio.create_task(app.state.worker.run()),
             asyncio.create_task(app.state.organizer.receipts.run()),
             asyncio.create_task(app.state.organizer.run()), asyncio.create_task(app.state.organizer_traffic.run()),
             asyncio.create_task(app.state.organizer_retirement.run()), asyncio.create_task(app.state.strm.run()),
             asyncio.create_task(app.state.dataplane.supervise(recover_dataplane, on_check=reconcile_dataplane))]
    if playback:
        tasks.append(asyncio.create_task(playback.simulcast.maintenance()))
    if playback and playback.probes:
        tasks.append(asyncio.create_task(playback.probes.repair_loop()))
    if app.state.strm.om:
        tasks.append(asyncio.create_task(reconcile_loop(app.state.strm)))
    app.state.om_center.start()
    yield
    if playback and playback.probes:
        await playback.probes.close()
    if app.state.startup_backfill:
        await app.state.startup_backfill.close()
    await app.state.om_center.close()
    await app.state.nova_router.stop()
    app.state.nova_cd2.stop()
    app.state.dataplane.stop()
    await app.state.nova_cd2.playback.close()
    if startup_connection:
        startup_connection.close()
    if app.state.cloud_login_task:
        tasks.append(app.state.cloud_login_task)
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await app.state.directory_clear.stop_polls()
    await tg.close()
    await app.state.organizer.close()
    await cloud.http.aclose()
    store.db.close()


app = FastAPI(title='鸭妈妈', version=display_version(), lifespan=lifespan,
              docs_url=None, redoc_url=None, openapi_url=None)
app.mount('/static', StaticFiles(directory=STATIC), name='static')


@app.middleware('http')
async def local_api_guard(request: Request, call_next):
    is_poster = request.method == 'GET' and request.url.path == '/api/om-cache/poster'
    if request.url.path.startswith('/api/'):
        origin = request.headers.get('origin')
        if ((not is_poster and request.headers.get('x-sbtg-client') != 'web')
            or request.headers.get('sec-fetch-site') == 'cross-site'
            or (origin and urlsplit(origin).netloc != request.headers.get('host'))):
            return JSONResponse({'detail': '仅允许从本管理页面访问 API'}, status_code=403)
    response = await call_next(request)
    if not is_poster or response.status_code != 200:
        response.headers['Cache-Control'] = 'no-store'
    response.headers['X-Content-Type-Options'] = 'nosniff'
    response.headers['X-Frame-Options'] = 'DENY'
    response.headers['Content-Security-Policy'] = "default-src 'self'; img-src 'self' data:; style-src 'self'; script-src 'self'; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'"
    return response


@app.exception_handler(CloudError)
@app.exception_handler(DriveError)
async def cloud_exception(request, error):
    return JSONResponse({'detail': str(error)}, status_code=400)


@app.exception_handler(ValueError)
async def value_exception(request, error):
    return JSONResponse({'detail': str(error)}, status_code=400)


@app.exception_handler(RequestValidationError)
async def organizer_validation_exception(request, error):
    if request.url.path.startswith(('/api/organizer', '/api/strm', '/api/nova', '/api/om-cache')):
        return JSONResponse({'detail': '配置格式有误，请检查输入'}, status_code=422)
    return await request_validation_exception_handler(request, error)


@app.exception_handler(httpx.HTTPError)
async def http_exception(request, error):
    if isinstance(error, httpx.ProxyError):
        return JSONResponse({'detail': 'HTTP 代理连接光鸭失败，请检查代理认证和 CONNECT 支持'}, status_code=502)
    return JSONResponse({'detail': '连接光鸭服务失败，请稍后重试'}, status_code=502)


@app.get('/')
async def index():
    return FileResponse(STATIC / 'index.html')


@app.get('/healthz')
async def health():
    dp = getattr(app.state, 'dataplane', None)
    if dp is not None and dp.configured:
        cd2_cfg = app.state.nova_cd2.config()
        rt_cfg = app.state.nova_router.config()
        cd2_on = bool(cd2_cfg.get('enabled'))
        router_on = bool(rt_cfg.get('enabled'))
        traffic_on = bool(app.state.organizer_traffic.config().get('enabled'))
        if not dp.active:
            if cd2_on or router_on or traffic_on:
                return JSONResponse({'status': 'degraded', 'dataplane': 'down'}, status_code=503)
        else:
            if cd2_on and not app.state.nova_cd2.is_dataplane_ready(cd2_cfg):
                return JSONResponse({'status': 'degraded', 'cd2_compat': 'down'}, status_code=503)
            if router_on and not app.state.nova_router.is_dataplane_ready(rt_cfg):
                return JSONResponse({'status': 'degraded', 'play_router': 'down'}, status_code=503)
    return {'status': 'ok'}


@app.get('/api/state')
async def state():
    store, tg, cloud = app.state.store, app.state.tg, app.state.cloud
    return {
        'version': app.version,
        'guangya_mount': store.guangya_mount(),
        'telegram': {'state': tg.state, 'error': tg.error, 'configured': bool(store.get('telegram')),
                     'qr': qr_image(tg.qr_url), 'proxy': tg.proxy_info()},
        'cloud': {'configured': bool(store.get('cloud_token')), 'error': cloud.login_error, 'expired': cloud.login_expired,
                  'path_error': getattr(app.state.nova_cd2.playback, 'path_error', ''), **app.state.cloud_qr},
        'target': store.get('target', {'id': '', 'name': '/'}),
        'share_size_limit_gb': store.get('share_size_limit_gb', 200),
        'daily_transfer_quota': store.transfer_quota_status(),
        'auto_cleanup': bool(store.get('auto_cleanup', False)),
        'cleanup_minutes': store.get('cleanup_minutes', 60),
        'cleanup_interval_seconds': store.get('cleanup_interval_seconds', 30),
        'cleanup_queue': {r['cleanup_state']: r['n'] for r in store.rows("""SELECT cleanup_state,COUNT(*) n
            FROM jobs WHERE status='success' AND cleanup_enabled=1 GROUP BY cleanup_state""")},
        'cleanup_progress': store.cleanup_progress(app.state.worker.current_cleanup_id),
        'directory_clear': app.state.directory_clear.latest(),
        'counts': {r['status']: r['n'] for r in store.rows('SELECT status,COUNT(*) n FROM jobs GROUP BY status')},
    }


class Credentials(BaseModel):
    api_id: int = Field(gt=0)
    api_hash: str = Field(pattern=r'^[a-fA-F0-9]{32}$')


def link_cache():
    if app.state.link_cache is None:
        raise HTTPException(503, '直链缓存暂不可用')
    return app.state.link_cache


@app.get('/api/media/cache')
def media_cache(page: int = Query(1, ge=1)):
    try:
        return link_cache().page(page)
    except sqlite3.Error:
        raise HTTPException(503, '直链缓存暂不可用') from None


class GuangyaMountSetting(BaseModel):
    path: str = Field(min_length=1, max_length=1024)


@app.post('/api/settings/guangya-mount')
async def save_guangya_mount(value: GuangyaMountSetting):
    store = app.state.store
    old_mount = store.guangya_mount()
    raw = value.path.strip()
    parts = [part for part in raw.split('/') if part]
    new_mount = '/' + '/'.join(parts) if parts else ''
    if new_mount and new_mount != old_mount:
        active_runs = store.rows("SELECT 1 FROM organizer_runs WHERE state IN ('queued','running','stopping') LIMIT 1")
        active_retire = store.rows(
            "SELECT 1 FROM directory_clears WHERE retirement_run_id IS NOT NULL AND state IN ('queued','running','uncertain') LIMIT 1"
        )
        if active_runs or active_retire:
            raise ValueError('当前存在进行中的整理或淘汰清理任务，请等待完成后再修改光鸭挂载根路径')
        old_prefix = old_mount + '/'
        referencing = []
        for profile in app.state.organizer.profiles():
            cfg = app.state.organizer.config(profile['id'])
            if (cfg.get('source', '').startswith(old_prefix)
                    or cfg.get('retired', '').startswith(old_prefix)
                    or cfg.get('archive', '').startswith(old_prefix)):
                referencing.append(profile['name'])
        if referencing:
            names = '、'.join(referencing[:3]) + (' 等' if len(referencing) > 3 else '')
            raise ValueError(f'整理方案「{names}」仍在使用旧挂载根 {old_mount}，请先更新方案路径后再修改')
    cleaned = store.set_guangya_mount(value.path)
    await app.state.nova_cd2.arefresh_runtime()
    await app.state.nova_router.arefresh_runtime()
    app.state.organizer_traffic.bump_version()
    await app.state.organizer_traffic.async_dataplane()
    return {'guangya_mount': cleaned}


class TelegramProxySetting(BaseModel):
    url: str = Field(default='', max_length=2048)


@app.post('/api/telegram/proxy')
async def telegram_proxy(value: TelegramProxySetting):
    return {'proxy': await app.state.tg.set_proxy(value.url)}


class StrmMountsSetting(BaseModel):
    mounts: list[str] = Field(default_factory=list, max_length=32)


@app.post('/api/strm/mounts')
async def strm_mounts(value: StrmMountsSetting):
    saved = app.state.strm.save_mounts(value.mounts)
    return {'mounts': saved, 'effective_mounts': [p.as_posix() for p in app.state.strm.output_roots if p == app.state.strm.root or p.is_dir()]}


@app.get('/api/nova/status')
async def nova_status():
    cd2_st, rt_st = await asyncio.gather(
        app.state.nova_cd2.astatus(),
        app.state.nova_router.astatus(),
    )
    return {
        'cd2_compat': cd2_st,
        'play_router': rt_st,
    }


@app.post('/api/nova/cd2-compat')
async def nova_cd2_save(value: NovaCD2CompatSettings):
    result = await app.state.nova_cd2.asave(value)
    await app.state.nova_router.arefresh_runtime()
    return result


@app.post('/api/nova/play-router')
async def nova_router_save(value: NovaPlayRouterSettings):
    return await app.state.nova_router.save(value)


@app.post('/api/nova/play-router/clear-cache')
async def nova_router_clear_cache():
    return {'cleared': await app.state.nova_router.aclear_cache()}


@app.get('/api/nova/play-router/trace')
async def nova_router_trace():
    dp = app.state.dataplane
    if not dp.active:
        raise HTTPException(503, 'Go 播放分流服务未运行')
    try:
        return await asyncio.to_thread(dp.get, '/control/play-router/trace', timeout=2.0)
    except (httpx.HTTPError, RuntimeError, ValueError) as exc:
        raise HTTPException(503, '暂时无法读取起播时间线') from exc


class OrganizerRuleFile(BaseModel):
    text: str = Field(max_length=RULE_SIZE)


class OrganizerMemoryForm(BaseModel):
    raw_alias: str = Field(min_length=2, max_length=300)
    media_type: Literal['movie', 'tv']
    tmdb_id: int = Field(strict=True, ge=1, le=9_007_199_254_740_991)


class OrganizerMemoryEdit(OrganizerMemoryForm):
    expected_version: str = Field(max_length=32)


class OrganizerReviewAction(BaseModel):
    action: Literal['reprocess', 'remove']
    expected_updated: float = Field(ge=0, allow_inf_nan=False)


class OrganizerProfileForm(OrganizerSettings):
    name: str | None = Field(default=None, max_length=100)
    copy_from: int | None = Field(default=None, ge=1)


@app.get('/api/strm')
async def strm_status(plan_id: int | None = Query(None, ge=1), page: int = Query(1, ge=1, le=1_000_000)):
    return app.state.strm.status(plan_id, page)


@app.get('/api/strm/logs')
async def strm_logs(plan_id: int = Query(..., ge=1), before: int | None = Query(None, ge=1)):
    return app.state.strm.logs(plan_id, before)


@app.get('/api/strm/tmdb-calls')
async def strm_tmdb_calls(plan_id: int = Query(..., ge=1), before: int | None = Query(None, ge=1)):
    app.state.strm.plan(plan_id)
    return app.state.store.tmdb_calls(strm_plan_id=plan_id, before=before)


@app.get('/api/strm/live')
async def strm_live(preview_id: str | None = Query(None, pattern=r'^[0-9a-f]{24}$')):
    return app.state.strm.live_status(preview_id)


@app.post('/api/strm/settings')
async def strm_save(value: StrmSettings, plan_id: int | None = Query(None, ge=1)):
    saved_id = app.state.strm.save(value, plan_id)
    await app.state.nova_router.arefresh_runtime()
    return {'id': saved_id}


@app.get('/api/strm/output-folders')
async def strm_output_folders(path: str | None = Query(None, max_length=4096)):
    return app.state.strm.output_folders(path)


@app.get('/api/om-cache/status')
async def om_center_status():
    return app.state.om_center.status()


@app.get('/api/om-cache/shenyi')
async def om_shenyi_status(page: int = 1):
    return await app.state.om_center.shenyi_dashboard(max(1, page))


@app.post('/api/om-cache/shenyi')
async def om_shenyi_control(command: ShenyiAction):
    return await app.state.om_center.shenyi_action(command)


@app.post('/api/om-cache/settings')
async def om_center_settings(value: OMConnection):
    return await app.state.om_center.save(value)


@app.post('/api/om-cache/test')
async def om_center_test(value: OMConnection):
    return await app.state.om_center.test(value)


@app.post('/api/om-cache/clients')
async def om_center_clients(action: OMClientAction):
    return await app.state.om_center.clients(action)


def playback_probes():
    return getattr(app.state.nova_cd2.playback, 'probes', None)


@app.get('/api/om-cache/startup')
async def startup_status():
    worker = app.state.startup_backfill
    status = worker.status() if worker else {'state': 'unavailable'}
    probes = playback_probes()
    if probes:
        status['playback_probes'] = probes.status()
    return status


@app.post('/api/om-cache/startup')
async def startup_action(action: Literal['start', 'pause', 'resume', 'stop'], scope: BackfillScope | None = None):
    worker = app.state.startup_backfill
    if not worker:
        raise HTTPException(503, '本机起播缓存不可用')
    async with app.state.startup_control:
        return worker.action(action, scope=scope)


class StartupSettings(BaseModel):
    capacity_mib: int = Field(strict=True, ge=0, le=MAX_MIB)
    confirm: bool = Field(default=False, strict=True)


class StartupClear(BaseModel):
    target: Literal['spans', 'layouts']


def local_ranges():
    ranges = app.state.strm.playback_ranges
    if not ranges:
        raise HTTPException(503, '本机起播缓存不可用')
    return ranges


@app.post('/api/om-cache/startup/settings')
async def startup_settings(value: StartupSettings):
    ranges = local_ranges()
    async with app.state.startup_control:
        try:
            removed = await asyncio.to_thread(ranges.configure, value.capacity_mib, confirm=value.confirm)
            return {**await asyncio.to_thread(ranges.summary), 'evicted': removed}
        except sqlite3.Error as error:
            raise HTTPException(503, '本机起播缓存暂不可用，请稍后重试') from error


@app.post('/api/om-cache/startup/clear')
async def clear_startup(value: StartupClear):
    ranges = local_ranges()
    async with app.state.startup_control:
        probes = playback_probes()
        if probes:
            await probes.reset()
        worker = app.state.startup_backfill
        if value.target == 'spans' and worker:
            if worker.state in ('running', 'paused'):
                worker.action('stop')
            if worker.task:
                await asyncio.shield(asyncio.gather(worker.task, return_exceptions=True))
        try:
            await asyncio.to_thread(ranges.clear, value.target)
            await app.state.nova_router.aclear_cache()
            return await asyncio.to_thread(ranges.summary)
        except sqlite3.Error as error:
            raise HTTPException(503, '清理起播缓存失败，请稍后重试') from error


@app.get('/api/om-cache/entries')
@app.get('/api/strm/om-cache')
async def strm_om_cache(page: int = Query(1, ge=1, le=1_000_000),
                        tmdb_id: int | None = Query(None, ge=1, le=2_147_483_647),
                        sha1: str = Query('', max_length=80), name: str = Query('', max_length=256),
                        hash_type: int | None = Query(None, ge=2, le=3),
                        startup_only: bool = False):
    cache = app.state.strm.om
    if cache is None:
        return {'total': 0, 'hits': 0, 'items': [], 'page': 1, 'pages': 1, 'available': False}
    ranges = app.state.strm.playback_ranges
    filters = dict(tmdb_id=tmdb_id, sha1=sha1, name=name, hash_type=hash_type, startup_only=startup_only)
    if ranges:
        try:
            return await asyncio.to_thread(ranges.page, cache, page, **filters)
        except sqlite3.Error:
            log.warning('Startup statistics temporarily unavailable')
    return cache.page(page, **filters)


@app.get('/api/om-cache/lookup')
async def om_cache_lookup(hash_type: int = Query(..., ge=2, le=3),
                          sha1: str = Query(..., pattern=r'^[0-9a-fA-F]{40}$'),
                          size: int = Query(..., ge=1, le=2**63 - 1)):
    cache = app.state.om_cache
    if cache is None:
        raise HTTPException(503, 'OM 缓存库暂不可用')
    return {'resource': await cache.resolve(hash_type, sha1, size, track=False)}


_POSTER_SEM = asyncio.Semaphore(4)
_POSTER_MISS: dict[int, float] = {}


@app.get('/api/om-cache/random-posters')
async def om_cache_random_posters(count: int = Query(24, ge=4, le=96)):
    import random as _random
    items: list[dict] = []
    seen_keys: set[str] = set()
    cache = app.state.strm.om
    if cache is not None:
        try:
            refs = cache.random_poster_refs(limit=count)
        except Exception:
            refs = []
        for ref in refs:
            sha1 = ref.get('sha1') or ''
            tmdb_id = ref.get('tmdb_id')
            key = f't:{tmdb_id}' if tmdb_id else f's:{sha1}'
            if key in seen_keys:
                continue
            seen_keys.add(key)
            q = []
            if sha1:
                q.append(f'sha1={sha1}')
            if tmdb_id:
                q.append(f'tmdb_id={tmdb_id}')
            if q:
                items.append({
                    'url': f'/api/om-cache/poster?{"&".join(q)}',
                    'title': ref.get('title') or '',
                })
    if len(items) < count:
        thumb_dir = Path(os.environ.get('DATA_DIR', '/data')) / 'poster_thumbs'
        if thumb_dir.is_dir():
            files = [p.name for p in thumb_dir.iterdir() if p.is_file() and p.suffix.lower() in ('.jpg', '.jpeg', '.png')]
            _random.shuffle(files)
            for fname in files:
                if len(items) >= count:
                    break
                stem = fname.rsplit('.', 1)[0]
                parts = stem.split('_', 1)
                if len(parts) == 2 and parts[0] in ('movie', 'tv') and parts[1].isdigit():
                    tid = int(parts[1])
                    key = f't:{tid}'
                    if key in seen_keys:
                        continue
                    seen_keys.add(key)
                    items.append({
                        'url': f'/api/om-cache/poster?tmdb_id={tid}&media_type={parts[0]}',
                        'title': '',
                    })
    _random.shuffle(items)
    return {'items': items[:count], 'count': len(items[:count])}


@app.get('/api/om-cache/poster')
async def om_cache_poster(sha1: str = Query('', max_length=40),
                          tmdb_id: int | None = Query(None, ge=1, le=2_147_483_647),
                          media_type: str = Query('', max_length=16)):
    cache = app.state.strm.om
    if cache is None and tmdb_id is None:
        raise HTTPException(404, '海报暂未缓存')
    if cache is not None and (sha1 or tmdb_id is not None):
        found = cache.lookup_poster(sha1=sha1, tmdb_id=tmdb_id)
        if found:
            data, mime = found
            return Response(content=data, media_type=mime, headers={'Cache-Control': 'public, max-age=86400'})
    if tmdb_id is None:
        raise HTTPException(404, '海报暂未缓存')
    thumb_dir = Path(os.environ.get('DATA_DIR', '/data')) / 'poster_thumbs'
    kind_hint = 'tv' if media_type == 'tv' else 'movie'
    thumb_file = thumb_dir / f'{kind_hint}_{tmdb_id}.jpg'
    alt_file = thumb_dir / f'{"movie" if kind_hint == "tv" else "tv"}_{tmdb_id}.jpg'
    for candidate in (thumb_file, alt_file):
        if candidate.is_file():
            data = candidate.read_bytes()
            if data.startswith(b'\xff\xd8\xff') or data.startswith(b'\x89PNG\r\n\x1a\n'):
                mime = 'image/png' if data.startswith(b'\x89PNG\r\n\x1a\n') else 'image/jpeg'
                return Response(content=data, media_type=mime, headers={'Cache-Control': 'public, max-age=86400'})
    now = time.monotonic()
    if now - _POSTER_MISS.get(tmdb_id, 0) < 300:
        raise HTTPException(404, '海报暂未缓存')
    org = getattr(app.state, 'organizer', None)
    token = ''
    if org is not None:
        try:
            cfg = org.config()
            token = (cfg.get('tmdb_token') or '').strip()
        except Exception:
            token = ''
    if not token:
        raise HTTPException(404, '海报暂未缓存')
    async with _POSTER_SEM:
        if thumb_file.is_file():
            data = thumb_file.read_bytes()
            return Response(content=data, media_type='image/jpeg', headers={'Cache-Control': 'public, max-age=86400'})
        headers = {'Authorization': f'Bearer {token}'} if len(token) > 40 else {}
        params = {} if len(token) > 40 else {'api_key': token}
        kinds = ('tv', 'movie') if kind_hint == 'tv' else ('movie', 'tv')
        poster_path = None
        matched_kind = kind_hint
        try:
            async with httpx.AsyncClient(timeout=8.0, follow_redirects=True) as client:
                for k in kinds:
                    resp = await client.get(f'https://api.themoviedb.org/3/{k}/{tmdb_id}', headers=headers, params=params)
                    if resp.is_success:
                        p = (resp.json() or {}).get('poster_path')
                        if isinstance(p, str) and p.startswith('/'):
                            poster_path = p
                            matched_kind = k
                            break
                if poster_path:
                    img_resp = await client.get(f'https://image.tmdb.org/t/p/w185{poster_path}')
                    if img_resp.is_success and len(img_resp.content) > 256:
                        data = img_resp.content
                        if data.startswith(b'\xff\xd8\xff') or data.startswith(b'\x89PNG\r\n\x1a\n'):
                            thumb_dir.mkdir(parents=True, exist_ok=True)
                            (thumb_dir / f'{matched_kind}_{tmdb_id}.jpg').write_bytes(data)
                            mime = 'image/png' if data.startswith(b'\x89PNG\r\n\x1a\n') else 'image/jpeg'
                            return Response(content=data, media_type=mime, headers={'Cache-Control': 'public, max-age=86400'})
        except Exception:
            pass
        _POSTER_MISS[tmdb_id] = time.monotonic()
    raise HTTPException(404, '海报暂未缓存')


@app.post('/api/strm/preview')
async def strm_preview(plan_id: int = Query(..., ge=1),
                       preview_id: str | None = Query(None, pattern=r'^[0-9a-f]{24}$')):
    return await app.state.strm.preview(plan_id, preview_id)


@app.post('/api/strm/run')
async def strm_run(plan_id: int = Query(..., ge=1)):
    return {'id': app.state.strm.start(plan_id)}


@app.post('/api/strm/stop')
async def strm_stop(plan_id: int = Query(..., ge=1), run_id: int = Query(..., ge=1)):
    return {'stopping': app.state.strm.stop(plan_id, run_id)}


@app.delete('/api/strm/plans/{plan_id}')
async def strm_delete(plan_id: int):
    app.state.strm.delete(plan_id)
    await app.state.nova_router.arefresh_runtime()
    return {'ok': True}


@app.get('/api/organizer')
async def organizer_status(page: int = Query(1, ge=1, le=1_000_000), profile_id: int = Query(1, ge=1)):
    return app.state.organizer.status(page, profile_id)


@app.get('/api/organizer/recent')
async def organizer_recent(profile_id: int = Query(1, ge=1)):
    return {'items': app.state.organizer.recent_items(profile_id)}


@app.get('/api/organizer/live')
async def organizer_live():
    return app.state.organizer.live_status()


@app.get('/api/organizer/profiles')
async def organizer_profiles():
    return app.state.organizer.profile_overview()


@app.post('/api/organizer/profiles')
async def organizer_create(value: OrganizerProfileForm):
    profile_id = app.state.organizer.create(value.name or '', value.model_dump(exclude_unset=True), value.copy_from)
    await app.state.nova_cd2.arefresh_runtime()
    return {'id': profile_id}


@app.delete('/api/organizer/profiles/{profile_id}')
async def organizer_delete(profile_id: int):
    app.state.organizer.delete(profile_id)
    await app.state.nova_cd2.arefresh_runtime()
    return {'ok': True}


@app.post('/api/organizer/settings')
async def organizer_settings(value: OrganizerProfileForm, profile_id: int = Query(1, ge=1)):
    app.state.organizer.save(value.model_dump(exclude_unset=True), profile_id, value.name, require_version=True)
    await app.state.nova_cd2.arefresh_runtime()
    app.state.organizer_traffic.bump_version()
    await app.state.organizer_traffic.async_dataplane()
    return {'ok': True}


@app.post('/api/organizer/recognition')
async def organizer_recognition(value: OrganizerRecognition):
    receipt = app.state.organizer.save_recognition(value.model_dump(exclude_unset=True), require_version=True)
    return {'ok': True, **receipt}


@app.post('/api/organizer/rules/sync')
async def organizer_sync():
    await app.state.organizer.sync_rules()
    return {'ok': True}


@app.post('/api/organizer/rules/import')
async def organizer_import(value: OrganizerRuleFile):
    app.state.organizer.import_rules(value.text)
    return {'ok': True}


@app.post('/api/organizer/preview')
async def organizer_preview(profile_id: int = Query(1, ge=1)):
    return {'items': await app.state.organizer.scan(preview=True, profile_id=profile_id)}


@app.post('/api/organizer/run')
async def organizer_run(profile_id: int = Query(1, ge=1), fresh: bool = False):
    return {'run_id': app.state.organizer.start(profile_id, fresh=fresh)}


@app.post('/api/organizer/pause')
async def organizer_pause(profile_id: int = Query(1, ge=1)):
    app.state.organizer.stop(profile_id, pause=True)
    return {'ok': True}


@app.post('/api/organizer/stop')
async def organizer_stop(profile_id: int = Query(1, ge=1), queued_run_id: int | None = Query(None, ge=1)):
    app.state.organizer.stop(profile_id, queued_run_id=queued_run_id)
    return {'ok': True}


@app.get('/api/organizer/logs')
async def organizer_logs(profile_id: int = Query(1, ge=1), page: int = Query(1, ge=1, le=1_000_000),
                         run_id: int | None = Query(None, ge=1), events: int = Query(1, ge=1, le=1_000_000)):
    return app.state.organizer.logs(profile_id, page, run_id, events)


@app.get('/api/organizer/calls')
async def organizer_calls(provider: Literal['tmdb', 'ai'] | None = None, profile_id: int | None = Query(None, ge=1),
                          run_id: int | None = Query(None, ge=1), page: int = Query(1, ge=1, le=1_000_000)):
    return app.state.store.organizer_calls(provider, profile_id, run_id, page)


@app.get('/api/organizer/calls/{call_id}')
async def organizer_call_detail(call_id: int):
    return app.state.store.organizer_call_detail(call_id)


@app.get('/api/organizer/tmdb-calls')
async def organizer_tmdb_calls(profile_id: int = Query(1, ge=1), before: int | None = Query(None, ge=1)):
    return app.state.store.tmdb_calls(profile_id=profile_id, before=before)


@app.get('/api/organizer/memory')
async def organizer_memory(page: int = Query(1, ge=1, le=1_000_000), q: str = Query('', max_length=200)):
    return app.state.store.list_name_memory(page, q)


@app.get('/api/organizer/memory/tmdb')
async def organizer_memory_work(media_type: Literal['movie', 'tv'], tmdb_id: int = Query(ge=1, le=9_007_199_254_740_991)):
    try:
        return await app.state.organizer.name_memory_work(media_type, tmdb_id)
    except LookupError as error:
        raise HTTPException(502, str(error)) from None


async def save_organizer_memory(value, *, memory_id=None, expected_version=None):
    alias = value.raw_alias.strip()
    alias_key = memory_key(alias)
    if len(alias_key) < 2 or any(ord(char) < 32 or ord(char) == 127 for char in alias):
        raise ValueError('原始片名至少需要两个有效字符')
    if not usable_alias(alias_key):
        raise ValueError('分类目录或纯集号不能用作片名记忆')
    work = await organizer_memory_work(value.media_type, value.tmdb_id)
    async with app.state.organizer.operation_lock:
        return app.state.store.save_name_memory(alias_key, alias, work,
                                                memory_id=memory_id, expected_version=expected_version)


@app.post('/api/organizer/memory')
async def organizer_memory_add(value: OrganizerMemoryForm):
    return await save_organizer_memory(value)


@app.put('/api/organizer/memory/{memory_id}')
async def organizer_memory_edit(memory_id: int, value: OrganizerMemoryEdit):
    return await save_organizer_memory(value, memory_id=memory_id, expected_version=value.expected_version)


@app.delete('/api/organizer/memory/{memory_id}')
async def organizer_memory_delete(memory_id: int, expected_version: str = Query(min_length=1, max_length=32)):
    async with app.state.organizer.operation_lock:
        app.state.store.delete_name_memory(memory_id, expected_version)
    return {'ok': True}


@app.get('/api/organizer/traffic')
async def organizer_traffic_status():
    return await app.state.organizer_traffic.astatus()


@app.post('/api/organizer/traffic')
async def organizer_traffic_settings(value: TrafficSettings):
    await app.state.organizer_traffic.asave(value.model_dump(exclude_unset=True))
    return {'ok': True}


@app.get('/api/organizer/traffic/resources')
async def organizer_traffic_resources(page: int = Query(1, ge=1), q: str = Query('', max_length=200)):
    return app.state.organizer_traffic.resource_audit(app.state.link_cache, page=page, query=q)


@app.get('/api/organizer/plan')
async def organizer_plan(profile_id: int = Query(..., ge=1, le=2**63-1),
                         view: PlanView = 'groups', status: PlanStatus = 'all', action: PlanAction = 'all',
                         page: int = Query(1, ge=1, le=1_000_000), q: str = Query('', max_length=200),
                         directory: str = Query('', max_length=4096)):
    organizer = app.state.organizer
    async with organizer.plan_reader:
        run = organizer.active_run
        live = run.local_progress() if run and run.profile_id == profile_id else None
        try:
            return await asyncio.to_thread(plan_page, organizer.store.path, profile_id, live,
                                           view=view, status=status, action=action, page=page, q=q, directory=directory)
        except sqlite3.Error:
            raise HTTPException(503, '暂时无法读取本地计划，请稍后刷新') from None


@app.get('/api/organizer/review')
async def organizer_review(profile_id: int = Query(1, ge=1, le=2**63-1), page: int = Query(1, ge=1, le=1_000_000),
                           q: str = Query('', max_length=200), view: Literal['all', 'pending', 'receipts', 'history'] = 'all',
                           job_id: int | None = Query(None, ge=1, le=2**63-1)):
    return app.state.organizer.review_records(profile_id, page, q, view, job_id)


class OrganizerReviewBatchRetry(BaseModel):
    q: str = Field(default='', max_length=200)


class OrganizerReviewBatchAction(BaseModel):
    action: Literal['reprocess', 'remove']
    job_ids: list[int] = Field(min_length=1, max_length=200)


class OrganizerDiscardBatch(BaseModel):
    expected: dict[int, float] = Field(min_length=1, max_length=50)
    source: str = Field(max_length=4096)
    retired: str = Field(max_length=4096)
    native_recycle: bool


@app.post('/api/organizer/review/discard-preview')
async def organizer_discard_preview(value: OrganizerReviewBatchRetry, profile_id: int = Query(1, ge=1)):
    return app.state.organizer.discard_preview(profile_id, value.q)


@app.post('/api/organizer/review/discard-batch')
async def organizer_discard_batch(value: OrganizerDiscardBatch, profile_id: int = Query(1, ge=1)):
    return await app.state.organizer.batch_review_action(profile_id, 'remove', value.expected, snapshot=value)


@app.post('/api/organizer/review/retry-all')
async def organizer_review_retry_all(value: OrganizerReviewBatchRetry, profile_id: int = Query(1, ge=1)):
    return app.state.organizer.retry_review_batch(profile_id, value.q)


@app.post('/api/organizer/review/batch-action')
async def organizer_review_batch_action(value: OrganizerReviewBatchAction, profile_id: int = Query(1, ge=1)):
    return await app.state.organizer.batch_review_action(profile_id, value.action, value.job_ids)


@app.post('/api/organizer/review/{job_id}')
async def organizer_review_action(job_id: int, value: OrganizerReviewAction, profile_id: int = Query(1, ge=1)):
    return await app.state.organizer.queue_review_action(job_id, profile_id, value.action, value.expected_updated)


@app.post('/api/organizer/{job_id}/retry')
async def organizer_retry(job_id: int, profile_id: int = Query(1, ge=1)):
    app.state.organizer.retry(job_id, profile_id)
    return {'ok': True}


@app.post('/api/media/cache/clear')
async def clear_media_cache():
    try:
        cache = link_cache()
        if app.state.nova_cd2.playback:
            app.state.nova_cd2.playback.cancel_prefetch()
        await app.state.nova_router.aclear_cache()
        return {'cleared': await asyncio.to_thread(cache.clear)}
    except sqlite3.Error:
        raise HTTPException(503, '直链缓存暂不可用') from None


class ShareLimit(BaseModel):
    gb: int = Field(ge=1, strict=True)


@app.post('/api/shares/limit')
async def share_limit(value: ShareLimit):
    app.state.store.set('share_size_limit_gb', value.gb)
    return {'ok': True}


@app.post('/api/shares/daily-limit')
async def daily_share_limit(value: ShareLimit):
    if value.gb > (2**63 - 1) // BYTES_PER_GB:
        raise HTTPException(422, '每日转存上限超出支持范围')
    app.state.store.set_daily_transfer_limit(value.gb)
    return {'ok': True}


class CleanupSettings(BaseModel):
    enabled: bool


class CleanupDelay(BaseModel):
    minutes: int = Field(ge=5, le=600, strict=True)


class CleanupInterval(BaseModel):
    seconds: int = Field(ge=5, le=600, strict=True)


@app.post('/api/cleanup/interval')
async def cleanup_interval(value: CleanupInterval):
    app.state.store.set('cleanup_interval_seconds', value.seconds)
    return {'ok': True}


@app.post('/api/cleanup/delay')
async def cleanup_delay(value: CleanupDelay):
    app.state.store.set('cleanup_minutes', value.minutes)
    return {'ok': True}


@app.get('/api/clear/targets')
async def clear_targets():
    return app.state.directory_clear.targets()


class ClearTarget(BaseModel):
    id: str = Field(min_length=1, max_length=200)


@app.post('/api/clear/preview')
async def clear_preview(value: ClearTarget):
    return await app.state.directory_clear.preview(value.id)


@app.post('/api/clear/{token}/confirm')
async def clear_confirm(token: str):
    app.state.directory_clear.confirm(token)
    return {'ok': True}


@app.post('/api/cleanup/settings')
async def cleanup_settings(value: CleanupSettings):
    app.state.store.set('auto_cleanup', value.enabled)
    return {'ok': True}


@app.get('/api/cleanup/history')
async def cleanup_history(page: int = Query(1, ge=1)):
    return await history_preview(app.state.store, app.state.cloud, page)


class HistoryTarget(BaseModel):
    file_id: str = Field(min_length=1, max_length=200)
    name: str = Field(min_length=1, max_length=2048)


@app.get('/api/cleanup/history/{job_id}')
async def cleanup_history_status(job_id: int):
    rows = app.state.store.rows(
        'SELECT id,cleanup_enabled,cleanup_folder,cleanup_name,cleanup_state FROM jobs WHERE id=?', (job_id,)
    )
    if not rows:
        raise HTTPException(404, '记录不存在')
    return rows[0]


@app.post('/api/cleanup/history/{job_id}')
async def cleanup_history_target(job_id: int, value: HistoryTarget):
    await queue_history(app.state.store, app.state.cloud, job_id, value.file_id, value.name)
    return {'ok': True}


class DuplicateDeleteItem(BaseModel):
    plan_id: int = Field(ge=1)
    source: str = Field(min_length=1, max_length=4096)


class DuplicateDeleteRequest(BaseModel):
    items: list[DuplicateDeleteItem] = Field(min_length=1, max_length=1000)


class DuplicateCleanRecommendedRequest(BaseModel):
    scope: Literal['all', 'same_dir', 'cross_dir'] = 'all'
    q: str = Field('', max_length=256)
    limit: int = Field(500, ge=1, le=1000)


@app.get('/api/cleanup/duplicates')
async def cleanup_duplicates(
    page: int = Query(1, ge=1, le=100_000),
    page_size: int = Query(20, ge=5, le=200),
    q: str = Query('', max_length=256),
    scope: Literal['all', 'same_dir', 'cross_dir'] = 'all',
):
    return scan_duplicates(app.state.store, page=page, page_size=page_size, q=q, scope=scope)


@app.post('/api/cleanup/duplicates/delete')
async def cleanup_duplicates_delete(value: DuplicateDeleteRequest):
    return await delete_duplicates(
        app.state.store,
        app.state.cloud,
        app.state.strm,
        [item.model_dump() for item in value.items],
    )


@app.post('/api/cleanup/duplicates/clean-recommended')
async def cleanup_duplicates_clean_recommended(value: DuplicateCleanRecommendedRequest):
    return await clean_recommended_duplicates(
        app.state.store,
        app.state.cloud,
        app.state.strm,
        scope=value.scope,
        q=value.q,
        limit=value.limit,
    )


@app.post('/api/telegram/config')
async def telegram_config(value: Credentials):
    tg = app.state.tg
    if tg.state == 'connected' or tg.state in ('scan_qr', 'password_required'):
        raise HTTPException(409, '已登录或正在登录，请先退出账号再修改应用凭据')
    async with tg.lock:
        await tg.close()
        tg.client = None
        app.state.store.set('telegram', value.model_dump())
    return {'ok': True}


@app.post('/api/telegram/qr')
async def telegram_qr():
    try:
        await app.state.tg.start_qr()
    except (ValueError, CloudError):
        raise
    except Exception:
        raise HTTPException(400, 'Telegram 登录请求失败，请核对应用凭据与网络') from None
    return {'ok': True}


class Password(BaseModel):
    password: str = Field(min_length=1, max_length=256)


@app.post('/api/telegram/password')
async def telegram_password(value: Password):
    await app.state.tg.password(value.password)
    return {'ok': True}


@app.post('/api/telegram/logout')
async def telegram_logout():
    tg = app.state.tg
    async with tg.lock:
        tg.ready_at = None
        await tg.close()
        # Reconnect only to revoke this project's Telegram session, not other devices.
        if tg.client:
            await tg.client.connect()
            await tg.client.log_out()
        tg.client = None
        tg.ready_at = None
        tg.state = 'login_required'
        app.state.store.execute('UPDATE sources SET enabled=0')
    return {'ok': True}


async def poll_cloud(device, expires, interval):
    me = asyncio.current_task()
    try:
        deadline = time.time() + expires
        while time.time() < deadline:
            await asyncio.sleep(interval)
            if app.state.cloud_login_task is not me:
                return
            try:
                result = await app.state.cloud.poll_qr(device)
            except httpx.HTTPError:
                continue
            if app.state.cloud_login_task is not me:
                return
            if result == 'authorized':
                app.state.cloud_qr = {'state': 'authorized'}
                return
            if result == 'slow_down':
                interval += 5
        if app.state.cloud_login_task is me:
            app.state.cloud_qr = {'state': 'expired'}
    except CloudError as error:
        if app.state.cloud_login_task is me:
            app.state.cloud_qr = {'state': 'failed', 'error': str(error)}
    except Exception:
        if app.state.cloud_login_task is me:
            app.state.cloud_qr = {'state': 'failed', 'error': '扫码登录异常，请重新生成二维码'}


@app.post('/api/cloud/qr')
async def cloud_qr():
    lock = getattr(app.state, 'cloud_qr_lock', None)
    if lock is None:
        lock = asyncio.Lock()
        app.state.cloud_qr_lock = lock
    async with lock:
        previous = app.state.cloud_login_task
        if previous:
            previous.cancel()
            await asyncio.gather(previous, return_exceptions=True)
        data = await app.state.cloud.qr()
        if not data.get('verification_uri_complete') or not data.get('device_code'):
            raise CloudError('二维码返回格式异常')
        app.state.cloud_qr = {'state': 'scan_qr', 'qr': qr_image(data['verification_uri_complete'])}
        app.state.cloud_login_task = asyncio.create_task(poll_cloud(data['device_code'], min(int(data.get('expires_in', 300)), 900), max(int(data.get('interval', 5)), 2)))
        return {'ok': True}


@app.get('/api/folders')
async def folders(parent: str = ''):
    return await app.state.cloud.folders(parent)


class Target(BaseModel):
    id: str = Field(max_length=200)
    name: str = Field(min_length=1, max_length=2048)


@app.post('/api/target')
async def target(value: Target):
    app.state.store.set('target', value.model_dump())
    return {'ok': True}


@app.post('/api/sources/refresh')
async def refresh_sources():
    try:
        await app.state.tg.dialogs()
    except ValueError:
        raise
    except Exception:
        raise HTTPException(400, '获取聊天列表失败，请稍后重试') from None
    return {'ok': True}


@app.get('/api/sources')
async def sources():
    return app.state.store.rows('SELECT * FROM sources ORDER BY enabled DESC,title')


class SourceUpdate(BaseModel):
    enabled: bool
    target: Target | None = None


class SourceSelection(SourceUpdate):
    id: int


class SourceBatch(BaseModel):
    sources: list[SourceSelection] = Field(max_length=10000)


@app.post('/api/sources/save')
async def save_sources(value: SourceBatch):
    app.state.store.save_sources([source.model_dump() for source in value.sources])
    return {'ok': True}


@app.post('/api/sources/{source_id}')
async def source(source_id: int, value: SourceUpdate):
    store = app.state.store
    rows = store.rows('SELECT * FROM sources WHERE id=?', (source_id,))
    if not rows:
        raise HTTPException(404, '来源不存在')
    enabled_at = int(time.time()) if value.enabled and not rows[0]['enabled'] else rows[0]['enabled_at']
    store.execute('UPDATE sources SET enabled=?,target_id=?,target_name=?,enabled_at=? WHERE id=?',
                  (value.enabled, value.target.id if value.target else None, value.target.name if value.target else None, enabled_at, source_id))
    return {'ok': True}


class ManualShare(BaseModel):
    text: str = Field(min_length=1, max_length=4096)


@app.post('/api/jobs/manual')
async def manual_share(value: ManualShare):
    links = extract(value.text)
    if len(links) != 1:
        raise HTTPException(400, '请输入一个有效的光鸭云盘分享链接，可附提取码；不支持中转站链接')
    store = app.state.store
    job_id = store.enqueue(links[0], {'id': 0, 'target_id': None, 'target_name': None}, 0)
    if job_id is None:
        job = store.rows('SELECT id,status FROM jobs WHERE share_id=?', (links[0]['share_id'],))[0]
        return {'created': False, 'job_id': job['id'], 'status': job['status']}
    return {'created': True, 'job_id': job_id, 'status': 'queued'}


@app.get('/api/jobs')
async def jobs(before: int = 0):
    items = app.state.store.rows('''SELECT j.*,CASE WHEN j.source_id=0 THEN '手动提交' ELSE s.title END source_title
      FROM jobs j LEFT JOIN sources s ON s.id=j.source_id
      WHERE (?=0 OR j.id<?) ORDER BY j.id DESC LIMIT 100''', (before, before))
    for item in items:
        item.pop('cleanup_manifest', None)
        item.pop('cleanup_plan', None)
        item.pop('transfer_owner', None)
        item.pop('last_retry_version', None)
    return items


@app.get('/api/job-pages')
async def job_pages(page: int = Query(1, ge=1), page_size: int = Query(20),
                    max_id: int | None = Query(None, ge=0), status_filter: str = 'all'):
    if page_size not in (10, 20, 50, 100):
        raise HTTPException(422, '每页数量只支持 10、20、50、100')
    store = app.state.store
    filters = {'all': (), 'queued': ('queued',), 'attention': ('failed', 'uncertain'), 'discarded': ('discarded',),
               'cleanup': ('success',)}
    if status_filter not in filters:
        raise HTTPException(422, '不支持的记录筛选条件')
    statuses = filters[status_filter]
    condition = ' AND j.status IN (' + ','.join('?' for _ in statuses) + ')' if statuses else ''
    if status_filter == 'cleanup':
        condition += " AND j.cleanup_enabled=1 AND j.cleanup_state IN ('pending','deleting','submitted')"
    if max_id is None:
        max_id = store.rows('SELECT COALESCE(MAX(id),0) n FROM jobs')[0]['n']
    total = store.rows('SELECT COUNT(*) n FROM jobs j WHERE j.id<=?' + condition, (max_id, *statuses))[0]['n']
    pages = max(1, (total + page_size - 1) // page_size)
    page = min(page, pages)
    items = store.rows('''SELECT j.*,CASE WHEN j.source_id=0 THEN '手动提交' ELSE s.title END source_title
      FROM jobs j LEFT JOIN sources s ON s.id=j.source_id
      WHERE j.id<=?''' + condition + ' ORDER BY j.id DESC LIMIT ? OFFSET ?', (max_id, *statuses, page_size, (page - 1) * page_size))
    for item in items:
        item.pop('cleanup_manifest', None)
        item.pop('cleanup_plan', None)
        item.pop('transfer_owner', None)
        item.pop('last_retry_version', None)
    return {'items': items, 'page': page, 'page_size': page_size, 'pages': pages, 'total': total, 'max_id': max_id,
            'status_filter': status_filter,
            'duplicates': store.rows("""SELECT d.job_id,d.created,j.status,d.source_id=0 AS manual,
                COALESCE(NULLIF(d.title,''),NULLIF(j.resource_name,''),j.share_id) title,
                CASE WHEN d.source_id=0 THEN '手动提交' ELSE s.title END source_title
                FROM duplicate_shares d JOIN jobs j ON j.id=d.job_id
                LEFT JOIN sources s ON s.id=d.source_id ORDER BY d.id DESC LIMIT 20""")}


@app.post('/api/jobs/{job_id}/title')
async def fill_title(job_id: int):
    store = app.state.store
    rows = store.rows('SELECT * FROM jobs WHERE id=?', (job_id,))
    if not rows:
        raise HTTPException(404, '记录不存在')
    job = rows[0]
    if job['status'] == 'discarded':
        raise HTTPException(409, '已丢弃的任务不再读取分享')
    if not job['resource_name']:
        _, _, title = await app.state.cloud.prepare(job['share_id'], job['code'])
        if not title:
            raise HTTPException(400, '分享没有可用的资源名称')
        store.update_job(job_id, resource_name=title)
    return {'ok': True}


class Retry(BaseModel):
    code: str = Field(default='', max_length=32)
    confirm_uncertain: bool = False


class JobBatch(BaseModel):
    ids: list[Annotated[int, Field(strict=True, ge=1)]] = Field(min_length=1, max_length=100000)


class BulkRetry(JobBatch):
    confirm_uncertain: bool = Field(default=False, strict=True)


@app.get('/api/jobs/retry-preview')
@app.get('/api/jobs/discard-preview')
async def job_action_preview(response: Response):
    jobs = app.state.store.actionable_jobs(versioned=True)
    response.headers['ETag'] = app.state.store.retry_tag(jobs)
    return {'ids': [job['id'] for job in jobs], 'count': len(jobs),
            'uncertain': sum(job['status'] == 'uncertain' for job in jobs)}


@app.post('/api/jobs/discard-batch')
async def discard_batch(value: JobBatch):
    count = app.state.store.discard_jobs(value.ids)
    return {'discarded': count, 'skipped': len(set(value.ids)) - count}


@app.post('/api/jobs/retry-batch')
async def retry_batch(value: BulkRetry, request: Request):
    try:
        count = app.state.store.retry_jobs(value.ids, value.confirm_uncertain, expected=request.headers.get('if-match'))
    except ValueError as error:
        raise HTTPException(409, str(error)) from None
    return {'retried': count, 'skipped': len(set(value.ids)) - count}


@app.post('/api/jobs/{job_id}/discard')
async def discard(job_id: int):
    store = app.state.store
    rows = store.rows('SELECT * FROM jobs WHERE id=?', (job_id,))
    if not rows:
        raise HTTPException(404, '记录不存在')
    job = rows[0]
    if job['status'] == 'discarded':
        return {'ok': True}
    # Preserve share_id and all receipts: discarded links stay globally deduplicated.
    if not store.discard_jobs([job_id]):
        raise HTTPException(409, '只可丢弃失败或待核对且没有进行中清理操作的任务')
    return {'ok': True}


@app.post('/api/jobs/{job_id}/retry')
async def retry(job_id: int, value: Retry, request: Request):
    try:
        count = app.state.store.retry_jobs([job_id], value.confirm_uncertain, value.code,
                                           expected=request.headers.get('if-match'))
    except ValueError as error:
        raise HTTPException(409, str(error)) from None
    if not count:
        raise HTTPException(409, '只可重试失败或待核对且没有进行中清理操作的任务')
    return {'ok': True}
