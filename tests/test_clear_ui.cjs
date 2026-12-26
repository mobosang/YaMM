const { test } = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');

const ROOT = path.resolve(__dirname, '..');
const STATIC_DIR = path.join(ROOT, 'app', 'static');
const SRC_DIR = path.join(ROOT, 'frontend', 'src');

function readSrc(rel) {
  return fs.readFileSync(path.join(SRC_DIR, rel), 'utf8');
}

test('Guangya simultaneous copies are opt-in and identifiable in the playback timeline', () => {
  const settings = readSrc('pages/MediaPage.tsx');
  assert.match(settings, /guangya_simulcast: false/);
  assert.match(settings, /guangya_simulcast: r\.guangya_simulcast === true/);
  assert.match(settings, /checked=\{routerForm\.guangya_simulcast\}/);
  assert.match(settings, /需手动核对/);
  const trace = readSrc('components/PlaybackTrace.tsx');
  assert.match(trace, /同播副本/);
  assert.match(trace, /e\.client\.slice/);
  assert.match(trace, /e\.variant\.slice/);
});

test('timeline recovers a reset canvas transform without a resize or bitmap reallocation', () => {
  const { prepareTimelineFrame } = require('../frontend/src/lib/timeline-canvas.ts');
  const ctx = {
    canvas: Object.freeze({ width: 3024, height: 1824 }),
    setTransform(...matrix) { this.matrix = matrix; },
  };
  assert.equal(prepareTimelineFrame(ctx, 1512, 912, 2), true);
  ctx.matrix = [1, 0, 0, 1, 0, 0]; // Simulate a restored 2D context on a high-DPI screen.
  assert.equal(prepareTimelineFrame(ctx, 1512, 912, 2), true);
  assert.deepEqual(ctx.matrix, [2, 0, 0, 2, 0, 0]);
  assert.match(readSrc('components/SacredTimelineStage.tsx'),
    /const render = \(now: number\) => \{[\s\S]*?prepareTimelineFrame\(ctx, w, h, window\.devicePixelRatio\)[\s\S]*?drawStrands\("back"\)/);
});

test('timeline skips unavailable frames and aligns fractional pixel ratios on return', () => {
  const ctx = {
    canvas: { width: 1281, height: 807 },
    isContextLost() { return this.lost; },
    setTransform(...matrix) { this.matrix = matrix; },
  };
  const { prepareTimelineFrame } = require('../frontend/src/lib/timeline-canvas.ts');
  ctx.lost = true;
  assert.equal(prepareTimelineFrame(ctx, 1281, 807, 2), false);
  ctx.lost = false;
  assert.equal(prepareTimelineFrame(ctx, 0, 0, 2), false);
  assert.equal(ctx.matrix, undefined);
  assert.deepEqual(ctx.canvas, { width: 1281, height: 807 });
  assert.equal(prepareTimelineFrame(ctx, 1281, 807, 1.25), true);
  assert.deepEqual(ctx.canvas, { width: 1601, height: 1009 });
  assert.deepEqual(ctx.matrix, [1601 / 1281, 0, 0, 1009 / 807, 0, 0]);
  assert.equal(prepareTimelineFrame(ctx, 1281, 807, 3), true);
  assert.deepEqual(ctx.canvas, { width: 2562, height: 1614 });
});

test('archive recheck fetches fresh results and reports completion even for zero matches', () => {
  const src = readSrc('components/ArchiveDedup.tsx');
  assert.match(src, /onClick=\{\(\) => void load\(page, scope, query, pageSize, true\)/);
  assert.match(src, /cleanup\/duplicates\?[^\n]+cache: "no-store"/);
  assert.match(src, /if \(manual\) \{\s*setSelected\(\{\}\)\s*toast\.success/);
  assert.match(src, /role="status"[\s\S]*checkedAt[\s\S]*检测完成/);
  assert.match(src, /indexed_files === 0/);
});

test('production build emits index.html and CSP-safe static assets', () => {
  const html = fs.readFileSync(path.join(STATIC_DIR, 'index.html'), 'utf8');
  const jsMatch = html.match(/src="(\/static\/assets\/[^"]+\.js)"/);
  const cssMatch = html.match(/href="(\/static\/assets\/[^"]+\.css)"/);
  assert.ok(jsMatch, 'built index.html must reference /static/assets/*.js');
  assert.ok(cssMatch, 'built index.html must reference /static/assets/*.css');
  const jsPath = path.join(STATIC_DIR, jsMatch[1].replace(/^\/static\//, ''));
  const cssPath = path.join(STATIC_DIR, cssMatch[1].replace(/^\/static\//, ''));
  assert.ok(fs.existsSync(jsPath), 'built JS bundle must exist');
  assert.ok(fs.existsSync(cssPath), 'built CSS bundle must exist');
  assert.equal(/<style[\s>]/i.test(html), false, 'index.html must not contain inline <style> under CSP');
});

test('api helper attaches X-Sbtg-Client: web header on all requests', () => {
  const apiSrc = readSrc('lib/api.ts');
  assert.match(apiSrc, /["']X-Sbtg-Client["']\s*:\s*["']web["']/);
});

test('UI uses CSP-safe custom Toaster instead of runtime style-injecting sonner', () => {
  const appSrc = readSrc('App.tsx');
  const toasterSrc = readSrc('components/ui/toaster.tsx');
  assert.doesNotMatch(appSrc, /from\s+["']sonner["']/);
  assert.match(appSrc, /from\s+["']@\/components\/ui\/toaster["']/);
  assert.match(toasterSrc, /role="status"/);
});

test('Sheet sets inert and invisible when closed to prevent offscreen Tab focus', () => {
  const sheetSrc = readSrc('components/ui/sheet.tsx');
  assert.match(sheetSrc, /\.inert\s*=\s*!open/);
  assert.match(sheetSrc, /invisible/);
});

test('FolderPickerDialog queries parent and supports array response from /api/folders', () => {
  const pickerSrc = readSrc('components/FolderPickerDialog.tsx');
  assert.match(pickerSrc, /\/api\/folders\?parent=/);
  assert.match(pickerSrc, /Array\.isArray\(data\)/);
});

test('OverviewPage requests valid page_size=10 and handles active transfer statuses', () => {
  const src = readSrc('pages/OverviewPage.tsx');
  assert.match(src, /\/api\/job-pages\?status_filter=all&page=1&page_size=10/);
  assert.match(src, /preparing/);
  assert.match(src, /submitting/);
  assert.match(src, /submitted/);
});

test('JobsPage uses status_filter, pages, race guard, and exact retry/discard payloads', () => {
  const src = readSrc('pages/JobsPage.tsx');
  assert.match(src, /status_filter=/);
  assert.match(src, /data\.pages/);
  assert.match(src, /reqSeqRef/);
  assert.match(src, /ids:\s*preview\.ids/);
  assert.match(src, /confirm_uncertain/);
});

test('SourcesPage handles array /api/sources, preserves target, and checks manual share created flag', () => {
  const src = readSrc('pages/SourcesPage.tsx');
  assert.match(src, /Array\.isArray\(res\)/);
  assert.match(src, /target:\s*s\.target_id/);
  assert.match(src, /res\.created/);
  assert.match(src, /dirtyShare/);
});

test('CleanupPage guards stale previews, requires explicit candidate selection, and reads resource_name', () => {
  const src = readSrc('pages/CleanupPage.tsx');
  assert.match(src, /\/api\/clear\/targets/);
  assert.match(src, /JSON\.stringify\(\{\s*id:\s*targetAtStart\s*\}\)/);
  assert.match(src, /previewSeqRef/);
  assert.match(src, /clearPreview\.targetId\s*!==\s*selectedTarget/);
  assert.match(src, /selectedCandidates/);
  assert.match(src, /progress\.last\?\.resource_name/);
  assert.match(src, /file_id:\s*String\(chosen\.id\)/);
  assert.match(src, /window\.confirm/);
});

test('OrganizerPage reads settings, live.running object, minutes, and exposes shared TMDB recognition', () => {
  const src = readSrc('pages/OrganizerPage.tsx');
  assert.match(src, /org\.settings/);
  assert.match(src, /loadedProfileId\s*!==\s*profileId/);
  assert.match(src, /profileActivity\(live, profileId\)/);
  assert.match(readSrc('lib/organizer.ts'), /liveRunning\?\.profile_id\s*===\s*profileId/);
  assert.match(src, /minutes:\s*Number\(form\.minutes\)/);
  assert.match(src, /\/api\/organizer\/recognition/);
  assert.match(src, /data\.items/);
  assert.match(src, /logRes\.events/);
});

test('Native Guangya is opt-in and exposes archive handoff and safe recycle semantics', () => {
  const src = readSrc('pages/OrganizerPage.tsx');
  const strm = readSrc('pages/StrmPage.tsx');
  assert.match(src, /guangya_native: false/);
  assert.match(src, /guangya_native: form\.guangya_native/);
  assert.match(src, /push_trigger: !form\.guangya_native && form\.push_trigger/);
  assert.match(src, /洗版时还要核对保留版本/);
  assert.match(src, /列目录、查任务各限 5 次/);
  assert.match(readSrc('components/OrganizerProfiles.tsx'), /guangya_native: builtin && native/);
  assert.match(strm, /linked\?\.guangya_native/);
  assert.match(strm, /监听整理入库/);
});

test('Organizer shows independent native rates, peaks and wait time', () => {
  const src = readSrc('pages/OrganizerPage.tsx');
  assert.doesNotMatch(src, /光鸭共享 5 QPS|与 CD2 共享总额度/);
  assert.match(src, /!progress\.failed && pipeline\?\.native_rates/);
  assert.match(src, /<DetailSources pipeline=\{pipeline\}/);
  for (const field of ['source_totals', 'sources', 'detail_sources', 'ordinary_tv_details', 'landing_restamped']) {
    assert.ok(src.includes(field));
  }
  for (const metric of ['qps', 'limit', 'target', 'peak', 'calls', 'endpoint_ms', 'retry_in']) {
    assert.ok(src.includes('rate.' + metric));
  }
  for (const [api, label] of Object.entries({
    get_file_list: '列目录', get_task_status: '查任务状态', get_file_detail: '查详情',
    create_dir: '建目录', move_file: '移动', rename: '改名', get_res_download_url: '取链',
  })) assert.ok(src.includes(`["${api}", "${label}"]`));
});

test('Organizer exposes independent event, entry polling and full-scan controls and shows their status', () => {
  const src = readSrc('pages/OrganizerPage.tsx');
  const form = readSrc('components/OrganizerTriggerSettings.tsx');
  const cards = readSrc('components/OrganizerProfiles.tsx');
  const status = readSrc('lib/organizer.ts');
  for (const field of ['transfer_trigger', 'push_trigger', 'poll_trigger', 'poll_seconds',
                       'merge_seconds', 'merge_max_seconds', 'full_scan', 'minutes']) {
    assert.ok(form.includes(field) && src.includes('form.' + field));
  }
  assert.match(form, /poll_trigger: false/);
  assert.match(form, /merge_seconds: 15/);
  assert.match(form, /merge_max_seconds: 60/);
  assert.match(form, /minutes: 60/);
  assert.match(src, /triggerError\(form\)/);
  assert.match(cards, /下次全量补扫/);
  assert.match(cards, /triggerStatus\(profile\)/);
  assert.match(status, /profile\.change_count/);
  assert.match(status, /profile\.push_state/);
  assert.match(status, /profile\.trigger_label/);
});

test('Organizer opens the profile grid first and keeps detail and review routes scoped', () => {
  const src = readSrc('pages/OrganizerPage.tsx');
  const cards = readSrc('components/OrganizerProfiles.tsx');
  assert.match(readSrc('App.tsx'), /<OrganizerPage route=\{route\}/);
  assert.match(src, /return <OrganizerProfiles \/>/);
  assert.match(src, /<OrganizerDetail key=\{profileId\}/);
  assert.match(src, /org\.profile\?\.id !== targetProfileId/);
  assert.match(src, /<OrganizerReviewRecords key=\{route\} profileId=\{profileId\} view=\{view\}/);
  assert.doesNotMatch(src, /setProfileId|data\.profiles\.map/);
  assert.match(cards, /\/api\/organizer\/profiles/);
  assert.match(cards, /profileActivity\(data\.live, profile\.id\)/);
  assert.match(cards, /nextScan\(profile, activity\)/);
  assert.match(cards, /profile\.pending_count/);
  assert.match(cards, /profile\.receipt_count/);
  assert.match(cards, /params\.set\("queued_run_id", String\(queued\.run_id\)\)/);
  assert.match(cards, /submit\("pause"\)/);
  assert.match(cards, /checkpoint \? "继续整理" : "立即整理"/);
});

test('New and existing organizer profiles expose the same strategy and retain the pipeline default', () => {
  const cards = readSrc('components/OrganizerProfiles.tsx');
  const page = readSrc('pages/OrganizerPage.tsx');
  assert.match(cards, /type="radio" name=\{name\} value=\{strategy\}/);
  assert.match(cards, /organizer_strategy: external \? "pipeline" : strategy/);
  assert.match(cards, /organizerStrategies\[profile\.organizer_strategy \?\? "pipeline"\]/);
  assert.match(page, /organizer_strategy: s\.organizer_strategy \?\? "pipeline"/);
  assert.match(page, /organizer_strategy: form\.organizer_strategy/);
  assert.match(page, /locked=\{isRunning \|\| !!checkpoint \|\| \(data\.profile\?\.receipt_count \?\? 0\) > 0\}/);
  for (const counter of ['local_series', 'local_deferred', 'local_replanned', 'local_held']) {
    assert.ok(page.includes('index.' + counter), counter);
  }
  const html = fs.readFileSync(path.join(STATIC_DIR, 'index.html'), 'utf8');
  const bundle = fs.readFileSync(path.join(STATIC_DIR, html.match(/src="\/static\/([^"]+\.js)"/)[1]), 'utf8');
  for (const term of ['流水线模式', '大包本地索引模式', 'organizer_strategy', 'local_index']) {
    assert.ok(bundle.includes(term), term);
  }
});

test('Local plan exposes scoped read-only groups, live stats, errors and exact review links', () => {
  const plan = readSrc('components/OrganizerPlan.tsx');
  const page = readSrc('pages/OrganizerPage.tsx');
  const cards = readSrc('components/OrganizerProfiles.tsx');
  for (const src of [cards, page]) {
    assert.match(src, /organizer_strategy === "local_index"[\s\S]*\/plan/);
  }
  assert.match(page, /<OrganizerPlan key=\{route\} profileId=\{profileId\}/);
  assert.match(plan, /api\/organizer\/plan\?/);
  assert.match(plan, /directory: item.directory, action: item.action, status: item.status/);
  assert.match(plan, /controller\.abort\(\)/);
  assert.match(plan, /controller\.signal\.aborted/);
  assert.match(plan, /\/review\/\$\{tab\}\/\$\{row.id\}/);
  assert.doesNotMatch(plan, /method:|dangerouslySetInnerHTML|\/retry|\/discard/);
  for (const key of ['local_receipt_files', 'per_hundred', 'move_fill', 'retry_at', 'retry_count', 'depends_on_id',
                     'attempt', '仅看异常', '已隔离', '上次读取的结果']) assert.ok(plan.includes(key), key);
});

test('Local progress distinguishes read-only observations, cooldown and write admission', () => {
  const plan = readSrc('components/OrganizerPlan.tsx');
  for (const src of [plan, readSrc('pages/OrganizerPage.tsx')]) {
    for (const key of ['index.ready', 'index.identity_pending', 'index.previewed', 'index.preview_reused',
                       'index.cooling_directories', '只读预整理', '等待 CD2 身份核验']) assert.ok(src.includes(key), key);
  }
  for (const key of ['directories.child', 'directories.identity', 'directories.incomplete', '不会触发移动或删除']) {
    assert.ok(plan.includes(key), key);
  }
});

test('Plan polling recovers from transient failures and stops on completion, cleanup or permanent errors', async () => {
  // Exercise the hook with a deterministic clock and no DOM, React or network dependencies.
  const src = readSrc('components/OrganizerPlan.tsx');
  const hook = src.slice(src.indexOf('function usePlan('), src.indexOf('function RunStats('));
  const { stripTypeScriptTypes } = require('node:module');
  let effect, timer, error = 'old filter error';
  const replies = [];
  const usePlan = require('node:vm').runInNewContext(stripTypeScriptTypes(hook) + '\nusePlan', {
    URLSearchParams, AbortController,
    React: {
      useReducer: () => [0, () => {}],
      useState: initial => [initial, value => { if (initial === '') error = value; }],
      useEffect: fn => { effect = fn; },
    },
    document: { hidden: false, addEventListener() {}, removeEventListener() {} },
    window: {
      setTimeout: (fn, ms) => { assert.equal(timer, undefined); timer = { fn, ms }; return 1; },
      clearTimeout: () => { timer = undefined; },
    },
    api: async () => {
      const reply = replies.shift();
      if (reply instanceof Error) throw reply;
      return { run: { state: reply } };
    },
  });
  const tick = () => new Promise(resolve => setImmediate(resolve));
  async function advance(ms) {
    assert.equal(timer?.ms, ms);
    const { fn } = timer;
    timer = undefined;
    fn();
    await tick();
  }
  usePlan(1, { page: 2 });
  const unavailable = Object.assign(new Error('unavailable'), { status: 503 });
  replies.push('running', unavailable, new TypeError('offline'), 'running', 'done');
  const cleanup = effect();
  assert.equal(error, '');
  await tick();
  await advance(8000);
  assert.equal(error, 'unavailable');
  await advance(8000);
  await advance(16000);
  assert.equal(error, '');
  await advance(8000);
  assert.equal(timer, undefined);
  cleanup();
  replies.push('queued', Object.assign(new Error('invalid'), { status: 422 }));
  const stop = effect();
  await tick();
  await advance(8000);
  assert.equal(timer, undefined);
  stop();
  replies.push('stopping', unavailable);
  const cancel = effect();
  await tick();
  await advance(8000);
  assert.equal(timer.ms, 8000);
  cancel();
  assert.equal(timer, undefined);
});

test('A review opened from a plan can never submit all matching records', () => {
  const src = readSrc('components/OrganizerRecords.tsx');
  assert.ok(src.includes('&job_id=${jobId}'));
  assert.match(src, /!jobId && view === "pending" && records.can_process !== undefined/);
  assert.match(src, /!jobId && view === "pending" && row.actionable/);
  assert.ok(src.includes('expected_updated: row.updated'));
});

test('Organizer card confirms profile deletion and drops the card only on success', () => {
  const cards = readSrc('components/OrganizerProfiles.tsx');
  assert.match(cards, /lastProfile=\{profiles\.length <= 1\}/);
  assert.match(cards, /deleteBlocked = [\s\S]*?lastProfile[\s\S]*?running[\s\S]*?activity\.queued/);
  assert.match(cards, /disabled=\{deleting \|\| !!deleteBlocked\}[\s\S]*?deleteProfile\(\)/);
  const action = cards.slice(cards.indexOf('async function deleteProfile()'), cards.indexOf('<Card className='));
  assert.match(action, /if \(!window\.confirm\([\s\S]*?profile\.name[\s\S]*?断点[\s\S]*?媒体文件会保留[\s\S]*?return/);
  assert.match(action, /await api\(`\/api\/organizer\/profiles\/\$\{profile\.id\}`, \{ method: "DELETE" \}\)\s*onDeleted\(profile\.id\)/);
  assert.match(action, /catch[\s\S]*?toast\.error[\s\S]*?setDeleting\(false\)[\s\S]*?onChange\(\)/);
  const html = fs.readFileSync(path.join(STATIC_DIR, 'index.html'), 'utf8');
  const modulePath = html.match(/src="\/static\/([^"]+\.js)"/)[1];
  const bundle = fs.readFileSync(path.join(STATIC_DIR, modulePath), 'utf8');
  assert.ok(bundle.includes('/api/organizer/profiles/'));
  assert.ok(bundle.includes('确认删除整理方案'));
});

test('Review only offers actions to eligible files and confirms the recycle destination', () => {
  const src = readSrc('components/OrganizerRecords.tsx');
  assert.match(src, /view === "pending" && row\.actionable && records\.can_process/);
  assert.match(src, /action === "remove" && \(!recycleTarget \|\| !window\.confirm/);
  assert.match(src, /review\/\$\{row\.id\}\?profile_id=\$\{profileId\}/);
  assert.match(src, /action, expected_updated: row\.updated/);
  assert.match(src, /queue\(row, "reprocess"\)/);
  assert.match(src, /queue\(row, "remove"\)/);
});

test('Review discards only the confirmed snapshot using the applied search across pages', () => {
  const src = readSrc('components/OrganizerRecords.tsx');
  const action = src.slice(src.indexOf('const discardAll ='), src.indexOf('const retryAll ='));
  assert.match(src, /onClick=\{\(\) => void discardAll\(\)\}/);
  assert.match(action, /const q = records\.appliedQuery/);
  assert.match(action, /discard-preview[\s\S]+window\.confirm[\s\S]+items\.slice\(i, i \+ 50\)[\s\S]+discard-batch/);
  assert.match(action, /row\.id, row\.updated/);
  assert.match(action, /destination !== recycleTarget/);
  assert.match(action, /finally[\s\S]+pendingRef\.current = false/);
});

test('Review stops further discard batches on exit and isolates preview errors', () => {
  const src = readSrc('components/OrganizerRecords.tsx');
  const action = src.slice(src.indexOf('const discardAll ='), src.indexOf('const retryAll ='));
  assert.match(src, /discardController\.current\?\.abort\(\)/);
  assert.match(action, /discard-preview[\s\S]+signal[\s\S]+if \(signal\.aborted\) return[\s\S]+window\.confirm/);
  assert.match(action, /for \(let i[\s\S]+if \(signal\.aborted\) return[\s\S]+discard-batch[\s\S]+signal/);
  assert.match(action, /if \(!submitting\)/);
  assert.match(action, /finally[\s\S]+if \(!signal\.aborted\)/);
  assert.match(src, /<fieldset disabled=\{batchRetrying\}[\s\S]+<RecordsToolbar/);
  assert.match(src, /<fieldset disabled=\{batchRetrying\}[^>]*>\s*<RecordsPagination/);
});

test('OrganizerPage saves the shared CD2 request rate and displays a non-blocking warning above five', () => {
  const src = readSrc('pages/OrganizerPage.tsx');
  const save = src.slice(src.indexOf('const saveSettings'), src.indexOf('const saveTmdbOnly'));
  assert.match(src, /CD2 请求并发数/);
  assert.match(src, /光鸭原生 API 单独限速/);
  assert.match(src, /保存时将按 5 QPS 生效/);
  assert.match(src, /cd2_request_qps:\s*s\.cd2_request_qps\s*\?\?\s*2/);
  assert.match(src, /requestQps\s*=\s*Number\(form\.cd2_request_qps\)/);
  assert.match(src, /isRequestQpsValid\s*=\s*Number\.isSafeInteger\(requestQps\)\s*&&\s*requestQps\s*>=\s*1/);
  assert.match(src, /showQpsWarning\s*=\s*isRequestQpsValid\s*&&\s*requestQps\s*>\s*5/);
  assert.match(save, /if \(!isRequestQpsValid\)/);
  assert.match(save, /cd2_request_qps:\s*requestQps/);
  assert.match(src, /CD2 合计 \{totalQps\} \/ \{pipeline\.qps_limit\} QPS/);
  const input = src.match(/id="organizer-cd2-request-qps"[\s\S]*?\/>/);
  assert.ok(input);
  assert.doesNotMatch(input[0], /\bmax=/);
});

test('StrmPage reads mounts, guards unloaded mount save, and guards stale plan editor fetches', () => {
  const src = readSrc('pages/StrmPage.tsx');
  assert.match(src, /res\.mounts/);
  assert.match(src, /editSeqRef/);
  assert.match(src, /disabled=\{!loaded\}/);
  assert.match(src, /mount:/);
  assert.match(src, /\/api\/strm\/settings\$\{qs\}/);
  assert.match(src, /\/api\/strm\/preview\?plan_id=/);
  assert.match(src, /\/api\/strm\/run\?plan_id=/);
  assert.match(src, /aria-label="启用定时补扫"/);
  assert.match(src, /"补扫周期（分钟）"/);
  assert.match(src, /push_rescan_enabled: false/);
  assert.match(src, /id="strm-poll-minutes"[\s\S]*disabled=\{!scheduledScan\}/);
});

test('STRM can configure media server notifications and read plan-scoped recent items', () => {
  const src = readSrc('pages/StrmPage.tsx');
  for (const key of ['notify_target', 'emby_url', 'emby_token', 'emby_root', 'nova_series_index', 'emby_delay']) {
    assert.ok(src.includes('value={planForm.' + key + '}'), key);
  }
  assert.ok(src.includes('s.emby_token_saved'));
  assert.ok(src.includes('!canReuseToken && !planForm.emby_token.trim()'));
  assert.ok(src.includes('/api/strm?plan_id=${planId}&page=${page}'));
  assert.ok(src.includes('fmtBytes(it.probe_bytes)'));
  assert.ok(src.includes('it.notice_status'));
  assert.ok(src.includes('it.om_status'));
  assert.doesNotMatch(src, /data\.items\.slice/);
});

test('SourcesPage preserves empty-string cloud root target_id instead of coercing to null', () => {
  const src = readSrc('pages/SourcesPage.tsx');
  assert.match(src, /s\.target_id\s*!==\s*null\s*&&\s*s\.target_id\s*!==\s*undefined/);
});

test('OverviewPage computes limitBytes from limit_gb and JobsPage uses actual batch counts + code override', () => {
  const ov = readSrc('pages/OverviewPage.tsx');
  const jobs = readSrc('pages/JobsPage.tsx');
  assert.match(ov, /quota\.limit_gb\s*\*\s*1_000_000_000/);
  assert.match(jobs, /res\.retried/);
  assert.match(jobs, /res\.discarded/);
  assert.match(jobs, /window\.prompt/);
});

test('CloudPage defaults to /光鸭云盘 and guards QR double-click; FolderPickerDialog guards stale fetches', () => {
  const cloud = readSrc('pages/CloudPage.tsx');
  const picker = readSrc('components/FolderPickerDialog.tsx');
  assert.match(cloud, /\/光鸭云盘/);
  assert.doesNotMatch(cloud, /\/光雅云盘/);
  assert.match(cloud, /qrLoading/);
  assert.match(picker, /reqSeqRef/);
});

test('OrganizerPage separates TMDB and AI provider saves, validates URL change token, and guards stale profile loads', () => {
  const src = readSrc('pages/OrganizerPage.tsx');
  assert.match(src, /saveTmdbOnly/);
  assert.match(src, /saveAiProvidersOnly/);
  assert.match(src, /ai_providers:/);
  assert.match(src, /p\.origUrl/);
  assert.match(src, /loadSeqRef/);
});

test('MediaPage defaults to CD2 and exposes opt-in native signing, next episode prefetch and redacted attempts', () => {
  const src = readSrc('pages/MediaPage.tsx');
  assert.match(src, /link_provider: "cd2"/);
  assert.match(src, /prefetch_next: false/);
  assert.match(src, /光鸭原生接口/);
  assert.match(src, /预取同季下一集/);
  assert.match(src, /id="native-link-token" type="password"/);
  assert.match(src, /item\.prefetch/);
  assert.match(src, /item\.elapsed_ms/);
  assert.doesNotMatch(src, /signedURL|directUrl|_native_digest/);
});

test('MediaPage configures startup acceleration and distinguishes local reads from upstream routing', () => {
  const src = readSrc('pages/MediaPage.tsx');
  assert.match(src, /startup_acceleration: r\.startup_acceleration !== false/);
  assert.match(src, /checked=\{routerForm\.startup_acceleration\}/);
  assert.match(src, /play_router\.startup\.hits/);
  assert.match(src, /play_router\.startup\.reads/);
  assert.match(src, /play_router\.direct_hits/);
  assert.doesNotMatch(src, /startup_port/);
});

test('Playback timeline separates warmup from reporting and never infers a CDN time for a redirect', () => {
  assert.match(readSrc('pages/MediaPage.tsx'), /play_router\?\.engine === "go".*<PlaybackTrace/);
  const src = readSrc('components/PlaybackTrace.tsx');
  assert.ok(src.includes('/api/nova/play-router/trace'));
  for (const field of ['warm_head', 'playback_info', 'get_to_play_ms', 'info_to_play_ms',
    'first_byte_ms', 'upstream_status', 'gate_ms', 'parent', 'om_bytes', 'join_ms', 'transfer_ms',
    'head_join', 'index_join', 'bytes(e.bytes)', '从 {bytes', 'OM 复用']) assert.ok(src.includes(field));
  assert.match(src, /302 后播放器直连 CDN/);
  assert.match(src, /ms\(e\.first_byte_ms\)/);
  assert.doesNotMatch(src, /dangerouslySetInnerHTML|api_key|localStorage/);
});

test('MediaPage separates cd2Loaded/routerLoaded and supports in-place reload; CloudPage serializes mount save', () => {
  const media = readSrc('pages/MediaPage.tsx');
  const cloud = readSrc('pages/CloudPage.tsx');
  const app = readSrc('App.tsx');
  const jobs = readSrc('pages/JobsPage.tsx');
  const apiSrc = readSrc('lib/api.ts');
  assert.match(apiSrc, /AbortController/);
  assert.match(apiSrc, /timeoutMs\s*=\s*15000/);
  // Ensure timer is cleared after res.text() so hung response bodies also time out
  assert.ok(apiSrc.indexOf('res.text()') < apiSrc.indexOf('clearTimeout(timer)'));
  assert.match(media, /if\s*\(!cd2Loaded\)/);
  assert.match(media, /if\s*\(!routerLoaded\)/);
  assert.match(media, /disabled=\{!cd2Loaded\}/);
  assert.match(media, /disabled=\{!routerLoaded\}/);
  assert.match(media, /重新加载配置/);
  assert.doesNotMatch(media, /setStatusLoaded/);
  assert.match(cloud, /disabled=\{!stateLoaded \|\| mountSaving\}/);
  assert.match(cloud, /onSaveMount\(/);
  assert.match(app, /mountSaveSeqRef/);
  assert.match(app, /saveGuangyaMount/);
  assert.match(app, /window\.setTimeout\(tick,\s*5000\)/);
  assert.match(jobs, /window\.setTimeout\(tick,\s*5000\)/);
  assert.doesNotMatch(app, /setInterval/);
  assert.doesNotMatch(jobs, /setInterval/);
});

test('OrganizerPage applies the saved AI receipt and keeps status refreshes separate from settings', () => {
  const src = readSrc('pages/OrganizerPage.tsx');
  assert.match(src, /p\.token_set/);
  assert.match(src, /keep_token:\s*keep/);
  assert.match(src, /expected_version:\s*recognitionVersion/);
  assert.match(src, /if \(s && loadSettings\)/);
  assert.match(src, /receipt\.recognition_version </);
  assert.match(src, /recognitionEditor\.open \|\| recognitionEditor !== recognitionEditorRef\.current/);
  const aiBlock = src.slice(src.indexOf('const saveAiProvidersOnly'), src.indexOf('const liveRunning'));
  assert.match(aiBlock, /applyRecognition\(receipt, true\)/);
  assert.match(aiBlock, /load\(profileId, false\)/);
  assert.ok(aiBlock.indexOf('applyRecognition(receipt, true)') < aiBlock.indexOf('load(profileId, false)'));
  const tmdbBlock = src.slice(src.indexOf('const saveTmdbOnly'), src.indexOf('const saveAiProvidersOnly'));
  assert.match(tmdbBlock, /applyRecognition\(receipt, false\)/);
  assert.match(tmdbBlock, /tmdb_credentials:\s*tmdbCredentials\.map/);
  assert.doesNotMatch(tmdbBlock, /ai_providers:/);
  assert.doesNotMatch(aiBlock, /tmdb_credentials:/);
  assert.match(src, /updateTmdb = !updateProviders/);
});

test('OrganizerPage permits only one pending plan save and unlocks after an error', () => {
  const src = readSrc('pages/OrganizerPage.tsx');
  const save = src.slice(src.indexOf('const saveSettings'), src.indexOf('const saveTmdbOnly'));
  assert.match(save, /if \(cfgSavingRef\.current\) return/);
  assert.match(save, /cfgSavingRef\.current = true[\s\S]*await api\(/);
  assert.match(save, /finally \{\s*cfgSavingRef\.current = false/);
  assert.match(src, /disabled=\{cfgSaving \|\| loadedProfileId !== profileId\}/);
});

test('STRM preview opens while the request is pending and handles errors and empty results in place', () => {
  const strm = readSrc('pages/StrmPage.tsx');
  const loadPreview = strm.slice(strm.indexOf('const loadPreview'), strm.indexOf('const closePreview'));
  assert.match(loadPreview, /setPreview\(\{ plan, status: "loading", requestId \}\)[\s\S]*await api/);
  assert.match(loadPreview, /signal: request\.controller\.signal/);
  assert.match(loadPreview, /if \(previewRequestRef\.current === request\)/);
  assert.match(loadPreview, /timeoutMs:\s*60000/);
  assert.match(strm, /open=\{preview !== null\}/);
  assert.match(strm, /role="alert"[^>]*>\{preview\.message\}/);
  assert.match(strm, /归档目录中没有视频/);
  assert.match(strm, /\{item\.output\}/);
  assert.match(strm, /\{item\.path\}/);
});

test('STRM and Organizer pages poll live progress without reloading settings', () => {
  const strm = readSrc('pages/StrmPage.tsx');
  const organizer = readSrc('pages/OrganizerPage.tsx');
  const polling = readSrc('lib/use-live-status.ts');
  assert.match(strm, /useLiveStatus.*\/api\/strm\/live/);
  assert.match(strm, /progress\.data\?\.resource/);
  assert.match(organizer, /useLiveStatus.*\/api\/organizer\/live/);
  assert.match(organizer, /本轮视频（去重）", files\.total/);
  assert.match(organizer, /已整理入库", files\.done/);
  assert.match(organizer, /已跳过", files\.skipped/);
  assert.match(organizer, /处理中", files\.pending/);
  assert.match(organizer, /历史冻结回执/);
  assert.match(organizer, /resolved \/ files\.total/);
  assert.doesNotMatch(organizer, /\/ liveRunning\.scanned/);
  assert.match(organizer, /liveRunning\.current_action/);
  assert.match(polling, /window\.setTimeout\(tick, intervalMs\)/);
  assert.match(polling, /requestRef\.current\?\.abort\(\)/);
});

test('STRM cards link to one plan, offer automatic creation and protect running plans', () => {
  const app = readSrc('App.tsx');
  const src = readSrc('pages/StrmPage.tsx');
  const card = readSrc('components/StrmPlanCard.tsx');
  assert.ok(app.includes('hash.startsWith("#strm/")'));
  assert.ok(card.includes('#strm/${plan.id}'));
  assert.ok(card.includes('plan.next_full'));
  assert.ok(card.includes('plan.pending_count'));
  for (const label of ['归档待生成', '路径待核对', '待探测', '待通知', '待重试']) {
    assert.ok(card.includes(label), label);
  }
  assert.ok(!card.includes('等待处理推送'));
  assert.match(src, /plans\.map\(renderPlan\)/);
  assert.match(src, /<RecentItems planId=\{selected\.id\}/);
  assert.match(src, /找不到这个 STRM 方案/);
  assert.match(src, /mode: "push"/);
  assert.ok(src.includes('setPlanForm(newPlan(profiles[0]))'));
  assert.ok(src.includes('activeId === p.id || starting === p.id'));
  assert.ok(src.includes('/api/strm/plans/${p.id}'));
  assert.match(src, /window\.confirm\([\s\S]*已生成的 STRM、NFO、图片会保留[\s\S]*method: "DELETE"/);
  const html = fs.readFileSync(path.join(STATIC_DIR, 'index.html'), 'utf8');
  const bundle = fs.readFileSync(path.join(STATIC_DIR, html.match(/src="\/static\/([^"]+\.js)"/)[1]), 'utf8');
  for (const label of ['#strm/', '新建自动生成方案', '返回 STRM 方案', '确认删除 STRM 方案']) {
    assert.ok(bundle.includes(label), label);
  }
});

test('STRM has a stop action for the current plan and run', () => {
  const strm = readSrc('pages/StrmPage.tsx');
  assert.match(strm, /\/api\/strm\/stop\?plan_id=\$\{planId\}&run_id=\$\{runId\}.*method: "POST"/);
  assert.match(strm, /disabled=\{runId === undefined \|\| stopping\}[\s\S]*stopRun\(p\.id, runId\)[\s\S]*<Square \/> 停止/);
  assert.match(readSrc('components/StrmPlanCard.tsx'), /stopped: "已停止"/);
});

test('independent OM center replaces the STRM accordion and keeps search and pagination', () => {
  const strm = readSrc('pages/StrmPage.tsx');
  const cache = readSrc('components/OmLibrary.tsx');
  assert.doesNotMatch(strm, /StrmOmCache|OmLibrary|OM 缓存库/);
  assert.match(strm, /it\.om_status/);
  assert.match(readSrc('components/AppShell.tsx'), /id: "om-cache", label: "OM 缓存中心"/);
  assert.match(readSrc('App.tsx'), /page === "om-cache" && <OmCachePage/);
  assert.match(readSrc('pages/OmCachePage.tsx'), /<OmLibrary /);
  assert.doesNotMatch(cache, /<details/);
  for (const field of ['name', 'tmdb_id', 'sha1', 'startup_only']) {
    assert.ok(cache.includes(`name="${field}"`));
  }
  for (const label of ['1 天', '7 天', '1 个月', '全库', '开始补读']) {
    assert.ok(cache.includes(label));
  }
  assert.doesNotMatch(cache, /补近 48 小时入库/);
  assert.match(cache, /action === "start".*&scope=/);
  assert.match(cache, /\/api\/om-cache\/startup\?action=/);
  assert.match(cache, /change\(running \? "pause" : "resume"\)/);
  assert.ok(cache.includes('停止补读'));
  for (const field of ['local_startup', 'head_bytes', 'tail_bytes', 'p2_bytes', 'P2 精简头', '最近使用',
    '尚未使用', 'expires_at', '未缓存片段', '本机起播片段',
    'item.analysis', 'requiredFonts', 'skippedRanges', 'P2 可用', '保留原片', '未能确认完整的字幕和字体依赖']) {
    assert.ok(cache.includes(field));
  }
  assert.match(cache, /load\(1, filters\)/);
  assert.match(cache, /new URLSearchParams\(request\.filters\)/);
  assert.match(cache, /load\(page - 1\)[^>]*>上一页/);
  assert.match(cache, /load\(page \+ 1\)[^>]*>下一页/);
  const html = fs.readFileSync(path.join(STATIC_DIR, 'index.html'), 'utf8');
  const modulePath = html.match(/src="\/static\/([^"]+\.js)"/)[1];
  const bundle = fs.readFileSync(path.join(STATIC_DIR, modulePath), 'utf8');
  for (const fragment of ['OM 缓存中心', '本地缓存库', '/api/om-cache/entries', '/api/om-cache/settings',
    '/api/om-cache/test', '/api/om-cache/clients']) assert.ok(bundle.includes(fragment), fragment);
  assert.ok(!bundle.includes('/api/strm/om-cache'));
  assert.doesNotMatch(bundle, /同步历史缓存|\/api\/om-cache\/sync/);
});

test('local startup storage has independent controls for retention, capacity and clearing', () => {
  const cache = readSrc('components/OmLibrary.tsx');
  for (const text of ['起播缓存设置', '永久保留', '不限容量', '清空片段', '清空布局',
    '/api/om-cache/startup/settings', '/api/om-cache/startup/clear', 'capacity_mib', 'window.confirm']) {
    assert.ok(cache.includes(text), text);
  }
  assert.match(cache, /confirm: excess > 0/);
  assert.doesNotMatch(cache, /\/api\/media\/cache\/clear/);
  const media = readSrc('pages/MediaPage.tsx');
  assert.match(media, /清空直链缓存会保留起播片段和布局/);
  assert.doesNotMatch(media, /\/api\/om-cache\/startup\/clear/);
});

test('OM center keeps MediaTidy controls separate from the regular archive queue', () => {
  const page = readSrc('pages/OmCachePage.tsx');
  const panel = readSrc('components/ShenyiPanel.tsx');
  assert.match(page, /神医缓存同步/);
  assert.match(page, /<ShenyiPanel refresh=/);
  assert.match(panel, /\/api\/om-cache\/shenyi/);
  assert.match(panel, /useLiveStatus<Dashboard>/);
  assert.match(panel, /previousRefresh.current === refresh/);
  assert.match(panel, /posting \|\| live.refreshing/);
  assert.match(panel, /同步速度上限/);
  assert.match(panel, /\[1, 5, 8, 10, 15\]/);
  assert.match(panel, /已发现队列预计还需/);
  assert.match(readSrc('lib/use-live-status.ts'), /refreshing: settled !== revision/);
  for (const field of ['revision', 'ticket', 'remote_hits', 'local_hits', 'history_pending', 'retry_all', 'queued']) {
    assert.ok(panel.includes(field));
  }
  for (const label of ['新增监听', '开始补录', '继续补录', '暂停补录', '同步进度', '批量重试', '云端命中']) {
    assert.ok(panel.includes(label));
  }
  assert.doesNotMatch(panel, /dangerouslySetInnerHTML|localStorage|sessionStorage|Authorization/);
  assert.match(panel, /<progress aria-label=/);
});

test('OM center exposes only automatic contributions after archive success', () => {
  const page = readSrc('pages/OmCachePage.tsx');
  const settings = readSrc('components/OmConnection.tsx');
  assert.match(page, /useLiveStatus<OmStatus>\("\/api\/om-cache\/status"/);
  assert.match(page, /local \+ remote \+ miss/);
  assert.doesNotMatch(page, /历史同步|同步历史|\/api\/om-cache\/sync/);
  assert.match(page, /两端都未命中且整理入库成功后/);
  assert.match(settings, /不上传历史库/);
  assert.match(settings, /一把 API Key/);
  assert.doesNotMatch(settings, /write_token|writeToken|写入令牌|读取令牌/);
  assert.match(settings, /\[writable, setWritable\] = React\.useState\(true\)/);
  assert.match(settings, /type="password" autoComplete="new-password"/);
  assert.equal((settings.match(/<\/Sheet>, document\.body/g) || []).length, 2);
  assert.doesNotMatch(settings, /localStorage|sessionStorage|\/api\/om-cache\/sync/);
});

test('Organizer and STRM request logs show the mask returned by their own history endpoint', () => {
  const organizer = readSrc('pages/OrganizerPage.tsx');
  const strm = readSrc('pages/StrmPage.tsx');
  const history = readSrc('components/TmdbRequestLog.tsx');
  assert.match(organizer, /tmdbLogOpen && <TmdbRequestLog[^>]*\/api\/organizer\/tmdb-calls\?profile_id=/);
  assert.match(strm, /TmdbRequestLog[^>]*\/api\/strm\/tmdb-calls\?plan_id=/);
  assert.match(history, /credential_mask \|\| "未记录"/);
  assert.match(history, /data\?\.before === before/);
  assert.doesNotMatch(history, /request_payload|response_detail/);
});

test('CleanupPage uses extended timeouts, historyListSeqRef, and duplicate-enqueue reconciliation', () => {
  const cleanup = readSrc('pages/CleanupPage.tsx');
  const mainPy = fs.readFileSync(path.join(ROOT, 'app', 'main.py'), 'utf8');
  assert.match(cleanup, /state\?\.directory_clear/);
  assert.match(cleanup, /timeoutMs:\s*55000/);
  assert.match(cleanup, /historyOpSeqRef/);
  assert.match(cleanup, /historyListSeqRef/);
  assert.match(cleanup, /includes\("已加入清理"\)/);
  assert.match(cleanup, /for\s*\(let attempt = 0;\s*attempt < 6;/);
  assert.match(cleanup, /String\(st\.cleanup_folder\)\s*===\s*String\(chosen\.id\)/);
  assert.match(mainPy, /@app\.get\('\/api\/cleanup\/history\/\{job_id\}'\)/);
});

test('Organizer page shows STRM, OM and receipt progress for the current profile', () => {
  const src = readSrc('pages/OrganizerPage.tsx');
  assert.match(src, /organizer\/recent\?profile_id=/);
  assert.match(src, /ResourceProgress steps=\{j.strm\}/);
  assert.match(src, /step\.notice/);
  assert.match(src, /step\.probe/);
  assert.match(src, /j\.om_scored/);
});
