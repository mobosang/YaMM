const organizerForm = $('organizer-form');
const organizerEditor = $('organizer-editor');
const organizerUI = {
  tab: 'profiles', profileId: 1, recordPage: 1, runPage: 1, eventPage: 1, runId: null,
  focusRunId: null,
  callPage: 1, callProvider: '', callProfile: '', callRun: null,
  auditPage: 1, auditPages: 1, auditQuery: '',
  request: 0, previewRequest: 0, data: null, profileList: '', editor: null,
};
const organizerFileLabels = {
  waiting: '等待文件稳定或查询', planned: '待移动', moving: '等待 CD2 确认',
  uncertain: '待核对', review: '待处理', skipped: '已跳过', done: '已整理', retired: '已淘汰',
};
const organizerRunLabels = {
  queued: '排队中', running: '整理中', stopping: '正在停止', stopped: '已停止',
  done: '已完成', failed: '失败', interrupted: '已中断',
};

function organizerTime(value) {
  return value == null ? '—' : new Date(value * 1000).toLocaleString();
}

function organizerBytes(value) {
  if (value == null) return '—';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB'];
  let unit = 0;
  while (value >= 1024 && unit < units.length - 1) { value /= 1024; unit++; }
  return value.toLocaleString(undefined, {maximumFractionDigits: unit ? 2 : 0}) + ' ' + units[unit];
}

function showOrganizerError(id, message) {
  const container = $(id);
  container.textContent = message;
  container.hidden = !message;
}

function appendOrganizerEmpty(rows, columns, message) {
  const row = document.createElement('tr');
  const cell = text('td', message, 'empty');
  cell.colSpan = columns;
  row.append(cell);
  rows.append(row);
}

function organizerPagination(prefix, page, total, perPage) {
  const pages = Math.max(1, Math.ceil(total / perPage));
  $(prefix + '-page').textContent = '第 ' + page + ' / ' + pages + ' 页 · ' + total + ' 条';
  $(prefix + '-prev').disabled = page <= 1;
  $(prefix + '-next').disabled = page >= pages;
}

function organizerRows(target, items, preview, profileId) {
  const rows = $(target);
  rows.replaceChildren();
  for (const item of items) {
    const row = document.createElement('tr');
    const source = text('td', item.title || item.source.split('/').at(-1));
    if (item.tmdb) source.append(text('small', 'TMDB ' + item.tmdb));
    if (item.id) source.append(text('small', '#' + item.id + ' · ' + organizerTime(item.updated)));
    source.append(text('small', item.source));
    const dest = text('td', item.destination || '—');
    for (const retired of item.retired || []) {
      if (retired.destination !== item.destination) {
        dest.append(text('small', '淘汰 ' + retired.source), text('small', '移至 ' + retired.destination));
      }
    }
    const label = preview && item.state === 'planned'
      ? (item.retire_candidate ? '拟淘汰' : '可整理') : organizerFileLabels[item.state] || item.state;
    const state = text('td', label);
    if (item.message) state.append(text('small', item.message));
    if (!preview && item.state === 'review' && (item.retryable ?? !item.destination)) {
      const retry = text('button', '重新识别', 'secondary');
      retry.type = 'button';
      retry.onclick = async () => {
        retry.disabled = true;
        try {
          await api('/organizer/' + item.id + '/retry?profile_id=' + profileId, {});
          await loadOrganizer();
        } catch (error) { toast(error.message); }
        finally { retry.disabled = false; }
      };
      state.append(retry);
    }
    row.append(source, dest, state);
    rows.append(row);
  }
  if (!items.length) appendOrganizerEmpty(rows, 3, preview ? '当前目录没有符合条件的视频。' : '暂无整理记录。');
}

function organizerButton(label, actionName, id, disabled = false, className = 'secondary') {
  const button = text('button', label, className);
  button.type = 'button';
  button.dataset.planAction = actionName;
  button.dataset.profileId = id;
  button.disabled = disabled;
  return button;
}

function formatLiveDuration(seconds) {
  const s = Math.max(0, Math.floor(seconds || 0));
  const m = Math.floor(s / 60);
  const h = Math.floor(m / 60);
  if (h > 0) return `${h}小时${m % 60}分${s % 60}秒`;
  if (m > 0) return `${m}分${s % 60}秒`;
  return `${s}秒`;
}

function renderOrganizerLive(live) {
  const card = $('organizer-live-card');
  if (!card) return;
  const running = live?.running || null;
  const queued = live?.queued || [];
  card.hidden = !running && !queued.length;
  if (card.hidden) return;
  const dot = card.querySelector('.live-dot');
  const stepsEl = $('organizer-live-steps');
  const currentEl = card.querySelector('.live-current');
  const metricsEl = $('organizer-live-metrics');
  const feedWrap = $('organizer-live-feed-wrap');
  const stopBtn = $('organizer-live-stop');
  const logsBtn = $('organizer-live-logs');
  if (running) {
    dot.classList.toggle('is-stopping', running.state === 'stopping');
    $('organizer-live-heading').textContent = '正在执行 · ' + running.profile_name;
    const metaParts = ['任务 #' + running.run_id, '已运行 ' + formatLiveDuration(running.elapsed)];
    if (running.source && running.archive) metaParts.push(running.source + ' → ' + running.archive);
    $('organizer-live-meta').textContent = metaParts.join(' · ');
    $('organizer-live-phase').textContent = running.state === 'stopping' ? '停止中' : (running.phase_label || '运行中');
    stopBtn.hidden = false;
    stopBtn.disabled = running.state === 'stopping';
    stopBtn.dataset.profileId = running.profile_id;
    logsBtn.hidden = false;
    logsBtn.dataset.profileId = running.profile_id;
    logsBtn.dataset.runId = running.run_id;
    stepsEl.hidden = false;
    currentEl.hidden = false;
    metricsEl.hidden = false;
    const phaseGroup = {scanning: 0, resuming: 2, planning: 1, applying: 2, backfill: 3, cleanup: 3, waiting_stable: 3};
    const activeIdx = phaseGroup[running.phase] ?? 0;
    stepsEl.querySelectorAll('li').forEach((li, idx) => {
      li.classList.toggle('is-done', idx < activeIdx);
      li.classList.toggle('is-active', idx === activeIdx);
    });
    $('organizer-live-action').textContent = running.current_action || running.phase_label || '正在执行…';
    $('organizer-live-file').textContent = running.current_file || '—';
    $('live-count-scanned').textContent = running.scanned ?? 0;
    $('live-count-done').textContent = running.counts?.done ?? 0;
    $('live-count-retired').textContent = running.counts?.retired ?? 0;
    $('live-count-review').textContent = running.counts?.review ?? 0;
    $('live-count-unstable').textContent = running.counts?.unstable ?? 0;
    const recent = (running.recent || []).slice(0, 6);
    feedWrap.hidden = !recent.length;
    $('organizer-live-feed').replaceChildren(...recent.map(ev => {
      const li = document.createElement('li');
      if (ev.level === 'warning' || ev.level === 'error') li.className = 'is-warn';
      const ts = new Date(ev.at * 1000).toLocaleTimeString();
      li.append(text('time', ts), text('span', ev.message));
      return li;
    }));
  } else {
    dot.classList.remove('is-stopping');
    $('organizer-live-heading').textContent = '排队等待执行';
    $('organizer-live-meta').textContent = `当前有 ${queued.length} 个整理方案正在排队`;
    $('organizer-live-phase').textContent = '排队中';
    stopBtn.hidden = true;
    logsBtn.hidden = true;
    stepsEl.hidden = true;
    currentEl.hidden = true;
    metricsEl.hidden = true;
    feedWrap.hidden = true;
  }
  const queuedEl = $('organizer-live-queued');
  queuedEl.hidden = !queued.length;
  if (queued.length) {
    queuedEl.replaceChildren(
      text('span', '排队中：', 'live-label'),
      ...queued.map(item => text('span', `${item.profile_name}（${item.message}）`, 'live-queue-pill')),
    );
  }
}

function renderOrganizerProfiles(profiles) {
  const version = JSON.stringify(profiles);
  if (version === organizerUI.profileList) return;
  organizerUI.profileList = version;
  $('organizer-profiles').replaceChildren(...profiles.map(profile => {
    const card = document.createElement('article');
    card.className = 'organizer-profile';
    const head = document.createElement('div');
    head.className = 'section-head';
    const modeLabels = {builtin: '内置整理', mp_wash: 'MoviePilot 协同洗版', external: 'MoviePilot 外部整理'};
    const mode = profile.mode || 'builtin';
    const isExternal = mode === 'external';
    const active = ['queued', 'running', 'stopping'].includes(profile.run_state);
    const state = isExternal
      ? (profile.enabled ? '外部整理 · 保护中' : '外部整理 · 未启用')
      : active ? organizerRunLabels[profile.run_state] : profile.enabled ? '已启用' : '已暂停';
    head.append(text('h3', profile.name + ' · ' + (modeLabels[mode] || mode)), text('span', state, 'status'));
    const paths = text('p', (profile.source || (isExternal ? '（未设防误删源目录）' : '待配置待整理目录')) + ' → ' + (profile.archive || '待配置归档目录'), 'organizer-paths');
    const times = isExternal ? ['由 MoviePilot V3 外部整理，仅提供 CD2 连接与清理防误删保护'] : ['每 ' + profile.minutes + ' 分钟'];
    if (!isExternal && profile.last_scan) times.push('上次 ' + organizerTime(profile.last_scan));
    if (!isExternal && profile.next_scan && !active) times.push('下次 ' + organizerTime(profile.next_scan));
    if (profile.next_retired_cleanup) times.push('淘汰清理 ' + organizerTime(profile.next_retired_cleanup));
    const controls = document.createElement('div');
    controls.className = 'actions';
    controls.append(
      organizerButton('立即开始', 'run', profile.id, isExternal || !profile.enabled || active, 'primary'),
      organizerButton('停止', 'stop', profile.id, !active || profile.run_state === 'stopping'),
      organizerButton('查看日志', 'logs', profile.id),
      organizerButton('只读预览', 'preview', profile.id, isExternal || active),
      organizerButton('编辑', 'edit', profile.id),
      organizerButton('复制配置', 'copy', profile.id),
      organizerButton('删除', 'delete', profile.id, active || profiles.length <= 1, 'danger'),
    );
    card.append(head, paths, text('p', times.join(' · '), 'hint'));
    if (profile.run_message && !active) {
      card.append(text('p', profile.run_message, profile.run_state === 'failed' ? 'error' : 'hint'));
    }
    card.append(controls);
    return card;
  }));
}

function renderOrganizerRules(rules) {
  const sources = $('organizer-sources');
  if (!sources.children.length) {
    for (const url of rules.sources) {
      const link = text('a', url.split('/').at(-1));
      link.href = url;
      link.target = '_blank';
      link.rel = 'noreferrer';
      const item = document.createElement('li');
      item.append(link);
      sources.append(item);
    }
  }
  const synced = rules.updated ? '上次同步 ' + organizerTime(rules.updated) : '待同步';
  $('organizer-rule-status').textContent = synced + (rules.local ? ' · 已应用本地规则' : '')
    + (rules.counts.mr ? ' · 正则 ' + rules.counts.mr + ' 条 · 季集映射 ' + (rules.counts.mp || 0) + ' 条' : '');
}

function fillOrganizerForm(form, settings) {
  for (const field of form.elements) {
    if (!field.name) continue;
    if (field.type === 'password') {
      field.value = '';
      field.placeholder = settings[field.name + '_set'] ? '已保存，留空沿用' : '尚未配置';
    } else if (field.name in settings) {
      if (field.type === 'checkbox') field.checked = settings[field.name];
      else field.value = settings[field.name];
    }
  }
}

function organizerFormValues(form) {
  const values = {};
  for (const field of form.elements) {
    if (!field.name || field.disabled || (field.type === 'password' && !field.value.trim())) continue;
    values[field.name] = field.type === 'checkbox' ? field.checked : field.type === 'number' ? field.valueAsNumber : field.value.trim();
  }
  return values;
}

function renderOrganizerPickers(profiles, selected) {
  for (const picker of document.querySelectorAll('[data-organizer-picker]')) {
    const entries = profiles.map(profile => [String(profile.id), profile.name]);
    if (entries.length !== picker.options.length
        || entries.some(([id, name], i) => id !== picker.options[i].value || name !== picker.options[i].textContent)) {
      picker.replaceChildren(...entries.map(([id, name]) => new Option(name, id)));
    }
    picker.value = selected;
  }
}

function renderOrganizerLogs(data, profile) {
  const rows = $('organizer-runs');
  rows.replaceChildren();
  for (const run of data.runs) {
    const row = document.createElement('tr');
    const when = text('td', '#' + run.id + ' · ' + (run.trigger === 'manual' ? '立即开始' : '定时整理'));
    when.append(text('small', organizerTime(run.started || run.created)));
    if (run.finished) when.append(text('small', '结束 ' + organizerTime(run.finished)));
    const details = text('td');
    const button = text('button', '查看日志', 'secondary');
    button.type = 'button';
    button.dataset.organizerRun = run.id;
    button.setAttribute('aria-controls', 'organizer-events');
    if (data.run?.id === run.id) button.setAttribute('aria-current', 'true');
    details.append(button);
    const result = text('td', run.message || '—');
    if (run.cd2_metadata_bytes != null) result.append(text('small', 'CD2 目录回复 ' + organizerBytes(run.cd2_metadata_bytes)));
    row.append(when, text('td', organizerRunLabels[run.state] || run.state), result, details);
    rows.append(row);
  }
  if (!data.runs.length) appendOrganizerEmpty(rows, 4, '此方案暂无运行日志。');
  organizerPagination('organizer-run', organizerUI.runPage, data.total, 20);
  $('organizer-stop-current').disabled = !['queued', 'running'].includes(profile.run_state);
  const events = $('organizer-events');
  events.hidden = !data.run;
  if (!data.run) return;
  $('organizer-run-calls').dataset.runId = data.run.id;
  const heading = $('organizer-log-heading');
  heading.textContent = '任务 #' + data.run.id + ' · ' + organizerRunLabels[data.run.state];
  const lines = data.events.map(event => {
    const item = text('li', event.message, event.level === 'info' ? '' : 'error');
    item.prepend(text('time', organizerTime(event.created)));
    return item;
  });
  if (!lines.length) lines.push(text('li', data.run.message || '等待扫描日志'));
  $('organizer-log-lines').replaceChildren(...lines);
  organizerPagination('organizer-event', organizerUI.eventPage, data.event_total, 30);
  if (organizerUI.focusRunId === data.run.id) {
    organizerUI.focusRunId = null;
    if (location.hash === '#organizer') {
      heading.tabIndex = -1;
      heading.focus({preventScroll: true});
      events.scrollIntoView({block: 'start'});
    }
  }
}

const organizerCallStates = {
  running: '调用中', success: '请求成功', no_result: '无结果', http_error: '接口拒绝',
  timeout: '请求超时', network_error: '连接失败', invalid_response: '返回格式异常',
  interrupted: '已中断', failed: '调用失败',
};

function formatCallDetailText(raw, emptyText) {
  if (!raw) return emptyText;
  try {
    const parsed = JSON.parse(raw);
    if (parsed && typeof parsed === 'object' && typeof parsed.content === 'string') {
      try {
        const inner = JSON.parse(parsed.content.replace(/^```(?:json)?\s*|\s*```$/g, ''));
        return JSON.stringify({...parsed, parsed_content: inner}, null, 2);
      } catch { /* keep raw content */ }
    }
    return JSON.stringify(parsed, null, 2);
  } catch {
    return raw;
  }
}

async function openOrganizerCallDetail(callId) {
  const dialog = $('organizer-call-detail');
  if (!dialog) return;
  try {
    const call = await api('/organizer/calls/' + callId);
    $('organizer-call-detail-title').textContent = `调用详情 #${call.id} · ${call.provider === 'tmdb' ? 'TMDB' : 'AI'}`;
    const meta = $('organizer-call-detail-meta');
    meta.replaceChildren();
    const stateLabel = (organizerCallStates[call.state] || call.state)
      + (call.http_status != null ? ` (HTTP ${call.http_status})` : '');
    const context = call.preview ? '只读预览' : call.run_id ? '整理任务 #' + call.run_id : '整理';
    for (const [label, value] of [
      ['调用时间', organizerTime(call.started)],
      ['操作', call.operation || '—'],
      ['文件 / 来源', `${call.filename || '—'}（${call.profile_name || '方案 #' + call.profile_id} · ${context}）`],
      ['结果', stateLabel],
      ['耗时', call.elapsed_ms == null ? '—' : call.elapsed_ms.toLocaleString() + ' ms'],
    ]) {
      const item = document.createElement('div');
      item.append(text('dt', label), text('dd', value));
      meta.append(item);
    }
    $('organizer-call-detail-req').textContent = formatCallDetailText(
      call.request_payload, '该条为旧版本记录，未保存请求参数。',
    );
    $('organizer-call-detail-res').textContent = formatCallDetailText(
      call.response_detail, '该条为旧版本记录，未保存详细返回结果。',
    );
    if (!dialog.open) dialog.showModal();
  } catch (error) {
    toast(error.message);
  }
}

function renderOrganizerCalls(data, profiles) {
  const states = organizerCallStates;
  const picker = $('organizer-call-profile');
  const options = [['', '全部方案'], ...profiles.map(profile => [String(profile.id), profile.name])];
  if (picker.options.length !== options.length
      || options.some(([id, name], i) => picker.options[i].value !== id || picker.options[i].textContent !== name)) {
    picker.replaceChildren(...options.map(([id, name]) => new Option(name, id)));
  }
  picker.value = organizerUI.callProfile;
  $('organizer-call-provider').value = organizerUI.callProvider;
  $('organizer-call-scope').hidden = organizerUI.callRun == null;
  $('organizer-call-run').textContent = organizerUI.callRun == null ? '' : '整理任务 #' + organizerUI.callRun;
  const rows = $('organizer-calls');
  rows.replaceChildren();
  for (const call of data.items) {
    const row = document.createElement('tr');
    row.className = 'call-row';
    row.dataset.callId = call.id;
    row.tabIndex = 0;
    row.title = '点击查看详细请求与返回结果';
    const service = text('td', call.provider === 'tmdb' ? 'TMDB' : 'AI');
    service.append(text('small', call.operation));
    const source = text('td', call.filename || '—');
    const context = call.preview ? '只读预览' : call.run_id ? '整理任务 #' + call.run_id : '整理';
    source.append(text('small', (call.profile_name || '方案 #' + call.profile_id) + ' · ' + context));
    const result = text('td', states[call.state] || call.state);
    if (call.http_status != null) result.append(text('small', 'HTTP ' + call.http_status));
    row.append(text('td', organizerTime(call.started)), service, source, result,
      text('td', call.elapsed_ms == null ? '—' : call.elapsed_ms.toLocaleString() + ' ms'));
    rows.append(row);
  }
  if (!data.items.length) appendOrganizerEmpty(rows, 5, '暂无符合筛选条件的调用。');
  organizerUI.callPage = data.page;
  organizerPagination('organizer-call', data.page, data.total, 20);
}

function renderRetirementStatus(profile, run) {
  $('organizer-retirement-status').hidden = !profile.retired_cleanup && !run;
  const chunks = [];
  if (profile.next_retired_cleanup) chunks.push('下次 ' + organizerTime(profile.next_retired_cleanup));
  if (run) {
    const states = {done: '已完成', empty: '暂无到期文件', running: '处理中', blocked: '需核对', uncertain: '结果待核对'};
    chunks.push('上次 ' + organizerTime(run.created) + ' · ' + (states[run.state] || run.state));
    if (run.total) chunks.push('已移入回收站 ' + run.done + ' / ' + run.total + ' 个');
    if (run.message) chunks.push(run.message);
  }
  $('organizer-retirement-summary').textContent = chunks.join(' · ');
}

function renderOrganizerTraffic(traffic, profiles) {
  const {settings, current, configured, error, periods} = traffic;
  const state = !settings.enabled ? '采样已暂停' : !configured ? '待配置 CD2' : error ? '采样中断' : current ? '正在采样' : '等待采样';
  $('organizer-traffic-state').textContent = state;
  $('organizer-traffic-sample').textContent = current ? '最新 ' + organizerTime(current[0])
    + ' · 光鸭读取 ' + organizerBytes(current[1]) + '/s' : '';
  showOrganizerError('organizer-traffic-error', error);
  $('organizer-traffic-periods').replaceChildren(...[['day', '本日'], ['month', '本月']].map(([key, name]) => {
    const period = periods[key];
    const onemedia = organizerBytes(period.onemedia_bytes) +
      (period.onemedia_unknown ? ' · ' + period.onemedia_unknown + ' 次读量未知' : '');
    const card = document.createElement('article');
    card.className = 'organizer-traffic-period';
    const data = document.createElement('dl');
    for (const [label, value] of [
      ['光鸭读取估算', organizerBytes(period.bytes)], ['其中 ffprobe / MediaInfo', organizerBytes(period.probe_bytes)],
      ['OneMedia 实际读取', onemedia],
      ['OneMedia 提取次数', `${(period.onemedia_reads ?? ((period.onemedia_movie_reads ?? 0) + (period.onemedia_tv_reads ?? 0))).toLocaleString()} 次（电影 ${(period.onemedia_movie_reads ?? 0).toLocaleString()} · 剧集 ${(period.onemedia_tv_reads ?? 0).toLocaleString()}）`],
      ['CD2 目录元数据', organizerBytes(period.directory_bytes)],
    ]) {
      const row = document.createElement('div');
      row.append(text('dt', label), text('dd', value));
      data.append(row);
    }
    const minutes = Math.floor(period.seconds / 60);
    const duration = minutes ? minutes.toLocaleString() + ' 分钟' : Math.floor(period.seconds) + ' 秒';
    card.append(text('h3', name), data, text('p', '已采样 ' + duration + ' · 清零 ' + organizerTime(period.resets), 'hint'));
    return card;
  }));
  const form = $('organizer-traffic-form');
  if (form.dataset.dirty !== 'true') {
    form.elements.profile_id.replaceChildren(...profiles.map(profile => new Option(profile.name, profile.id)));
    fillOrganizerForm(form, settings);
  }
}

function renderTrafficAudit(audit) {
  organizerUI.auditPage = audit.page;
  organizerUI.auditPages = audit.pages;
  const note = audit.link_cache_available
    ? '已连接 NovaEmby 直链缓存库（links.sqlite3），可核实刷新后是否发生直链取链。'
    : '未检测到 NovaEmby 直链缓存库，仅显示自动整理与 OneMedia 精确读量。';
  $('traffic-audit-summary').textContent = '共 ' + audit.total + ' 个资源 · ' + note;
  $('traffic-audit-page').textContent = '第 ' + audit.page + ' / ' + audit.pages + ' 页 · 共 ' + audit.total + ' 条';
  $('traffic-audit-prev').disabled = audit.page <= 1;
  $('traffic-audit-next').disabled = audit.page >= audit.pages;
  const body = $('traffic-audit-items');
  body.replaceChildren();
  const omLabels = {hit: 'OM 完整命中', partial: 'OM 复用目录资料', stored: '已写入 OM', known: '已登记 OM'};
  for (const item of audit.items) {
    const row = document.createElement('tr');
    const nameCell = document.createElement('td');
    nameCell.append(text('strong', item.name), text('small', item.source));

    const orgCell = document.createElement('td');
    orgCell.append(text('span', '0 B', 'audit-zero'));
    orgCell.append(text('small', item.organized_at ? '已整理 · ' + organizerTime(item.organized_at) : '仅元数据'));

    const omCell = document.createElement('td');
    const omText = item.onemedia_bytes > 0
      ? organizerBytes(item.onemedia_bytes)
      : item.om_status === 'hit' ? '0 B（OM 命中）' : '0 B';
    omCell.append(text('span', omText, item.onemedia_bytes === 0 ? 'audit-zero' : ''));
    const omDetails = [];
    if (item.onemedia_reads) omDetails.push('探测 ' + item.onemedia_reads + ' 次');
    if (item.onemedia_unknown) omDetails.push(item.onemedia_unknown + ' 次读量未知');
    if (omLabels[item.om_status]) omDetails.push(omLabels[item.om_status]);
    else if (item.probe_status) omDetails.push(item.probe_status);
    if (omDetails.length) omCell.append(text('small', omDetails.join(' · ')));

    const novaCell = document.createElement('td');
    if (item.nova_verdict === 'zero') {
      novaCell.append(text('span', '确认 0 B（无取链）', 'audit-zero'));
    } else if (item.nova_verdict === 'fetched') {
      const label = item.nova_after_count > 0
        ? '刷新后触发取链 ' + item.nova_after_count + ' 次（累计 ' + item.nova_total_count + ' 次）'
        : '历史取链 ' + item.nova_total_count + ' 次（本次刷新后 0 次）';
      novaCell.append(text('span', label, item.nova_after_count > 0 ? 'audit-warn' : 'audit-zero'));
      const sub = ['直取 ' + item.nova_direct_count + ' / 缓存 ' + item.nova_cached_count];
      if (item.nova_last_at) sub.push(organizerTime(item.nova_last_at));
      if (item.nova_last_ua) sub.push(item.nova_last_ua);
      novaCell.append(text('small', sub.join(' · ')));
    } else {
      novaCell.append(text('span', '未连接取链日志', 'hint'));
    }
    if (item.notice_status) novaCell.append(text('small', item.notice_status));

    const totalCell = document.createElement('td');
    const totalLabel = organizerBytes(item.total_direct_bytes) +
      (item.nova_verdict === 'fetched' && item.nova_after_count > 0 ? ' + Nova 取链' : '');
    totalCell.append(text('strong', totalLabel, item.nova_after_count > 0 ? 'audit-warn' : ''));
    if (item.onemedia_unknown) totalCell.append(text('small', '含未完成探测', 'audit-warn'));

    row.append(nameCell, orgCell, omCell, novaCell, totalCell);
    body.append(row);
  }
  if (!audit.items.length) {
    const row = document.createElement('tr');
    const cell = text('td', '暂无 STRM 资源记录；生成 STRM 后这里会展示每个资源的全链路光鸭直链消耗。', 'empty');
    cell.colSpan = 5;
    row.append(cell);
    body.append(row);
  }
}

async function loadOrganizer() {
  const request = ++organizerUI.request;
  const {profileId, recordPage, tab, runPage, eventPage, runId, callPage, callProvider, callProfile, callRun} = organizerUI;
  const url = '/organizer?profile_id=' + profileId;
  let logUrl = '/organizer/logs?profile_id=' + profileId + '&page=' + runPage + '&events=' + eventPage;
  if (runId) logUrl += '&run_id=' + runId;
  const callFilters = new URLSearchParams({page: callPage});
  if (callProvider) callFilters.set('provider', callProvider);
  if (callProfile) callFilters.set('profile_id', callProfile);
  if (callRun) callFilters.set('run_id', callRun);
  const auditFilters = new URLSearchParams({page: organizerUI.auditPage});
  if (organizerUI.auditQuery) auditFilters.set('q', organizerUI.auditQuery);
  const [data, logs, traffic, audit, calls] = await Promise.all([
    api(url + '&page=' + recordPage),
    tab === 'logs' ? api(logUrl) : null,
    tab === 'traffic' ? api('/organizer/traffic') : null,
    tab === 'traffic' ? api('/organizer/traffic/resources?' + auditFilters) : null,
    tab === 'calls' ? api('/organizer/calls?' + callFilters) : null,
  ]);
  if (request !== organizerUI.request) return;
  organizerUI.data = data;
  showOrganizerError('organizer-error', '');
  renderOrganizerLive(data.live);
  renderOrganizerProfiles(data.profiles);
  renderOrganizerPickers(data.profiles, profileId);
  renderOrganizerRules(data.rules);
  if (tab === 'records') {
    organizerRows('organizer-items', data.items, false, profileId);
    organizerPagination('organizer', recordPage, data.total, 20);
  }
  if (logs) {
    renderOrganizerLogs(logs, data.profile);
    renderRetirementStatus(data.profile, data.retirement);
  }
  if (traffic) renderOrganizerTraffic(traffic, data.profiles);
  if (audit) renderTrafficAudit(audit);
  if (calls) renderOrganizerCalls(calls, data.profiles);
  const tmdbForm = $('organizer-tmdb-form');
  if (tab === 'tmdb' && tmdbForm.dataset.dirty !== 'true') fillOrganizerForm(tmdbForm, data.settings);
  const aiForm = $('organizer-ai-form');
  if (tab === 'ai' && aiForm.dataset.dirty !== 'true') {
    aiForm.elements.ai_timeout.value = data.settings.ai_timeout ?? 30;
    renderAIProviders(data.settings.ai_providers || []);
  }
}

function createAIProviderCard(entry, index, total) {
  const card = document.createElement('article');
  card.className = 'ai-provider-card';
  const head = document.createElement('div');
  head.className = 'section-head';
  const title = text('h3', '第 ' + (index + 1) + ' 级 AI' + (index === 0 ? '（主力）' : '（兜底）'));
  const btns = document.createElement('div');
  btns.className = 'actions';
  const up = text('button', '上移', 'secondary');
  up.type = 'button';
  up.disabled = index === 0;
  up.onclick = () => moveAIProvider(index, -1);
  const down = text('button', '下移', 'secondary');
  down.type = 'button';
  down.disabled = index === total - 1;
  down.onclick = () => moveAIProvider(index, 1);
  const remove = text('button', '删除', 'secondary');
  remove.type = 'button';
  remove.disabled = total <= 1;
  remove.onclick = () => removeAIProvider(index);
  btns.append(up, down, remove);
  head.append(title, btns);

  const fields = document.createElement('div');
  fields.className = 'media-fields';
  const addField = (labelText, name, type, value, placeholder, max) => {
    const label = document.createElement('label');
    label.textContent = labelText;
    const input = document.createElement('input');
    input.type = type;
    input.dataset.aiField = name;
    input.maxLength = max;
    if (placeholder) input.placeholder = placeholder;
    if (type === 'password') input.autocomplete = 'new-password';
    else input.value = value || '';
    label.append(input);
    fields.append(label);
  };
  addField('服务名称（可选）', 'name', 'text', entry.name || '', '如：本地 Qwen / DeepSeek / OpenAI', 100);
  addField('Chat Completions 地址', 'url', 'url', entry.url || '', 'https://example.com/v1/chat/completions', 2048);
  addField('AI 模型', 'model', 'text', entry.model || '', '模型名称', 200);
  addField('AI API Key', 'token', 'password', '', entry.token_set ? '已保存，留空沿用' : '可选，留空为无密钥', 8192);
  card.dataset.tokenSet = entry.token_set ? 'true' : 'false';
  card.append(head, fields);
  return card;
}

function readAIProvidersFromDOM() {
  return [...$('organizer-ai-providers').querySelectorAll('.ai-provider-card')].map(card => {
    const get = key => (card.querySelector(`[data-ai-field="${key}"]`)?.value || '').trim();
    const token = get('token');
    return {
      name: get('name'),
      url: get('url'),
      model: get('model'),
      token: token || null,
      token_set: card.dataset.tokenSet === 'true' || Boolean(token),
    };
  });
}

function renderAIProviders(saved) {
  const list = Array.isArray(saved) ? saved.map(item => ({...item})) : [];
  while (list.length < 3) list.push({name: '', url: '', model: '', token_set: false});
  const container = $('organizer-ai-providers');
  container.replaceChildren(...list.map((entry, idx) => createAIProviderCard(entry, idx, list.length)));
  $('organizer-ai-add').disabled = list.length >= 10;
}

function moveAIProvider(index, delta) {
  const list = readAIProvidersFromDOM();
  const next = index + delta;
  if (next < 0 || next >= list.length) return;
  [list[index], list[next]] = [list[next], list[index]];
  $('organizer-ai-form').dataset.dirty = 'true';
  const container = $('organizer-ai-providers');
  container.replaceChildren(...list.map((entry, idx) => createAIProviderCard(entry, idx, list.length)));
}

function removeAIProvider(index) {
  const list = readAIProvidersFromDOM();
  if (list.length <= 1) return;
  list.splice(index, 1);
  $('organizer-ai-form').dataset.dirty = 'true';
  const container = $('organizer-ai-providers');
  container.replaceChildren(...list.map((entry, idx) => createAIProviderCard(entry, idx, list.length)));
  $('organizer-ai-add').disabled = list.length >= 10;
}

function refreshOrganizer() {
  return loadOrganizer().catch(error => { showOrganizerError('organizer-error', error.message); });
}

function openOrganizerTab(tab, profileId = organizerUI.profileId, runId = null) {
  Object.assign(organizerUI, {tab, profileId, runId, focusRunId: null, recordPage: 1, runPage: 1, eventPage: 1});
  for (const button of $('organizer-nav').querySelectorAll('[data-organizer-tab]')) {
    if (button.dataset.organizerTab === tab) button.setAttribute('aria-current', 'page');
    else button.removeAttribute('aria-current');
  }
  for (const panel of document.querySelectorAll('[data-organizer-panel]')) {
    panel.hidden = panel.dataset.organizerPanel !== tab;
  }
  return refreshOrganizer();
}

function openOrganizerCalls(provider = '', profile = '', run = null) {
  Object.assign(organizerUI, {callProvider: provider, callProfile: String(profile), callRun: run, callPage: 1});
  return openOrganizerTab('calls');
}

async function editOrganizerProfile(mode, id) {
  const loaded = id ? await api('/organizer?profile_id=' + id) : null;
  if (organizerEditor.open) return;
  const settings = loaded ? loaded.settings : {};
  const rules = loaded?.rules || organizerUI.data?.rules;
  organizerUI.editor = {mode, id};
  organizerForm.reset();
  if (rules) {
    for (const [key, fallback, label] of [['naming', 'standard', '标准命名'], ['quality', 'balanced', '均衡评分']]) {
      const selected = settings[key] || fallback;
      const options = [...rules[key]];
      if (!options.some(option => option.id === selected)) options.push({id: selected, name: selected === fallback ? label : selected});
      organizerForm.elements[key].replaceChildren(...options.map(option => new Option(option.name || option.id, option.id)));
      organizerForm.elements[key].value = selected;
    }
  }
  fillOrganizerForm(organizerForm, settings);
  organizerForm.elements.namedItem('name').value = mode === 'copy' ? loaded.profile.name.slice(0, 95) + '（副本）' : loaded?.profile.name || '';
  $('organizer-enable').hidden = mode !== 'edit';
  organizerForm.elements.enabled.disabled = mode !== 'edit';
  $('organizer-retirement-enable').hidden = mode !== 'edit';
  organizerForm.elements.retired_cleanup.disabled = mode !== 'edit';
  $('organizer-editor-heading').textContent = {add: '新增方案', edit: '编辑方案', copy: '复制配置'}[mode];
  showOrganizerError('organizer-editor-error', '');
  organizerEditor.showModal();
}

organizerForm.addEventListener('submit', async event => {
  event.preventDefault();
  const {mode, id} = organizerUI.editor;
  const values = organizerFormValues(organizerForm);
  if (mode === 'copy') values.copy_from = id;
  const button = event.submitter;
  button.disabled = true;
  showOrganizerError('organizer-editor-error', '');
  try {
    const result = await api(mode === 'edit' ? '/organizer/settings?profile_id=' + id : '/organizer/profiles', values);
    organizerEditor.close();
    organizerUI.profileId = result.id || id;
    await refreshOrganizer();
    toast(mode === 'copy' ? '已复制为暂停的方案' : '已保存整理方案');
  } catch (error) { showOrganizerError('organizer-editor-error', error.message); }
  finally { button.disabled = false; }
});

$('organizer-editor-close').onclick = () => organizerEditor.close();
action('organizer-add', () => editOrganizerProfile('add'));
$('organizer-nav').addEventListener('click', event => {
  const tab = event.target.dataset.organizerTab;
  if (tab === 'calls') openOrganizerCalls();
  else if (tab) openOrganizerTab(tab);
});
for (const picker of document.querySelectorAll('[data-organizer-picker]')) {
  picker.onchange = () => openOrganizerTab(organizerUI.tab, Number(picker.value));
}

async function stopOrganizer(profileId) {
  await api('/organizer/stop?profile_id=' + profileId, {});
  await refreshOrganizer();
  toast('已请求停止，提交中的操作会先确认结果');
}

$('organizer-profiles').addEventListener('click', async event => {
  const button = event.target.closest('[data-plan-action]');
  if (!button) return;
  const id = Number(button.dataset.profileId);
  const command = button.dataset.planAction;
  button.disabled = true;
  try {
    if (command === 'edit' || command === 'copy') await editOrganizerProfile(command, id);
    if (command === 'logs') await openOrganizerTab('logs', id);
    if (command === 'run') {
      await api('/organizer/run?profile_id=' + id, {});
      organizerUI.profileList = '';
      await loadOrganizer();
      $('organizer-live-card')?.scrollIntoView({block: 'nearest'});
    }
    if (command === 'stop') await stopOrganizer(id);
    if (command === 'delete') {
      const profile = organizerUI.data?.profiles.find(p => p.id === id);
      const label = profile?.name || ('#' + id);
      if (!confirm(`确定删除整理方案「${label}」吗？\n\n仅删除该方案配置及本地历史记录，不会影响云盘中的任何文件。`)) return;
      await api('/organizer/profiles/' + id, undefined, undefined, 'DELETE');
      if (organizerUI.profileId === id) {
        const remaining = (organizerUI.data?.profiles || []).filter(p => p.id !== id);
        organizerUI.profileId = remaining[0]?.id || 1;
        organizerUI.runId = organizerUI.focusRunId = null;
      }
      organizerUI.profileList = '';
      toast('已删除整理方案「' + label + '」');
      await loadOrganizer();
    }
    if (command === 'preview') {
      const request = ++organizerUI.previewRequest;
      const result = await api('/organizer/preview?profile_id=' + id, {});
      if (request !== organizerUI.previewRequest) return;
      const profile = organizerUI.data?.profiles.find(profile => profile.id === id);
      $('organizer-preview-title').textContent = '整理预览 · ' + (profile?.name || '');
      organizerRows('organizer-preview-items', result.items, true, id);
      $('organizer-preview-card').hidden = false;
      $('organizer-preview-card').scrollIntoView({block: 'nearest'});
    }
  } catch (error) { toast(error.message); }
  finally { button.disabled = false; }
});

$('organizer-stop-current').onclick = async () => {
  $('organizer-stop-current').disabled = true;
  try { await stopOrganizer(organizerUI.profileId); }
  catch (error) { toast(error.message); await refreshOrganizer(); }
};

if ($('organizer-live-stop')) {
  $('organizer-live-stop').onclick = async () => {
    const btn = $('organizer-live-stop');
    const id = Number(btn.dataset.profileId);
    if (!id) return;
    btn.disabled = true;
    try { await stopOrganizer(id); }
    catch (error) { toast(error.message); await refreshOrganizer(); }
  };
}

if ($('organizer-live-logs')) {
  $('organizer-live-logs').onclick = async () => {
    const btn = $('organizer-live-logs');
    const id = Number(btn.dataset.profileId);
    const runId = Number(btn.dataset.runId) || null;
    if (id) await openOrganizerTab('logs', id, runId);
  };
}

$('organizer-runs').addEventListener('click', event => {
  const button = event.target.closest('[data-organizer-run]');
  if (!button) return;
  const runId = Number(button.dataset.organizerRun);
  organizerUI.runId = organizerUI.focusRunId = runId;
  organizerUI.eventPage = 1;
  refreshOrganizer();
});
$('organizer-tmdb-calls').onclick = () => openOrganizerCalls('tmdb');
$('organizer-ai-calls').onclick = () => openOrganizerCalls('ai');
$('organizer-run-calls').onclick = () => openOrganizerCalls('', organizerUI.profileId, Number($('organizer-run-calls').dataset.runId));
$('organizer-call-provider').onchange = event => openOrganizerCalls(event.target.value, organizerUI.callProfile, organizerUI.callRun);
$('organizer-call-profile').onchange = event => openOrganizerCalls(organizerUI.callProvider, event.target.value);
$('organizer-call-all').onclick = () => openOrganizerCalls(organizerUI.callProvider, organizerUI.callProfile);
$('organizer-calls').addEventListener('click', event => {
  const row = event.target.closest('tr[data-call-id]');
  if (row) openOrganizerCallDetail(Number(row.dataset.callId));
});
$('organizer-calls').addEventListener('keydown', event => {
  if (event.key !== 'Enter' && event.key !== ' ') return;
  const row = event.target.closest('tr[data-call-id]');
  if (!row) return;
  event.preventDefault();
  openOrganizerCallDetail(Number(row.dataset.callId));
});
if ($('organizer-call-detail-close')) {
  $('organizer-call-detail-close').onclick = () => $('organizer-call-detail').close();
}

for (const [prefix, key] of [['organizer', 'recordPage'], ['organizer-run', 'runPage'], ['organizer-event', 'eventPage'], ['organizer-call', 'callPage']]) {
  for (const [direction, delta] of [['prev', -1], ['next', 1]]) {
    $(prefix + '-' + direction).onclick = () => {
      organizerUI[key] += delta;
      if (key === 'runPage') Object.assign(organizerUI, {runId: null, focusRunId: null, eventPage: 1});
      refreshOrganizer();
    };
  }
}

$('organizer-ai-add').addEventListener('click', () => {
  const list = readAIProvidersFromDOM();
  if (list.length >= 10) return;
  list.push({name: '', url: '', model: '', token_set: false});
  $('organizer-ai-form').dataset.dirty = 'true';
  const container = $('organizer-ai-providers');
  container.replaceChildren(...list.map((entry, idx) => createAIProviderCard(entry, idx, list.length)));
  $('organizer-ai-add').disabled = list.length >= 10;
});

for (const id of ['organizer-tmdb-form', 'organizer-ai-form', 'organizer-traffic-form']) {
  const form = $(id);
  form.addEventListener('input', () => { form.dataset.dirty = 'true'; });
  form.addEventListener('submit', async event => {
    event.preventDefault();
    const button = event.submitter;
    button.disabled = true;
    const traffic = id === 'organizer-traffic-form';
    const values = id === 'organizer-ai-form'
      ? {
          ai_timeout: Number(form.elements.ai_timeout.value),
          ai_providers: readAIProvidersFromDOM().map(({name, url, model, token}) => ({name, url, model, token})),
        }
      : organizerFormValues(form);
    if (traffic) values.profile_id = Number(values.profile_id);
    try {
      await api(traffic ? '/organizer/traffic' : '/organizer/recognition', values);
      delete form.dataset.dirty;
      await refreshOrganizer();
      toast(traffic ? '已保存流量设置' : '已保存共享设置');
    } catch (error) { toast(error.message); }
    finally { button.disabled = false; }
  });
}

action('organizer-sync', async () => {
  await api('/organizer/rules/sync', {});
  await refreshOrganizer();
  toast('已同步 MediaTidy 订阅');
});
action('organizer-import', async () => {
  const file = $('organizer-rule-file').files[0];
  if (!file) throw new Error('请先选择 effective-rules.yaml');
  if (file.size > 512000) throw new Error('规则文件超过 512 KB');
  await api('/organizer/rules/import', {text: await file.text()});
  await refreshOrganizer();
  toast('已应用本地 MediaTidy 规则');
});

$('traffic-audit-form').addEventListener('submit', event => {
  event.preventDefault();
  organizerUI.auditQuery = $('traffic-audit-query').value.trim();
  organizerUI.auditPage = 1;
  refreshOrganizer();
});
$('traffic-audit-prev').addEventListener('click', () => {
  if (organizerUI.auditPage > 1) { organizerUI.auditPage--; refreshOrganizer(); }
});
$('traffic-audit-next').addEventListener('click', () => {
  if (organizerUI.auditPage < organizerUI.auditPages) { organizerUI.auditPage++; refreshOrganizer(); }
});

function organizerVisible() {
  if (location.hash === '#organizer' && !document.hidden) refreshOrganizer();
}
window.addEventListener('hashchange', organizerVisible);
setInterval(() => {
  if (location.hash === '#organizer' && !document.hidden) {
    const active = Boolean(organizerUI.data?.live?.running || organizerUI.data?.live?.queued?.length);
    if (active) refreshOrganizer();
  }
}, 2000);
setInterval(organizerVisible, 4000);
organizerVisible();
