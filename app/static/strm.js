const strmUI = {selected: null, editing: null, page: 1, refresh: 0, preview: 0, data: null};
const strmForm = $('strm-form');
const strmEditor = $('strm-editor');
const strmOutputPicker = $('strm-output-picker');
let strmOutputLocation = null, strmOutputRequest = 0;
let strmOmPage = 1, strmOmRequest = 0;
let strmOmFilters = {};
const strmOmSearch = $('strm-om-search');
const strmModes = {manual: '手动', push: '消息监听', poll: '定时扫描'};
const strmRunStates = {running: '生成中', done: '完成', failed: '失败', interrupted: '已中断'};
const strmProbeStates = {
  ready: '已生成 JSON', incomplete: '媒体流信息不足', reading: '正在读取',
  limit: '已达到读取上限', timeout: '读取超时', unsupported: '格式不在探测范围',
  failed: '探测失败', interrupted: '已中断', unavailable: 'OneMedia 不可用', link_error: 'CD2 直链不可用',
};
const strmOmLabels = {stored: '已写入 OM 库', hit: 'OM 缓存命中', partial: '复用 OM 目录资料', known: '已登记文件哈希',
  unavailable: 'OM 缓存保存失败'};
const strmOmAssets = {nfo: 'NFO', tvshow: '剧集 NFO', mediainfo: '媒体流 JSON', poster: '海报',
  fanart: '背景图', logo: '标志图', still: '剧照'};

function strmButton(label, fn, disabled = false) {
  const button = text('button', label, 'secondary');
  button.type = 'button';
  button.disabled = disabled;
  button.onclick = async () => {
    button.disabled = true;
    try { await fn(); } catch (error) { toast(error.message); }
    finally { button.disabled = disabled; }
  };
  return button;
}

function strmRow(...values) {
  const row = document.createElement('tr');
  for (const value of values) row.append(typeof value === 'string' ? text('td', value) : value);
  return row;
}

function strmHistory(plan) {
  strmUI.selected = plan;
  strmUI.page = 1;
  return loadStrm();
}

async function loadStrm() {
  const request = ++strmUI.refresh;
  const id = strmUI.selected;
  const data = await api(id ? '/strm?plan_id=' + id + '&page=' + strmUI.page : '/strm');
  if (request !== strmUI.refresh) return;
  strmUI.data = data;
  showOrganizerError('strm-error', '');
  $('strm-root').textContent = '默认本地输出目录 ' + data.root + (data.probe_available ? '' : ' · OneMedia 运行组件未安装');
  if ($('strm-mounts-effective')) {
    $('strm-mounts-effective').textContent = '当前可用本地 STRM 根目录：' + (data.effective_mounts || [data.root]).join('、');
  }
  if ($('strm-mounts-input') && document.activeElement !== $('strm-mounts-input')) {
    $('strm-mounts-input').value = (data.mounts || []).join('\n');
  }
  if ($('strm-stat-today')) $('strm-stat-today').textContent = (data.stats?.today ?? 0).toLocaleString();
  if ($('strm-stat-month')) $('strm-stat-month').textContent = (data.stats?.month ?? 0).toLocaleString();
  if ($('strm-stat-total')) $('strm-stat-total').textContent = (data.stats?.total ?? 0).toLocaleString();
  const plans = $('strm-plans');
  const anyRunning = data.plans.some(plan => plan.running);
  plans.replaceChildren(...data.plans.map(plan => {
    const name = text('td', plan.name);
    name.append(text('small', '源目录 ' + plan.source), text('small', '输出目录 ' + plan.output_path));
    const status = text('td', plan.running ? '正在生成' : strmModes[plan.mode]);
    if (plan.connection) status.append(text('small', plan.connection));
    status.append(text('small', `今日 ${(plan.today ?? 0).toLocaleString()} · 本月 ${(plan.month ?? 0).toLocaleString()} · 总计 ${(plan.total ?? 0).toLocaleString()}`));
    const actions = document.createElement('td');
    const buttons = text('div', '', 'actions');
    const delBtn = strmButton('删除', async () => {
      if (!confirm(`确定删除 STRM 方案「${plan.name}」吗？\n\n仅删除该方案配置及同步记录，不会删除本地已生成的 STRM 文件或云盘文件。`)) return;
      await api('/strm/plans/' + plan.id, undefined, undefined, 'DELETE');
      if (strmUI.selected === plan.id) strmUI.selected = null;
      toast('已删除 STRM 方案「' + plan.name + '」');
      await loadStrm();
    }, plan.running);
    delBtn.className = 'danger';
    buttons.append(strmButton('编辑', () => editStrm(plan.id), plan.running),
      strmButton('预览', () => previewStrm(plan.id)),
      strmButton('立即生成', async () => {
        await api('/strm/run?plan_id=' + plan.id, {});
        await strmHistory(plan.id);
      }, anyRunning),
      strmButton('记录', () => strmHistory(plan.id)),
      delBtn);
    actions.append(buttons);
    return strmRow(name, status, actions);
  }));
  if (!data.plans.length) appendOrganizerEmpty(plans, 3, '暂无 STRM 方案');
  $('strm-history-card').hidden = !id;
  if (!id) return;
  $('strm-history-title').textContent = data.settings.name + ' · 生成记录';
  const run = data.runs[0];
  $('strm-run').textContent = run
    ? `最近一次 ${organizerTime(run.started)} · ${strmRunStates[run.state]} · 生成 ${run.generated} · 跳过 ${run.unchanged} · 移除 ${run.removed} · 待核对 ${run.issues} · 视频读取 ${organizerBytes(run.probe_bytes)}`
      + (run.probe_unknown ? `（另有 ${run.probe_unknown} 条读量未知）` : '') + ' · OM 命中 ' + run.om_hits
      + ' · CD2 文件属性 ' + organizerBytes(run.directory_bytes)
      + (run.message ? ' · ' + run.message : '')
    : '暂无运行记录';
  const items = $('strm-items');
  items.replaceChildren(...data.items.map(item => {
    const source = text('td', item.source);
    source.append(text('small', organizerTime(item.updated)));
    const state = text('td', {done: '已生成', review: '待核对', removed: '源文件已移出', waiting: '处理中'}[item.state]);
    if (item.message) state.append(text('small', item.message));
    const reading = item.probe_status ? (strmProbeStates[item.probe_status] || item.probe_status) : '未读取';
    const probe = text('td', reading + (item.probe_bytes == null ? '' : ' · ' + organizerBytes(item.probe_bytes)));
    if (item.om_status) probe.append(text('small', strmOmLabels[item.om_status] || item.om_status));
    return strmRow(source, state, probe, item.notice_status || '—');
  }));
  if (!data.items.length) appendOrganizerEmpty(items, 4, '暂无文件记录');
  const pages = Math.max(1, Math.ceil(data.total / 25));
  $('strm-pagination').textContent = `第 ${strmUI.page} / ${pages} 页 · 共 ${data.total} 条`;
  $('strm-prev').disabled = strmUI.page <= 1;
  $('strm-next').disabled = strmUI.page >= pages;
}

async function editStrm(id = null) {
  if (strmEditor.open) return;
  const data = await api(id ? '/strm?plan_id=' + id : '/strm');
  if (strmEditor.open) return;
  strmUI.editing = id;
  strmForm.reset();
  const select = strmForm.elements.profile_id;
  select.replaceChildren(...data.profiles.map(profile => new Option(profile.name, profile.id)));
  if (data.settings) {
    fillOrganizerForm(strmForm, data.settings);
    strmForm.elements.output.value = data.settings.output_path;
  }
  $('strm-output-access').textContent = '';
  for (const key of ['push_token', 'emby_token']) {
    strmForm.elements[key].placeholder = data.settings?.[key + '_saved'] ? '已保存，留空沿用' :
      (key === 'push_token' ? '留空沿用 CD2 连接的令牌' : '');
  }
  if (!id) strmForm.elements.source.value = data.profiles[0]?.archive || '';
  select.onchange = () => {
    if (!id) strmForm.elements.source.value = data.profiles.find(p => String(p.id) === select.value)?.archive || '';
  };
  const syncNovaIndexVisibility = () => {
    const wrap = $('strm-nova-index-wrap');
    if (!wrap) return;
    wrap.hidden = strmForm.elements.notify_target.value !== 'novaemby';
    if (strmForm.elements.nova_series_index) {
      strmForm.elements.nova_series_index.placeholder = data.default_nova_series_index
        ? `留空沿用环境变量（${data.default_nova_series_index}）`
        : '/series-index/guangya';
    }
  };
  strmForm.elements.notify_target.onchange = syncNovaIndexVisibility;
  syncNovaIndexVisibility();
  $('strm-editor-title').textContent = id ? '编辑 STRM 方案' : '新增 STRM 方案';
  showOrganizerError('strm-editor-error', '');
  strmEditor.showModal();
}

async function browseStrmOutput(path = null) {
  const request = ++strmOutputRequest;
  const list = $('strm-output-list');
  const select = $('strm-output-select');
  const up = $('strm-output-up');
  up.disabled = true;
  select.disabled = true;
  strmOutputLocation = null;
  showOrganizerError('strm-output-error', '');
  list.replaceChildren(text('p', '正在读取本地目录…', 'hint'));
  try {
    const result = await api('/strm/output-folders' + (path ? '?path=' + encodeURIComponent(path) : ''));
    if (!strmOutputPicker.open || request !== strmOutputRequest) return;
    strmOutputLocation = result;
    $('strm-output-path').textContent = result.path
      ? result.path + (result.writable ? '' : ' · 容器无写入权限')
      : '本地 STRM 挂载目录';
    list.replaceChildren(...result.folders.map(folder => strmButton(
      folder.name + (folder.writable ? '' : ' · 无写入权限'), () => browseStrmOutput(folder.path))));
    if (!result.folders.length) list.append(text('p', '没有可浏览的子目录', 'hint'));
    up.disabled = !result.path;
    select.disabled = !result.path;
  } catch (error) {
    if (!strmOutputPicker.open || request !== strmOutputRequest) return;
    list.replaceChildren();
    showOrganizerError('strm-output-error', error.message);
    up.disabled = !path;
    $('strm-output-path').textContent = path || '本地 STRM 挂载目录';
  }
}

async function previewStrm(id) {
  const request = ++strmUI.preview;
  const result = await api('/strm/preview?plan_id=' + id, {});
  if (request !== strmUI.preview) return;
  $('strm-preview-card').hidden = false;
  const items = $('strm-preview-items');
  items.replaceChildren(...result.items.map(item => strmRow(item.output, item.path)));
  if (!result.items.length) appendOrganizerEmpty(items, 2, '归档目录中没有视频');
}

async function loadStrmOm() {
  const request = ++strmOmRequest;
  const items = $('strm-om-items');
  const status = $('strm-om-status');
  const prev = $('strm-om-prev');
  const next = $('strm-om-next');
  const params = new URLSearchParams({...strmOmFilters, page: strmOmPage});
  status.textContent = '正在查询 OM 缓存…';
  prev.disabled = next.disabled = true;
  try {
    const data = await api('/strm/om-cache?' + params);
    if (request !== strmOmRequest) return;
    strmOmPage = data.page;
    status.textContent = data.available === false ? 'OM 缓存库暂不可用' :
      `第 ${data.page} / ${data.pages} 页 · ${data.total} 个版本 · 命中 ${data.hits} 次`;
    items.replaceChildren(...data.items.map(item => {
      const resource = text('td', item.media_name);
      resource.append(text('small', item.strm_name), text('small', organizerBytes(item.size)));
      const sha = text('td', item.sha1);
      sha.append(text('small', item.hash_type === 3 ? 'PikPak SHA‑1' : 'SHA‑1'));
      return strmRow(resource, item.tmdb_id == null ? '—' : String(item.tmdb_id), sha,
        item.assets.map(key => strmOmAssets[key]).filter(Boolean).join('、'), String(item.hits));
    }));
    if (!data.items.length) appendOrganizerEmpty(items, 5,
      Object.keys(strmOmFilters).length ? '没有符合条件的缓存' : '暂无光鸭 OM 缓存');
    prev.disabled = data.page <= 1;
    next.disabled = data.page >= data.pages;
  } catch (error) {
    if (request !== strmOmRequest) return;
    items.replaceChildren();
    status.textContent = error.message;
  }
}

strmForm.addEventListener('submit', async event => {
  event.preventDefault();
  const button = $('strm-save');
  button.disabled = true;
  showOrganizerError('strm-editor-error', '');
  try {
    const values = Object.fromEntries(new FormData(strmForm));
    for (const key of ['profile_id', 'poll_minutes', 'push_delay', 'probe_mib', 'emby_delay']) values[key] = Number(values[key]);
    for (const key of ['probe', 'emby_notify']) values[key] = strmForm.elements[key].checked;
    const id = strmUI.editing;
    const saved = await api(id ? '/strm/settings?plan_id=' + id : '/strm/settings', values);
    strmEditor.close();
    await strmHistory(saved.id);
    toast('STRM 方案已保存');
  } catch (error) {
    showOrganizerError('strm-editor-error', error.message);
  } finally {
    button.disabled = false;
  }
});

action('strm-add', () => editStrm());
if ($('strm-mounts-form')) {
  $('strm-mounts-form').addEventListener('submit', async event => {
    event.preventDefault();
    const button = event.target.querySelector('button[type="submit"]');
    button.disabled = true;
    try {
      const mounts = String($('strm-mounts-input').value || '').split(/\r?\n/).map(s => s.trim()).filter(Boolean);
      await api('/strm/mounts', {mounts});
      await loadStrm();
      toast('本地 STRM 挂载目录已保存');
    } catch (error) {
      toast(error.message);
    } finally {
      button.disabled = false;
    }
  });
}
$('strm-close').onclick = () => strmEditor.close();
action('strm-browse-output', () => {
  strmOutputPicker.showModal();
  return browseStrmOutput();
});
$('strm-output-close').onclick = () => strmOutputPicker.close();
$('strm-output-up').onclick = () => browseStrmOutput(strmOutputLocation?.parent ?? null);
$('strm-output-select').onclick = () => {
  if (!strmOutputLocation?.path) return;
  strmForm.elements.output.value = strmOutputLocation.path;
  $('strm-output-access').textContent = strmOutputLocation.writable ? '' : '当前容器没有写入这个目录的权限';
  strmOutputPicker.close();
};
strmForm.elements.output.addEventListener('input', () => { $('strm-output-access').textContent = ''; });
action('strm-reload', loadStrm);
action('strm-prev', async () => { strmUI.page = Math.max(1, strmUI.page - 1); await loadStrm(); });
action('strm-next', async () => { strmUI.page++; await loadStrm(); });
action('strm-om-prev', async () => { strmOmPage = Math.max(1, strmOmPage - 1); await loadStrmOm(); });
action('strm-om-next', async () => { strmOmPage++; await loadStrmOm(); });
action('strm-om-refresh', loadStrmOm);
strmOmSearch.addEventListener('submit', event => {
  event.preventDefault();
  const fields = [...new FormData(strmOmSearch)].map(([name, value]) => [name, value.trim()]);
  strmOmFilters = Object.fromEntries(fields.filter(([, value]) => value));
  strmOmPage = 1;
  loadStrmOm();
});
action('strm-om-clear', () => {
  strmOmSearch.reset();
  strmOmFilters = {};
  strmOmPage = 1;
  return loadStrmOm();
});
$('strm-om').addEventListener('toggle', () => {
  if ($('strm-om').open) loadStrmOm();
});
function pollStrm() {
  if (location.hash === '#strm' && !strmEditor.open) {
    loadStrm().catch(error => showOrganizerError('strm-error', error.message));
  }
}
window.addEventListener('hashchange', pollStrm);
setInterval(pollStrm, 5000);
pollStrm();
