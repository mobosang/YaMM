'use strict'

const $ = id => document.getElementById(id)
const val = (id, text) => { $(id).textContent = text }
const num = n => Number(n || 0).toLocaleString('zh-CN')
const date = ms => new Date(ms).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
const bytes = n => {
  const v = Number(n || 0)
  if (!v) return '0 B'
  const k = Math.min(4, Math.floor(Math.log(Math.max(1, v)) / Math.log(1024)))
  return (v / 1024 ** k).toFixed(k ? 1 : 0) + ' ' + ['B', 'KB', 'MB', 'GB', 'TB'][k]
}
const bitrateFmt = bps => {
  const v = Number(bps || 0)
  if (!v) return '—'
  return v >= 1e6 ? (v / 1e6).toFixed(1) + ' Mbps' : Math.round(v / 1e3) + ' kbps'
}
const durFmt = sec => {
  const s = Math.round(Number(sec || 0))
  if (!s) return '—'
  const h = Math.floor(s / 3600), m = Math.floor((s % 3600) / 60), r = s % 60
  return h ? `${h}h ${m}m ${r}s` : m ? `${m}m ${r}s` : `${r}s`
}

const views = {
  overview: ['运行概览', '查看远程共享缓存服务本次启动后的实时运行态势。'],
  cache: ['缓存库', '统一检索光鸭 OM 主库、115 跨云别名与 MediaTidy FF 媒体探测缓存。'],
  users: ['用户管理', '为不同应用签发 API Key，独立管控读写权限、QPS 速率与每日额度。'],
  logs: ['请求日志', '实时审计最近的已授权请求与限流记录（北京时间）。'],
  settings: ['系统设置', '配置全局 QPS 限流上限、日志容量与远程接入地址。']
}
const STORAGE_KEY = 'yamm_om_admin_token'
const THEME_KEY = 'yamm_om_theme'

let token = '', view = '', revision = 0, loading = false, busy = false
let users = [], logs = [], page = 1, query = '', cacheSource = 'all', selectedSha = ''
let editing, settingsLoaded = false, toastTimer

/* Theme Management (YaMM Sacred Timeline Light / Dark) */
function applyTheme(dark) {
  document.documentElement.classList.toggle('dark', dark)
  const use = document.querySelector('#theme-icon use')
  if (use) use.setAttribute('href', dark ? '#icon-sun' : '#icon-moon')
  try { localStorage.setItem(THEME_KEY, dark ? 'dark' : 'light') } catch {}
}
;(function initTheme() {
  let saved = ''
  try { saved = localStorage.getItem(THEME_KEY) || '' } catch {}
  const prefersDark = window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches
  applyTheme(saved ? saved === 'dark' : prefersDark)
})()
$('theme-toggle').onclick = () => applyTheme(!document.documentElement.classList.contains('dark'))

/* Subtle Sacred Timeline Particle Ring Backdrop */
;(function initCosmos() {
  const canvas = $('cosmos')
  if (!canvas || !canvas.getContext) return
  const ctx = canvas.getContext('2d')
  let w = 0, h = 0, angle = 0
  const particles = Array.from({ length: 42 }, (_, i) => ({
    a: (Math.PI * 2 * i) / 42,
    rOff: (Math.random() - 0.5) * 26,
    speed: 0.0005 + Math.random() * 0.0008,
    size: 1.2 + Math.random() * 2.2,
    emerald: i % 5 === 0
  }))
  const resize = () => {
    const dpr = Math.min(window.devicePixelRatio || 1, 2)
    w = window.innerWidth
    h = window.innerHeight
    canvas.width = w * dpr
    canvas.height = h * dpr
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
  }
  resize()
  window.addEventListener('resize', resize)
  const draw = () => {
    ctx.clearRect(0, 0, w, h)
    const dark = document.documentElement.classList.contains('dark')
    const cx = w * 0.5, cy = h * 0.54
    const rx = Math.min(w * 0.44, 620), ry = Math.min(h * 0.36, 360)
    angle += 0.0008
    for (let ring = 0; ring < 3; ring++) {
      ctx.beginPath()
      ctx.ellipse(cx, cy, rx + ring * 14, ry + ring * 10, Math.sin(angle) * 0.04, 0, Math.PI * 2)
      ctx.strokeStyle = dark
        ? `rgba(240,185,91,${0.12 - ring * 0.03})`
        : `rgba(191,140,46,${0.13 - ring * 0.03})`
      ctx.lineWidth = ring === 0 ? 1.4 : 0.9
      ctx.stroke()
    }
    for (const p of particles) {
      p.a += p.speed
      const x = cx + Math.cos(p.a) * (rx + p.rOff)
      const y = cy + Math.sin(p.a) * (ry + p.rOff * 0.7)
      ctx.beginPath()
      ctx.arc(x, y, p.size, 0, Math.PI * 2)
      ctx.fillStyle = p.emerald
        ? (dark ? 'rgba(52,211,153,0.45)' : 'rgba(13,148,104,0.35)')
        : (dark ? 'rgba(247,204,120,0.52)' : 'rgba(200,138,43,0.42)')
      ctx.fill()
    }
    requestAnimationFrame(draw)
  }
  requestAnimationFrame(draw)
})()

function el(tag, text, cls) {
  const node = document.createElement(tag)
  if (text != null) node.textContent = text
  if (cls) node.className = cls
  return node
}
function button(label, fn, cls) {
  const b = el('button', label, cls)
  b.type = 'button'
  b.onclick = fn
  return b
}
function tag(label, cls = '') { return el('span', label, 'tag ' + cls) }
function pair(a, b) {
  const d = el('div')
  d.append(el('strong', a), el('small', b))
  d.title = a
  return d
}
function short(hash) {
  const c = el('code', hash.slice(0, 9) + '…' + hash.slice(-5))
  c.title = hash
  return c
}
function table(id, headers, rows, empty, onRow) {
  const host = $(id)
  if (!rows.length) {
    host.replaceChildren(el('p', empty, 'empty'))
    return
  }
  const div = el('div', null, 'scroll'), grid = el('table')
  const head = grid.createTHead().insertRow(), body = grid.createTBody()
  for (const header of headers) head.append(el('th', header))
  rows.forEach((row, idx) => {
    const tr = body.insertRow()
    if (onRow) onRow(tr, idx)
    row.forEach((item, i) => {
      const td = tr.insertCell()
      td.dataset.title = headers[i]
      td.append(...(Array.isArray(item) ? item : [item]))
    })
  })
  div.append(grid)
  host.replaceChildren(div)
}
function showError(msg) {
  if ($('modal').open) return val('modal-error', msg)
  $('error').hidden = !msg
  val('error', msg)
}
function toast(msg) {
  clearTimeout(toastTimer)
  val('toast', msg)
  $('toast').hidden = false
  toastTimer = setTimeout(() => $('toast').hidden = true, 2800)
}
function logout(message = '') {
  try { localStorage.removeItem(STORAGE_KEY) } catch {}
  revision++
  token = ''
  users = []
  logs = []
  selectedSha = ''
  editing = null
  settingsLoaded = false
  $('modal').close()
  $('result').replaceChildren()
  $('inspector').hidden = true
  $('inspector').replaceChildren()
  $('token').value = ''
  $('shell').hidden = true
  $('login').hidden = false
  $('toast').hidden = true
  for (const id of ['accounts', 'events', 'latest', 'library']) $(id).replaceChildren()
  val('auth-error', message)
  $('token').focus()
}

async function api(path, method = 'GET', body) {
  const session = token
  const res = await fetch('./api/om-cache/' + path, {
    method, redirect: 'error', credentials: 'omit', cache: 'no-store',
    headers: { Authorization: 'Bearer ' + session, ...(body ? { 'Content-Type': 'application/json' } : {}) },
    body: body ? JSON.stringify(body) : undefined
  })
  if (!session || session !== token) throw Error('登录已结束')
  if (res.status === 401 || res.status === 403) {
    logout('管理令牌无效，请重新输入。')
    throw Error('登录已结束')
  }
  if (!res.ok) throw Error(({ 400: '参数有误，请检查输入范围', 404: '记录不存在，请刷新后重试' })[res.status] || '请求失败，HTTP ' + res.status)
  return res.status === 204 ? null : res.json()
}

function overview(s) {
  const t = s.totals
  val('qps', num(s.qps))
  val('active', '近一分钟活跃来源 ' + num(s.active))
  val('rate', t.lookups ? (t.hits * 100 / t.lookups).toFixed(1) + '%' : '—')
  val('hits', '命中 ' + num(t.hits) + ' / ' + num(t.lookups) + ' 次')
  val('count', num(s.clients))
  val('today', '当前用户今日查询 ' + num(s.queries_today) + ' 次')
  val('entries', num(s.entries))
  val('volume', '跨云别名 ' + num(s.fingerprints || 0) + ' · 115 FF ' + num(s.ff_cache || 0))
  val('accepted', '已接受 ' + num(t.requests) + ' 次')
  val('blocked', '限流 ' + num(t.limited) + ' 次')
  val('traffic', '上传 ' + bytes(t.uploaded) + ' · 下载 ' + bytes(t.downloaded))
}

const operations = { lookup: '指纹查询', publish: '元数据回填', download: '素材下载', upload: '素材上传' }
function logTable() {
  const q = $('log-query').value.trim().toLowerCase(), filter = $('filter').value
  const latest = view === 'overview'
  const data = latest ? logs.slice(0, 8) : logs.filter(e =>
    (e.name + ' ' + e.resource).toLowerCase().includes(q) &&
    (!filter || filter === String(e.status) || filter === e.outcome || (filter === 'error' && e.status >= 400 && ![428, 429].includes(e.status))))
  const rows = data.map(e => {
    const outcome = ({ hit: '命中', miss: '未命中', qps: 'QPS 限流', daily_quota: '日额度用尽', concurrency: '并发已满' })[e.outcome] ||
      ({ 204: '已写入', 428: '缺少素材', 409: '身份冲突', 200: '成功' })[e.status] || '失败'
    const color = [428, 429].includes(e.status) ? 'warn' : e.status >= 400 ? 'fail' : e.outcome === 'miss' ? '' : 'ok'
    return [date(e.at), pair(e.name, e.user_id.slice(0, 8)), operations[e.operation] || e.operation, short(e.resource), tag(e.status + ' · ' + outcome, color), e.ms + ' ms', e.bytes ? bytes(e.bytes) : '—']
  })
  table(latest ? 'latest' : 'events', ['时间', '用户', '操作类型', '资源指纹', '结果', '耗时', '素材流量'], rows,
    latest ? '还没有请求。创建用户后，在 YaMM 的远程设置中填入服务地址和 API Key。' : '暂无匹配的请求记录')
}

function renderUsers() {
  const q = $('user-query').value.trim().toLowerCase()
  const rows = users.filter(c => (c.name + ' ' + c.id).toLowerCase().includes(q)).map(c => {
    const expired = c.expires > 0 && c.expires * 1000 <= Date.now()
    const status = !c.enabled ? tag('已禁用') : expired ? tag('已过期', 'warn') : tag('正常', 'ok')
    const quota = el('div', num(c.used) + ' / ' + (c.daily_quota ? num(c.daily_quota) : '不限'))
    if (c.daily_quota) {
      const bar = el('progress')
      bar.max = c.daily_quota
      bar.value = c.used
      quota.append(bar)
    }
    const actions = [
      button('编辑', () => edit(c)),
      button('重置密钥', () => change(c, 'reset')),
      button(c.enabled ? '禁用' : '启用', () => change(c, 'toggle')),
      button('删除', () => change(c, 'delete'), 'danger')
    ]
    return [pair(c.name, c.id.slice(0, 8)), c.writable ? tag('读写', 'ok') : tag('只读', 'sky'), c.qps + ' / ' + (c.writable ? c.write_qps : '—'), quota, status,
      c.expires ? date(c.expires * 1000) : '长期有效', actions]
  })
  table('accounts', ['用户', '权限', '查询 / 回填 QPS', '今日查询 / 额度', '状态', '有效期（北京时间）', '操作'], rows,
    q ? '没有匹配的用户' : '尚未添加用户。点击「新建用户」签发首个 API Key。')
}

function showDialog(title, form = false) {
  val('modal-title', title)
  val('modal-error', '')
  $('edit').hidden = !form
  $('result').hidden = form
  $('result').replaceChildren()
  if (!$('modal').open) $('modal').showModal()
}
function edit(c) {
  editing = c
  const data = c || { name: '', writable: true, qps: 5, write_qps: 2, daily_quota: 0, downloads: 4, uploads: 2 }
  const fields = $('edit').elements
  for (const k of ['name', 'writable', 'qps', 'write_qps', 'daily_quota', 'downloads', 'uploads']) fields[k].value = String(data[k])
  fields.expires.value = data.expires ? new Date((data.expires + 28800) * 1000).toISOString().slice(0, 16) : ''
  val('save', c ? '保存修改' : '创建并签发密钥')
  showDialog(c ? '编辑用户' : '新建用户', true)
  fields.name.focus()
}
function keys(result) {
  showDialog('已签发 API Key')
  const host = $('result')
  host.append(el('strong', result.client.name), el('p', '新密钥只显示一次，请立即保存。关闭后只能重置密钥。'))
  const field = el('label', 'API Key'), input = el('input')
  input.readOnly = true
  input.value = result.token
  input.onclick = () => input.select()
  field.append(input)
  host.append(field, button('复制 API Key', async e => {
    const b = e.currentTarget
    try { await navigator.clipboard.writeText(result.token); b.textContent = '已复制' }
    catch { input.select(); val('modal-error', '已选中密钥，请手动复制。') }
  }))
  host.append(button('已保存，关闭', () => $('modal').close(), 'primary'))
}
async function mutate(action) {
  if (busy || !token) return
  busy = true
  revision++
  loading = false
  $('save').disabled = true
  showError('')
  try { await action() }
  catch (err) { if (token) showError(err.message); return }
  finally { busy = false; $('save').disabled = false }
  await refresh()
}
async function change(c, action) {
  const hint = action === 'reset' ? '重置密钥后旧密钥将失效' : action === 'delete' ? '删除用户会立即停用该用户的 API Key，已上传的缓存会保留' : c.enabled ? '禁用后密钥将暂停使用' : '将恢复该用户的访问权限'
  if (!confirm('「' + c.name + '」' + hint + '。确认继续？')) return
  await mutate(async () => {
    const path = 'clients/' + c.id
    if (action === 'reset') keys(await api(path + '/reset', 'POST'))
    else if (action === 'delete') { await api(path, 'DELETE'); toast('用户已删除') }
    else { await api(path, 'PATCH', { enabled: !c.enabled }); toast('用户状态已更新') }
  })
}
$('edit').onsubmit = e => {
  e.preventDefault()
  const fields = e.currentTarget.elements
  const data = {
    name: fields.name.value.trim(), writable: fields.writable.value === 'true',
    expires: fields.expires.value ? Date.parse(fields.expires.value + ':00+08:00') / 1000 : 0
  }
  for (const k of ['qps', 'write_qps', 'daily_quota', 'downloads', 'uploads']) data[k] = Number(fields[k].value)
  if (!data.name) return showError('请填写用户名')
  if (editing?.writable && !data.writable && !confirm('改为只读将立即关闭该用户的回填权限，确认继续？')) return
  mutate(async () => {
    const result = await api(editing ? 'clients/' + editing.id : 'clients', editing ? 'PATCH' : 'POST', data)
    if (result.token) keys(result)
    else { $('modal').close(); toast('已保存用户设置') }
  })
}
$('modal').onclose = () => { if (!$('modal').open) { $('result').replaceChildren(); editing = null } }
$('modal').oncancel = e => { if (busy) e.preventDefault() }
$('close').onclick = () => { if (!busy) $('modal').close() }
$('add').onclick = () => { if (!busy) edit(null) }
$('user-query').oninput = renderUsers
$('log-query').oninput = logTable
$('filter').onchange = logTable

/* Cache Library & Inline Rich Media Inspector */
function sourceTag(c) {
  if (c.source === 'ff') return tag('115 FF 缓存', 'sky')
  if (c.source === 'alias') {
    if (c.hash_type === 10) return tag('首尾 64KB 别名', 'ok')
    return tag(c.hash_type === 2 ? '115 跨云别名' : '跨云别名', 'ok')
  }
  return tag(c.hash_type === 2 ? '115 OM' : '光鸭 OM', 'warn')
}

function kvCard(label, value) {
  const d = el('div', null, 'insp-kv')
  d.append(el('span', label), el('strong', value != null && value !== '' ? String(value) : '—'))
  return d
}

function renderTracksSection(titleText, tracks, isAudio) {
  if (!Array.isArray(tracks) || !tracks.length) return null
  const sec = el('div', null, 'insp-section')
  sec.append(el('h3', `${titleText}（${tracks.length}）`))
  const list = el('div', null, 'track-list')
  for (const tr of tracks) {
    const card = el('div', null, 'track-card')
    const top = el('div', null, 'track-card-top')
    const idx = tr.index != null ? `#${tr.index} ` : ''
    const mainLabel = tr.displayTitle || tr.DisplayTitle || [tr.codec || tr.Codec, tr.channelLayout || tr.ChannelLayout].filter(Boolean).join(' ') || (isAudio ? '音轨' : '字幕轨')
    top.append(el('span', idx + mainLabel))
    const badges = el('div', null, 'actions')
    if (tr.hasAtmos) badges.append(tag('Atmos', 'warn'))
    if (tr.default || tr.IsDefault) badges.append(tag('默认', 'ok'))
    if (tr.forced || tr.IsForced) badges.append(tag('强制', 'sky'))
    if (badges.childNodes.length) top.append(badges)
    card.append(top)

    const meta = el('div', null, 'track-meta')
    const addMeta = (k, v) => { if (v != null && v !== '' && v !== 0) meta.append(el('span', `${k}：${v}`)) }
    addMeta('语言', tr.language || tr.Language)
    addMeta('标题', tr.title || tr.Title)
    if (isAudio) {
      addMeta('编码', (tr.codec || tr.Codec || '').toUpperCase())
      addMeta('声道', tr.channelLayout || tr.ChannelLayout || (tr.channels || tr.Channels ? `${tr.channels || tr.Channels}ch` : ''))
      const sr = tr.sampleRate || tr.SampleRate
      const bd = tr.bitDepth || tr.BitDepth
      if (sr) addMeta('采样', `${sr} Hz` + (bd ? ` / ${bd} bit` : ''))
      addMeta('码率', bitrateFmt(tr.bitrate || tr.BitRate))
      if (tr.durationSeconds) addMeta('时长', durFmt(tr.durationSeconds))
    } else {
      addMeta('编码', (tr.codec || tr.Codec || '').toUpperCase())
      const w = tr.width || tr.Width, h = tr.height || tr.Height
      if (w && h) addMeta('画面', `${w}×${h}`)
      if (tr.bitrate) addMeta('码率', bitrateFmt(tr.bitrate))
      if (tr.durationSeconds) addMeta('时长', durFmt(tr.durationSeconds))
    }
    if (meta.childNodes.length) card.append(meta)
    list.append(card)
  }
  sec.append(list)
  return sec
}

let inspectSeq = 0

async function inspectEntry(item) {
  const seq = ++inspectSeq
  selectedSha = item.sha1
  const targetSha = item.canonical_sha1 || item.sha1
  // Highlight selected row
  for (const tr of document.querySelectorAll('#library tbody tr')) {
    tr.classList.toggle('selected-row', tr.dataset.sha1 === item.sha1)
  }
  const host = $('inspector')
  host.hidden = false
  host.replaceChildren(el('p', '正在解析媒体详细信息…', 'muted'))
  const rev = revision
  try {
    const data = await api('admin/entries/' + targetSha)
    if (rev !== revision || seq !== inspectSeq || selectedSha !== item.sha1) return
    host.replaceChildren()

    const isFF = data.source === 'ff'
    const meta = data.archive_metadata || {}
    const ident = data.identity || {}
    const probe = data.probe || {}
    const miList = Array.isArray(data.mediainfo) ? data.mediainfo : []
    const msi = miList[0]?.MediaSourceInfo || {}
    const miStreams = Array.isArray(msi.MediaStreams) ? msi.MediaStreams : []

    // 1. Header
    const head = el('div', null, 'insp-head')
    const titleWrap = el('div', null, 'insp-title-wrap')
    const displayName = isFF ? (data.name || item.name) : (meta.title || meta.name || item.name)
    titleWrap.append(el('div', displayName, 'insp-title'))
    const orig = meta.original_title || meta.original_name || ''
    if (orig && orig !== displayName) titleWrap.append(el('small', orig))

    const badges = el('div', null, 'insp-badges')
    badges.append(sourceTag(isFF ? { source: 'ff' } : item))
    if (!isFF && ident.media_type) {
      const typeLabel = ident.media_type === 'movie' ? '电影' : `剧集 · S${String(ident.season ?? 0).padStart(2, '0')}${ident.episodes?.length ? 'E' + ident.episodes.join('-') : ''}`
      badges.append(tag(typeLabel, 'ok'))
    }
    if (!isFF && ident.tmdb_id) badges.append(tag(`TMDB #${ident.tmdb_id}`, 'sky'))
    const yr = (meta.release_date || meta.first_air_date || '').slice(0, 4)
    if (yr) badges.append(tag(yr, ''))
    if (meta.vote_average) badges.append(tag(`评分 ${Number(meta.vote_average).toFixed(1)}`, 'warn'))
    badges.append(tag(bytes(data.size || data.fingerprint?.size || item.size), ''))
    if (!isFF && data.assets) {
      const roles = { nfo: 'NFO', mediainfo: '媒体流 JSON', tvshow: '剧集 NFO', poster: '海报', fanart: '背景图', still: '剧照', logo: '标志图' }
      for (const k of Object.keys(data.assets)) badges.append(tag(roles[k] || k, 'ok'))
    }
    titleWrap.append(badges)
    head.append(titleWrap, button('关闭详情', () => { selectedSha = ''; host.hidden = true }))
    host.append(head)

    // 2. SHA-1 + Cross-cloud Aliases bar
    const shaVal = data.sha1 || data.fingerprint?.sha1 || item.sha1
    const shaBar = el('div', null, 'insp-sha-bar')
    const shaLeft = el('div')
    shaLeft.append(el('span', (isFF || (data.fingerprint?.hash_type === 2)) ? '115 SHA-1：' : '光鸭 PikPak SHA-1：', 'muted'), el('code', shaVal))
    shaBar.append(shaLeft, button('复制 SHA-1', async () => {
      try { await navigator.clipboard.writeText(shaVal); toast('已复制 SHA-1') } catch { toast('复制失败') }
    }))
    host.append(shaBar)

    if (Array.isArray(data.aliases) && data.aliases.length) {
      const aliasSec = el('div', null, 'insp-section')
      aliasSec.append(el('h3', `已关联跨云指纹别名（${data.aliases.length}）`))
      const list = el('div', null, 'track-list')
      for (const al of data.aliases) {
        const c = el('div', null, 'track-card')
        const top = el('div', null, 'track-card-top')
        top.append(tag(al.hash_type === 2 ? '115 SHA-1' : al.hash_type === 10 ? '首尾 64KB' : `类型 ${al.hash_type}`, 'ok'), el('span', al.verified_by || '', 'muted'))
        c.append(top, el('code', al.sha1))
        list.append(c)
      }
      aliasSec.append(list)
      host.append(aliasSec)
    }

    // 3. Core Media Specs Grid (works for BOTH FF cache and OM MediaInfo!)
    const videoStream = miStreams.find(s => s.Type === 'Video') || {}
    const resStr = probe.resolution || (videoStream.Height ? `${videoStream.Height}p` : '')
    const dimStr = (probe.width && probe.height) ? `${probe.width}×${probe.height}` : (videoStream.Width && videoStream.Height ? `${videoStream.Width}×${videoStream.Height}` : '')
    const vCodec = probe.videoCodec || (videoStream.Codec ? videoStream.Codec.toUpperCase() : '')
    const hdr = probe.dynamicRange || videoStream.VideoRangeType || videoStream.VideoRange || ''
    const fps = probe.frameRate || (videoStream.RealFrameRate ? `${Number(videoStream.RealFrameRate).toFixed(2).replace(/\.00$/, '')}fps` : '')
    const depth = probe.colorDepth || (videoStream.BitDepth ? `${videoStream.BitDepth}-bit` : '')
    const totalBr = probe.bitrate || msi.Bitrate || 0
    const videoBr = probe.videoBitrate || videoStream.BitRate || 0
    const durationText = probe.videoDuration || (msi.RunTimeTicks ? durFmt(msi.RunTimeTicks / 1e7) : '')
    const container = probe.fileExtension || msi.Container || ''

    const specs = [
      ['分辨率', resStr ? (dimStr ? `${resStr} (${dimStr})` : resStr) : dimStr],
      ['视频编码', vCodec],
      ['动态范围 (HDR)', hdr],
      ['帧率', fps],
      ['色深', depth],
      ['容器总码率', bitrateFmt(totalBr)],
      ['视频码率', bitrateFmt(videoBr)],
      ['主音轨', [probe.audioCodec, probe.audioChannels, probe.hasAtmos ? 'Atmos' : ''].filter(Boolean).join(' / ')],
      ['字幕概览', probe.subtitle],
      ['时长', durationText],
      ['封装格式', container ? container.toUpperCase() : ''],
      ['文件大小', bytes(data.size || data.fingerprint?.size || msi.Size || item.size)],
    ].filter(([, v]) => v && v !== '—')

    if (specs.length) {
      const grid = el('div', null, 'insp-grid')
      for (const [k, v] of specs) grid.append(kvCard(k, v))
      host.append(grid)
    }

    // 4. Audio & Subtitle Tracks
    const audioTracks = isFF ? (probe.audioTracks || []) : miStreams.filter(s => s.Type === 'Audio')
    const subTracks = isFF ? (probe.subtitleTracks || []) : miStreams.filter(s => s.Type === 'Subtitle')
    const audioSec = renderTracksSection('完整音轨', audioTracks, true)
    if (audioSec) host.append(audioSec)
    const subSec = renderTracksSection('完整字幕轨', subTracks, false)
    if (subSec) host.append(subSec)

    // 5. TMDB Archive Metadata (Genres / Countries / Overview)
    if (!isFF && (meta.overview || (meta.genres && meta.genres.length))) {
      const metaSec = el('div', null, 'insp-section')
      metaSec.append(el('h3', 'TMDB 归档资料'))
      if (meta.genres && meta.genres.length) {
        const gRow = el('div', null, 'insp-badges')
        for (const g of meta.genres) if (g.name) gRow.append(tag(g.name, ''))
        for (const c of (meta.production_countries || [])) if (c.name || c.iso_3166_1) gRow.append(tag(c.name || c.iso_3166_1, 'sky'))
        gRow.style.marginBottom = '10px'
        metaSec.append(gRow)
      }
      if (meta.overview) metaSec.append(el('div', meta.overview, 'overview-box'))
      host.append(metaSec)
    }

    // 6. Collapsible Raw JSON
    const rawDet = el('details', null, 'raw-json')
    rawDet.append(el('summary', '查看原始 JSON 数据'), el('pre', JSON.stringify(data, null, 2)))
    host.append(rawDet)
  } catch (err) {
    if (token && rev === revision && seq === inspectSeq && selectedSha === item.sha1) {
      host.replaceChildren(el('p', err.message || '读取详情失败', 'danger'))
    }
  }
}

function library(data) {
  const kindLabel = c => c.source === 'ff' ? 'FF 探测' : c.kind === 'movie' ? '电影' : '剧集'
  const entries = data.entries || []
  const rows = entries.map(c => [
    pair(c.name, kindLabel(c)),
    sourceTag(c),
    c.tmdb_id ? String(c.tmdb_id) : '—',
    short(c.sha1),
    bytes(c.size),
    c.source === 'ff' ? 'FF 探测' : c.assets + ' 项',
    button('解析详情', e => { e.stopPropagation(); inspectEntry(c) })
  ])
  table('library', ['名称', '来源', 'TMDB ID', 'SHA-1', '文件大小', '缓存素材', '操作'], rows, '没有匹配的缓存条目', (tr, idx) => {
    const item = entries[idx]
    tr.dataset.sha1 = item.sha1
    if (item.sha1 === selectedSha) tr.classList.add('selected-row')
    tr.style.cursor = 'pointer'
    tr.onclick = () => inspectEntry(item)
  })
  const pages = Math.max(1, Math.ceil(data.total / data.page_size))
  val('pages', '共 ' + num(data.total) + ' 条 · 第 ' + page + ' / ' + pages + ' 页')
  $('prev').disabled = page === 1
  $('next').disabled = page >= pages

  // Auto-open inline inspector when search narrows down to 1 exact hit (or keep currently selected hit)
  if (entries.length === 1 && query) {
    inspectEntry(entries[0])
  } else if (!entries.some(item => item.sha1 === selectedSha)) {
    selectedSha = ''
    $('inspector').hidden = true
    $('inspector').replaceChildren()
  }
}

$('search').onsubmit = e => { e.preventDefault(); page = 1; query = $('query').value.trim(); cacheSource = $('cache-source').value; refresh() }
$('cache-source').onchange = () => { page = 1; cacheSource = $('cache-source').value; refresh() }
$('clear').onclick = () => { $('query').value = ''; $('cache-source').value = 'all'; cacheSource = 'all'; selectedSha = ''; $('inspector').hidden = true; $('search').requestSubmit() }
$('prev').onclick = () => { page--; refresh() }
$('next').onclick = () => { page++; refresh() }
$('prefs').onsubmit = e => {
  e.preventDefault()
  const fields = e.currentTarget.elements
  const data = { global_qps: Number(fields.global_qps.value), log_capacity: Number(fields.log_capacity.value) }
  if (!data.log_capacity && !confirm('立即清空请求日志并停止记录？')) return
  mutate(async () => { await api('admin/settings', 'PUT', data); toast('已保存全局设置') })
}

async function refresh(auto = false) {
  if (!token || busy || (auto && (loading || document.hidden || $('modal').open))) return
  const rev = ++revision
  loading = true
  try {
    if (view === 'overview' || view === 'settings') {
      const s = await api('admin/status')
      if (rev !== revision) return
      if (view === 'overview') overview(s)
      else if (!settingsLoaded || !auto) {
        for (const k of ['global_qps', 'log_capacity']) $('prefs').elements[k].value = s.settings[k]
        settingsLoaded = true
        val('origin', location.origin + location.pathname.replace(/\/$/, ''))
      }
    }
    if (view === 'users') {
      const list = await api('clients')
      if (rev !== revision) return
      users = list.clients
      renderUsers()
    }
    if (view === 'logs' || view === 'overview') {
      const result = await api('admin/logs' + (view === 'overview' ? '?limit=8' : ''))
      if (rev !== revision) return
      logs = result.logs
      logTable()
    }
    if (view === 'cache') {
      const result = await api('admin/entries?' + new URLSearchParams({ q: query, page, source: cacheSource }))
      if (rev !== revision) return
      library(result)
    }
    showError('')
    val('live', '更新于 ' + new Date().toLocaleTimeString('zh-CN', { hour12: false }))
  } catch (err) { if (token && rev === revision) showError(err.message) }
  finally { if (rev === revision) loading = false }
}

function navigate() {
  if (!token || $('shell').hidden) return
  const key = location.hash.slice(1)
  view = Object.hasOwn(views, key) ? key : 'overview'
  for (const k of Object.keys(views)) $(k).hidden = k !== view
  for (const link of document.querySelectorAll('nav a')) {
    if (link.hash === '#' + view) link.setAttribute('aria-current', 'page')
    else link.removeAttribute('aria-current')
  }
  val('title', views[view][0])
  val('intro', views[view][1])
  $('add').hidden = !['overview', 'users'].includes(view)
  window.scrollTo(0, 0)
  refresh()
}

$('auth').onsubmit = async e => {
  e.preventDefault()
  const b = e.currentTarget.querySelector('button')
  if (b.disabled) return
  b.disabled = true
  token = $('token').value.trim()
  $('token').value = ''
  try {
    await api('admin/status')
    try { localStorage.setItem(STORAGE_KEY, token) } catch {}
    $('login').hidden = true
    $('shell').hidden = false
    navigate()
  } catch { if (token) logout('连接失败，请检查服务和管理令牌。') }
  finally { b.disabled = false }
}
$('logout').onclick = () => logout()
$('refresh').onclick = () => refresh()
window.onhashchange = navigate
setInterval(() => { if (['overview', 'logs', 'users'].includes(view)) refresh(true) }, 4000)

;(async () => {
  let saved = ''
  try { saved = (localStorage.getItem(STORAGE_KEY) || '').trim() } catch {}
  if (!saved) return
  token = saved
  try {
    await api('admin/status')
    $('login').hidden = true
    $('shell').hidden = false
    navigate()
  } catch { if (token) logout('登录已失效，请重新输入管理令牌。') }
})()
