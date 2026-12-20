'use strict'

const $ = id => document.getElementById(id)
const val = (id, text) => { $(id).textContent = text }
const num = n => Number(n).toLocaleString('zh-CN')
const date = ms => new Date(ms).toLocaleString('zh-CN', { hour12: false, timeZone: 'Asia/Shanghai' })
const bytes = n => {
  const k = Math.min(4, Math.floor(Math.log(Math.max(1,n)) / Math.log(1024)))
  return (n / 1024 ** k).toFixed(k ? 1 : 0) + ' ' + ['B','KB','MB','GB','TB'][k]
}
const views = {
  overview: ['运行概览','查看共享缓存服务本次启动后的访问情况。'],
  users: ['用户管理','为不同应用签发 API Key，分别设置权限、请求速率和每日额度。'],
  cache: ['缓存库','查询服务端的文件指纹、媒体身份与可用素材。'],
  logs: ['请求日志','显示最近的已授权请求和限流结果，时间为北京时间。'],
  settings: ['系统设置','管理用户共享的请求上限和日志保留数量。']
}
let token = '', view = '', revision = 0, loading = false, busy = false
let users = [], logs = [], page = 1, query = '', cacheSource = 'all', editing, settingsLoaded = false, toastTimer

function el(tag, text, cls) {
  const node = document.createElement(tag)
  if (text != null) node.textContent = text
  if (cls) node.className = cls
  return node
}
function button(label, fn, cls) {
  const b = el('button',label,cls)
  b.type = 'button'
  b.onclick = fn
  return b
}
function tag(label, cls='') { return el('span',label,'tag '+cls) }
function pair(a,b) {
  const d=el('div')
  d.append(el('strong',a),el('small',b))
  d.title=a
  return d
}
function short(hash) {
  const c=el('code',hash.slice(0,9)+'…'+hash.slice(-5))
  c.title=hash
  return c
}
function table(id, headers, rows, empty) {
  const host=$(id)
  if (!rows.length) {
    host.replaceChildren(el('p',empty,'empty'))
    return
  }
  const div=el('div',null,'scroll'), grid=el('table')
  const head=grid.createTHead().insertRow(), body=grid.createTBody()
  for(const header of headers) head.append(el('th',header))
  for(const row of rows){
    const tr=body.insertRow()
    row.forEach((item,i)=>{
      const td=tr.insertCell()
      td.dataset.title=headers[i]
      td.append(...(Array.isArray(item)?item:[item]))
    })
  }
  div.append(grid)
  host.replaceChildren(div)
}
function showError(msg) {
  if($('modal').open) return val('modal-error',msg)
  $('error').hidden=!msg
  val('error',msg)
}
function toast(msg){
  clearTimeout(toastTimer)
  val('toast',msg)
  $('toast').hidden=false
  toastTimer=setTimeout(()=>$('toast').hidden=true,2800)
}
const STORAGE_KEY = 'yamm_om_admin_token'
function logout(message=''){
  try{localStorage.removeItem(STORAGE_KEY)}catch{}
  revision++
  token=''
  users=[]
  logs=[]
  editing=null
  settingsLoaded=false
  $('modal').close()
  $('result').replaceChildren()
  $('token').value=''
  $('shell').hidden=true
  $('login').hidden=false
  $('toast').hidden=true
  for(const id of ['accounts','events','latest','library']) $(id).replaceChildren()
  val('auth-error',message)
  $('token').focus()
}

async function api(path,method='GET',body){
  const session=token
  const res=await fetch('./api/om-cache/'+path,{
    method,redirect:'error',credentials:'omit',cache:'no-store',
    headers:{Authorization:'Bearer '+session,...(body?{'Content-Type':'application/json'}:{})},
    body:body?JSON.stringify(body):undefined
  })
  if(!session || session!==token)throw Error('登录已结束')
  if(res.status===401 || res.status===403){
    logout('管理令牌无效，请重新输入。')
    throw Error('登录已结束')
  }
  if(!res.ok) throw Error(({400:'参数有误，请检查输入范围',404:'记录不存在，请刷新后重试'})[res.status]||'请求失败，HTTP '+res.status)
  return res.status===204?null:res.json()
}
function overview(s){
  const t=s.totals
  val('qps',num(s.qps))
  val('active','近一分钟活跃来源 '+num(s.active))
  val('rate',t.lookups?(t.hits*100/t.lookups).toFixed(1)+'%':'—')
  val('hits','命中 '+num(t.hits)+' / '+num(t.lookups)+' 次')
  val('count',num(s.clients))
  val('today','当前用户今日查询 '+num(s.queries_today)+' 次')
  val('entries',num(s.entries))
  val('volume','跨云别名 '+num(s.fingerprints||0)+' · 115 FF '+num(s.ff_cache||0))
  val('accepted','已接受 '+num(t.requests)+' 次')
  val('blocked','限流 '+num(t.limited)+' 次')
  val('traffic','上传 '+bytes(t.uploaded)+' · 下载 '+bytes(t.downloaded))
}
const operations={lookup:'指纹查询',publish:'元数据回填',download:'素材下载',upload:'素材上传'}
function logTable(){
  const q=$('log-query').value.trim().toLowerCase(),filter=$('filter').value
  const latest=view==='overview'
  const data=latest?logs.slice(0,8):logs.filter(e=>
    (e.name+' '+e.resource).toLowerCase().includes(q) &&
    (!filter || filter===String(e.status) || filter===e.outcome || (filter==='error' && e.status>=400 && ![428,429].includes(e.status))))
  const rows=data.map(e=>{
    const outcome=({hit:'命中',miss:'未命中',qps:'QPS 限流',daily_quota:'日额度用尽',concurrency:'并发已满'})[e.outcome] ||
      ({204:'已写入',428:'缺少素材',409:'身份冲突',200:'成功'})[e.status] || '失败'
    const color=[428,429].includes(e.status)?'warn':e.status>=400?'fail':e.outcome==='miss'?'':'ok'
    return [date(e.at),pair(e.name,e.user_id.slice(0,8)),operations[e.operation],short(e.resource),tag(e.status+' · '+outcome,color),e.ms+' ms',e.bytes?bytes(e.bytes):'—']
  })
  table(latest?'latest':'events',['时间','用户','操作类型','资源指纹','结果','耗时','素材流量'],rows,
    latest?'还没有请求。创建用户后，在 YaMM 的远程设置中填入服务地址和 API Key。':'暂无匹配的请求记录')
}
function renderUsers(){
  const q=$('user-query').value.trim().toLowerCase()
  const rows=users.filter(c=>(c.name+' '+c.id).toLowerCase().includes(q)).map(c=>{
    const expired=c.expires>0&&c.expires*1000<=Date.now()
    const status=!c.enabled?tag('已禁用'):expired?tag('已过期','warn'):tag('正常','ok')
    const quota=el('div',num(c.used)+' / '+(c.daily_quota?num(c.daily_quota):'不限'))
    if(c.daily_quota){
      const bar=el('progress')
      bar.max=c.daily_quota
      bar.value=c.used
      quota.append(bar)
    }
    const actions=[
      button('编辑',()=>edit(c)),
      button('重置密钥',()=>change(c,'reset')),
      button(c.enabled?'禁用':'启用',()=>change(c,'toggle')),
      button('删除',()=>change(c,'delete'),'danger')
    ]
    return [pair(c.name,c.id.slice(0,8)),c.writable?'读写':'只读',c.qps+' / '+(c.writable?c.write_qps:'—'),quota,status,
      c.expires?date(c.expires*1000):'长期有效',actions]
  })
  table('accounts',['用户','权限','查询 / 回填 QPS','今日查询 / 额度','状态','有效期（北京时间）','操作'],rows,
    q?'没有匹配的用户':'尚未添加用户。点击「新建用户」签发首个 API Key。')
}
function showDialog(title,form=false){
  val('modal-title',title)
  val('modal-error','')
  $('edit').hidden=!form
  $('result').hidden=form
  $('result').replaceChildren()
  if(!$('modal').open)$('modal').showModal()
}
function edit(c){
  editing=c
  const data=c||{name:'',writable:true,qps:5,write_qps:2,daily_quota:0,downloads:4,uploads:2}
  const fields=$('edit').elements
  for(const k of ['name','writable','qps','write_qps','daily_quota','downloads','uploads']) fields[k].value=String(data[k])
  fields.expires.value=data.expires?new Date((data.expires+28800)*1000).toISOString().slice(0,16):''
  val('save',c?'保存修改':'创建并签发密钥')
  showDialog(c?'编辑用户':'新建用户',true)
  fields.name.focus()
}
function keys(result){
  showDialog('已签发 API Key')
  const host=$('result')
  host.append(el('strong',result.client.name),el('p','新密钥只显示一次，请立即保存。关闭后只能重置密钥。'))
  const field=el('label','API Key'),input=el('input')
  input.readOnly=true
  input.value=result.token
  input.onclick=()=>input.select()
  field.append(input)
  host.append(field,button('复制 API Key',async e=>{
    const b=e.currentTarget
    try{await navigator.clipboard.writeText(result.token);b.textContent='已复制'}
    catch{input.select();val('modal-error','已选中密钥，请手动复制。')}
  }))
  host.append(button('已保存，关闭',()=>$('modal').close(),'primary'))
}
async function mutate(action){
  if(busy || !token)return
  busy=true
  revision++
  loading=false
  $('save').disabled=true
  showError('')
  try{await action()}
  catch(err){if(token)showError(err.message);return}
  finally{busy=false;$('save').disabled=false}
  await refresh()
}
async function change(c,action){
  const hint=action==='reset'?'重置密钥后旧密钥将失效':action==='delete'?'删除用户会立即停用该用户的 API Key，已上传的缓存会保留':c.enabled?'禁用后密钥将暂停使用':'将恢复该用户的访问权限'
  if(!confirm('「'+c.name+'」'+hint+'。确认继续？'))return
  await mutate(async()=>{
    const path='clients/'+c.id
    if(action==='reset') keys(await api(path+'/reset','POST'))
    else if(action==='delete'){await api(path,'DELETE');toast('用户已删除')}
    else{await api(path,'PATCH',{enabled:!c.enabled});toast('用户状态已更新')}
  })
}
$('edit').onsubmit=e=>{
  e.preventDefault()
  const fields=e.currentTarget.elements
  const data={name:fields.name.value.trim(),writable:fields.writable.value==='true',
    expires:fields.expires.value?Date.parse(fields.expires.value+':00+08:00')/1000:0}
  for(const k of ['qps','write_qps','daily_quota','downloads','uploads'])data[k]=Number(fields[k].value)
  if(!data.name)return showError('请填写用户名')
  if(editing?.writable && !data.writable && !confirm('改为只读将立即关闭该用户的回填权限，确认继续？'))return
  mutate(async()=>{
    const result=await api(editing?'clients/'+editing.id:'clients',editing?'PATCH':'POST',data)
    if(result.token)keys(result)
    else{$('modal').close();toast('已保存用户设置')}
  })
}
$('modal').onclose=()=>{if(!$('modal').open){$('result').replaceChildren();editing=null}}
$('modal').oncancel=e=>{if(busy)e.preventDefault()}
$('close').onclick=()=>{if(!busy)$('modal').close()}
$('add').onclick=()=>{if(!busy)edit(null)}
$('user-query').oninput=renderUsers
$('log-query').oninput=logTable
$('filter').onchange=logTable
function sourceTag(c){
  if(c.source==='ff') return tag('115 FF 缓存','warn')
  if(c.source==='alias') return tag('115 跨云别名','ok')
  return tag(c.hash_type===2?'115 OM':'光鸭 OM','')
}
async function detail(item){
  showDialog(item.name)
  const rev=revision
  try{
    const data=await api('admin/entries/'+item.sha1)
    if(rev!==revision||!$('modal').open)return
    const host=$('result')
    if(data.source==='ff'){
      host.append(
        el('p','来源'),sourceTag({source:'ff',hash_type:data.hash_type}),
        el('p','115 SHA-1'),el('code',data.sha1),
        el('p','文件大小'),el('strong',bytes(data.size)),
        el('p','MediaTidy FF 探测信息'),el('pre',JSON.stringify(data.probe,null,2))
      )
      return
    }
    const roles={nfo:'NFO',mediainfo:'媒体信息',tvshow:'剧集 NFO',poster:'海报',fanart:'背景图',still:'剧照',logo:'标志图'}
    host.append(el('p','SHA-1'),el('code',item.sha1))
    if(data.aliases && data.aliases.length){
      host.append(el('p','已关联跨云指纹别名'),el('pre',JSON.stringify(data.aliases,null,2)))
    }
    host.append(el('p','已缓存素材'),el('strong',Object.keys(data.assets||{}).map(k=>roles[k]||k).join(' · ')||'暂无'),
      el('p','媒体身份和归档资料'),el('pre',JSON.stringify({identity:data.identity,metadata:data.archive_metadata},null,2)))
  }catch(err){if(token)showError(err.message)}
}
function library(data){
  const kindLabel=c=>c.source==='ff'?'FF 探测':c.kind==='movie'?'电影':'剧集'
  const rows=data.entries.map(c=>[
    pair(c.name,kindLabel(c)),
    sourceTag(c),
    c.tmdb_id?String(c.tmdb_id):'—',
    short(c.sha1),
    bytes(c.size),
    c.source==='ff'?'FF 探测':c.assets+' 项',
    button('查看资料',()=>detail(c))
  ])
  table('library',['名称','来源','TMDB ID','SHA-1','文件大小','缓存素材','操作'],rows,'没有匹配的缓存条目')
  const pages=Math.max(1,Math.ceil(data.total/data.page_size))
  val('pages','共 '+num(data.total)+' 条 · 第 '+page+' / '+pages+' 页')
  $('prev').disabled=page===1
  $('next').disabled=page>=pages
}
$('search').onsubmit=e=>{e.preventDefault();page=1;query=$('query').value.trim();cacheSource=$('cache-source').value;refresh()}
$('cache-source').onchange=()=>{page=1;cacheSource=$('cache-source').value;refresh()}
$('clear').onclick=()=>{$('query').value='';$('cache-source').value='all';cacheSource='all';$('search').requestSubmit()}
$('prev').onclick=()=>{page--;refresh()}
$('next').onclick=()=>{page++;refresh()}
$('prefs').onsubmit=e=>{
  e.preventDefault()
  const fields=e.currentTarget.elements
  const data={global_qps:Number(fields.global_qps.value),log_capacity:Number(fields.log_capacity.value)}
  if(!data.log_capacity && !confirm('立即清空请求日志并停止记录？'))return
  mutate(async()=>{await api('admin/settings','PUT',data);toast('已保存全局设置')})
}
async function refresh(auto=false){
  if(!token || busy || (auto && (loading||document.hidden||$('modal').open)))return
  const rev=++revision
  loading=true
  try{
    if(view==='overview'||view==='settings'){
      const s=await api('admin/status')
      if(rev!==revision)return
      if(view==='overview')overview(s)
      else if(!settingsLoaded||!auto){
        for(const k of ['global_qps','log_capacity']) $('prefs').elements[k].value=s.settings[k]
        settingsLoaded=true
        val('origin',location.origin+location.pathname.replace(/\/$/,''))
      }
    }
    if(view==='users'){
      const list=await api('clients')
      if(rev!==revision)return
      users=list.clients
      renderUsers()
    }
    if(view==='logs'||view==='overview'){
      const result=await api('admin/logs'+(view==='overview'?'?limit=8':''))
      if(rev!==revision)return
      logs=result.logs
      logTable()
    }
    if(view==='cache'){
      const result=await api('admin/entries?'+new URLSearchParams({q:query,page,source:cacheSource}))
      if(rev!==revision)return
      library(result)
    }
    showError('')
    val('live','更新于 '+new Date().toLocaleTimeString('zh-CN',{hour12:false}))
  }catch(err){if(token&&rev===revision)showError(err.message)}
  finally{if(rev===revision)loading=false}
}
function navigate(){
  if(!token||$('shell').hidden)return
  const key=location.hash.slice(1)
  view=Object.hasOwn(views,key)?key:'overview'
  for(const k of Object.keys(views))$(k).hidden=k!==view
  for(const link of document.querySelectorAll('nav a')){
    if(link.hash==='#'+view)link.setAttribute('aria-current','page')
    else link.removeAttribute('aria-current')
  }
  val('title',views[view][0])
  val('intro',views[view][1])
  $('add').hidden=!['overview','users'].includes(view)
  window.scrollTo(0,0)
  refresh()
}
$('auth').onsubmit=async e=>{
  e.preventDefault()
  const b=e.currentTarget.querySelector('button')
  if(b.disabled)return
  b.disabled=true
  token=$('token').value.trim()
  $('token').value=''
  try{
    await api('admin/status')
    try{localStorage.setItem(STORAGE_KEY,token)}catch{}
    $('login').hidden=true
    $('shell').hidden=false
    navigate()
  }catch{if(token)logout('连接失败，请检查服务和管理令牌。')}
  finally{b.disabled=false}
}
$('logout').onclick=()=>logout()
$('refresh').onclick=()=>refresh()
window.onhashchange=navigate
setInterval(()=>{if(['overview','logs','users'].includes(view))refresh(true)},4000)
;(async()=>{
  let saved=''
  try{saved=(localStorage.getItem(STORAGE_KEY)||'').trim()}catch{}
  if(!saved)return
  token=saved
  try{
    await api('admin/status')
    $('login').hidden=true
    $('shell').hidden=false
    navigate()
  }catch{if(token)logout('登录已失效，请重新输入管理令牌。')}
})()
