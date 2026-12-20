import * as React from "react"
import { createPortal } from "react-dom"
import { ChevronDown, Search, Settings2 } from "lucide-react"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import { Sheet } from "@/components/ui/sheet"
import { toast } from "@/components/ui/toaster"
import { api, fmtBytes, fmtTime } from "@/lib/api"
import { MediaPoster } from "@/components/MediaPoster"
import { Progress } from "@/components/ui/progress"

type CacheQuery = { page: number; filters: URLSearchParams }
type StartupStats = { files: number; bytes: number; capacity: number; layouts: number }
type StartupEntry = {
  head_bytes: number
  tail_bytes: number
  cluster_bytes: number
  p2_bytes: number
  stored_bytes: number
  segments: number
  last_used: number | null
  expires_at: number | null
}
type LayoutAnalysis = {
  format: string
  state: "ready" | "original" | "unverified"
  reason: string
  attachmentBytes?: number
  attachmentOffset?: number
  clusterOffset?: number
  savedBytes?: number
  requiredFonts?: string[]
  skippedRanges?: [number, number][]
  attachments?: { name?: string; mime?: string; size?: number; sha256?: string; offset: number }[]
}
type CachePage = {
  available?: boolean
  page: number
  pages: number
  total: number
  hits: number
  local_startup?: StartupStats
  items: {
    sha1: string
    hash_type: number
    media_name: string
    strm_name: string
    size: number
    tmdb_id: number | null
    assets: string[]
    startup?: StartupEntry | null
    mkv_layout?: { attachmentOffset?: number; attachmentBytes?: number; clusterOffset?: number } | null
    analysis?: LayoutAnalysis
    hits: number
    last_used: number | null
  }[]
}
type CacheResult = { request: CacheQuery } & ({ data: CachePage; error?: never } | { error: string; data?: never })

const assetLabels: Record<string, string> = {
  nfo: "NFO", tvshow: "剧集 NFO", mediainfo: "媒体流 JSON",
  poster: "海报", fanart: "背景图", logo: "标志图", still: "剧照",
}

function binarySize(size: number) {
  if (size < 1024) return size + " B"
  if (size < 1048576) return Number((size / 1024).toFixed(1)) + " KiB"
  if (size >= 1073741824) return Number((size / 1073741824).toFixed(2)) + " GiB"
  return Number((size / 1048576).toFixed(2)) + " MiB"
}

function StartupDetails({ entry }: { entry: StartupEntry }) {
  const parts = [
    entry.head_bytes && `文件头 ${binarySize(entry.head_bytes)}`,
    entry.cluster_bytes && `首块 ${binarySize(entry.cluster_bytes)}`,
    entry.tail_bytes && `尾部 ${binarySize(entry.tail_bytes)}`,
  ].filter(Boolean)
  return (
    <div title={`${entry.segments} 段，共 ${entry.stored_bytes} 字节`}>
      {!!entry.p2_bytes && <div>P2 精简头 {binarySize(entry.p2_bytes)}</div>}
      {!!parts.length && <div>{parts.join(" · ")}</div>}
      <div className="mt-0.5 text-[11px] text-muted-foreground">
        {entry.expires_at ? `有效至 ${fmtTime(entry.expires_at)}` : "永久保留"}
        {" · "}{entry.last_used ? `最近使用 ${fmtTime(entry.last_used)}` : "尚未使用"}
      </div>
    </div>
  )
}

const originalReasons: Record<string, string> = {
  other_format: "无需处理 MKV 附件", partial_header: "文件头信息不完整",
  dependencies: "未能确认完整的字幕和字体依赖", no_front: "首个音视频块之前没有附件",
  fingerprint: "读取内容与光鸭文件指纹不一致，未保存片段",
  small: "前置附件小于 2 MiB", low_gain: "预计可跳过的数据不足 2 MiB",
  large_prefix: "保留字体后文件头仍超过 2 MiB", capacity: "本机缓存空间不足",
  evicted: "本机 P2 片段已移除",
}

function LayoutDetails({ info }: { info: LayoutAnalysis }) {
  const [expanded, setExpanded] = React.useState(false)
  const ready = info.state === "ready"
  const format = info.format === "other" ? "其他格式" : info.format
  const skipped = new Set(info.skippedRanges?.map(([offset]) => offset))
  return (
    <div className="mt-1 text-xs text-muted-foreground">
      <button type="button" className="flex items-center gap-1 py-1 text-left hover:text-foreground"
        aria-expanded={expanded} onClick={() => setExpanded(!expanded)}>
        <span>{format}{!!info.attachmentBytes && <> 前置附件 {binarySize(info.attachmentBytes)}</>} ·{" "}
          {ready ? <span className="font-medium text-emerald-600">P2 可用</span> : "保留原片"}</span>
        <ChevronDown className={expanded ? "size-3 shrink-0 rotate-180" : "size-3 shrink-0"} />
      </button>
      {expanded && <div className="grid gap-1.5 pb-1 pl-3 [overflow-wrap:anywhere]">
        {ready ? <>
          <span>可跳过 {binarySize(info.savedBytes ?? 0)} · 保留 {info.requiredFonts?.length} 个字体</span>
          <span>仅光鸭原生取链可用，实际读取量取决于播放器。</span>
        </> : <span>{originalReasons[info.reason] ?? "无法确认附件依赖"}</span>}
        {!!info.attachmentOffset && <span>附件起点 {info.attachmentOffset.toLocaleString()} 字节</span>}
        {!!info.clusterOffset && <span>首块位于 {binarySize(info.clusterOffset)}</span>}
        {!!info.attachments?.length && <div className="max-h-48 space-y-1 overflow-auto">
          {!ready && <span>以下仅列出已读取的附件</span>}
          {info.attachments.map(file => <div key={file.offset} title={file.sha256}>
            {ready && <span>{skipped.has(file.offset) ? "跳过" : "保留"} · </span>}
            {file.name || "未读取名称"}{file.size != null && <> · {binarySize(file.size)}</>}
          </div>)}
        </div>}
      </div>}
    </div>
  )
}

function StartupSettings({ initial, close, refresh }: {
  initial: StartupStats; close: () => void; refresh: (stopped: boolean) => void
}) {
  const [stats, setStats] = React.useState(initial)
  const [capacity, setCapacity] = React.useState(String(initial.capacity / 1048576))
  const [busy, setBusy] = React.useState(false)
  const [error, setError] = React.useState("")
  const mib = Number(capacity)
  const valid = capacity.trim() !== "" && Number.isSafeInteger(mib) && mib >= 0 && mib < 2 ** 43
  const excess = valid && mib > 0 ? stats.bytes - mib * 1048576 : 0

  const submit = async (target: "capacity" | "spans" | "layouts") => {
    const saving = target === "capacity"
    if (busy || (saving && !valid)) return
    const question = saving
      ? excess > 0 && `缩小容量将按最近使用时间移除至少 ${binarySize(excess)} 的起播片段。确认保存？`
      : target === "spans"
        ? "确认清空本机起播片段（含 P2）并停止补读？附件分析、直链、OM 媒体资料及原片都会保留。"
        : "确认清空本机布局、附件分析及对应的 P2 片段？普通起播片段、直链和原片都会保留。"
    if (question && !window.confirm(question)) return
    setBusy(true)
    setError("")
    try {
      const next = await api<StartupStats & { evicted?: number }>(
        saving ? "/api/om-cache/startup/settings" : "/api/om-cache/startup/clear", {
          method: "POST", timeoutMs: 120000,
          body: JSON.stringify(saving ? { capacity_mib: mib, confirm: excess > 0 } : { target }),
        })
      setStats(next)
      if (saving) setCapacity(String(next.capacity / 1048576))
      toast.success(saving ? (next.evicted ? `容量已更新，已移除 ${next.evicted} 个文件的片段` : "容量已保存")
        : target === "spans" ? "已清空本机起播片段" : "已清空本机 MKV 布局")
      refresh(target === "spans")
    } catch (e) {
      setError(e instanceof Error ? e.message : "起播缓存操作失败")
    } finally {
      setBusy(false)
    }
  }

  return createPortal(<Sheet open title="本机起播缓存" onOpenChange={v => { if (!v && !busy) close() }}>
    <div className="space-y-4 text-[13px]">
      <form className="space-y-3" onSubmit={e => { e.preventDefault(); void submit("capacity") }}>
        <p className="tabular-nums">已缓存 {stats.files.toLocaleString("zh-CN")} 个文件，使用 {binarySize(stats.bytes)}</p>
        <label className="grid gap-1.5">片段容量上限（MiB）
          <Input type="number" min={0} step={1} required disabled={busy} value={capacity}
            onChange={e => setCapacity(e.target.value)} />
        </label>
        <p className="text-xs leading-relaxed text-muted-foreground">
          本机片段永久保留。默认 2048 MiB，填 0 不限制容量。写满后，新入库的文件会替换最久未使用的片段，历史补读会停止。
        </p>
        {valid && mib === 0 && <p className="text-xs text-amber-600">不限制容量可能占满磁盘，请留意可用空间。</p>}
        {excess > 0 && <p role="alert" className="text-xs text-amber-600">保存后将按文件移除至少 {binarySize(excess)} 的片段。</p>}
        <Button type="submit" disabled={busy || !valid || mib * 1048576 === stats.capacity}>保存容量</Button>
      </form>
      <div className="space-y-3 border-t pt-4">
        <div className="flex items-center justify-between gap-2">
          <span>本机起播片段 · {binarySize(stats.bytes)}</span>
          <Button variant="outline" size="sm" disabled={busy} onClick={() => submit("spans")}>清空片段</Button>
        </div>
        <div className="flex items-center justify-between gap-2">
          <span>布局与附件分析 · {stats.layouts.toLocaleString("zh-CN")} 条</span>
          <Button variant="outline" size="sm" disabled={busy || !stats.layouts} onClick={() => submit("layouts")}>清空布局</Button>
        </div>
        <p className="text-xs text-muted-foreground">布局按文件指纹永久保存，单独计数。上述操作只影响本机起播缓存。</p>
      </div>
      {error && <p role="alert" className="text-destructive">{error}</p>}
    </div>
  </Sheet>, document.body)
}

const backfillScopes = [
  { value: "1d", label: "1 天" },
  { value: "7d", label: "7 天" },
  { value: "30d", label: "1 个月" },
  { value: "all", label: "全库" },
] as const
type BackfillScope = (typeof backfillScopes)[number]["value"]
type Backfill = {
  state: "idle" | "running" | "paused" | "done" | "stopped" | "full" | "unavailable"
  total: number; stored: number; skipped: number; failed: number; preferred: number
  message: string; bytes: number; scope: BackfillScope | "48h"; since: number | null; until: number
}

function StartupBackfill({ refresh }: { refresh: () => void }) {
  const [job, setJob] = React.useState<Backfill>()
  const [scope, setScope] = React.useState<BackfillScope>("1d")
  const [error, setError] = React.useState("")
  const [changing, setChanging] = React.useState(false)
  const serial = React.useRef(0)
  const reload = React.useRef(refresh)
  reload.current = refresh
  React.useEffect(() => {
    if (changing) return
    let timer: ReturnType<typeof setTimeout>
    const controller = new AbortController()
    const poll = async () => {
      const id = ++serial.current
      try {
        const next = await api<Backfill>("/api/om-cache/startup", { signal: controller.signal })
        if (id !== serial.current || controller.signal.aborted) return
        setJob(next)
        setError("")
        if (next.state === "running" || job?.state === "running") reload.current()
        if (next.state === "running") timer = setTimeout(poll, 5000)
      } catch (e) {
        if (!controller.signal.aborted && id === serial.current) {
          setError(e instanceof Error ? e.message : "读取补缓存进度失败")
          timer = setTimeout(poll, 10000)
        }
      }
    }
    void poll()
    return () => { clearTimeout(timer); controller.abort() }
  }, [changing, job?.state])

  const change = async (action: "start" | "pause" | "resume" | "stop") => {
    if (changing) return
    ++serial.current
    setChanging(true)
    try {
      const range = action === "start" ? `&scope=${scope}` : ""
      setJob(await api<Backfill>(`/api/om-cache/startup?action=${action}${range}`, { method: "POST" }))
      setError("")
      refresh()
    } catch (e) {
      setError(e instanceof Error ? e.message : "补缓存操作失败")
    } finally {
      setChanging(false)
    }
  }
  if (!job || job.state === "unavailable") return error ? <p role="alert">{error}</p> : null
  const running = job.state === "running"
  const paused = job.state === "paused"
  const active = running || paused
  const rangeLabel = backfillScopes.find(option => option.value === job.scope)?.label ?? "48 小时"
  const state = { running: "进行中", paused: "已暂停", done: "已完成", full: "空间不足", stopped: "已停止", idle: "未启动" }[job.state]
  return (
    <section className="space-y-2 rounded-lg border bg-muted/20 px-3 py-3 text-xs text-muted-foreground">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <span className="font-medium text-foreground">起播片段补缓存 · {state}</span>
        <div className="flex flex-wrap items-center gap-2">
          {active ? <>
            <span>{job.scope === "all" ? "全库" : `近 ${rangeLabel}入库`}</span>
            <Button size="sm" variant="outline" disabled={changing} onClick={() => change(running ? "pause" : "resume")}>{running ? "暂停" : "继续"}</Button>
            <Button size="sm" variant="outline" disabled={changing} onClick={() => change("stop")}>停止补读</Button>
          </> : <>
            <div role="radiogroup" aria-label="入库范围" className="inline-flex rounded-md border bg-background p-0.5">
              {backfillScopes.map(option => (
                <label key={option.value} className="cursor-pointer">
                  <input className="peer sr-only" type="radio" name="backfill-scope" value={option.value}
                    checked={scope === option.value} disabled={changing} onChange={() => setScope(option.value)} />
                  <span className="block whitespace-nowrap rounded px-2.5 py-1 font-medium hover:bg-accent peer-checked:bg-primary/10 peer-checked:text-primary peer-focus-visible:ring-2 peer-focus-visible:ring-ring">
                    {option.label}
                  </span>
                </label>
              ))}
            </div>
            <Button size="sm" variant="outline" disabled={changing} onClick={() => change("start")}>开始补读</Button>
          </>}
        </div>
      </div>
      <p>按入库时间筛选，优先最近播放和追更剧集。仅在空闲时补缺失片段，遇到播放或整理自动让路。只保存在本机。</p>
      {!active && scope === "30d" && <p>1 个月按点击开始前的 30 天计算。</p>}
      {!active && scope === "all" && <p className="text-foreground">全库补读可能产生较多下行流量。空间不足时自动停止，保留已有片段。</p>}
      {job.state !== "idle" && <>
        <p className="tabular-nums">{job.scope === "all" ? "全库 · 截至 " : `${fmtTime(job.since)} 至 `}{fmtTime(job.until)} · 已处理 {job.stored + job.skipped + job.failed} / {job.total} · 优先项 {job.preferred} · 已补 {job.stored}（{binarySize(job.bytes)}） · 跳过 {job.skipped} · 失败 {job.failed}</p>
        {job.message && <p role="status" className="text-foreground">{job.message}</p>}
      </>}
      {error && <p role="alert" className="text-destructive">{error}</p>}
    </section>
  )
}

export function OmLibrary({ refresh }: { refresh: number }) {
  const [progress, setProgress] = React.useState(0)
  const [settings, setSettings] = React.useState<StartupStats>()
  const [backfillKey, setBackfillKey] = React.useState(0)
  const [request, setRequest] = React.useState<CacheQuery>(() => ({ page: 1, filters: new URLSearchParams() }))
  const [result, setResult] = React.useState<CacheResult | null>(null)
  const current = result?.request === request ? result : null
  const data = current?.data
  const loading = current === null
  const page = data?.page ?? request.page

  React.useEffect(() => {
    const controller = new AbortController()
    const params = new URLSearchParams(request.filters)
    params.set("page", String(request.page))
    api<CachePage>(`/api/om-cache/entries?${params}`, { signal: controller.signal })
      .then(data => {
        if (!controller.signal.aborted) setResult({ request, data })
      })
      .catch(error => {
        if (!controller.signal.aborted) {
          setResult({ request, error: error instanceof Error ? error.message : "查询 OM 缓存失败" })
        }
      })
    return () => controller.abort()
  }, [request, refresh, progress])

  const load = (nextPage = page, filters = request.filters) => {
    setRequest({ page: nextPage, filters })
  }

  const search = (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    const filters = new URLSearchParams()
    for (const [field, input] of new FormData(event.currentTarget)) {
      const value = String(input).trim()
      if (value) filters.set(field, field === "tmdb_id" ? String(Number(value)) : value)
    }
    load(1, filters)
  }

  return (
    <Card className="min-w-0">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-sm font-semibold">本地缓存库</h2>
        {data?.local_startup && <div className="flex flex-wrap items-center gap-2.5 text-xs tabular-nums text-muted-foreground">
          <span>本机起播片段 · <span className="font-mono text-foreground">{data.local_startup.files.toLocaleString("zh-CN")}</span> 个文件 · <span className="font-mono text-emerald-600 dark:text-emerald-300">{binarySize(data.local_startup.bytes)}</span> / <span className="font-mono">{data.local_startup.capacity ? binarySize(data.local_startup.capacity) : "不限容量"}</span></span>
          <Button variant="outline" size="sm" onClick={() => setSettings(data.local_startup)}><Settings2 /> 起播缓存设置</Button>
        </div>}
      </div>
      {data?.local_startup && data.local_startup.capacity > 0 && (
        <Progress value={(data.local_startup.bytes / data.local_startup.capacity) * 100} />
      )}
      {settings && <StartupSettings initial={settings} close={() => setSettings(undefined)} refresh={stopped => {
        if (stopped) setBackfillKey(n => n + 1)
        setProgress(n => n + 1)
      }} />}
      <StartupBackfill key={backfillKey} refresh={() => setProgress(n => n + 1)} />
      <form onSubmit={search} onReset={() => load(1, new URLSearchParams())}
        className="grid grid-cols-1 gap-2 sm:grid-cols-2 lg:grid-cols-[minmax(0,4fr)_minmax(0,2.5fr)_minmax(0,4fr)_minmax(0,2.5fr)_auto] lg:items-end">
        <label className="grid gap-1.5 text-xs font-medium">
          媒体资源名称
          <Input name="name" placeholder="例如 蜘蛛侠" maxLength={256} />
        </label>
        <label className="grid gap-1.5 text-xs font-medium">
          TMDB 号
          <Input name="tmdb_id" type="number" min={1} max={2147483647} step={1} placeholder="例如 969681" />
        </label>
        <label className="grid gap-1.5 text-xs font-medium">
          SHA-1
          <Input name="sha1" placeholder="40 位文件哈希" maxLength={40} pattern="[0-9A-Fa-f]{40}"
            spellCheck={false} autoComplete="off" />
        </label>
        <label className="grid gap-1.5 text-xs font-medium">
          网盘来源
          <select
            name="hash_type"
            defaultValue=""
            className="h-9 rounded-md border border-input bg-background px-2.5 text-xs text-foreground shadow-xs focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
          >
            <option value="">全部来源</option>
            <option value="3">光鸭 (PikPak)</option>
            <option value="2">115 (标准 SHA-1)</option>
          </select>
        </label>
        <div className="flex items-center gap-2">
          <Button type="submit"><Search /> 查询</Button>
          <Button type="reset" variant="outline">清除条件</Button>
        </div>
        <div className="col-span-full flex flex-wrap items-center gap-x-4 gap-y-1.5 text-xs">
          <label className="inline-flex items-center gap-1.5 font-medium">
            <input type="checkbox" name="startup_only" value="true" className="accent-primary" />
            仅看有起播片段的资源
          </label>
          <span className="text-muted-foreground">生成 STRM 时复用 OneMedia 已读的文件头、尾部数据和 MKV 大附件后的首个音视频片段。手动补缓存会跳过本机已有有效片段的资源。</span>
        </div>
      </form>

      {current?.error && <p role="alert" className="text-xs text-destructive">{current.error}</p>}
      {(loading || data) && (
        <p role="status" className="text-xs tabular-nums text-muted-foreground">
          {loading ? "正在查询 OM 缓存…" : data?.available === false ? "OM 缓存库暂不可用" :
            data && `第 ${page} / ${data.pages} 页 · ${data.total.toLocaleString("zh-CN")} 个版本 · STRM 累计命中 ${data.hits.toLocaleString("zh-CN")} 次`}
        </p>
      )}
      {data && data.available !== false && (
        <div className="overflow-x-auto rounded-lg border border-border">
          <table aria-label="OM 缓存版本" className="w-full border-collapse text-[13px] max-lg:block lg:min-w-[46rem]">
            <thead className="max-lg:sr-only">
              <tr className="whitespace-nowrap border-b border-border bg-secondary/60 text-xs text-muted-foreground">
                <th scope="col" className="px-3 py-2.5 text-left font-medium">资源 / 版本</th>
                <th scope="col" className="px-3 py-2.5 text-left font-medium">TMDB 号</th>
                <th scope="col" className="px-3 py-2.5 text-left font-medium">来源 / 文件哈希</th>
                <th scope="col" className="px-3 py-2.5 text-left font-medium">缓存内容</th>
                <th scope="col" className="px-3 py-2.5 text-left font-medium">本机起播片段</th>
                <th scope="col" className="px-3 py-2.5 text-right font-medium">STRM 命中</th>
              </tr>
            </thead>
            <tbody className="max-lg:block">
              {data.items.length ? data.items.map(item => (
                <tr key={item.sha1} className="border-b border-border last:border-0 hover:bg-accent/50 max-lg:flex max-lg:flex-col max-lg:gap-1.5 max-lg:p-3">
                  <td className="break-all lg:px-3 lg:py-2.5">
                    <div className="flex items-start gap-3">
                      <MediaPoster
                        tmdbId={item.tmdb_id}
                        sha1={item.sha1}
                        text={item.strm_name}
                        alt={item.media_name}
                      />
                      <div className="min-w-0 flex-1">
                        <div className="font-medium leading-snug">{item.media_name}</div>
                        <div className="mt-0.5 text-xs text-muted-foreground">{item.strm_name} · <span className="font-mono whitespace-nowrap">{fmtBytes(item.size)}</span></div>
                      </div>
                    </div>
                  </td>
                  <td className="font-mono tabular-nums max-lg:text-xs lg:px-3 lg:py-2.5 text-amber-700 dark:text-amber-300/90"><span className="lg:hidden font-sans text-muted-foreground">TMDB 号 </span>{item.tmdb_id ?? "—"}</td>
                  <td className="lg:w-56 lg:px-3 lg:py-2.5">
                    <div className="flex items-center gap-1.5">
                      {item.hash_type === 3 ? (
                        <span className="inline-flex shrink-0 items-center rounded-md border border-amber-500/30 bg-amber-500/10 px-1.5 py-0.5 text-[11px] font-medium text-amber-700 dark:border-amber-400/30 dark:bg-amber-400/10 dark:text-amber-300">
                          光鸭
                        </span>
                      ) : item.hash_type === 2 ? (
                        <span className="inline-flex shrink-0 items-center rounded-md border border-sky-500/30 bg-sky-500/10 px-1.5 py-0.5 text-[11px] font-medium text-sky-700 dark:border-sky-400/30 dark:bg-sky-400/10 dark:text-sky-300">
                          115
                        </span>
                      ) : (
                        <span className="inline-flex shrink-0 items-center rounded-md border border-border bg-secondary/60 px-1.5 py-0.5 text-[11px] font-medium text-muted-foreground">
                          SHA-1
                        </span>
                      )}
                      <span className="text-xs text-muted-foreground">
                        {item.hash_type === 3 ? "PikPak SHA-1" : item.hash_type === 2 ? "标准 SHA-1" : "SHA-1"}
                      </span>
                    </div>
                    <span className="mt-1 block select-all break-all font-mono text-xs">{item.sha1}</span>
                  </td>
                  <td className="text-xs lg:px-3 lg:py-2.5">
                    <div className="flex flex-wrap gap-1">
                      {item.assets.map(asset => assetLabels[asset]).filter(Boolean).length ? (
                        item.assets.map(asset => assetLabels[asset]).filter(Boolean).map(label => (
                          <span key={label} className="inline-flex rounded-md border border-emerald-500/25 bg-emerald-500/10 px-1.5 py-0.5 text-[11px] font-medium text-emerald-700 dark:border-emerald-400/25 dark:bg-emerald-400/10 dark:text-emerald-300">
                            {label}
                          </span>
                        ))
                      ) : (
                        <span className="text-muted-foreground">仅归档资料</span>
                      )}
                    </div>
                  </td>
                  <td className="text-xs tabular-nums lg:whitespace-nowrap lg:px-3 lg:py-2.5">
                    <span className="lg:hidden">本机起播片段 · </span>
                    {item.startup ? <StartupDetails entry={item.startup} /> :
                      <span className="text-muted-foreground">{data.local_startup ? "未缓存片段" : "暂不可用"}</span>}
                    {item.analysis ? <LayoutDetails info={item.analysis} /> : !!item.mkv_layout?.attachmentBytes && (
                      <div className="mt-1 text-[11px] text-muted-foreground" title={`附件起始偏移 ${item.mkv_layout.attachmentOffset} 字节`}>
                        MKV 前置附件 {binarySize(item.mkv_layout.attachmentBytes)}
                        {item.mkv_layout.clusterOffset != null && <> · 首块位于 {binarySize(item.mkv_layout.clusterOffset)}</>}
                      </div>
                    )}
                  </td>
                  <td className="tabular-nums max-lg:flex max-lg:items-center max-lg:gap-1 max-lg:text-xs lg:px-3 lg:py-2.5 lg:text-right">
                    <span className="lg:hidden">STRM 命中</span>{item.hits}
                    {!!item.last_used && <div className="whitespace-nowrap text-[11px] text-muted-foreground max-lg:ml-auto">{fmtTime(item.last_used)}</div>}
                  </td>
                </tr>
              )) : (
                <tr>
                  <td colSpan={6} className="py-8 text-center text-xs text-muted-foreground">
                    {request.filters.has("startup_only") && !data.local_startup ? "本机起播片段暂不可用" :
                      request.filters.size ? "没有符合条件的缓存" : "暂无光鸭 OM 缓存，确认归档或生成 STRM 后会在这里显示"}
                  </td>
                </tr>
              )}
            </tbody>
          </table>
        </div>
      )}
      <nav aria-label="OM 缓存分页" className="flex flex-wrap justify-end gap-2">
        <Button type="button" variant="outline" size="sm" disabled={!data || page <= 1} onClick={() => load(page - 1)}>上一页</Button>
        <Button type="button" variant="outline" size="sm" disabled={!data || page >= data.pages} onClick={() => load(page + 1)}>下一页</Button>
      </nav>
    </Card>
  )
}
