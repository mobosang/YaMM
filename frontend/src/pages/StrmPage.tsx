import * as React from "react"
import { createPortal } from "react-dom"
import { ArrowLeft, ArrowUpRight, Plus, FolderCog, Play, Square, Eye, Trash2, RefreshCw, LoaderCircle, ScrollText, Search, Settings2 } from "lucide-react"
import { MediaPoster } from "@/components/MediaPoster"
import { Progress } from "@/components/ui/progress"
import { toast } from "@/components/ui/toaster"
import { StrmPlanCard, runLabels, type StrmPlan } from "@/components/StrmPlanCard"
import { TmdbRequestLog } from "@/components/TmdbRequestLog"
import { api, fmtBytes, fmtTime } from "@/lib/api"
import { useLiveStatus } from "@/lib/use-live-status"
import { Card, CardHeader, CardTitle } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Input, Textarea } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"
import { Badge } from "@/components/ui/badge"
import { Sheet } from "@/components/ui/sheet"

// Keep the fixed panels outside the animated, scrollable card list.
function StrmSheet(props: React.ComponentProps<typeof Sheet>) {
  return createPortal(<Sheet {...props} />, document.body)
}

type PreviewPlan = { id: number; name?: string }
type PreviewItem = { output: string; path: string }
type Preview = { plan: PreviewPlan } & (
  | { status: "loading"; requestId: string }
  | { status: "ready"; items: PreviewItem[] }
  | { status: "error"; message: string }
)

const stepLabels = {
  checking_output: "检查本地输出目录",
  checking_source: "核对归档目录",
  listing: "读取目录列表",
  directory_queue: "等待光鸭目录请求名额",
  directory_response: "等待目录列表",
  checking_video: "核对现有 STRM",
  generating: "生成 STRM",
  pruning: "核对失效的本地 STRM",
}
type StrmStep = {
  phase: keyof typeof stepLabels
  directory: string
  resource: string
  directories: number
  videos: number
  generated: number
  unchanged: number
  elapsed: number
  step_elapsed: number
}
type StrmLive = {
  plan_id: number | null
  run_id?: number
  stopping?: boolean
  resource: string
  step?: StrmStep
  preview?: (StrmStep & { id: string }) | null
}

const logLabels = { generated: "已生成", updated: "已更新", review: "待核对", failed: "任务失败" }
type GenerationLog = {
  before: number | null
  next_before: number | null
  run: { started: number; state: keyof typeof runLabels; generated: number; unchanged: number; issues: number; message: string } | null
  events: { id: number; run_id: number; created: number; state: keyof typeof logLabels; source: string; output: string; message: string }[]
}

function StrmGenerationLog({ planId }: { planId: number }) {
  const [before, setBefore] = React.useState<number | null>(null)
  const { data, failed } = useLiveStatus<GenerationLog>(`/api/strm/logs?plan_id=${planId}${before === null ? "" : `&before=${before}`}`)
  const logs = data?.before === before ? data : null
  const run = logs?.run

  return (
    <div className="space-y-3 text-sm">
      {failed && <p role="status" className="text-sm text-muted-foreground">生成日志刷新失败</p>}
      {!logs && !failed && <p role="status" className="text-sm text-muted-foreground">正在读取生成日志…</p>}
      {run && (
        <div className="rounded-md border border-border p-3 text-xs">
          <div className="flex flex-wrap items-center gap-2">
            <span className="font-medium">最近一次任务</span>
            <Badge variant="outline">{runLabels[run.state] || run.state}</Badge>
            <span className="text-muted-foreground">{fmtTime(run.started)}</span>
          </div>
          <p className="mt-1.5 text-muted-foreground">已生成 {run.generated} · 无变化 {run.unchanged} · 待核对 {run.issues}</p>
          {run.message && <p className="mt-1.5 break-all">{run.message}</p>}
        </div>
      )}
      {logs && (logs.events.length ? (
        <ul className="divide-y divide-border rounded-md border border-border">
          {logs.events.map((event) => (
            <li key={event.id} className="space-y-1 px-3 py-2.5">
              <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                <Badge variant={event.state === "generated" || event.state === "updated" ? "success" : "outline"}>
                  {logLabels[event.state] || event.state}
                </Badge>
                <time dateTime={new Date(event.created * 1000).toISOString()}>{fmtTime(event.created)}</time>
                <span>任务 #{event.run_id}</span>
              </div>
              {event.source && <p className="break-all" title={event.source}>{event.source.split("/").pop()}</p>}
              {event.output && <p className="break-all text-xs text-muted-foreground">{event.output}</p>}
              {event.message && <p className="break-all text-xs">{event.message}</p>}
            </li>
          ))}
        </ul>
      ) : <p className="py-4 text-xs text-muted-foreground">暂无生成明细</p>)}
      {(before !== null || logs?.next_before) && (
        <div className="flex justify-end gap-2">
          {before !== null && <Button variant="ghost" size="sm" onClick={() => setBefore(null)}>返回最新</Button>}
          {logs?.next_before && <Button variant="outline" size="sm" onClick={() => setBefore(logs.next_before)}>更早的日志</Button>}
        </div>
      )}
    </div>
  )
}

type RecentItem = {
  source: string
  state: string
  updated: number
  probe_status: string
  probe_bytes: number | null
  om_status: string
  notice_status: string
  message: string
}

const itemLabels: Record<string, string> = { done: "已生成", review: "待核对", removed: "已移除", waiting: "等待中" }
const probeLabels: Record<string, string> = {
  queued: "待探测", retry: "等待重试", stale: "源文件已变化", unowned: "文件归属待核对", invalid: "校验失败",
  failed: "探测失败", unavailable: "暂不可用", timeout: "探测超时", link_error: "取链失败", incomplete: "媒体信息不完整",
}
const omLabels: Record<string, string> = { hit: "命中", partial: "部分命中", stored: "已缓存", known: "已有缓存", unavailable: "不可用" }

function RecentItems({ planId, running, lastRunId, queues }: { planId: number; running: boolean; lastRunId?: number; queues: string }) {
  const [page, setPage] = React.useState(1)
  const [revision, refresh] = React.useReducer(n => n + 1, 0)
  const [result, setResult] = React.useState<{ items: RecentItem[]; total: number } | null>(null)
  const [error, setError] = React.useState("")

  React.useEffect(() => {
    setResult(null)
    setError("")
    const controller = new AbortController()
    api<{ items: RecentItem[]; total: number }>(`/api/strm?plan_id=${planId}&page=${page}`, { signal: controller.signal })
      .then(data => {
        if (controller.signal.aborted) return
        const last = Math.max(1, Math.ceil(data.total / 25))
        if (page > last) setPage(last)
        else setResult(data)
      })
      .catch(e => { if (!controller.signal.aborted) setError(e.message) })
    return () => controller.abort()
  }, [planId, page, revision, running, lastRunId, queues])

  return (
    <Card>
      <CardHeader>
        <CardTitle>最近生成记录</CardTitle>
        <Button variant="ghost" size="sm" onClick={() => refresh()}><RefreshCw /> 刷新</Button>
      </CardHeader>
      {error && <p role="alert" className="text-xs text-destructive">{error}</p>}
      {!error && !result && <p className="text-xs text-muted-foreground">正在读取生成记录…</p>}
      {result && !result.total && <p className="text-xs text-muted-foreground">此方案暂无生成记录</p>}
      {result && result.total > 0 && <>
        <div className="rounded-lg border border-border overflow-x-auto">
          <table className="w-full text-xs text-left">
            <thead className="bg-secondary/60 text-muted-foreground">
              <tr>{["源文件", "生成结果", "OneMedia 读取", "OM 缓存", "通知状态", "更新时间"].map(label =>
                <th key={label} className="py-2 px-3 font-medium whitespace-nowrap">{label}</th>)}</tr>
            </thead>
            <tbody>
              {result.items.map(it => (
                <tr key={it.source} className="border-t border-border">
                  <td className="py-2 px-3 max-w-xs break-all" title={it.source}>{it.source.split("/").pop()}</td>
                  <td className="py-2 px-3 max-w-xs break-all">
                    <Badge variant={it.state === "done" ? "success" : "outline"}>{itemLabels[it.state] ?? it.state}</Badge>
                    {it.message && <p>{it.message}</p>}
                  </td>
                  <td className="py-2 px-3" title={it.probe_status}>
                    {probeLabels[it.probe_status] || fmtBytes(it.probe_bytes)}
                  </td>
                  <td className="py-2 px-3">{omLabels[it.om_status] || it.om_status || "—"}</td>
                  <td className="py-2 px-3 max-w-xs break-all">{it.notice_status || "—"}</td>
                  <td className="py-2 px-3 whitespace-nowrap">{fmtTime(it.updated)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="flex items-center justify-end gap-2 text-xs">
          共 {result.total} 条 · 第 {page} 页
          <Button size="sm" variant="outline" disabled={page <= 1} onClick={() => setPage(page - 1)}>上一页</Button>
          <Button size="sm" variant="outline" disabled={page * 25 >= result.total} onClick={() => setPage(page + 1)}>下一页</Button>
        </div>
      </>}
    </Card>
  )
}

type Profile = { id: number; name: string; archive: string; guangya_native?: boolean }
type StrmOverview = {
  plans: StrmPlan[]
  profiles: Profile[]
  mounts: string[]
  effective_mounts: string[]
  default_nova_series_index: string
  stats: Pick<StrmPlan, "today" | "month" | "total">
}

function newPlan(profile?: Profile) {
  return {
    name: "",
    profile_id: profile?.id ?? 1,
    source: profile?.archive ?? "",
    mount: "",
    output: "",
    mode: "push" as StrmPlan["mode"],
    poll_minutes: "30",
    push_rescan_enabled: false,
    push_delay: 30,
    push_token: "",
    probe: false,
    probe_mib: 5,
    emby_notify: false,
    notify_target: "emby" as "emby" | "novaemby",
    emby_url: "",
    emby_token: "",
    emby_root: "",
    nova_series_index: "",
    emby_delay: 10,
  }
}

type OmQuickItem = {
  sha1: string
  media_name: string
  strm_name: string
  tmdb_id: number | null
  assets: string[]
  startup?: { stored_bytes: number } | null
}
type OmQuickPage = {
  total: number
  hits: number
  local_startup?: { files: number; bytes: number; capacity: number }
  items: OmQuickItem[]
}

function fmtBinary(size: number) {
  if (size < 1024) return `${size} B`
  if (size < 1048576) return `${(size / 1024).toFixed(1)} KiB`
  if (size >= 1073741824) return `${(size / 1073741824).toFixed(2)} GiB`
  return `${(size / 1048576).toFixed(2)} MiB`
}

const quickAssetLabel: Record<string, string> = {
  nfo: "NFO",
  mediainfo: "MediaInfo",
  poster: "Poster",
  fanart: "Fanart",
  still: "Still",
}

function StrmOmSidePanel() {
  const [query, setQuery] = React.useState("")
  const [data, setData] = React.useState<OmQuickPage | null>(null)

  const load = React.useCallback(async (q: string) => {
    try {
      const params = new URLSearchParams({ page: "1" })
      if (q.trim()) {
        if (/^\d+$/.test(q.trim())) params.set("tmdb_id", q.trim())
        else if (/^[0-9a-fA-F]{40}$/.test(q.trim())) params.set("sha1", q.trim())
        else params.set("name", q.trim())
      }
      const res = await api<OmQuickPage>(`/api/om-cache/entries?${params}`)
      setData(res)
    } catch {
      // ignore if OM cache unavailable
    }
  }, [])

  React.useEffect(() => {
    void load("")
  }, [load])

  const startup = data?.local_startup
  const pct = startup && startup.capacity > 0 ? Math.min(100, (startup.bytes / startup.capacity) * 100) : 0

  return (
    <Card className="min-w-0 gap-3.5">
      <div className="flex items-center justify-between gap-2">
        <div className="text-sm font-semibold">本地 Startup Range 缓存</div>
        <a
          href="#om-cache"
          className="inline-flex items-center gap-1 text-xs font-mono text-amber-700 dark:text-amber-300 hover:underline"
        >
          累计命中 {(data?.hits ?? 0).toLocaleString("zh-CN")} <ArrowUpRight className="size-3.5" />
        </a>
      </div>

      {startup && (
        <div className="space-y-1.5">
          <Progress value={pct} />
          <div className="flex items-center justify-between font-mono text-xs tabular-nums text-muted-foreground">
            <span>
              {fmtBinary(startup.bytes)} / {startup.capacity ? fmtBinary(startup.capacity) : "不限"} LRU
            </span>
            <span className="text-emerald-600 dark:text-emerald-300">
              {startup.capacity ? `${pct.toFixed(1)}% 已用` : `${startup.files} 个文件`}
            </span>
          </div>
        </div>
      )}

      <form
        className="relative"
        onSubmit={(e) => {
          e.preventDefault()
          void load(query)
        }}
      >
        <Search className="pointer-events-none absolute left-3 top-1/2 size-3.5 -translate-y-1/2 text-muted-foreground" />
        <Input
          value={query}
          onChange={(e) => setQuery(e.target.value)}
          placeholder="搜索缓存条目 / SHA-1 / TMDB…"
          className="pl-8.5 text-xs"
        />
      </form>

      <div className="flex flex-col gap-2">
        {(data?.items || []).slice(0, 5).map((item) => (
          <div
            key={item.sha1}
            className="flex items-start gap-2.5 rounded-xl border border-border/75 bg-secondary/35 p-2.5 hover:border-emerald-400/35 transition-colors"
          >
            <MediaPoster
              tmdbId={item.tmdb_id}
              sha1={item.sha1}
              text={item.strm_name}
              alt={item.media_name}
              className="w-8 h-[46px]"
            />
            <div className="min-w-0 flex-1">
              <div className="flex items-center justify-between gap-2">
                <span className="truncate text-[13px] font-semibold">{item.media_name}</span>
                {item.tmdb_id && (
                  <span className="shrink-0 font-mono text-[11px] text-amber-700 dark:text-amber-300">
                    TMDB: {item.tmdb_id}
                  </span>
                )}
              </div>
              <div className="mt-1 flex flex-wrap items-center justify-between gap-1.5">
                <span className="font-mono text-[11px] text-muted-foreground">
                  SHA-1: {item.sha1.slice(0, 8)}
                </span>
                <div className="flex flex-wrap gap-1">
                  {item.assets
                    .map((a) => quickAssetLabel[a])
                    .filter(Boolean)
                    .slice(0, 3)
                    .map((tag) => (
                      <span
                        key={tag}
                        className="rounded border border-emerald-500/25 bg-emerald-500/10 px-1.5 py-0.5 font-mono text-[10px] text-emerald-700 dark:text-emerald-300"
                      >
                        {tag}
                      </span>
                    ))}
                  {item.startup && (
                    <span className="rounded border border-amber-500/30 bg-amber-500/12 px-1.5 py-0.5 font-mono text-[10px] text-amber-700 dark:text-amber-200">
                      Startup
                    </span>
                  )}
                </div>
              </div>
            </div>
          </div>
        ))}
        {data && data.items.length === 0 && (
          <div className="py-6 text-center text-xs text-muted-foreground">暂无匹配的 OM 缓存条目</div>
        )}
      </div>
    </Card>
  )
}

export function StrmPage({ route }: { route: string }) {
  const detail = route.startsWith("#strm/")
  const selectedId = /^#strm\/([1-9]\d*)$/.exec(route)?.[1]
  const { data, failed, refresh: load, updateData } = useLiveStatus<StrmOverview>("/api/strm", 30000)
  const loaded = data !== null
  const plans = data?.plans ?? []
  const profiles = data?.profiles ?? []
  const selected = plans.find(p => p.id === Number(selectedId))
  const [saving, setSaving] = React.useState(false)
  const [deleting, setDeleting] = React.useState<number | null>(null)
  const [starting, setStarting] = React.useState<number | null>(null)
  const [mountsOpen, setMountsOpen] = React.useState(false)
  const [mountsText, setMountsText] = React.useState("")
  const [planOpen, setPlanOpen] = React.useState(false)
  const [editingPlanId, setEditingPlanId] = React.useState<number | null>(null)
  const [preview, setPreview] = React.useState<Preview | null>(null)
  const [logPlan, setLogPlan] = React.useState<PreviewPlan | null>(null)
  const [logTab, setLogTab] = React.useState<"generation" | "tmdb">("generation")
  const [stopPendingRunId, setStopPendingRunId] = React.useState<number | null>(null)
  const previewId = preview?.status === "loading" ? preview.requestId : null
  const progress = useLiveStatus<StrmLive>(previewId ? `/api/strm/live?preview_id=${previewId}` : "/api/strm/live")
  const previewStep = progress.data?.preview?.id === previewId ? progress.data.preview : null
  const editSeqRef = React.useRef(0)
  const previewRequestRef = React.useRef<{ planId: number; controller: AbortController } | null>(null)

  const [savedNotify, setSavedNotify] = React.useState<{ target: string; url: string } | null>(null)
  const [planForm, setPlanForm] = React.useState(() => newPlan())
  const linked = profiles.find(p => p.id === planForm.profile_id)
  const native = linked?.guangya_native && linked.archive &&
    (planForm.source === linked.archive || planForm.source.startsWith(linked.archive + "/"))

  // The lightweight live endpoint covers active jobs. Refresh counts and timing at run boundaries.
  const activeRun = progress.data?.run_id
  const previousRun = React.useRef(activeRun)
  React.useEffect(() => {
    if (activeRun !== previousRun.current) load()
    previousRun.current = activeRun
  }, [activeRun, load])

  const openMounts = () => {
    const res = data
    if (!res) return
    setMountsText(res.mounts.join("\n"))
    setMountsOpen(true)
  }

  const stopRun = async (planId: number, runId: number) => {
    setStopPendingRunId(runId)
    try {
      const result = await api<{ stopping: boolean }>(`/api/strm/stop?plan_id=${planId}&run_id=${runId}`, { method: "POST" })
      progress.updateData((previous) => (
        previous.run_id === runId && result.stopping ? { ...previous, stopping: true } : previous
      ))
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "停止 STRM 失败")
    } finally {
      setStopPendingRunId(null)
    }
  }

  const cancelPreviewRequest = React.useCallback(() => {
    const request = previewRequestRef.current
    previewRequestRef.current = null
    request?.controller.abort()
  }, [])

  React.useEffect(() => () => {
    editSeqRef.current++
    cancelPreviewRequest()
  }, [cancelPreviewRequest])

  const loadPreview = async (plan: PreviewPlan) => {
    if (previewRequestRef.current?.planId === plan.id) return
    cancelPreviewRequest()
    const request = { planId: plan.id, controller: new AbortController() }
    const requestId = Array.from(crypto.getRandomValues(new Uint8Array(12)), (byte) => byte.toString(16).padStart(2, "0")).join("")
    previewRequestRef.current = request
    setPreview({ plan, status: "loading", requestId })
    try {
      const res = await api<{ items: PreviewItem[] }>(`/api/strm/preview?plan_id=${encodeURIComponent(plan.id)}&preview_id=${requestId}`, {
        method: "POST",
        signal: request.controller.signal,
        timeoutMs: 60000,
      })
      if (previewRequestRef.current === request) {
        setPreview({ plan, status: "ready", items: res.items || [] })
      }
    } catch (e) {
      if (previewRequestRef.current === request) {
        setPreview({ plan, status: "error", message: e instanceof Error ? e.message : "读取 STRM 预览失败" })
      }
    } finally {
      if (previewRequestRef.current === request) previewRequestRef.current = null
    }
  }

  const closePreview = () => {
    cancelPreviewRequest()
    setPreview(null)
  }

  const openNewPlan = () => {
    editSeqRef.current++
    setEditingPlanId(null)
    setSavedNotify(null)
    setPlanForm(newPlan(profiles[0]))
    setPlanOpen(true)
  }

  const openEditPlan = async (p: StrmPlan) => {
    const seq = ++editSeqRef.current
    try {
      const detail = await api<any>(`/api/strm?plan_id=${encodeURIComponent(p.id)}`)
      if (seq !== editSeqRef.current) return
      const s = detail.settings || p
      setEditingPlanId(Number(p.id))
      setSavedNotify(s.emby_token_saved ? { target: s.notify_target || "emby", url: s.emby_url } : null)
      setPlanForm({
        name: s.name || "",
        profile_id: Number(s.profile_id || profiles[0]?.id || 1),
        source: s.source || "",
        mount: s.mount || "",
        output: s.output || "",
        mode: s.mode || "manual",
        poll_minutes: String(s.poll_minutes ?? 30),
        push_rescan_enabled: s.push_rescan_enabled === true,
        push_delay: Number(s.push_delay ?? 30),
        push_token: "",
        probe: Boolean(s.probe),
        probe_mib: Number(s.probe_mib ?? 5),
        emby_notify: Boolean(s.emby_notify),
        notify_target: s.notify_target || "emby",
        emby_url: s.emby_url || "",
        emby_token: "",
        emby_root: s.emby_root || "",
        nova_series_index: s.nova_series_index || "",
        emby_delay: Number(s.emby_delay ?? 10),
      })
      setPlanOpen(true)
    } catch (e: any) {
      if (seq === editSeqRef.current) {
        toast.error(e.message || "加载方案详情失败")
      }
    }
  }

  const scheduledScan = planForm.mode === "poll" || (planForm.mode === "push" && planForm.push_rescan_enabled)

  const canReuseToken = savedNotify?.target === planForm.notify_target && savedNotify.url === planForm.emby_url.trim()
  const savePlan = async () => {
    if (saving) return
    if (!planForm.name.trim() || !planForm.source.trim() || !planForm.output.trim() || !planForm.mount.trim()) {
      toast.error("请填写方案名称、归档源目录、本地输出目录和 STRM 写入前缀")
      return
    }
    if (planForm.emby_notify) {
      if (!planForm.emby_url.trim() || !planForm.emby_root.trim() || (!canReuseToken && !planForm.emby_token.trim())) {
        toast.error("请填写媒体库地址、API 令牌和媒体库根目录，切换服务后需重新填写令牌")
        return
      }
      if (planForm.notify_target === "emby" && !planForm.probe) {
        toast.error("通知 Emby 需要启用 OneMedia 媒体探测")
        return
      }
      if (!Number.isInteger(planForm.emby_delay) || planForm.emby_delay < 0 || planForm.emby_delay > 600) {
        toast.error("通知延迟需要填写 0 到 600 之间的整数秒")
        return
      }
    }
    const scanMinutes = Number(planForm.poll_minutes)
    const validPeriod = Number.isInteger(scanMinutes) && scanMinutes >= 1 && scanMinutes <= 1440
    if (scheduledScan && !validPeriod) {
      toast.error("扫描周期需要填写 1 到 1440 之间的整数分钟")
      return
    }
    setSaving(true)
    try {
      const qs = editingPlanId ? `?plan_id=${editingPlanId}` : ""
      await api(`/api/strm/settings${qs}`, {
        method: "POST",
        body: JSON.stringify({
          ...planForm,
          profile_id: Number(planForm.profile_id),
          poll_minutes: validPeriod ? scanMinutes : undefined,
          push_delay: Number(planForm.push_delay),
          probe_mib: Number(planForm.probe_mib),
          emby_delay: Number(planForm.emby_delay),
        }),
      })
      toast.success("STRM 方案已保存")
      setPlanOpen(false)
      load()
    } catch (e: any) {
      toast.error(e.message)
    } finally {
      setSaving(false)
    }
  }

  const saveMounts = async () => {
    if (!loaded) {
      toast.error("挂载目录尚未加载完成，请稍后再试")
      return
    }
    try {
      await api("/api/strm/mounts", {
        method: "POST",
        body: JSON.stringify({
          mounts: mountsText
            .split(/\r?\n/)
            .map((s) => s.trim())
            .filter(Boolean),
        }),
      })
      toast.success("挂载目录已保存")
      setMountsOpen(false)
      load()
    } catch (e: any) {
      toast.error(e.message)
    }
  }

  const activeId = progress.data ? progress.data.plan_id : plans.find(p => p.running)?.id
  const stats = detail ? selected : data?.stats
  const effectiveMounts = data?.effective_mounts.length ? data.effective_mounts : data?.mounts ?? []

  const startPlan = async (p: StrmPlan) => {
    if (starting !== null || activeId != null) return
    setStarting(p.id)
    try {
      const run = await api<{ id: number }>(`/api/strm/run?plan_id=${p.id}`, { method: "POST" })
      progress.updateData(() => ({ plan_id: p.id, run_id: run.id, resource: "" }))
      toast.success(`已触发「${p.name}」扫描`)
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "扫描未启动")
      progress.refresh()
    } finally {
      setStarting(null)
      load()
    }
  }

  const deletePlan = async (p: StrmPlan) => {
    if (deleting !== null || activeId === p.id || starting === p.id) return
    if (!window.confirm(
      `确认删除 STRM 方案「${p.name}」 (#${p.id})？\n\n` +
      "将清除该方案的生成记录、日志和待处理推送，无法恢复。\n源视频和本地已生成的 STRM、NFO、图片会保留。"
    )) return
    editSeqRef.current++
    setDeleting(p.id)
    try {
      await api(`/api/strm/plans/${p.id}`, { method: "DELETE" })
      updateData(previous => ({ ...previous, plans: previous.plans.filter(plan => plan.id !== p.id) }))
      if (detail && window.location.hash === route) window.location.hash = "#strm"
      toast.success(`已删除方案「${p.name}」`)
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "删除方案未成功")
      load()
    } finally {
      setDeleting(null)
    }
  }

  const renderPlan = (p: StrmPlan) => {
    const running = activeId === p.id
    const runId = running ? progress.data?.run_id : undefined
    const stopping = running && (!!progress.data?.stopping || stopPendingRunId === runId)
    const step = running ? progress.data?.step : undefined
    const currentPath = step?.resource || progress.data?.resource || step?.directory || ""
    const busy = running || starting === p.id || deleting === p.id
    const blocked = running ? "请先停止生成，等待任务结束" : ""
    const live = progress.failed ? <p role="status">进度刷新失败</p> : (
      <>
        <p className={detail ? "break-all" : "truncate"} title={currentPath}>
          {step ? stepLabels[step.phase] : "等待进度"}{currentPath && ` · ${detail ? currentPath : currentPath.split("/").pop()}`}
        </p>
        {step && <p className="tabular-nums">
          本步 {step.step_elapsed} 秒 · 已读 {step.directories} 个目录 · 已发现 {step.videos} 个视频 · 已生成 {step.generated} · 无变化 {step.unchanged}
        </p>}
      </>
    )
    return (
      <StrmPlanCard key={p.id} plan={p} detail={detail} profileName={profiles.find(profile => profile.id === p.profile_id)?.name}
        running={running} stopping={stopping} progress={live}>
        <Button variant="outline" size="sm" className="max-sm:px-1.5"
          disabled={deleting === p.id || (preview?.status === "loading" && preview.plan.id === p.id)}
          onClick={() => loadPreview(p)}>
          <Eye /> 预览
        </Button>
        <Button variant="outline" size="sm" className="max-sm:px-1.5" disabled={deleting === p.id}
          onClick={() => { setLogTab("generation"); setLogPlan(p) }}>
          <ScrollText /> 日志
        </Button>
        <div className="ml-auto flex items-center sm:gap-1">
          <span title={blocked || "删除方案"}>
            <Button variant="ghost" size="sm" className="hover:text-destructive max-sm:px-1.5"
              aria-label={`删除方案「${p.name}」`} disabled={busy || deleting !== null} onClick={() => deletePlan(p)}>
              <Trash2 /> {deleting === p.id ? "删除中…" : "删除"}
            </Button>
          </span>
          <span title={blocked || "编辑方案"}>
            <Button variant="ghost" size="icon" aria-label={`编辑方案「${p.name}」`} disabled={busy} onClick={() => openEditPlan(p)}>
              <Settings2 />
            </Button>
          </span>
          {running ? (
            <Button variant="destructive" className="max-sm:px-2" disabled={runId === undefined || stopping}
              onClick={() => runId !== undefined && stopRun(p.id, runId)}>
              <Square /> 停止
            </Button>
          ) : (
            <span title={activeId != null ? "其他方案正在生成，请等待完成" : "立即扫描归档目录"}>
              <Button className="max-sm:px-2" disabled={starting !== null || activeId != null || deleting === p.id}
                onClick={() => startPlan(p)}>
                <Play /> 扫描
              </Button>
            </span>
          )}
        </div>
      </StrmPlanCard>
    )
  }

  return (
    <div className="flex min-w-0 flex-col gap-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        {detail ? (
          <a href="#strm" className="inline-flex items-center gap-1.5 text-sm text-muted-foreground hover:text-primary">
            <ArrowLeft className="size-4" /> 返回 STRM 方案
          </a>
        ) : (
          <>
            <div>
              <h1 className="text-xl font-semibold tracking-tight">STRM 生成</h1>
              <p className="mt-0.5 text-[13px] text-muted-foreground">
                监听入库或定时检查归档目录，在本地生成 STRM、NFO 与 TMDB 图片。
              </p>
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <Button variant="outline" disabled={!loaded} onClick={openMounts}>
                <FolderCog /> 挂载目录管理
              </Button>
              <Button disabled={!loaded} onClick={openNewPlan}>
                <Plus /> 新增方案
              </Button>
            </div>
          </>
        )}
      </div>

      {failed && <div role="alert" className="flex items-center gap-2 text-sm text-destructive">
        STRM 方案刷新失败
        <Button variant="outline" size="sm" onClick={load}>重试</Button>
      </div>}
      {!loaded && !failed && <p role="status" className="text-sm text-muted-foreground">正在加载 STRM 方案…</p>}
      {selected && renderPlan(selected)}
      {detail && loaded && !selected && <Card><p role="status" className="text-sm">找不到这个 STRM 方案，可能已被删除。</p></Card>}
      {stats && (
        <div className="grid grid-cols-3 gap-2 sm:gap-3.5">
          {([["今日 STRM", stats.today], ["本月 STRM", stats.month], ["当前有效总计", stats.total]] as const).map(([label, count]) => (
            <Card key={label} className="min-w-0 max-sm:gap-2 max-sm:px-2.5 max-sm:py-3">
              <span className="text-xs text-muted-foreground">{label}</span>
              <div className="break-all text-lg font-bold leading-none tracking-tight tabular-nums sm:text-[26px]">
                {count.toLocaleString("zh-CN")}
              </div>
            </Card>
          ))}
        </div>
      )}
      {selected && <RecentItems planId={selected.id} running={activeId === selected.id} lastRunId={selected.last_run?.id}
        queues={[selected.probe_pending, selected.notice_pending, selected.retry_count].join("/")} />}
      {!detail && loaded && (
        <div className="grid grid-cols-1 lg:grid-cols-12 gap-4 items-start">
          {/* Left (7 cols): STRM Plans */}
          <section aria-label="STRM 同步方案" className="lg:col-span-7 space-y-3.5">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="flex items-center gap-2">
                <h2 className="text-sm font-semibold">STRM 同步方案</h2>
                <Badge variant="success">
                  {plans.filter(p => p.mode !== "manual").length} ACTIVE · 共 {plans.length} 个
                </Badge>
              </div>
              <Button variant="ghost" size="sm" onClick={() => { load(); progress.refresh() }}>
                <RefreshCw /> 刷新
              </Button>
            </div>
            {plans.length ? (
              <div className="flex flex-col gap-3.5">
                {plans.map(renderPlan)}
              </div>
            ) : (
              <Card className="items-center py-9">
                <p className="text-sm text-muted-foreground">暂无 STRM 方案</p>
                <Button variant="outline" onClick={openNewPlan}><Plus /> 新建自动生成方案</Button>
              </Card>
            )}
          </section>

          {/* Right (5 cols): Local Startup Range & OM Cache Telemetry */}
          <div className="lg:col-span-5">
            <StrmOmSidePanel />
          </div>
        </div>
      )}

      <StrmSheet
        open={logPlan !== null}
        onOpenChange={(open) => { if (!open) setLogPlan(null) }}
        title={logPlan ? `方案日志 · ${logPlan.name || `方案 #${logPlan.id}`}` : "方案日志"}
        className="w-[min(660px,calc(100vw-16px))]"
      >
        {logPlan && (
          <>
            <div role="group" aria-label="日志类型" className="flex items-center gap-2">
              <Button size="sm" variant={logTab === "generation" ? "secondary" : "ghost"}
                aria-pressed={logTab === "generation"} onClick={() => setLogTab("generation")}>生成日志</Button>
              <Button size="sm" variant={logTab === "tmdb" ? "secondary" : "ghost"}
                aria-pressed={logTab === "tmdb"} onClick={() => setLogTab("tmdb")}>TMDB 请求记录</Button>
            </div>
            {logTab === "generation" ? <StrmGenerationLog key={logPlan.id} planId={logPlan.id} /> :
              <TmdbRequestLog key={logPlan.id} endpoint={`/api/strm/tmdb-calls?plan_id=${logPlan.id}`} />}
          </>
        )}
      </StrmSheet>

      <StrmSheet
        open={preview !== null}
        onOpenChange={(open) => { if (!open) closePreview() }}
        title={preview ? `路径预览 · ${preview.plan.name || `方案 #${preview.plan.id}`}` : "路径预览"}
        description="最多展示 20 条路径，仅读取目录与文件属性。"
        className="w-[min(760px,calc(100vw-16px))]"
        footer={<Button variant="outline" onClick={closePreview}>关闭</Button>}
      >
        {preview?.status === "loading" && (
          <div role="status" className="flex flex-col gap-2 py-4 text-sm text-muted-foreground">
            <p className="flex items-center gap-2">
              <LoaderCircle className="size-4 animate-spin" />
              {previewStep ? stepLabels[previewStep.phase] : "等待预览进度"}
              {previewStep && <span className="tabular-nums">· 本步 {previewStep.step_elapsed} 秒</span>}
            </p>
            {previewStep && (
              <>
                <p className="break-all font-mono text-xs">{previewStep.directory}</p>
                <p className="text-xs tabular-nums">已用时 {previewStep.elapsed} 秒 · 已读 {previewStep.directories} 个目录 · 已找到 {previewStep.videos}/20 条视频路径</p>
              </>
            )}
            {progress.failed && <p className="text-xs">进度刷新失败，稍后重试。</p>}
          </div>
        )}
        {preview?.status === "error" && (
          <div className="flex items-start justify-between gap-3">
            <p role="alert" className="py-1 text-sm text-destructive">{preview.message}</p>
            <Button variant="outline" size="sm" onClick={() => loadPreview(preview.plan)}>重试</Button>
          </div>
        )}
        {preview?.status === "ready" && (
          preview.items.length === 0 ? (
            <p role="status" className="py-4 text-sm text-muted-foreground">归档目录中没有视频</p>
          ) : (
            <div className="rounded-lg border border-border overflow-hidden">
              <table className="w-full table-fixed text-xs border-collapse">
                <thead>
                  <tr className="border-b border-border bg-secondary/60 text-muted-foreground">
                    <th className="py-2 px-3 text-left font-medium">本地输出文件</th>
                    <th className="py-2 px-3 text-left font-medium">写入 STRM 原片路径</th>
                  </tr>
                </thead>
                <tbody>
                  {preview.items.map((item) => (
                    <tr key={item.path} className="border-b border-border last:border-0">
                      <td className="py-2 px-3 align-top break-all font-mono">{item.output}</td>
                      <td className="py-2 px-3 align-top break-all font-mono text-muted-foreground">{item.path}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )
        )}
      </StrmSheet>

      {/* Sheet: Mounts */}
      <StrmSheet
        open={mountsOpen}
        onOpenChange={setMountsOpen}
        title="本地 STRM 挂载目录管理"
        description="登记容器内已挂载的本地 STRM 根目录（每行一个），免配环境变量"
        footer={
          <>
            <Button variant="outline" onClick={() => setMountsOpen(false)}>
              取消
            </Button>
            <Button disabled={!loaded} onClick={saveMounts}>
              保存挂载目录
            </Button>
          </>
        }
      >
        <div className="flex flex-col gap-1.5">
          <label className="text-xs font-medium">容器内绝对路径</label>
          <Textarea
            rows={5}
            className="font-mono"
            placeholder={"/strm\n/app/strm"}
            value={mountsText}
            onChange={(e) => setMountsText(e.target.value)}
          />
        </div>
      </StrmSheet>

      {/* Sheet: Plan */}
      <StrmSheet
        open={planOpen}
        onOpenChange={(open) => {
          if (saving) return
          if (!open) editSeqRef.current++
          setPlanOpen(open)
        }}
        title={editingPlanId ? "编辑 STRM 方案" : "新增 STRM 方案"}
        description="配置归档源目录、写入挂载前缀与本地 STRM 输出目录"
        footer={
          <>
            <Button variant="outline" disabled={saving} onClick={() => setPlanOpen(false)}>
              取消
            </Button>
            <Button disabled={saving} onClick={savePlan}>{saving ? "保存中…" : "保存方案"}</Button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <div className="flex flex-col gap-1">
            <label htmlFor="strm-name" className="text-xs font-medium">方案名称</label>
            <Input
              id="strm-name"
              value={planForm.name}
              onChange={(e) => setPlanForm((f) => ({ ...f, name: e.target.value }))}
              placeholder="例如：光鸭剧集库"
            />
          </div>
          <div className="flex flex-col gap-1">
            <label htmlFor="strm-profile" className="text-xs font-medium">关联整理方案</label>
            <select
              id="strm-profile"
              value={planForm.profile_id}
              onChange={e => {
                const id = Number(e.target.value)
                setPlanForm(f => {
                  const source = profiles.find(p => p.id === f.profile_id)?.archive
                  const fillSource = !editingPlanId && (!f.source || f.source === source)
                  return { ...f, profile_id: id, source: fillSource ? profiles.find(p => p.id === id)?.archive ?? "" : f.source }
                })
              }}
              className="h-8 rounded-md border border-border bg-background px-2.5 text-xs"
            >
              {profiles.map((prof) => (
                <option key={prof.id} value={prof.id}>
                  {prof.name}
                </option>
              ))}
            </select>
          </div>
          <div className="flex flex-col gap-1">
            <label htmlFor="strm-source" className="text-xs font-medium">{native ? "光鸭原生" : "CD2"} 归档源目录</label>
            <Input
              id="strm-source"
              className="font-mono"
              value={planForm.source}
              onChange={(e) => setPlanForm((f) => ({ ...f, source: e.target.value }))}
              placeholder="/光鸭云盘/Media/TV"
            />
          </div>
          <div className="flex flex-col gap-1">
            <label htmlFor="strm-output" className="text-xs font-medium">本地输出目录</label>
            <Input
              id="strm-output"
              className="font-mono"
              value={planForm.output}
              onChange={(e) => setPlanForm((f) => ({ ...f, output: e.target.value }))}
              placeholder="/strm/tv"
            />
            <p className="break-all text-xs text-muted-foreground">可用本地根目录：{effectiveMounts.join("、") || "/strm"}</p>
          </div>
          <div className="flex flex-col gap-1">
            <label htmlFor="strm-mount" className="text-xs font-medium">STRM 写入前缀（mount）</label>
            <Input
              id="strm-mount"
              className="font-mono"
              value={planForm.mount}
              onChange={(e) => setPlanForm((f) => ({ ...f, mount: e.target.value }))}
              placeholder="例如 /CloudNAS/光鸭云盘/Media"
            />
            <p className="text-xs text-muted-foreground">填写媒体服务器访问原片时使用的路径前缀。</p>
          </div>
          <div className="flex flex-col gap-1">
            <label htmlFor="strm-plan-mode" className="text-xs font-medium">同步模式</label>
            <select
              id="strm-plan-mode"
              value={planForm.mode}
              onChange={(e) => setPlanForm((f) => ({ ...f, mode: e.target.value as typeof f.mode }))}
              className="h-8 rounded-md border border-border bg-background px-2.5 text-xs"
            >
              <option value="manual">手动触发</option>
              <option value="poll">定时轮询</option>
              <option value="push">{native ? "监听整理入库" : "CD2 推送监听"}</option>
            </select>
          </div>
          {planForm.mode === "push" && (
            <p className="text-xs text-muted-foreground">
              {native ? "整理成功后直接生成 STRM。网盘手工变更需点击「扫描」或启用定时补扫。"
                : "保存后自动处理新入库和 CD2 推送的变更。已有文件可点击「扫描」生成。请确保 CD2 令牌有推送消息权限。"}
            </p>
          )}
          {planForm.mode === "push" && (
            <div className="flex items-center justify-between py-1 text-xs">
              <span>启用定时补扫</span>
              <Switch
                aria-label="启用定时补扫"
                checked={planForm.push_rescan_enabled}
                onCheckedChange={(enabled) => setPlanForm((f) => ({ ...f, push_rescan_enabled: enabled }))}
              />
            </div>
          )}
          {planForm.mode !== "manual" && (
            <div className="flex flex-col gap-1">
              <label htmlFor="strm-poll-minutes" className="text-xs font-medium">
                {planForm.mode === "push" ? "补扫周期（分钟）" : "轮询周期（分钟）"}
              </label>
              <Input
                id="strm-poll-minutes"
                type="number"
                min={1}
                max={1440}
                step={1}
                value={planForm.poll_minutes}
                disabled={!scheduledScan}
                onChange={(e) => setPlanForm((f) => ({ ...f, poll_minutes: e.target.value }))}
              />
              {scheduledScan && <p className="text-xs text-muted-foreground">从每次全量扫描结束起计时。</p>}
            </div>
          )}
          <div className="flex items-center justify-between py-1 text-xs">
            <div className="pr-3">
              <span>启用 OneMedia 媒体探测</span>
              {planForm.probe && <p className="mt-1 text-muted-foreground">自动同步先生成 STRM，再在后台补齐媒体信息。手动扫描时立即探测。</p>}
            </div>
            <Switch
              checked={planForm.probe}
              onCheckedChange={(v) => setPlanForm((f) => ({ ...f, probe: v }))}
            />
          </div>
          <div className="flex items-center justify-between py-1 text-xs">
            <span>生成后通知 Emby / NovaEmby</span>
            <Switch
              aria-label="生成后通知 Emby / NovaEmby"
              checked={planForm.emby_notify}
              onCheckedChange={(v) => setPlanForm((f) => ({ ...f, emby_notify: v }))}
            />
          </div>
          {planForm.emby_notify && (
            <div className="grid gap-3 rounded-lg border border-border p-3 text-xs">
              <label className="grid gap-1">通知目标
                <select className="h-8 rounded-md border border-border bg-background px-2"
                  value={planForm.notify_target}
                  onChange={e => setPlanForm(f => ({ ...f, notify_target: e.target.value as typeof f.notify_target, emby_token: "" }))}>
                  <option value="emby">Emby</option>
                  <option value="novaemby">NovaEmby</option>
                </select>
              </label>
              {planForm.notify_target === "emby" && !planForm.probe &&
                <p className="text-amber-600">请先开启 OneMedia 媒体探测，Emby 需要有效的媒体流 JSON。</p>}
              <label className="grid gap-1">媒体库服务地址
                <Input type="url" placeholder="http://emby:8096" value={planForm.emby_url}
                  onChange={e => setPlanForm(f => ({ ...f, emby_url: e.target.value, emby_token: "" }))} />
              </label>
              <label className="grid gap-1">API 令牌
                <Input type="password" autoComplete="new-password" value={planForm.emby_token}
                  placeholder={canReuseToken ? "已保存，留空保持不变" : "请输入该服务的 API 令牌"}
                  onChange={e => setPlanForm(f => ({ ...f, emby_token: e.target.value }))} />
              </label>
              <label className="grid gap-1">媒体库根目录（对应本地 STRM 输出目录）
                <Input className="font-mono" value={planForm.emby_root} placeholder="/media"
                  onChange={e => setPlanForm(f => ({ ...f, emby_root: e.target.value }))} />
              </label>
              {planForm.notify_target === "novaemby" &&
                <label className="grid gap-1">NovaEmby 剧名索引目录（可选）
                  <Input className="font-mono" value={planForm.nova_series_index}
                    placeholder={data?.default_nova_series_index || "/series-index/guangya"}
                    onChange={e => setPlanForm(f => ({ ...f, nova_series_index: e.target.value }))} />
                </label>}
              <label className="grid gap-1">通知延迟（秒）
                <Input type="number" min={0} max={600} step={1} value={planForm.emby_delay}
                  onChange={e => setPlanForm(f => ({ ...f, emby_delay: Number(e.target.value) }))} />
              </label>
            </div>
          )}
        </div>
      </StrmSheet>
    </div>
  )
}
