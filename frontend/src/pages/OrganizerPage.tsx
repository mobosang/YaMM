import * as React from "react"
import { Play, Pause, Square, Eye, Save, RefreshCw, Plus, RotateCcw, KeyRound, Trash2, ScrollText, BookOpen, ClipboardList } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api, fmtTime } from "@/lib/api"
import { useLiveStatus } from "@/lib/use-live-status"
import { OrganizerTrafficCard } from "@/components/OrganizerTrafficCard"
import { OrganizerNameMemory, OrganizerReviewRecords } from "@/components/OrganizerRecords"
import { TmdbRequestLog } from "@/components/TmdbRequestLog"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"
import { Badge } from "@/components/ui/badge"
import { Sheet } from "@/components/ui/sheet"

interface AIProviderRow {
  id: string
  name: string
  url: string
  model: string
  token: string
  origUrl: string
  keepToken: boolean
}

interface TMDBCredentialRow {
  id: string
  name: string
  token: string
}

interface RecognitionReceipt {
  recognition_version: number
  tmdb_token_set: boolean
  tmdb_credentials?: { id: string; name: string }[]
  ai_timeout: number
  ai_providers: { id: string; name: string; url: string; model: string; token_set: boolean }[]
}

interface OrganizerLive {
  running: {
    profile_id: number
    profile_name: string
    state: "running" | "stopping"
    pausing?: boolean
    phase_label: string
    elapsed: number
    scanned: number
    counts: { done: number; retired: number; review: number; unstable?: number }
    current_file: string
    current_action: string
    directory_requests?: number
    directory_throttle_seconds?: number
    directory_rpc_seconds?: number
    history_seconds?: number
    history_skipped?: number
    backlog_queued?: number
    cd2_queue?: Record<"directory" | "status" | "mutation" | "receipt", { active: number; queued: number }> | null
    pipeline?: {
      directory_action: string
      checking_file: string
      checking_action?: string
      moving_file: string
      waiting_check: number
      check_capacity?: number
      waiting_move: number
      move_capacity?: number
      qps?: { discovery: number; checking: number; moving: number }
      qps_limit?: number
    } | null
    recent: { at: number; message: string }[]
  } | null
  queued: { run_id: number; profile_id: number; profile_name: string }[]
  resumable?: { profile_id: number; run_id: number; scanned: number; processed: number; message: string }[]
}

const cd2Lanes = [["directory", "列目录"], ["status", "查状态"], ["mutation", "移动与改名"], ["receipt", "核对回执"]] as const

function StageQps({ value }: { value?: number }) {
  if (value === undefined) return null
  return <span className="shrink-0 tabular-nums text-muted-foreground" title="最近 1 秒发出的 CD2 请求数">{value} QPS</span>
}

const cacheLabels: Record<string, string> = {
  hit: "命中", partial: "部分命中", stored: "已回填", known: "已登记", unavailable: "未写入",
}
const probeLabels: Record<string, string> = {
  ready: "就绪", reading: "读取中", interrupted: "中断", incomplete: "不完整",
  timeout: "超时", link_error: "链接异常", unavailable: "不可用", failed: "失败",
}

type SyncStep = { name: string; state: string; om?: string; probe?: string; notice?: string }

function ResourceProgress({ steps }: { steps?: SyncStep[] }) {
  return steps?.map((step, index) => (
    <div key={index} className="mt-1 flex flex-wrap gap-x-3 gap-y-1 text-xs text-muted-foreground">
      <span className={step.state === "待核对" ? "text-destructive" : "text-foreground"}>
        {step.name} · STRM {step.state}
      </span>
      {step.om && <span>OM {cacheLabels[step.om] || step.om}</span>}
      {step.probe && <span>媒体信息 {probeLabels[step.probe] || step.probe}</span>}
      {step.notice && <span className="break-all">{step.notice}</span>}
    </div>
  ))
}

export function OrganizerPage() {
  const [profileId, setProfileId] = React.useState<number>(1)
  const [data, setData] = React.useState<any>({
    profiles: [],
    profile: null,
    settings: null,
    live: { running: null, queued: [] },
    active: false,
    items: [],
    total: 0,
  })
  const [loadedProfileId, setLoadedProfileId] = React.useState<number | null>(null)
  const [events, setEvents] = React.useState<any[]>([])
  const progress = useLiveStatus<OrganizerLive>("/api/organizer/live", 1000)
  const [runActionPending, setRunActionPending] = React.useState(false)
  const runActionRef = React.useRef(false)
  const [cfgSheetOpen, setCfgSheetOpen] = React.useState(false)
  const [cfgSaving, setCfgSaving] = React.useState(false)
  const cfgSavingRef = React.useRef(false)
  const [recSheetOpen, setRecSheetOpen] = React.useState(false)
  const [tmdbLogOpen, setTmdbLogOpen] = React.useState(false)
  const [recordsOpen, setRecordsOpen] = React.useState<"memory" | "review" | null>(null)
  const recognitionEditorRef = React.useRef({ open: false })
  const loadSeqRef = React.useRef(0)

  const changeRecognitionSheet = React.useCallback((open: boolean) => {
    if (recognitionEditorRef.current.open === open) return
    recognitionEditorRef.current = { open }
    setRecSheetOpen(open)
  }, [])

  const [form, setForm] = React.useState<any>({
    enabled: false,
    cd2_url: "",
    cd2_token: "",
    source: "",
    archive: "",
    retired: "",
    retired_cleanup: false,
    retired_cleanup_time: "03:00",
    retired_keep_days: 7,
    cd2_request_qps: 2,
    stable_seconds: 5,
    minutes: 5,
  })

  const [tmdbCredentials, setTmdbCredentials] = React.useState<TMDBCredentialRow[]>([])
  const [aiProviders, setAiProviders] = React.useState<AIProviderRow[]>([])
  const [aiTimeout, setAiTimeout] = React.useState(30)
  const recognitionVersionRef = React.useRef<number | null>(null)
  const [savingRecognition, setSavingRecognition] = React.useState<"tmdb" | "ai" | null>(null)

  const applyRecognition = React.useCallback((receipt: RecognitionReceipt, updateProviders: boolean, updateTmdb = !updateProviders) => {
    if (receipt.recognition_version < (recognitionVersionRef.current ?? 0)) return
    recognitionVersionRef.current = receipt.recognition_version
    if (updateTmdb) {
      const credentials = receipt.tmdb_credentials ?? (receipt.tmdb_token_set ? [{ id: "legacy-tmdb", name: "TMDB 1" }] : [])
      setTmdbCredentials(credentials.map((item) => ({ ...item, token: "" })))
    }
    if (updateProviders) {
      setAiProviders(receipt.ai_providers.map((p, idx) => ({
        id: p.id || "",
        name: p.name || `AI #${idx + 1}`,
        url: p.url || "",
        model: p.model || "",
        token: "",
        origUrl: p.url || "",
        keepToken: p.token_set,
      })))
      setAiTimeout(receipt.ai_timeout)
    }
  }, [])

  const load = React.useCallback(
    async (targetProfileId = profileId, loadSettings = true) => {
      const seq = ++loadSeqRef.current
      const recognitionEditor = recognitionEditorRef.current
      try {
        const [org, logRes] = await Promise.all([
          api<any>(`/api/organizer?page=1&profile_id=${targetProfileId}`),
          api<any>(`/api/organizer/logs?profile_id=${targetProfileId}&page=1&events=1`).catch(() => ({
            events: [],
          })),
        ])
        if (seq !== loadSeqRef.current) return
        setData(org)
        setEvents(logRes.events || [])
        const s = org.settings
        if (s && loadSettings) {
          setForm({
            enabled: Boolean(s.enabled),
            cd2_url: s.cd2_url || "",
            cd2_token: "",
            source: s.source || "",
            archive: s.archive || "",
            retired: s.retired || "",
            retired_cleanup: Boolean(s.retired_cleanup),
            retired_cleanup_time: s.retired_cleanup_time ?? "03:00",
            retired_keep_days: s.retired_keep_days ?? 7,
            cd2_request_qps: s.cd2_request_qps ?? 2,
            stable_seconds: s.stable_seconds ?? 5,
            minutes: s.minutes ?? 5,
          })
          setLoadedProfileId(org.profile?.id ?? targetProfileId)
          if (recognitionEditor.open || recognitionEditor !== recognitionEditorRef.current) return
          const providers = Array.isArray(s.ai_providers) && s.ai_providers.length > 0
            ? s.ai_providers.map((p: RecognitionReceipt["ai_providers"][number] & { token_saved?: boolean }) => ({
                ...p,
                token_set: Boolean(p.token_set ?? p.token_saved ?? s.ai_token_set ?? s.ai_saved),
              }))
            : s.ai_url
              ? [
                  {
                    id: "legacy-0",
                    name: "AI #1",
                    url: s.ai_url,
                    model: s.ai_model || "",
                    token_set: Boolean(s.ai_token_set ?? s.ai_saved),
                  },
                ]
              : []
          applyRecognition({
            recognition_version: s.recognition_version ?? 0,
            tmdb_token_set: Boolean(s.tmdb_token_set ?? s.tmdb_saved),
            tmdb_credentials: s.tmdb_credentials,
            ai_timeout: s.ai_timeout ?? 30,
            ai_providers: providers,
          }, true, true)
        }
      } catch (e: any) {
        if (loadSettings && seq === loadSeqRef.current) {
          toast.error(e.message || "加载整理配置失败")
        }
      }
    },
    [profileId, applyRecognition]
  )

  React.useEffect(() => {
    load(profileId)
  }, [load, profileId])

  const requestQps = Number(form.cd2_request_qps)
  const isRequestQpsValid = Number.isSafeInteger(requestQps) && requestQps >= 1
  const showQpsWarning = isRequestQpsValid && requestQps > 5

  const saveSettings = async () => {
    if (cfgSavingRef.current) return
    if (loadedProfileId !== profileId) {
      toast.error("方案配置尚未加载完成，请稍后再试")
      return
    }
    if (form.retired_cleanup && (!form.retired_cleanup_time || form.retired_keep_days === "")) {
      toast.error("请填写淘汰清理时间和保留天数")
      return
    }
    const stableSeconds = Number(form.stable_seconds)
    if (form.stable_seconds === "" || !Number.isInteger(stableSeconds) || stableSeconds < 0 || stableSeconds > 300) {
      toast.error("文件稳定观察期需要填写 0 到 300 之间的整数")
      return
    }
    if (!isRequestQpsValid) {
      toast.error("CD2 请求并发数需要填写大于等于 1 的整数")
      return
    }
    cfgSavingRef.current = true
    setCfgSaving(true)
    try {
      const payload: any = {
        enabled: Boolean(form.enabled),
        cd2_url: form.cd2_url,
        source: form.source,
        archive: form.archive,
        retired: form.retired,
        retired_cleanup: form.retired_cleanup,
        ...(form.retired_cleanup_time && { retired_cleanup_time: form.retired_cleanup_time }),
        ...(form.retired_keep_days !== "" && { retired_keep_days: Number(form.retired_keep_days) }),
        cd2_request_qps: requestQps,
        stable_seconds: stableSeconds,
        minutes: Number(form.minutes),
      }
      if (form.cd2_token) payload.cd2_token = form.cd2_token
      await api(`/api/organizer/settings?profile_id=${profileId}`, {
        method: "POST",
        body: JSON.stringify(payload),
      })
      toast.success("整理方案配置已保存")
      setCfgSheetOpen(false)
      load(profileId)
    } catch (e: any) {
      toast.error(e.message)
    } finally {
      cfgSavingRef.current = false
      setCfgSaving(false)
    }
  }

  const saveTmdbOnly = async () => {
    const recognitionVersion = recognitionVersionRef.current
    if (savingRecognition || recognitionVersion === null) return
    if (tmdbCredentials.some((item) => !item.id && !item.token.trim())) {
      toast.error("请填写新凭据的 API Key 或 Bearer Token")
      return
    }
    const loadSeq = loadSeqRef.current
    setSavingRecognition("tmdb")
    try {
      const receipt = await api<RecognitionReceipt>("/api/organizer/recognition", {
        method: "POST",
        body: JSON.stringify({
          tmdb_credentials: tmdbCredentials.map((item) => ({
            ...(item.id ? { id: item.id } : {}),
            name: item.name.trim(),
            token: item.token.trim(),
          })),
          expected_version: recognitionVersion,
        }),
      })
      applyRecognition(receipt, false)
      toast.success("TMDB 凭据已保存")
      if (loadSeq === loadSeqRef.current) void load(profileId, false)
    } catch (e: any) {
      toast.error(e.message)
    } finally {
      setSavingRecognition(null)
    }
  }

  const saveAiProvidersOnly = async () => {
    const recognitionVersion = recognitionVersionRef.current
    if (savingRecognition || recognitionVersion === null) return
    for (const p of aiProviders) {
      const u = p.url.trim()
      if (!u) continue
      if (p.origUrl && u !== p.origUrl && p.keepToken && !p.token.trim()) {
        toast.error(`「${p.name || u}」更换了接口地址，请填写新服务的 Token 或点击清除令牌`)
        return
      }
    }
    const loadSeq = loadSeqRef.current
    setSavingRecognition("ai")
    try {
      const receipt = await api<RecognitionReceipt>("/api/organizer/recognition", {
        method: "POST",
        body: JSON.stringify({
          ai_providers: aiProviders.map((p, idx) => {
            const hasNewToken = Boolean(p.token.trim())
            const keep = !hasNewToken && Boolean(p.id) && p.keepToken && p.url.trim() === p.origUrl
            return {
              ...(p.id ? { id: p.id } : {}),
              name: p.name.trim() || `AI #${idx + 1}`,
              url: p.url.trim(),
              model: p.model.trim(),
              token: hasNewToken ? p.token.trim() : "",
              keep_token: keep,
            }
          }),
          ai_timeout: Number(aiTimeout),
          expected_version: recognitionVersion,
        }),
      })
      applyRecognition(receipt, true)
      toast.success("AI 识别服务配置已保存")
      if (loadSeq === loadSeqRef.current) void load(profileId, false)
    } catch (e: any) {
      toast.error(e.message)
    } finally {
      setSavingRecognition(null)
    }
  }

  const live: OrganizerLive = progress.data ?? data.live
  const liveRunning = live?.running
  const pipeline = liveRunning?.pipeline
  const totalQps = pipeline?.qps && !progress.failed
    ? pipeline.qps.discovery + pipeline.qps.checking + pipeline.qps.moving
    : undefined
  const liveQueued = live?.queued ?? []
  const selectedRun = liveRunning?.profile_id === profileId ? liveRunning : null
  const queuePosition = liveQueued.findIndex((run) => run.profile_id === profileId) + 1
  const checkpoint = live?.resumable?.find((run) => run.profile_id === profileId)
  const isRunning = Boolean(selectedRun || queuePosition)
  React.useEffect(() => {
    let cancelled = false
    let busy = false
    const timer = window.setInterval(async () => {
      if (busy || document.hidden) return
      busy = true
      const seq = loadSeqRef.current
      try {
        const response = await api<{ items: unknown[] }>("/api/organizer/recent?profile_id=" + profileId)
        if (!cancelled && seq === loadSeqRef.current) {
          setData((prev: any) => prev.profile?.id === profileId ? { ...prev, items: response.items } : prev)
        }
      } catch {
        // Preserve the last successful snapshot until the next refresh.
      } finally {
        busy = false
      }
    }, 5000)
    return () => { cancelled = true; window.clearInterval(timer) }
  }, [profileId])

  const selectedStatus = selectedRun
    ? (selectedRun.state === "stopping" ? (selectedRun.pausing ? "正在暂停" : "正在停止") : "整理中")
    : queuePosition ? "排队中" : checkpoint ? "有可用断点" : "空闲"
  const terminalMessage = data.profile?.id === profileId && ["done", "failed", "stopped", "interrupted"].includes(data.profile.run_state)
    ? data.profile.run_message
    : ""

  const changeRun = async (action: "run" | "fresh" | "pause" | "stop") => {
    if (runActionRef.current) return
    runActionRef.current = true
    setRunActionPending(true)
    try {
      const endpoint = action === "fresh" ? "run" : action
      const params = new URLSearchParams({ profile_id: String(profileId) })
      if (action === "fresh") params.set("fresh", "true")
      await api(`/api/organizer/${endpoint}?${params}`, { method: "POST" })
      const status = await api<OrganizerLive>("/api/organizer/live", { timeoutMs: 5000 }).catch(() => null)
      progress.updateData((previous) => status ?? previous)
      toast.info(action === "pause" ? "正在暂停并保存断点" : action === "stop" ? "已取消排队" : "已提交整理任务")
      void load(profileId, false)
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "整理操作未成功")
    } finally {
      runActionRef.current = false
      setRunActionPending(false)
    }
  }

  return (
    <div className="flex flex-col gap-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">自动整理</h1>
          <p className="text-[13px] text-muted-foreground mt-0.5">
            扫描 CD2 源目录并按影视识别规则归档。发往光鸭挂载的文件请求共用每秒 5 次的发起上限。
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          {Array.isArray(data.profiles) && data.profiles.length > 0 && (
            <select
              value={profileId}
              disabled={runActionPending}
              onChange={(e) => {
                setLoadedProfileId(null)
                setProfileId(Number(e.target.value))
              }}
              className="h-8 rounded-md border border-border bg-background px-2.5 text-xs"
            >
              {data.profiles.map((p: any) => (
                <option key={p.id} value={p.id}>
                  {p.name || `方案 #${p.id}`}
                </option>
              ))}
            </select>
          )}
          <Button variant="outline" disabled={loadedProfileId !== profileId} onClick={() => changeRecognitionSheet(true)}>
            <KeyRound /> 共享 TMDB / AI 凭据
          </Button>
          <Button variant="outline" disabled={loadedProfileId !== profileId} onClick={() => setTmdbLogOpen(true)}>
            <ScrollText /> TMDB 请求记录
          </Button>
          <Button variant="outline" onClick={() => setRecordsOpen("memory")}>
            <BookOpen /> 片名记忆
          </Button>
          <Button variant="outline" disabled={loadedProfileId !== profileId} onClick={() => setRecordsOpen("review")}>
            <ClipboardList /> 待确认资源
          </Button>
          <Button
            variant="outline"
            disabled={loadedProfileId !== profileId}
            onClick={() => setCfgSheetOpen(true)}
          >
            <Save /> 方案配置
          </Button>
          <Button
            variant="outline"
            onClick={async () => {
              try {
                await api(`/api/organizer/preview?profile_id=${profileId}`, { method: "POST" })
                toast.success("已触发整理预览")
                load(profileId)
              } catch (e: any) {
                toast.error(e.message)
              }
            }}
          >
            <Eye /> 预览
          </Button>
          {selectedRun ? (
            <Button
              variant="destructive"
              disabled={runActionPending || selectedRun.state === "stopping"}
              onClick={() => void changeRun("pause")}
            >
              <Pause /> {selectedRun.state === "stopping" ? selectedStatus : "暂停整理"}
            </Button>
          ) : queuePosition ? (
            <Button variant="outline" disabled={runActionPending} onClick={() => void changeRun("stop")}><Square /> 取消排队</Button>
          ) : checkpoint ? (
            <>
              <Button disabled={runActionPending} onClick={() => void changeRun("run")}><Play /> 继续整理</Button>
              <Button variant="outline" disabled={runActionPending} onClick={() => void changeRun("fresh")}><RotateCcw /> 全新整理</Button>
            </>
          ) : (
            <Button disabled={runActionPending || loadedProfileId !== profileId} onClick={() => void changeRun("run")}><Play /> 立即整理</Button>
          )}
        </div>
      </div>

      {/* Profiles & Runtime Summary */}
      <div className="grid grid-cols-1 lg:grid-cols-3 gap-3.5">
        <Card>
          <CardHeader>
            <span className="text-xs font-medium text-muted-foreground">运行状态</span>
            <Badge variant={isRunning ? "success" : "outline"} dot>
              {selectedStatus}
            </Badge>
          </CardHeader>
          <div className="text-sm font-medium truncate">
            {selectedRun?.current_action || selectedRun?.phase_label ||
              (queuePosition ? `排队第 ${queuePosition} 位` : checkpoint?.message || terminalMessage || "等待下一次调度或手动触发")}
          </div>
          <div className="text-xs text-muted-foreground font-mono truncate">
            源目录：{data.settings?.source || "未配置"}
          </div>
        </Card>

        <Card>
          <CardHeader>
            <span className="text-xs font-medium text-muted-foreground">归档目标与识别凭据</span>
            <Badge variant={data.settings?.tmdb_token_set || data.settings?.tmdb_saved ? "success" : "warning"}>
              {data.settings?.tmdb_token_set || data.settings?.tmdb_saved ? "TMDB 已配置" : "TMDB 未配置"}
            </Badge>
          </CardHeader>
          <div className="text-sm font-mono truncate">{data.settings?.archive || "未配置"}</div>
          <div className="text-xs text-muted-foreground font-mono truncate">
            CD2：{data.settings?.cd2_url || "未配置"} · 每 {data.settings?.minutes ?? 5} 分钟
          </div>
        </Card>

        <OrganizerTrafficCard />
      </div>

      <Card>
        <CardHeader>
          <div>
            <CardTitle>入库进度</CardTitle>
            {liveRunning && (
              <CardDescription>
                {liveRunning.profile_name} · {liveRunning.phase_label} · 已运行 {Math.floor(liveRunning.elapsed / 60)} 分 {liveRunning.elapsed % 60} 秒
              </CardDescription>
            )}
          </div>
          <div className="flex shrink-0 flex-col items-end gap-1 text-xs text-muted-foreground">
            {totalQps !== undefined && pipeline?.qps_limit !== undefined && (
              <span className="tabular-nums">CD2 合计 {totalQps} / {pipeline.qps_limit} QPS</span>
            )}
            {progress.updatedAt !== null && (
              <span>刷新于 {new Date(progress.updatedAt).toLocaleTimeString("zh-CN", { hour12: false })}</span>
            )}
          </div>
        </CardHeader>
        {progress.failed && <p role="status" className="text-xs text-muted-foreground">进度刷新失败，稍后自动重试。</p>}
        {liveRunning && (
          <>
            <dl className="grid grid-cols-2 gap-2.5 sm:grid-cols-4">
              {[
                ["已发现视频", liveRunning.scanned],
                ["已整理入库", liveRunning.counts.done],
                ["待核对", liveRunning.counts.review],
                ["已淘汰", liveRunning.counts.retired],
              ].map(([label, value]) => (
                <div key={label} className="rounded-md border border-border p-2.5">
                  <dt className="text-xs text-muted-foreground">{label}</dt>
                  <dd className="mt-1 text-xl font-semibold tabular-nums">{value}</dd>
                </div>
              ))}
            </dl>
            <div className="flex flex-col gap-1 text-sm">
              <p>{liveRunning.state === "stopping"
                ? (liveRunning.pausing ? "正在保存断点。已提交的移动会先核对回执。" : "正在停止，等待当前步骤结束")
                : liveRunning.current_action || liveRunning.phase_label}</p>
              {liveRunning.current_file && (
                <p className="break-all text-xs text-muted-foreground">当前资源：{liveRunning.current_file}</p>
              )}
            </div>
            {pipeline && (
              <dl className="grid gap-2 text-xs sm:grid-cols-3" aria-label="整理队列">
                <div className="min-w-0 rounded-md bg-secondary/50 px-2.5 py-2">
                  <dt className="flex items-start justify-between gap-2 font-medium">
                    <span>发现文件</span>
                    <StageQps value={progress.failed ? undefined : pipeline.qps?.discovery} />
                  </dt>
                  <dd className="mt-0.5 break-all text-muted-foreground">{pipeline.directory_action}</dd>
                </div>
                <div className="min-w-0 rounded-md bg-secondary/50 px-2.5 py-2">
                  <dt className="flex items-start justify-between gap-2 font-medium">
                    <span>
                      核对与识别 <span className="text-muted-foreground">· 待核对 {pipeline.waiting_check}{pipeline.check_capacity ? `/${pipeline.check_capacity}` : ""}</span>
                    </span>
                    <StageQps value={progress.failed ? undefined : pipeline.qps?.checking} />
                  </dt>
                  <dd className="mt-0.5 break-all text-muted-foreground">
                    {pipeline.checking_action && <span className="block">{pipeline.checking_action}</span>}
                    {pipeline.checking_file || (!pipeline.checking_action && "空闲")}
                  </dd>
                </div>
                <div className="min-w-0 rounded-md bg-secondary/50 px-2.5 py-2">
                  <dt className="flex items-start justify-between gap-2 font-medium">
                    <span>
                      移动与回执 <span className="text-muted-foreground">· 待移动 {pipeline.waiting_move}{pipeline.move_capacity ? `/${pipeline.move_capacity}` : ""}</span>
                    </span>
                    <StageQps value={progress.failed ? undefined : pipeline.qps?.moving} />
                  </dt>
                  <dd className="mt-0.5 break-all text-muted-foreground">{pipeline.moving_file || "空闲"}</dd>
                </div>
              </dl>
            )}
            {liveRunning.cd2_queue && (
              <dl className="grid grid-cols-2 gap-2 text-xs sm:grid-cols-4" aria-label="光鸭 CD2 请求队列">
                {cd2Lanes.map(([lane, label]) => (
                  <div key={lane} className="rounded-md bg-secondary/50 px-2.5 py-2">
                    <dt className="font-medium">{label}</dt>
                    <dd className="mt-0.5 tabular-nums text-muted-foreground">
                      执行 {liveRunning.cd2_queue![lane].active} · 排队 {liveRunning.cd2_queue![lane].queued}
                    </dd>
                  </div>
                ))}
              </dl>
            )}
            {liveRunning.directory_requests != null && (
              <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs tabular-nums text-muted-foreground">
                <span>目录请求 {liveRunning.directory_requests} 次</span>
                <span>累计目录排队 {liveRunning.directory_throttle_seconds ?? 0} 秒</span>
                <span>累计 CD2 目录响应 {liveRunning.directory_rpc_seconds ?? 0} 秒</span>
                <span>累计历史归档核对 {liveRunning.history_seconds ?? 0} 秒</span>
                <span>已略过历史记录 {liveRunning.history_skipped ?? 0} 条</span>
                {liveRunning.backlog_queued !== undefined && <span>已补入登记候选 {liveRunning.backlog_queued} 条</span>}
                <span>待稳定 {liveRunning.counts.unstable ?? 0} 个</span>
              </div>
            )}
            {liveRunning.recent.length > 0 && (
              <ul className="flex flex-col gap-1.5 border-t border-border pt-2 text-xs text-muted-foreground">
                {liveRunning.recent.slice(0, 3).map((event, index) => (
                  <li key={`${event.at}-${index}`} className="flex items-start gap-2">
                    <time className="shrink-0 tabular-nums">{fmtTime(event.at)}</time>
                    <span className="min-w-0 break-all">{event.message}</span>
                  </li>
                ))}
              </ul>
            )}
          </>
        )}
        {liveQueued.length > 0 && (
          <p className="break-all text-xs text-muted-foreground">排队中：{liveQueued.map((run) => run.profile_name).join("、")}</p>
        )}
        {checkpoint && !isRunning && (
          <p className="text-sm">已保存扫描断点 · 已发现 {checkpoint.scanned} 个视频 · 已处理 {checkpoint.processed} 个。</p>
        )}
        {!liveRunning && liveQueued.length === 0 && !checkpoint && !progress.failed && (
          <p className="text-sm text-muted-foreground">{progress.data ? "暂无正在入库的任务" : "正在读取入库状态…"}</p>
        )}
      </Card>

      {/* Recent Organizer Items */}
      <Card>
        <CardHeader>
          <div>
            <CardTitle>整理记录</CardTitle>
            <CardDescription>展示最近整理的媒体文件及归档路径（共 {data.total || 0} 条）</CardDescription>
          </div>
          <div className="flex items-center gap-2">
            <Button
              variant="outline"
              size="sm"
              onClick={async () => {
                const name = window.prompt("输入新整理方案名称：")
                if (!name?.trim()) return
                try {
                  const res = await api<{ id: number }>("/api/organizer/profiles", {
                    method: "POST",
                    body: JSON.stringify({ name: name.trim(), copy_from: profileId }),
                  })
                  toast.success(`已创建方案：${name.trim()}`)
                  setLoadedProfileId(null)
                  setProfileId(res.id)
                } catch (e: any) {
                  toast.error(e.message)
                }
              }}
            >
              <Plus /> 新建方案
            </Button>
            <Button variant="ghost" size="sm" onClick={() => load(profileId)}>
              <RefreshCw /> 刷新
            </Button>
          </div>
        </CardHeader>

        <div className="rounded-lg border border-border overflow-x-auto">
          <table className="w-full text-[13px] border-collapse">
            <thead>
              <tr className="border-b border-border bg-secondary/60 text-xs text-muted-foreground">
                <th className="py-2 px-3 text-left font-medium">源文件 / 目标路径</th>
                <th className="py-2 px-3 text-left font-medium">状态</th>
                <th className="py-2 px-3 text-left font-medium">时间</th>
                <th className="py-2 px-3 text-right font-medium">操作</th>
              </tr>
            </thead>
            <tbody>
              {(data.items || []).length === 0 ? (
                <tr>
                  <td colSpan={4} className="py-8 text-center text-xs text-muted-foreground">
                    暂无整理记录
                  </td>
                </tr>
              ) : (
                data.items.slice(0, 20).map((j: any) => (
                  <tr key={j.id} className="border-b border-border last:border-0 hover:bg-accent/50">
                    <td className="py-2 px-3 max-w-[380px]">
                      <div className="font-mono text-xs truncate">{j.source || j.title || j.name}</div>
                      {j.destination && (
                        <div className="font-mono text-xs text-muted-foreground truncate">→ {j.destination}</div>
                      )}
                      {(j.om_identity || j.om_scored) && (
                        <div className="text-xs text-muted-foreground">
                          {[j.om_identity && "OM 身份命中", j.om_scored && "洗版采用 OM 实测资料"].filter(Boolean).join(" · ")}
                        </div>
                      )}
                      <ResourceProgress steps={j.strm} />
                      {j.message && <div className="text-xs text-muted-foreground truncate">{j.message}</div>}
                    </td>
                    <td className="py-2 px-3">
                      <Badge
                        variant={
                          j.state === "done" || j.state === "success"
                            ? "success"
                            : j.state === "review" || j.state === "failed"
                              ? "destructive"
                              : "outline"
                        }
                        dot
                      >
                        {j.state}
                      </Badge>
                    </td>
                    <td className="py-2 px-3 text-xs tabular-nums text-muted-foreground">
                      {fmtTime(j.updated || j.created)}
                    </td>
                    <td className="py-2 px-3 text-right">
                      {j.retryable && (
                        <Button
                          variant="outline"
                          size="sm"
                          onClick={async () => {
                            try {
                              await api(`/api/organizer/${j.id}/retry?profile_id=${profileId}`, {
                                method: "POST",
                              })
                              toast.success("已提交重新识别")
                              load(profileId)
                            } catch (e: any) {
                              toast.error(e.message)
                            }
                          }}
                        >
                          <RotateCcw /> 重试
                        </Button>
                      )}
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>
      </Card>

      {/* Logs */}
      {events.length > 0 && (
        <Card>
          <CardHeader>
            <CardTitle>近期运行日志</CardTitle>
          </CardHeader>
          <div className="rounded-lg border border-border bg-secondary/40 p-3 max-h-52 overflow-y-auto font-mono text-xs flex flex-col gap-1">
            {events.map((l, i) => (
              <div key={i} className="text-muted-foreground">
                <span className="text-foreground/70">[{fmtTime(l.created)}]</span> {l.message || JSON.stringify(l)}
              </div>
            ))}
          </div>
        </Card>
      )}

      {/* Config Sheet */}
      <Sheet open={recordsOpen !== null} onOpenChange={open => { if (!open) setRecordsOpen(null) }}
        title={recordsOpen === "review" ? `待确认资源 · ${data.profile?.name || `方案 #${profileId}`}` : "片名记忆库"}
        className="w-[min(860px,calc(100vw-16px))]">
        {recordsOpen === "memory" && <OrganizerNameMemory />}
        {recordsOpen === "review" && <OrganizerReviewRecords key={profileId} profileId={profileId} onQueued={() => { void load(profileId) }} />}
      </Sheet>

      <Sheet
        open={cfgSheetOpen}
        onOpenChange={setCfgSheetOpen}
        title="自动整理方案配置"
        description="管理 CD2 连接、整理目录和淘汰清理"
        footer={
          <>
            <Button variant="outline" onClick={() => setCfgSheetOpen(false)}>
              取消
            </Button>
            <Button disabled={cfgSaving || loadedProfileId !== profileId} onClick={saveSettings}>
              {cfgSaving ? "保存中…" : "保存配置"}
            </Button>
          </>
        }
      >
        <fieldset disabled={cfgSaving} className="flex min-w-0 flex-col gap-3">
          <div className="flex items-center justify-between py-1 text-xs">
            <span className="font-medium">启用定时自动整理</span>
            <Switch checked={form.enabled} onCheckedChange={(v) => setForm((f: any) => ({ ...f, enabled: v }))} />
          </div>
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">CD2 地址</label>
            <Input
              className="font-mono"
              value={form.cd2_url}
              onChange={(e) => setForm((f: any) => ({ ...f, cd2_url: e.target.value }))}
              placeholder="http://192.168.100.250:19798"
            />
          </div>
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">CD2 Token（留空保持不变）</label>
            <Input
              type="password"
              value={form.cd2_token}
              onChange={(e) => setForm((f: any) => ({ ...f, cd2_token: e.target.value }))}
              placeholder="不修改请留空"
            />
          </div>
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">待整理源目录</label>
            <Input
              className="font-mono"
              value={form.source}
              onChange={(e) => setForm((f: any) => ({ ...f, source: e.target.value }))}
            />
          </div>
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">归档目标目录</label>
            <Input
              className="font-mono"
              value={form.archive}
              onChange={(e) => setForm((f: any) => ({ ...f, archive: e.target.value }))}
            />
          </div>
          <div className="grid grid-cols-2 gap-2.5">
            <div className="flex flex-col gap-1">
              <label htmlFor="organizer-cd2-request-qps" className="text-xs font-medium">CD2 请求并发数</label>
              <Input
                id="organizer-cd2-request-qps"
                aria-describedby={showQpsWarning ? "organizer-cd2-qps-help organizer-cd2-qps-warning" : "organizer-cd2-qps-help"}
                type="number"
                min={1}
                step={1}
                value={form.cd2_request_qps}
                onChange={(e) => setForm((f: any) => ({ ...f, cd2_request_qps: e.target.value }))}
              />
              <p id="organizer-cd2-qps-help" className="text-xs text-muted-foreground">
                本方案发往光鸭的 CD2 请求每秒总上限。发现文件、核对与识别、移动与回执共用。默认 2，安全范围 1–5。
              </p>
              {showQpsWarning && (
                <p id="organizer-cd2-qps-warning" role="status" className="text-xs text-amber-600 dark:text-amber-400">
                  超过 5 QPS 可能触发光鸭限流。可继续保存。
                </p>
              )}
            </div>
            <div className="flex flex-col gap-1">
              <label className="text-xs font-medium">轮询间隔（分钟）</label>
              <Input
                type="number"
                min={1}
                max={1440}
                value={form.minutes}
                onChange={(e) => setForm((f: any) => ({ ...f, minutes: e.target.value }))}
              />
            </div>
          </div>
          <div className="flex flex-col gap-1">
            <label htmlFor="organizer-stable-seconds" className="text-xs font-medium">文件稳定观察期（秒）</label>
            <Input
              id="organizer-stable-seconds"
              type="number"
              min={0}
              max={300}
              step={1}
              value={form.stable_seconds}
              onChange={(e) => setForm((f: any) => ({ ...f, stable_seconds: e.target.value }))}
              aria-describedby="organizer-stable-help"
            />
            <p id="organizer-stable-help" className="text-xs text-muted-foreground">默认 5 秒。填写 0 可跳过观察期，移动前仍会复核源文件。</p>
          </div>
          <div className="flex flex-col gap-1">
            <label htmlFor="organizer-retired" className="text-xs font-medium">淘汰目录（非光鸭及历史清理）</label>
            <p className="text-xs text-muted-foreground">光鸭淘汰视频、关联字幕及整理后残留目录直接进入光鸭原生回收站，不受下方保留天数限制。</p>
            <Input
              id="organizer-retired"
              className="font-mono"
              value={form.retired}
              onChange={(e) => setForm((f: any) => ({ ...f, retired: e.target.value }))}
            />
          </div>
          <details className="rounded-lg border border-border p-3 text-xs">
            <summary className="cursor-pointer font-medium">
              淘汰计划清理{form.retired_cleanup ? " · 已启用" : ""}
            </summary>
            <div className="mt-3 flex flex-col gap-3">
              <div className="flex items-center justify-between">
                <span>启用淘汰计划清理</span>
                <Switch
                  aria-label="启用淘汰计划清理"
                  checked={form.retired_cleanup}
                  onCheckedChange={(enabled) => setForm((f: any) => ({ ...f, retired_cleanup: enabled }))}
                />
              </div>
              <div className="grid grid-cols-2 gap-2.5">
                <label className="flex flex-col gap-1">
                  每日清理时间（北京时间）
                  <Input
                    type="time"
                    value={form.retired_cleanup_time}
                    onChange={(e) => setForm((f: any) => ({ ...f, retired_cleanup_time: e.target.value }))}
                  />
                </label>
                <label className="flex flex-col gap-1">
                  淘汰后保留天数
                  <Input
                    type="number"
                    min={0}
                    max={365}
                    value={form.retired_keep_days}
                    onChange={(e) => setForm((f: any) => ({ ...f, retired_keep_days: e.target.value }))}
                  />
                </label>
              </div>
              <p className="text-muted-foreground">到期后将本方案已登记的淘汰文件移入回收站。</p>
            </div>
          </details>
        </fieldset>
      </Sheet>

      {/* Shared TMDB & AI Recognition Sheet (Independent saves) */}
      <Sheet open={tmdbLogOpen} onOpenChange={setTmdbLogOpen}
        title={`TMDB 请求记录 · ${data.profile?.name || `方案 #${profileId}`}`}
        className="w-[min(660px,calc(100vw-16px))]">
        {tmdbLogOpen && <TmdbRequestLog key={profileId} endpoint={`/api/organizer/tmdb-calls?profile_id=${profileId}`} />}
      </Sheet>

      <Sheet
        open={recSheetOpen}
        onOpenChange={changeRecognitionSheet}
        title="共享 TMDB / AI 识别凭据"
        description="分别保存 TMDB 凭据和多级 AI 后备服务"
        footer={
          <Button variant="outline" onClick={() => changeRecognitionSheet(false)}>
            关闭
          </Button>
        }
      >
        <fieldset disabled={savingRecognition !== null} className="flex min-w-0 flex-col gap-5">
          {/* TMDB Section */}
          <div className="rounded-lg border border-border p-3 flex flex-col gap-2.5">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div className="text-xs font-semibold">TMDB 凭据（整理与 STRM 共用）</div>
              <Button type="button" size="sm" variant="outline" disabled={tmdbCredentials.length >= 10}
                onClick={() => setTmdbCredentials((items) => [...items, { id: "", name: "", token: "" }])}>
                <Plus /> 添加凭据
              </Button>
            </div>
            <p className="text-xs text-muted-foreground">请求在可用凭据间轮询，收到限流后按 TMDB 的等待时间退避。</p>
            {tmdbCredentials.map((item, index) => (
              <div key={item.id || index} className="flex items-center gap-2">
                <div className="grid min-w-0 flex-1 gap-2 sm:grid-cols-[minmax(5rem,1fr)_minmax(0,2fr)]">
                  <Input
                    aria-label={`TMDB 凭据 ${index + 1} 的名称`}
                    value={item.name}
                    onChange={(e) => setTmdbCredentials((items) => items.map((x, i) => i === index ? { ...x, name: e.target.value } : x))}
                    placeholder={`TMDB ${index + 1}`}
                  />
                  <Input
                    aria-label={`TMDB 凭据 ${index + 1} 的令牌`}
                    type="password"
                    autoComplete="new-password"
                    value={item.token}
                    onChange={(e) => setTmdbCredentials((items) => items.map((x, i) => i === index ? { ...x, token: e.target.value } : x))}
                    placeholder={item.id ? "已保存，留空保留" : "API Key 或 Bearer Token"}
                  />
                </div>
                <Button type="button" size="icon" variant="ghost" aria-label={`移除 TMDB 凭据 ${index + 1}`}
                  onClick={() => setTmdbCredentials((items) => items.filter((_, i) => i !== index))}>
                  <Trash2 />
                </Button>
              </div>
            ))}
            <div className="flex justify-end">
              <Button size="sm" onClick={saveTmdbOnly}>
                <Save /> {savingRecognition === "tmdb" ? "保存中…" : "保存 TMDB 凭据"}
              </Button>
            </div>
          </div>

          {/* AI Providers Section */}
          <div className="rounded-lg border border-border p-3 flex flex-col gap-3">
            <div className="flex items-center justify-between">
              <div className="text-xs font-semibold">AI 辅助识别服务列表（按顺序后备）</div>
              <Button
                type="button"
                size="sm"
                variant="outline"
                onClick={() =>
                  setAiProviders((prev) => [
                    ...prev,
                    { id: "", name: `AI #${prev.length + 1}`, url: "", model: "", token: "", origUrl: "", keepToken: false },
                  ])
                }
              >
                <Plus /> 添加 AI
              </Button>
            </div>

            {aiProviders.map((p, idx) => (
              <div key={idx} className="rounded-md border border-border bg-secondary/20 p-2.5 flex flex-col gap-2">
                <div className="flex items-center justify-between gap-2">
                  <Input
                    value={p.name}
                    onChange={(e) =>
                      setAiProviders((prev) => prev.map((x, i) => (i === idx ? { ...x, name: e.target.value } : x)))
                    }
                    placeholder={`AI #${idx + 1}`}
                    className="h-7 text-xs"
                  />
                  <Button
                    type="button"
                    size="sm"
                    variant="ghost"
                    onClick={() => setAiProviders((prev) => prev.filter((_, i) => i !== idx))}
                  >
                    <Trash2 />
                  </Button>
                </div>
                <Input
                  className="font-mono h-7 text-xs"
                  value={p.url}
                  onChange={(e) =>
                    setAiProviders((prev) => prev.map((x, i) => (i === idx ? { ...x, url: e.target.value } : x)))
                  }
                  placeholder="https://.../v1/chat/completions"
                />
                <div className="grid grid-cols-2 gap-2">
                  <Input
                    className="font-mono h-7 text-xs"
                    value={p.model}
                    onChange={(e) =>
                      setAiProviders((prev) => prev.map((x, i) => (i === idx ? { ...x, model: e.target.value } : x)))
                    }
                    placeholder="模型名称"
                  />
                  <Input
                    type="password"
                    className="h-7 text-xs"
                    value={p.token}
                    onChange={(e) =>
                      setAiProviders((prev) => prev.map((x, i) => (i === idx ? { ...x, token: e.target.value } : x)))
                    }
                    placeholder={p.keepToken && p.url === p.origUrl ? "已保存，留空不变" : "匿名留空或填写 Token"}
                  />
                </div>
                {p.keepToken && !p.token.trim() && (
                  <div className="flex justify-end">
                    <button
                      type="button"
                      onClick={() =>
                        setAiProviders((prev) => prev.map((x, i) => (i === idx ? { ...x, keepToken: false } : x)))
                      }
                      className="text-[11px] text-muted-foreground hover:text-foreground underline cursor-pointer"
                    >
                      清除已有令牌（改为匿名）
                    </button>
                  </div>
                )}
              </div>
            ))}

            <div className="flex items-end justify-between gap-2">
              <div className="flex flex-col gap-1 w-32">
                <label className="text-xs font-medium">超时（秒）</label>
                <Input
                  type="number"
                  min={5}
                  max={300}
                  value={aiTimeout}
                  onChange={(e) => setAiTimeout(Number(e.target.value))}
                />
              </div>
              <Button size="sm" onClick={saveAiProvidersOnly}>
                <Save /> {savingRecognition === "ai" ? "保存中…" : "保存 AI 服务列表"}
              </Button>
            </div>
          </div>
        </fieldset>
      </Sheet>
    </div>
  )
}
