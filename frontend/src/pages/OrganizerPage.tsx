import * as React from "react"
import { ChevronRight, Eye, Save, RefreshCw, Plus, RotateCcw, KeyRound, Trash2, ScrollText, BookOpen, ClipboardList } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api, fmtTime } from "@/lib/api"
import { MediaPoster } from "@/components/MediaPoster"
import { Progress } from "@/components/ui/progress"

function extractMediaBadges(text: string): string[] {
  if (!text) return []
  const badges: string[] = []
  if (/2160p|4k|uhd/i.test(text)) badges.push("4K")
  else if (/1080p/i.test(text)) badges.push("1080p")
  else if (/720p/i.test(text)) badges.push("720p")
  if (/\b(?:dv|dovi|dolby\.?vision)\b/i.test(text)) badges.push("DV")
  else if (/hdr10\+/i.test(text)) badges.push("HDR10+")
  else if (/hdr10|hdr/i.test(text)) badges.push("HDR")
  else if (/10bit/i.test(text)) badges.push("10bit")
  return badges
}

const stateLabels: Record<string, string> = {
  done: "已归档",
  success: "已归档",
  review: "待审核",
  planned: "待移动",
  moving: "移动中",
  waiting: "排队中",
  retired: "已淘汰",
  skipped: "已跳过",
  failed: "失败",
  uncertain: "待核对",
}
import { useLiveStatus } from "@/lib/use-live-status"
import { OrganizerTrafficCard } from "@/components/OrganizerTrafficCard"
import { OrganizerNameMemory, OrganizerReviewRecords } from "@/components/OrganizerRecords"
import { OrganizerPlan } from "@/components/OrganizerPlan"
import { OrganizerProfiles, OrganizerRunButtons, OrganizerStrategyPicker } from "@/components/OrganizerProfiles"
import { profileActivity, profileStatus, triggerStatus, type OrganizerLive } from "@/lib/organizer"
import { OrganizerTriggerSettings, triggerDefaults, triggerError } from "@/components/OrganizerTriggerSettings"
import { TmdbRequestLog } from "@/components/TmdbRequestLog"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Button, buttonVariants } from "@/components/ui/button"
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
  extra_noise_tags?: string
  extra_wrapper_dirs?: string
  extra_edition_keywords?: string
  extra_lang_tags?: string
  long_anime_ep_threshold?: number
  enable_en_fallback?: boolean
  ai_restore_prompt?: string
  ai_disambig_prompt?: string
  default_ai_restore_prompt?: string
  default_ai_disambig_prompt?: string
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
  queued: "待探测", retry: "等待重试", stale: "源文件已变化", unowned: "文件归属待核对", invalid: "核对未通过",
  ready: "就绪", reading: "读取中", interrupted: "中断", incomplete: "不完整",
  timeout: "超时", link_error: "链接异常", unavailable: "不可用", failed: "失败",
}

type SyncStep = { name: string; state: string; om?: string; probe?: string; notice?: string }

const nativeOperations = [
  ["get_file_list", "列目录"], ["get_task_status", "查任务状态"],
  ["get_file_detail", "查详情"], ["create_dir", "建目录"],
  ["move_file", "移动"], ["rename", "改名"], ["get_res_download_url", "取链"],
  ["delete_file", "回收"], ["copy_file", "复制"], ["restore_share", "转存"],
  ["get_share_summary", "分享概要"], ["get_share_access_token", "分享授权"],
  ["get_share_page_files_list", "分享列表"], ["token", "令牌"], ["code", "设备授权"],
] as const

const detailLabels: Record<string, string> = {
  discovery: "扫描目录", verify: "入队核对",
  roots: "根目录绑定", source: "整理源端", archive: "归档目标", landing: "批量回执",
  fallback: "单件复查", resume: "续跑核对", wash: "洗版", retained: "保留版本",
  recycle: "回收", empty: "清理空目录", strm: "STRM 同步", probe: "OneMedia 补齐",
  playback: "同播取链", startup: "起播补缓存", recovery: "限定补录", handoff: "STRM 交接",
}

type LiveRun = NonNullable<OrganizerLive["running"]>

function DetailSources({ pipeline, index }: {
  pipeline: NonNullable<LiveRun["pipeline"]>
  index: LiveRun["directory_index"]
}) {
  const rate = pipeline.native_rates?.get_file_detail
  if (!rate?.source_totals) return null
  const run = pipeline.detail_sources ?? {}
  const handoff = pipeline.archive_reuse_totals
  const total = rate.source_totals
  const minute = rate.sources ?? {}
  const keys = [...new Set([...Object.keys(total), ...Object.keys(run)])]
  const episodes = (index?.ordinary_tv_once ?? 0) + (index?.ordinary_tv_twice ?? 0) + (index?.ordinary_tv_three_plus ?? 0)
  const sum = (values: Record<string, number>) => Object.values(values).reduce((a, b) => a + b, 0)
  return (
    <details className="border-t border-border/60 pt-1.5">
      <summary className="cursor-pointer">
        查详情来源 · 近 60 秒 {rate.calls} 次
        {episodes > 0 && ` · 普通入库 ${((index?.ordinary_tv_details ?? 0) / episodes).toFixed(2)} 次/集`}
      </summary>
      <table className="mt-2 w-full text-right [&_td]:py-0.5 [&_th]:font-medium">
        <thead className="text-muted-foreground"><tr>
          <th className="text-left">用途</th><th>近 60 秒</th><th>本轮整理</th><th>服务启动后</th>
        </tr></thead>
        <tbody>{keys.map(key => {
          const [name, kind] = key.split("_")
          return (
            <tr key={key} className="border-t border-border/50">
              <td className="text-left">{detailLabels[name] ?? "其他"}{kind === "dir" ? " · 目录" : kind === "file" ? " · 文件" : ""}</td>
              <td>{minute[key] ?? 0}</td><td>{run[key] ?? 0}</td><td>{total[key] ?? 0}</td>
            </tr>
          )
        })}</tbody>
        <tfoot><tr className="border-t border-border">
          <th className="text-left">合计</th><td>{sum(minute)}</td><td>{sum(run)}</td><td>{sum(total)}</td>
        </tr></tfoot>
      </table>
      <p className="mt-1.5 text-muted-foreground">按实际发出次数统计，含重试。近 60 秒和服务累计包含其他任务。</p>
      {index && (
        <div className="mt-1 space-y-1">
          <p>本轮源目录核验 · 复用 {index.verify_parent_reuse ?? 0} 次 · 并发合并 {index.verify_parent_joined ?? 0} 次 · 写后更新 {index.inventory_departures ?? 0} 次</p>
          <p>重新读取 · 无快照 {index.verify_parent_new ?? 0} · 过期 {index.verify_parent_expired ?? 0} · 写后失效 {index.verify_parent_invalidated ?? 0} · 稳定期 {index.verify_parent_stability ?? 0} · 身份或版本变化 {(index.verify_parent_revision ?? 0) + (index.verify_parent_identity ?? 0)}</p>
          <p>季目录预排批命中 {index.inventory_season_hits ?? 0} 次 · 实查有变化 {index.inventory_season_drift ?? 0} 次 · 跨批复用剧名 {index.series_identity_reuse ?? 0} 次 · 同剧等待 {index.series_identity_wait ?? 0} 次</p>
        </div>
      )}
      {handoff && Object.keys(handoff).length > 0 && (
        <div className="mt-1 space-y-1">
          <p>服务启动后 · 归档身份交接 {handoff.handoff ?? 0} 次 · 身份不全 {handoff.handoff_incomplete ?? 0} 次</p>
          {(["strm", "probe"] as const).map(key => (
            <p key={key}>{key === "strm" ? "STRM" : "OneMedia"} · 文件命中 {handoff[key + "_file_hit"] ?? 0} · 目录命中 {handoff[key + "_directory_hit"] ?? 0} · 过期 {handoff[key + "_expired"] ?? 0} · 校验异常 {(handoff[key + "_invalid"] ?? 0) + (handoff[key + "_changed"] ?? 0)} · 回退查找 {handoff[key + "_fallback"] ?? 0}</p>
          ))}
          <p>媒体信息复用 {handoff.probe_media_reuse ?? 0} · 提取失败 {handoff.probe_extract_error ?? 0} · 写回异常 {handoff.probe_publish_error ?? 0} · 文件归属冲突 {handoff.probe_publish_unowned ?? 0}</p>
        </div>
      )}
      {!!(episodes || index?.ordinary_tv_unobserved) && (
        <p className="mt-1">本轮普通剧集按已完成的 {episodes} 集统计，仅计视频文件详情。一次 {index?.ordinary_tv_once ?? 0} 集，二次 {index?.ordinary_tv_twice ?? 0} 集，三次及以上 {index?.ordinary_tv_three_plus ?? 0} 集。
          {!!index?.ordinary_tv_unobserved && `未计入 ${index.ordinary_tv_unobserved} 集无采样记录。`}
        </p>
      )}
      {!!(index?.landing_restamped || index?.landing_fallback) && (
        <p className="mt-1">移动时间变化已核实 {index?.landing_restamped ?? 0} 次 · 回退复查 {index?.landing_fallback ?? 0} 次
          {!!index?.landing_fallback_time && ` · 时间异常 ${index.landing_fallback_time}`}
          {!!index?.landing_fallback_listing && ` · 清单异常 ${index.landing_fallback_listing}`}
          {!!index?.landing_fallback_identity && ` · 身份冲突 ${index.landing_fallback_identity}`}
          {!!index?.landing_fallback_expired && ` · 回执过期 ${index.landing_fallback_expired}`}
        </p>
      )}
    </details>
  )
}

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

export function OrganizerPage({ route }: { route: string }) {
  const match = /^#organizer\/(\d+)(?:\/(settings|plan|review)(?:\/(receipts|history|pending)(?:\/(\d+))?)?)?$/.exec(route)
  const profileId = Number(match?.[1])
  if (!match || !Number.isSafeInteger(profileId) || profileId < 1) return <OrganizerProfiles />
  if (match[2] === "plan") return <OrganizerPlan key={route} profileId={profileId} />
  if (match[2] === "review") {
    const view = match[3] === "receipts" || match[3] === "history" ? match[3] : "pending"
    const jobId = match[4] === undefined ? undefined : Number(match[4])
    if (jobId !== undefined && (!Number.isSafeInteger(jobId) || jobId < 1)) return <OrganizerProfiles />
    return <OrganizerReviewRecords key={route} profileId={profileId} view={view} jobId={jobId} />
  }
  return <OrganizerDetail key={profileId} profileId={profileId} openSettings={match[2] === "settings"} />
}

function OrganizerDetail({ profileId, openSettings }: { profileId: number; openSettings: boolean }) {
  const [loadError, setLoadError] = React.useState("")
  const [data, setData] = React.useState<any>({
    profile: null,
    settings: null,
    live: { running: null, queued: [] },
    active: false,
    items: [],
    total: 0,
  })
  const [loadedProfileId, setLoadedProfileId] = React.useState<number | null>(null)
  const [events, setEvents] = React.useState<any[]>([])
  const [recordFilter, setRecordFilter] = React.useState<"all" | "done" | "review" | "retired">("all")
  const progress = useLiveStatus<OrganizerLive>("/api/organizer/live", 1000)
  const [cfgSheetOpen, setCfgSheetOpen] = React.useState(false)
  const changeSettingsSheet = (open: boolean) => {
    setCfgSheetOpen(open)
    if (!open && openSettings) window.location.replace(`#organizer/${profileId}`)
  }
  const [cfgSaving, setCfgSaving] = React.useState(false)
  const cfgSavingRef = React.useRef(false)
  const [recSheetOpen, setRecSheetOpen] = React.useState(false)
  const [tmdbLogOpen, setTmdbLogOpen] = React.useState(false)
  const [memoryOpen, setMemoryOpen] = React.useState(false)
  const recognitionEditorRef = React.useRef({ open: false })
  const loadSeqRef = React.useRef(0)

  const changeRecognitionSheet = React.useCallback((open: boolean) => {
    if (recognitionEditorRef.current.open === open) return
    recognitionEditorRef.current = { open }
    setRecSheetOpen(open)
  }, [])

  const [form, setForm] = React.useState<any>({
    enabled: false,
    organizer_strategy: "pipeline",
    guangya_native: false,
    recycle_unidentified: false,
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
    ...triggerDefaults,
  })

  const [tmdbCredentials, setTmdbCredentials] = React.useState<TMDBCredentialRow[]>([])
  const [aiProviders, setAiProviders] = React.useState<AIProviderRow[]>([])
  const [aiTimeout, setAiTimeout] = React.useState(30)
  const [tuning, setTuning] = React.useState({
    extra_noise_tags: "",
    extra_wrapper_dirs: "",
    extra_edition_keywords: "",
    extra_lang_tags: "",
    long_anime_ep_threshold: 30,
    enable_en_fallback: true,
    ai_restore_prompt: "",
    ai_disambig_prompt: "",
  })
  const [defaultPrompts, setDefaultPrompts] = React.useState({ restore: "", disambig: "" })
  const recognitionVersionRef = React.useRef<number | null>(null)
  const [savingRecognition, setSavingRecognition] = React.useState<"tmdb" | "ai" | "tuning" | null>(null)

  const applyRecognition = React.useCallback((receipt: RecognitionReceipt, updateProviders: boolean, updateTmdb = !updateProviders, updateTuning = false) => {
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
    if (updateTuning) {
      setTuning({
        extra_noise_tags: receipt.extra_noise_tags ?? "",
        extra_wrapper_dirs: receipt.extra_wrapper_dirs ?? "",
        extra_edition_keywords: receipt.extra_edition_keywords ?? "",
        extra_lang_tags: receipt.extra_lang_tags ?? "",
        long_anime_ep_threshold: receipt.long_anime_ep_threshold ?? 30,
        enable_en_fallback: receipt.enable_en_fallback ?? true,
        ai_restore_prompt: receipt.ai_restore_prompt ?? "",
        ai_disambig_prompt: receipt.ai_disambig_prompt ?? "",
      })
      if (receipt.default_ai_restore_prompt || receipt.default_ai_disambig_prompt) {
        setDefaultPrompts({
          restore: receipt.default_ai_restore_prompt ?? "",
          disambig: receipt.default_ai_disambig_prompt ?? "",
        })
      }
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
        if (org.profile?.id !== targetProfileId) {
          setLoadedProfileId(null)
          setLoadError("找不到这个整理方案，可能已被删除。")
          return
        }
        setLoadError("")
        setData(org)
        setEvents(logRes.events || [])
        const s = org.settings
        if (s && loadSettings) {
          setForm({
            name: org.profile.name,
            enabled: Boolean(s.enabled),
            organizer_strategy: s.organizer_strategy ?? "pipeline",
            guangya_native: !!s.guangya_native,
            recycle_unidentified: !!s.recycle_unidentified,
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
            ...Object.fromEntries(Object.entries(triggerDefaults).map(([key, value]) => [key, s[key] ?? value])),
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
            extra_noise_tags: s.extra_noise_tags,
            extra_wrapper_dirs: s.extra_wrapper_dirs,
            extra_edition_keywords: s.extra_edition_keywords,
            extra_lang_tags: s.extra_lang_tags,
            long_anime_ep_threshold: s.long_anime_ep_threshold,
            enable_en_fallback: s.enable_en_fallback,
            ai_restore_prompt: s.ai_restore_prompt,
            ai_disambig_prompt: s.ai_disambig_prompt,
            default_ai_restore_prompt: s.default_ai_restore_prompt,
            default_ai_disambig_prompt: s.default_ai_disambig_prompt,
          }, true, true, true)
        }
      } catch (e: any) {
        if (loadSettings && seq === loadSeqRef.current) {
          setLoadError(e.message || "加载整理配置失败")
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
    if (!form.name?.trim()) {
      toast.error("请输入方案名称")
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
    const error = triggerError(form)
    if (error) {
      toast.error(error)
      return
    }
    cfgSavingRef.current = true
    setCfgSaving(true)
    try {
      const payload: any = {
        name: form.name.trim(),
        enabled: Boolean(form.enabled),
        organizer_strategy: form.organizer_strategy,
        guangya_native: form.guangya_native,
        recycle_unidentified: !!form.guangya_native && form.recycle_unidentified,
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
        full_scan: form.full_scan,
        transfer_trigger: form.transfer_trigger,
        push_trigger: !form.guangya_native && form.push_trigger,
        poll_trigger: form.poll_trigger,
        poll_seconds: Number(form.poll_seconds),
        merge_seconds: Number(form.merge_seconds),
        merge_max_seconds: Number(form.merge_max_seconds),
      }
      if (form.cd2_token) payload.cd2_token = form.cd2_token
      await api(`/api/organizer/settings?profile_id=${profileId}`, {
        method: "POST",
        body: JSON.stringify(payload),
      })
      toast.success("整理方案配置已保存")
      changeSettingsSheet(false)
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

  const saveTuningOnly = async () => {
    const recognitionVersion = recognitionVersionRef.current
    if (savingRecognition || recognitionVersion === null) return
    const loadSeq = loadSeqRef.current
    setSavingRecognition("tuning")
    try {
      const receipt = await api<RecognitionReceipt>("/api/organizer/recognition", {
        method: "POST",
        body: JSON.stringify({
          extra_noise_tags: tuning.extra_noise_tags,
          extra_wrapper_dirs: tuning.extra_wrapper_dirs,
          extra_edition_keywords: tuning.extra_edition_keywords,
          extra_lang_tags: tuning.extra_lang_tags,
          long_anime_ep_threshold: Number(tuning.long_anime_ep_threshold) || 30,
          enable_en_fallback: Boolean(tuning.enable_en_fallback),
          ai_restore_prompt: tuning.ai_restore_prompt,
          ai_disambig_prompt: tuning.ai_disambig_prompt,
          expected_version: recognitionVersion,
        }),
      })
      applyRecognition(receipt, false, false, true)
      toast.success("识别规则与 AI 提示词已热更新生效")
      if (loadSeq === loadSeqRef.current) void load(profileId, false)
    } catch (e: any) {
      toast.error(e.message)
    } finally {
      setSavingRecognition(null)
    }
  }

  const live: OrganizerLive = progress.data ?? data.live
  const activity = profileActivity(live, profileId)
  const { running: liveRunning, queuePosition, checkpoint } = activity
  const files = liveRunning?.file_progress
  const resolved = files ? files.done + files.retired + files.skipped : 0
  const index = data.profile?.organizer_strategy === "local_index" ? liveRunning?.directory_index : undefined
  const pipeline = liveRunning?.pipeline
  const totalQps = pipeline?.qps && !progress.failed
    ? pipeline.qps.discovery + pipeline.qps.checking + pipeline.qps.moving
    : undefined
  const isRunning = Boolean(liveRunning || queuePosition)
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

  if (!data.profile || loadError) return (
    <div className="flex flex-col items-start gap-4">
      <a href="#organizer" className="text-sm text-primary">返回自动整理</a>
      {loadError ? (
        <>
          <p role="alert" className="text-sm text-destructive">{loadError}</p>
          <Button variant="outline" onClick={() => void load(profileId)}>重试</Button>
        </>
      ) : <p className="text-sm text-muted-foreground">正在加载整理方案…</p>}
    </div>
  )
  const selectedStatus = profileStatus(data.profile, activity)
  const terminalMessage = data.profile?.id === profileId && ["done", "failed", "stopped", "interrupted"].includes(data.profile.run_state)
    ? data.profile.run_message
    : ""

  return (
    <div className="flex flex-col gap-5">
      <nav aria-label="当前位置" className="flex min-w-0 items-center gap-2 text-xs text-muted-foreground">
        <a href="#organizer" className="shrink-0 hover:text-primary">自动整理</a>
        <ChevronRight className="size-3.5" />方案详情
      </nav>
      {/* Sleek Yggdrasil Scheme Ribbon + Action Bar */}
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-2xl border border-border/80 bg-card/80 px-4 py-3">
        <div className="flex flex-wrap items-center gap-2 min-w-0">
          <span className="text-xs font-medium text-muted-foreground">整理方案</span>
          {(data.profiles || [data.profile]).map((p: any) => {
            const active = p.id === profileId
            return (
              <a
                key={p.id}
                href={`#organizer/${p.id}`}
                className={
                  active
                    ? "inline-flex items-center gap-1.5 rounded-full border border-amber-500/45 bg-amber-500/14 px-3 py-1 text-xs font-semibold text-amber-800 dark:border-amber-300/45 dark:bg-amber-400/14 dark:text-amber-100"
                    : "inline-flex items-center gap-1.5 rounded-full border border-border bg-secondary/45 px-3 py-1 text-xs font-medium text-muted-foreground hover:text-foreground hover:border-emerald-400/35 transition-colors"
                }
              >
                {active && <span className="size-1.5 rounded-full bg-amber-500 dark:bg-amber-300" />}
                {p.name || `方案 #${p.id}`}
              </a>
            )
          })}
        </div>
        <div className="flex flex-wrap items-center gap-1.5">
          <Button variant="outline" size="sm" disabled={loadedProfileId !== profileId} onClick={() => changeRecognitionSheet(true)}>
            <KeyRound /> 共享 TMDB / AI 凭据
          </Button>
          <Button variant="outline" size="sm" disabled={loadedProfileId !== profileId} onClick={() => setTmdbLogOpen(true)}>
            <ScrollText /> TMDB 请求记录
          </Button>
          <Button variant="outline" size="sm" onClick={() => setMemoryOpen(true)}>
            <BookOpen /> 片名记忆
          </Button>
          <a href={`#organizer/${profileId}/review`} className={buttonVariants({ variant: "outline", size: "sm" })}>
            <ClipboardList /> 待确认资源
          </a>
          {data.profile?.organizer_strategy === "local_index" && (
            <a href={`#organizer/${profileId}/plan`} className={buttonVariants({ variant: "outline", size: "sm" })}>
              <ScrollText /> 查看计划
            </a>
          )}
          <Button
            variant="outline"
            size="sm"
            disabled={loadedProfileId !== profileId}
            onClick={() => setCfgSheetOpen(true)}
          >
            <Save /> 方案配置
          </Button>
          <Button
            variant="outline"
            size="sm"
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
          <OrganizerRunButtons profile={data.profile} activity={activity} detail
            disabled={loadedProfileId !== profileId || progress.failed}
            onChange={() => { progress.refresh(); void load(profileId, false) }} />
        </div>
      </div>

      {/* Sleek Horizontal Yggdrasil Telemetry Strip */}
      <div className="flex flex-wrap items-center gap-x-5 gap-y-2.5 rounded-2xl border border-border/80 bg-card/75 px-4 py-3 text-xs">
        <div className="flex items-center gap-2">
          <span className={`size-2 rounded-full ${isRunning ? "bg-emerald-400 animate-pulse shadow-[0_0_8px_rgba(52,211,153,0.8)]" : "bg-emerald-500/50"}`} />
          <span className="text-muted-foreground">状态</span>
          <span className="font-medium text-foreground">{selectedStatus}</span>
          {totalQps !== undefined && pipeline?.qps_limit !== undefined && (
            <span className="font-mono tabular-nums text-emerald-600 dark:text-emerald-300">
              · CD2 {totalQps}/{pipeline.qps_limit} QPS
            </span>
          )}
        </div>

        <span className="hidden sm:inline h-3.5 w-px bg-border" />

        <div className="flex items-center gap-2.5 min-w-[180px] flex-1 max-w-xs">
          <span className="shrink-0 text-muted-foreground">{files?.total ? "已办结" : "归档目标"}</span>
          {files && files.total > 0 ? (
            <>
              <Progress
                value={(resolved / files.total) * 100}
                className="flex-1"
              />
              <span className="font-mono tabular-nums text-foreground">
                {resolved}/{files.total}
              </span>
            </>
          ) : (
            <span className="font-mono truncate text-emerald-700 dark:text-emerald-300/90">
              {data.settings?.archive || "未配置"}
            </span>
          )}
        </div>

        <span className="hidden sm:inline h-3.5 w-px bg-border" />

        <div className="flex items-center gap-1.5">
          <span className="text-muted-foreground">TMDB 凭证池</span>
          <Badge variant={data.settings?.tmdb_token_set || data.settings?.tmdb_saved ? "success" : "warning"} dot>
            {data.settings?.tmdb_token_set || data.settings?.tmdb_saved ? "正常" : "未配置"}
          </Badge>
        </div>

        <div className="ml-auto flex items-center gap-3">
          <span className="hidden md:inline font-mono text-muted-foreground truncate max-w-[200px]" title={data.settings?.source || ""}>
            源：{data.settings?.source || "未配置"}
          </span>
          {data.profile && (
            <span className="hidden xl:inline text-muted-foreground">{triggerStatus(data.profile)}</span>
          )}
          <a
            href={`#organizer/${profileId}/review`}
            className="inline-flex items-center gap-1.5 rounded-full border border-amber-500/35 bg-amber-500/10 px-2.5 py-0.5 font-mono text-amber-700 dark:text-amber-200 hover:bg-amber-500/20 transition-colors"
          >
            方案待确认 {data.profile?.pending_count ?? 0}
          </a>
        </div>
      </div>

      <OrganizerTrafficCard />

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
            {!progress.failed && pipeline?.native_qps !== undefined && (
              <span className="tabular-nums">光鸭原生 {pipeline.native_qps} QPS</span>
            )}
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
            <dl className={files ? "grid grid-cols-2 gap-2.5 sm:grid-cols-3" : "grid grid-cols-2 gap-2.5 sm:grid-cols-4"}>
              {(files ? [
                ["本轮视频（去重）", files.total],
                ["已整理入库", files.done],
                ["处理中", files.pending],
                ["待核对", files.review],
                ["已淘汰", files.retired],
                ["已跳过", files.skipped],
              ] : [
                ["视频扫描次数", liveRunning.scanned],
                ["已整理入库", liveRunning.counts.done],
                ["待核对", liveRunning.counts.review],
                ["已淘汰", liveRunning.counts.retired],
              ]).map(([label, value]) => (
                <div key={label} className="rounded-md border border-border p-2.5">
                  <dt className="text-xs text-muted-foreground">{label}</dt>
                  <dd className="mt-1 text-xl font-semibold tabular-nums">{value}</dd>
                </div>
              ))}
            </dl>
            {files && (
              <p className="text-xs tabular-nums text-muted-foreground">
                视频扫描 {liveRunning.scanned} 次 · 已办结含入库、淘汰和跳过 · 处理中含排队和等待重试
                {!!files.receipts && ` · 待核对含回执未明 ${files.receipts} 个`}
                {!!files.frozen && ` · 另有历史冻结回执 ${files.frozen} 条`}
                {files.partial && <span className="block">已从旧断点续跑，去重统计仅含可恢复记录和续跑后发现的视频。</span>}
              </p>
            )}
            {!progress.failed && pipeline?.native_rates && (
              <section className="space-y-1.5 text-xs tabular-nums" aria-label="光鸭原生接口限速">
                <div className="flex flex-wrap justify-between gap-x-3 gap-y-1 text-muted-foreground">
                  <span>光鸭原生接口 · 各用 90% 额度</span>
                  <span>近 60 秒统计 · 实时为近 1 秒</span>
                </div>
                <div className="overflow-x-auto">
                  <table className="w-full whitespace-nowrap text-right [&_td]:py-1 [&_th]:font-medium [&_th]:pl-2">
                    <thead className="text-muted-foreground"><tr>
                      <th className="text-left !pl-0">接口</th><th>实时</th><th>目标 / 上限</th>
                      <th>均值</th><th>峰值</th><th>次数</th><th>限速等待</th>
                    </tr></thead>
                    <tbody>{nativeOperations.map(([key, label]) => {
                      const rate = pipeline.native_rates?.[key]
                      return rate && (
                        <tr key={key} className="border-t border-border/60">
                          <td className="text-left">{label}{rate.retry_in > 0 && <span className="text-amber-600"> · 退避 {rate.retry_in}s</span>}</td>
                          <td>{rate.qps}</td><td>{rate.limit ? `${rate.target} / ${rate.limit}` : "未列明"}</td>
                          <td>{(rate.calls / 60).toFixed(2)}</td><td>{rate.peak}</td><td>{rate.calls}</td>
                          <td>{(rate.endpoint_ms / 1000).toFixed(1)} 秒</td>
                        </tr>
                      )
                    })}</tbody>
                  </table>
                </div>
                <p className="text-muted-foreground">速率单位为 QPS。限速等待累计各请求的等待时间，不含服务端退避。</p>
                <DetailSources pipeline={pipeline} index={liveRunning?.directory_index} />
              </section>
            )}
            {index && (
              <p className="text-xs tabular-nums text-muted-foreground">
                <span className="mb-1 block text-foreground">
                  本轮进入执行队列 {index.ready ?? 0} 个
                  {data.profile?.guangya_native
                    ? ` · 复用原生源目录快照 ${index.source_reuse ?? 0} 次`
                    : ` · 等待 CD2 身份核验 ${index.identity_pending ?? 0} 个`}
                  {!!index.transfer_yields && ` · 插队到时恢复全量扫描 ${index.transfer_yields} 次`}
                  {!!index.transfer_resumed && ` · 插队续扫 ${index.transfer_resumed} 次`}
                  {!!index.transfer_shared && ` · 插队跳过已排队视频 ${index.transfer_shared} 次`}
                  {!!index.transfer_recognition_reuse && ` · 复用识别结果 ${index.transfer_recognition_reuse} 次`}
                  {!!index.discovery_detail_reuse && ` · 扫描复用目录详情 ${index.discovery_detail_reuse} 次`}
                </span>
                {!!(index.identity_pending || index.deferred_directories || index.queued_children || index.cooling_directories) && (
                  <span className="mb-1 block">
                    只读预整理 {(index.previewed ?? 0) + (index.preview_reused ?? 0)} 个
                    {!!index.preview_failed && <span> · 识别待重试 {index.preview_failed} 个</span>}
                    {" · "}延后复查 {index.deferred_directories ?? 0} 个目录 · 新排队 {index.queued_children ?? 0} 个子目录
                    {!!index.cooling_directories && <span> · 冷却中跳过 {index.cooling_directories} 个目录</span>}
                  </span>
                )}
                本轮本地索引 · {index.index_directories ?? 0} 个目录 · {index.indexed_entries ?? 0} 个条目 · 复用 {index.index_reused ?? 0} 个目录
                {!!index.index_incomplete && <span> · 身份待核实 {index.index_incomplete} 个目录</span>}
                {!!index.local_receipt_files && <span className="mt-1 block">断点回执合并核对 {index.local_receipt_files} 个文件 · {index.local_receipt_batches} 批</span>}
                {!!(index.local_series || index.local_deferred || index.local_held) && (
                  <span className="mt-1 block">
                    同剧聚合 {index.local_series ?? 0} 组 · 等待优胜版 {index.local_deferred ?? 0} 次
                    {!!index.local_replanned && <span> · 重新竞选 {index.local_replanned} 次</span>}
                    {!!index.local_held && <span> · 暂缓 {index.local_held} 次</span>}
                  </span>
                )}
              </p>
            )}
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
                      核对与识别 <span className="text-muted-foreground">· 排队 {pipeline.waiting_check}{pipeline.check_capacity ? `/${pipeline.check_capacity}` : ""}</span>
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
                  <dd className="mt-0.5 break-all text-muted-foreground">
                    {pipeline.moving_file || (!pipeline.awaiting_recycle && "空闲")}
                    {!!pipeline.awaiting_recycle && <span className="block">等待光鸭回收回执 · {pipeline.awaiting_recycle} 个文件</span>}
                  </dd>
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
                {liveRunning.duplicate_skipped !== undefined && <>
                  <span title="文件指纹与归档副本一致，跳过片名识别。与重复淘汰可能重叠">重复跳过识别 {liveRunning.duplicate_skipped} 次</span>
                  <span title="已确认淘汰的同指纹重复文件，包含在已淘汰总数中">重复淘汰 {liveRunning.duplicate_retired ?? 0} 个</span>
                  <span title="因整理配置或洗版规则变化，原计划退回等待重新识别">退回重新识别 {liveRunning.replanned ?? 0} 次</span>
                </>}
                {liveRunning.backlog_queued !== undefined && <span>已补入登记候选 {liveRunning.backlog_queued} 条</span>}
                <span>待稳定 {liveRunning.counts.unstable ?? 0} 个</span>
              </div>
            )}
            {pipeline?.identification_seconds !== undefined && (
              <div className="flex flex-wrap gap-x-4 gap-y-1 text-xs tabular-nums text-muted-foreground">
                <span>本轮识别 {pipeline.identification_seconds} 秒</span>
                <span>同剧等待 {pipeline.series_wait_seconds} 秒</span>
                {pipeline.native_qps !== undefined && <>
                  {pipeline.throughput && <>
                    <span>本轮扫描请求 {pipeline.throughput.requests} 次，含原生列目录 {pipeline.throughput.native_pages} 页</span>
                    {pipeline.throughput.per_hundred != null && <span>每百个入库 {pipeline.throughput.per_hundred} 次请求（含淘汰）</span>}
                    {pipeline.throughput.move_fill != null && <span>批移 {pipeline.throughput.move_files} 个 / {pipeline.throughput.move_batches} 批，填充率 {pipeline.throughput.move_fill}%</span>}
                  </>}
                  <span>原生回收 {pipeline.recycle_files} 个文件 / {pipeline.recycle_batches} 批{pipeline.throughput?.recycle_fill != null && `，填充率 ${pipeline.throughput.recycle_fill}%`}</span>
                  <span>核验与提交 {pipeline.recycle_submit_seconds} 秒</span>
                  <span>等待回执 {pipeline.receipt_seconds} 秒</span>
                </>}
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
        {queuePosition > 0 && (
          <p className="text-xs text-muted-foreground">等待整理，当前排队第 {queuePosition} 位</p>
        )}
        {checkpoint && !isRunning && (
          <p className="text-sm">已保存扫描断点 · 视频扫描 {checkpoint.scanned} 次 · 已处理 {checkpoint.processed} 个。</p>
        )}
        {!isRunning && !checkpoint && !progress.failed && (
          <p className="text-sm text-muted-foreground">{progress.data ? "暂无正在入库的任务" : "正在读取入库状态…"}</p>
        )}
      </Card>

      {/* High-Contrast 5-Column Media Archive Table (Loki S2 Yggdrasil) */}
      <Card>
        <CardHeader>
          <div>
            <CardTitle>整理记录</CardTitle>
            <CardDescription>展示最近整理的媒体文件、TMDB 识别与归档路径（共 {data.total || 0} 条）</CardDescription>
          </div>
          <div className="flex items-center gap-2">
            <Button variant="ghost" size="sm" onClick={() => load(profileId)}>
              <RefreshCw /> 刷新
            </Button>
          </div>
        </CardHeader>

        <div className="rounded-xl border border-border overflow-x-auto">
          <table className="w-full text-[13px] border-collapse">
            <thead>
              <tr className="border-b border-border bg-secondary/45 text-xs text-muted-foreground">
                <th className="py-2.5 px-3 text-left font-medium">媒体文件</th>
                <th className="py-2.5 px-3 text-left font-medium hidden md:table-cell">TMDB 识别</th>
                <th className="py-2.5 px-3 text-left font-medium hidden lg:table-cell">归档目标路径</th>
                <th className="py-2.5 px-3 text-left font-medium">状态</th>
                <th className="py-2.5 px-3 text-right font-medium">时间</th>
              </tr>
            </thead>
            <tbody>
              {(() => {
                const filtered = (data.items || []).filter((j: any) => {
                  if (recordFilter === "all") return true
                  if (recordFilter === "done") return j.state === "done" || j.state === "success"
                  if (recordFilter === "review") return j.state === "review" || j.state === "uncertain" || j.state === "failed"
                  if (recordFilter === "retired") return j.state === "retired" || (j.destination || "").includes("回收站")
                  return true
                })
                if (filtered.length === 0) {
                  return (
                    <tr>
                      <td colSpan={5} className="py-10 text-center text-xs text-muted-foreground">
                        暂无匹配的整理记录
                      </td>
                    </tr>
                  )
                }
                return filtered.slice(0, 20).map((j: any) => {
                  const tmdbId = j.tmdb ?? j.tmdb_id ?? null
                  const qualityTags = extractMediaBadges(`${j.source || ""} ${j.destination || ""}`)
                  const fileName = j.source ? String(j.source).split("/").pop() : ""
                  return (
                    <tr key={j.id} className="border-b border-border/80 last:border-0 hover:bg-accent/40 transition-colors">
                      <td className="py-3 px-3 max-w-[340px]">
                        <div className="flex items-start gap-3">
                          <MediaPoster
                            tmdbId={tmdbId}
                            sha1={j.sha1}
                            text={`${j.destination || ""} ${j.source || ""}`}
                            alt={j.title || j.name || fileName || ""}
                          />
                          <div className="min-w-0 flex-1">
                            <div className="font-semibold text-[13.5px] leading-snug truncate">
                              {j.title || j.name || fileName}
                            </div>
                            {fileName && (
                              <div className="mt-0.5 font-mono text-[11.5px] text-muted-foreground truncate" title={j.source}>
                                {fileName}
                              </div>
                            )}
                            {(j.om_identity || j.om_scored) && (
                              <div className="mt-1 text-[11px] text-amber-700 dark:text-amber-300/90">
                                {[j.om_identity && "OM 身份命中", j.om_scored && "洗版采用 OM 实测资料"].filter(Boolean).join(" · ")}
                              </div>
                            )}
                            <ResourceProgress steps={j.strm} />
                            {j.message && <div className="mt-0.5 text-[11.5px] text-muted-foreground truncate" title={j.message}>{j.message}</div>}
                          </div>
                        </div>
                      </td>
                      <td className="py-3 px-3 hidden md:table-cell whitespace-nowrap">
                        {tmdbId ? (
                          <div className="flex flex-col gap-1">
                            <span className="font-mono text-xs text-foreground">TMDB: {tmdbId}</span>
                            {qualityTags.length > 0 && (
                              <div className="flex flex-wrap gap-1">
                                {qualityTags.map((tag) => (
                                  <span
                                    key={tag}
                                    className="inline-flex rounded border border-emerald-500/30 bg-emerald-500/12 px-1.5 py-0.5 font-mono text-[10.5px] font-medium text-emerald-700 dark:text-emerald-300"
                                  >
                                    {tag}
                                  </span>
                                ))}
                              </div>
                            )}
                          </div>
                        ) : (
                          <span className="font-mono text-xs text-muted-foreground">—</span>
                        )}
                      </td>
                      <td className="py-3 px-3 hidden lg:table-cell max-w-[300px]">
                        {j.destination ? (
                          <div
                            className="font-mono text-xs text-emerald-700 dark:text-emerald-300/90 truncate"
                            title={j.destination}
                          >
                            {j.destination}
                          </div>
                        ) : (
                          <span className="font-mono text-xs text-muted-foreground">—</span>
                        )}
                      </td>
                      <td className="py-3 px-3 whitespace-nowrap">
                        <Badge
                          variant={
                            j.state === "done" || j.state === "success"
                              ? "success"
                              : j.state === "review" || j.state === "uncertain" || j.state === "planned"
                                ? "warning"
                                : j.state === "failed"
                                  ? "destructive"
                                  : "outline"
                          }
                          dot
                        >
                          {stateLabels[j.state] || j.state}
                        </Badge>
                      </td>
                      <td className="py-3 px-3 text-right whitespace-nowrap">
                        <div className="font-mono text-xs tabular-nums text-muted-foreground">
                          {fmtTime(j.updated || j.created)}
                        </div>
                        {j.retryable && (
                          <Button
                            variant="outline"
                            size="sm"
                            className="mt-1.5"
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
                  )
                })
              })()}
            </tbody>
          </table>
        </div>

        {/* Compact Footer Filter Bar */}
        <div className="flex flex-wrap items-center justify-between gap-2 pt-1 text-xs">
          <div className="flex flex-wrap items-center gap-1.5">
            {([
              ["all", "全部"],
              ["done", "已归档"],
              ["review", "待审核"],
              ["retired", "已淘汰"],
            ] as const).map(([key, label]) => (
              <button
                key={key}
                type="button"
                onClick={() => setRecordFilter(key)}
                className={
                  recordFilter === key
                    ? "rounded-full border border-amber-500/45 bg-amber-500/14 px-3 py-1 font-medium text-amber-800 dark:border-amber-300/45 dark:bg-amber-400/14 dark:text-amber-100 cursor-pointer"
                    : "rounded-full border border-border px-3 py-1 text-muted-foreground hover:text-foreground hover:border-emerald-400/35 transition-colors cursor-pointer"
                }
              >
                {label}
              </button>
            ))}
          </div>
          <span className="font-mono text-muted-foreground">显示最近 20 条 · 总计 {data.total || 0} 条</span>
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
      <Sheet open={memoryOpen} onOpenChange={setMemoryOpen} title="片名记忆库"
        className="w-[min(860px,calc(100vw-16px))]">
        {memoryOpen && <OrganizerNameMemory />}
      </Sheet>

      <Sheet
        open={cfgSheetOpen || openSettings}
        onOpenChange={changeSettingsSheet}
        title="自动整理方案配置"
        description="管理整理方式、连接、目录和淘汰清理"
        footer={
          <>
            <Button variant="outline" onClick={() => changeSettingsSheet(false)}>
              取消
            </Button>
            <Button disabled={cfgSaving || loadedProfileId !== profileId} onClick={saveSettings}>
              {cfgSaving ? "保存中…" : "保存配置"}
            </Button>
          </>
        }
      >
        <fieldset disabled={cfgSaving} className="flex min-w-0 flex-col gap-3">
          <label className="flex flex-col gap-1 text-xs font-medium">方案名称
            <Input maxLength={100} value={form.name ?? ""} onChange={e => setForm((f: any) => ({ ...f, name: e.target.value }))} />
          </label>
          {data.profile?.mode !== "external" && (
            <OrganizerStrategyPicker value={form.organizer_strategy} locked={isRunning || !!checkpoint || (data.profile?.receipt_count ?? 0) > 0}
              onChange={organizer_strategy => setForm((f: any) => ({ ...f, organizer_strategy }))} />
          )}
          {data.profile?.mode === "builtin" && (
            <div className="space-y-1.5 rounded-lg border p-3 text-xs">
              <div className="flex items-center justify-between gap-3">
                <span className="font-medium">光鸭原生整理</span>
                <Switch aria-label="光鸭原生整理" checked={form.guangya_native}
                  disabled={isRunning || !!checkpoint || (data.profile?.receipt_count ?? 0) > 0}
                  onCheckedChange={guangya_native => setForm((f: any) => ({ ...f, guangya_native }))} />
              </div>
              <p className="leading-relaxed text-muted-foreground">
                扫描、归档、回执和回收直接使用光鸭。回收前用完整目录和文件详情核对原件，洗版时还要核对保留版本。核验失败时保留原件。
                {form.guangya_native && "本方案停用 CD2 推送，可用转存触发、轮询或定时补扫。已绑定 CD2 的 STRM 方案首次切换仍需核实原目录。"}
              </p>
              {form.guangya_native && <>
                <div className="flex items-center justify-between gap-3 border-t pt-2">
                  <span className="font-medium">最终识别失败时移入光鸭回收站</span>
                  <Switch aria-label="最终识别失败时移入光鸭回收站" checked={form.recycle_unidentified}
                    onCheckedChange={recycle_unidentified => setForm((f: any) => ({ ...f, recycle_unidentified }))} />
                </div>
                <p className="leading-relaxed text-muted-foreground">
                  仅处理新扫描中片名识别已完成且没有候选的源视频。超时、限流、匹配歧义、洗版冲突和目录异常均保留原件。不会追溯清理已有待确认记录。
                </p>
              </>}
            </div>
          )}
          <div className="flex items-center justify-between py-1 text-xs">
            <span className="font-medium">启用自动整理</span>
            <Switch aria-label="启用自动整理" checked={form.enabled} onCheckedChange={(v) => setForm((f: any) => ({ ...f, enabled: v }))} />
          </div>
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">CD2 地址{form.guangya_native && "（兼容配置，可选）"}</label>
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
          <OrganizerTriggerSettings form={form} update={patch => setForm((f: any) => ({ ...f, ...patch }))} />
          {form.guangya_native ? (
            <p className="text-xs text-muted-foreground">
              光鸭按接口独立调度，播放优先。列目录、查任务各限 5 次/秒，按 4.5 QPS 运行。详情、建目录、移动、改名、取链各限 2 次/秒，按 1.8 QPS 运行。
            </p>
          ) : <div className="flex flex-col gap-1">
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
                本方案的 CD2 发现、核对与移动共用 1–5 QPS，默认 2。光鸭原生 API 单独限速。
              </p>
              {showQpsWarning && (
                <p id="organizer-cd2-qps-warning" role="status" className="text-xs text-amber-600 dark:text-amber-400">
                  已超过 CD2 配置上限，保存时将按 5 QPS 生效。
                </p>
              )}
          </div>}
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
            <p className="text-xs text-muted-foreground">{form.guangya_native
              ? "已核实的淘汰文件进入光鸭回收站。保留源目录、残留文件和无法核实归属的字幕。"
              : "光鸭淘汰视频、关联字幕及整理后残留目录直接进入光鸭原生回收站，不受下方保留天数限制。"}</p>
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

          {/* Hot-Reload Recognition Rules & AI Prompts */}
          <div className="rounded-lg border border-border p-3 flex flex-col gap-3">
            <div>
              <div className="text-xs font-semibold">识别规则与 AI 提示词（保存即热更新，无需重建容器）</div>
              <p className="text-[11px] text-muted-foreground mt-0.5">
                关键词支持英文逗号、中文逗号或换行分隔，均在内置规则基础上叠加生效；AI 提示词留空则使用系统内置默认。
              </p>
            </div>

            <div className="grid grid-cols-1 gap-2.5">
              <label className="flex flex-col gap-1 text-xs">
                <span className="font-medium">额外噪声括号关键词（自动剥离）</span>
                <Input
                  value={tuning.extra_noise_tags}
                  onChange={(e) => setTuning((t) => ({ ...t, extra_noise_tags: e.target.value }))}
                  placeholder="例如：年糕封装, 精修字幕, 60帧, 高分推荐"
                  className="h-8 text-xs"
                />
              </label>

              <label className="flex flex-col gap-1 text-xs">
                <span className="font-medium">额外跳过容器目录名（向上回溯剧名时跳过）</span>
                <Input
                  value={tuning.extra_wrapper_dirs}
                  onChange={(e) => setTuning((t) => ({ ...t, extra_wrapper_dirs: e.target.value }))}
                  placeholder="例如：蓝光原盘, 剧场版合集, 补档"
                  className="h-8 text-xs"
                />
              </label>

              <label className="flex flex-col gap-1 text-xs">
                <span className="font-medium">额外非正片 / 花絮拦截词（转待确认，不走洗版）</span>
                <Input
                  value={tuning.extra_edition_keywords}
                  onChange={(e) => setTuning((t) => ({ ...t, extra_edition_keywords: e.target.value }))}
                  placeholder="例如：超前点映, 幕后花絮, 访谈"
                  className="h-8 text-xs"
                />
              </label>

              <label className="flex flex-col gap-1 text-xs">
                <span className="font-medium">额外地区 / 语种消歧线索词（传给 AI 裁决同名候选）</span>
                <Input
                  value={tuning.extra_lang_tags}
                  onChange={(e) => setTuning((t) => ({ ...t, extra_lang_tags: e.target.value }))}
                  placeholder="例如：B站, 腾讯, 爱奇艺, 优酷, TVB"
                  className="h-8 text-xs"
                />
              </label>

              <div className="grid grid-cols-2 gap-2 items-end">
                <label className="flex flex-col gap-1 text-xs">
                  <span className="font-medium">年番集数阈值（≥该值放宽年份）</span>
                  <Input
                    type="number"
                    min={10}
                    max={500}
                    value={tuning.long_anime_ep_threshold}
                    onChange={(e) => setTuning((t) => ({ ...t, long_anime_ep_threshold: Number(e.target.value) }))}
                    className="h-8 text-xs"
                  />
                </label>
                <div className="flex items-center justify-between rounded-md border border-border px-2.5 h-8">
                  <span className="text-xs">纯外文补查 en-US</span>
                  <Switch
                    checked={tuning.enable_en_fallback}
                    onCheckedChange={(v) => setTuning((t) => ({ ...t, enable_en_fallback: v }))}
                  />
                </div>
              </div>

              <div className="flex flex-col gap-1 text-xs">
                <div className="flex items-center justify-between gap-2">
                  <span className="font-medium">AI 恢复原名 Prompt（留空用内置默认）</span>
                  <div className="flex items-center gap-2">
                    {defaultPrompts.restore && (
                      <button
                        type="button"
                        onClick={() => setTuning((t) => ({ ...t, ai_restore_prompt: defaultPrompts.restore }))}
                        className="text-[11px] text-primary hover:underline cursor-pointer"
                      >
                        填入内置默认
                      </button>
                    )}
                    {tuning.ai_restore_prompt && (
                      <button
                        type="button"
                        onClick={() => setTuning((t) => ({ ...t, ai_restore_prompt: "" }))}
                        className="text-[11px] text-muted-foreground hover:text-foreground underline cursor-pointer"
                      >
                        恢复默认
                      </button>
                    )}
                  </div>
                </div>
                <textarea
                  rows={5}
                  value={tuning.ai_restore_prompt}
                  onChange={(e) => setTuning((t) => ({ ...t, ai_restore_prompt: e.target.value }))}
                  placeholder="留空则使用系统内置恢复原名提示词；可点击上方「填入内置默认」在此基础上微调。"
                  className="w-full rounded-md border border-input bg-background px-2.5 py-2 text-xs leading-relaxed focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                />
              </div>

              <div className="flex flex-col gap-1 text-xs">
                <div className="flex items-center justify-between gap-2">
                  <span className="font-medium">AI 多候选消歧 Prompt（留空用内置默认）</span>
                  <div className="flex items-center gap-2">
                    {defaultPrompts.disambig && (
                      <button
                        type="button"
                        onClick={() => setTuning((t) => ({ ...t, ai_disambig_prompt: defaultPrompts.disambig }))}
                        className="text-[11px] text-primary hover:underline cursor-pointer"
                      >
                        填入内置默认
                      </button>
                    )}
                    {tuning.ai_disambig_prompt && (
                      <button
                        type="button"
                        onClick={() => setTuning((t) => ({ ...t, ai_disambig_prompt: "" }))}
                        className="text-[11px] text-muted-foreground hover:text-foreground underline cursor-pointer"
                      >
                        恢复默认
                      </button>
                    )}
                  </div>
                </div>
                <textarea
                  rows={4}
                  value={tuning.ai_disambig_prompt}
                  onChange={(e) => setTuning((t) => ({ ...t, ai_disambig_prompt: e.target.value }))}
                  placeholder="留空则使用系统内置多候选消歧提示词；可点击上方「填入内置默认」在此基础上微调。"
                  className="w-full rounded-md border border-input bg-background px-2.5 py-2 text-xs leading-relaxed focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring"
                />
              </div>
            </div>

            <div className="flex justify-end">
              <Button size="sm" onClick={saveTuningOnly}>
                <Save /> {savingRecognition === "tuning" ? "保存中…" : "保存识别规则与提示词"}
              </Button>
            </div>
          </div>
        </fieldset>
      </Sheet>
    </div>
  )
}
