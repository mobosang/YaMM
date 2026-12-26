import { fmtTime } from "./api"

export const organizerStrategies = {
  pipeline: "流水线模式",
  local_index: "大包本地索引模式",
} as const
export type OrganizerStrategy = keyof typeof organizerStrategies

export interface OrganizerLive {
  guangya?: { qps: number; limit: number }
  running: {
    profile_id: number
    profile_name: string
    state: "running" | "stopping"
    pausing?: boolean
    phase_label: string
    elapsed: number
    scanned: number
    file_progress?: {
      total: number
      done: number
      retired: number
      skipped: number
      pending: number
      review: number
      receipts: number
      frozen: number
      partial: boolean
    }
    counts: { done: number; retired: number; review: number; unstable?: number }
    current_file: string
    current_action: string
    directory_requests?: number
    directory_throttle_seconds?: number
    directory_rpc_seconds?: number
    directory_index?: {
      indexed_entries?: number
      index_directories?: number
      index_reused?: number
      index_incomplete?: number
      ready?: number
      identity_pending?: number
      previewed?: number
      preview_reused?: number
      preview_failed?: number
      deferred_directories?: number
      cooling_directories?: number
      queued_children?: number
      local_series?: number
      local_deferred?: number
      local_replanned?: number
      local_held?: number
      local_receipt_files?: number
      local_receipt_batches?: number
      local_first_receipt?: number
      source_reuse?: number
      verify_parent_new?: number
      verify_parent_expired?: number
      verify_parent_invalidated?: number
      verify_parent_stability?: number
      verify_parent_revision?: number
      verify_parent_identity?: number
      verify_parent_joined?: number
      verify_parent_reuse?: number
      inventory_departures?: number
      inventory_season_hits?: number
      inventory_season_drift?: number
      series_identity_reuse?: number
      series_identity_wait?: number
      landing_restamped?: number
      landing_fallback?: number
      landing_fallback_listing?: number
      landing_fallback_time?: number
      landing_fallback_identity?: number
      landing_fallback_expired?: number
      ordinary_tv_once?: number
      ordinary_tv_twice?: number
      ordinary_tv_three_plus?: number
      ordinary_tv_unobserved?: number
      ordinary_tv_details?: number
      transfer_yields?: number
      transfer_resumed?: number
      transfer_shared?: number
      transfer_recognition_reuse?: number
      discovery_detail_reuse?: number
    }
    history_seconds?: number
    history_skipped?: number
    duplicate_skipped?: number
    duplicate_retired?: number
    replanned?: number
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
      native_qps?: number
      native_rates?: Record<string, {
        qps: number; limit: number | null; target: number | null
        calls: number; peak: number; endpoint_ms: number; backoff_ms: number; retry_in: number
        sources?: Record<string, number>
        source_totals?: Record<string, number>
      }>
      awaiting_recycle?: number
      detail_sources?: Record<string, number>
      archive_reuse_totals?: Record<string, number>
      recycle_batches?: number
      recycle_files?: number
      throughput?: {
        requests: number
        native_pages: number
        per_hundred: number | null
        move_batches: number
        move_files: number
        move_fill: number | null
        recycle_fill: number | null
      }
      receipt_seconds?: number
      recycle_submit_seconds?: number
      series_wait_seconds?: number
      identification_seconds?: number
    } | null
    recent: { at: number; message: string }[]
  } | null
  queued: { run_id: number; profile_id: number; profile_name: string }[]
  resumable?: { profile_id: number; run_id: number; scanned: number; processed: number; message: string }[]
}

export interface OrganizerProfile {
  id: number
  name: string
  source: string
  archive: string
  enabled: boolean
  mode: string
  organizer_strategy: OrganizerStrategy
  guangya_native?: boolean
  minutes: number
  full_scan: boolean
  change_count: number
  push_state: "off" | "connecting" | "listening" | "retrying"
  poll_state: "off" | "waiting" | "ready" | "retrying"
  trigger_label: string
  last_trigger: string | null
  last_scan: number | null
  next_scan: number | null
  run_state: string | null
  run_message: string | null
  pending_count: number
  receipt_count: number
}

export function profileActivity(live: OrganizerLive, profileId: number) {
  const liveRunning = live.running
  const running = liveRunning?.profile_id === profileId ? liveRunning : null
  const queuePosition = live.queued.findIndex(run => run.profile_id === profileId) + 1
  const queued = queuePosition ? live.queued[queuePosition - 1] : null
  const checkpoint = live.resumable?.find(run => run.profile_id === profileId)
  return { running, queuePosition, queued, checkpoint }
}

export type ProfileActivity = ReturnType<typeof profileActivity>

export function profileStatus(profile: OrganizerProfile, { running, queued, checkpoint }: ProfileActivity) {
  if (running?.state === "stopping") return running.pausing ? "正在暂停" : "正在停止"
  if (running) return "整理中"
  if (queued) return "排队中"
  if (profile.mode === "external") return "外部整理"
  if (!profile.enabled) return "未启用"
  if (checkpoint && profile.run_state === "paused") return "已暂停"
  if (profile.run_state === "failed") return "上次失败"
  if (checkpoint) return "有断点"
  return "空闲"
}

export function nextScan(profile: OrganizerProfile, { running, queued, checkpoint }: ProfileActivity) {
  if (profile.mode === "external") return "由 MoviePilot 调度"
  if (!profile.enabled) return "未启用"
  if (running?.pausing) return "等待手动继续"
  if (profile.full_scan === false) return "已关闭"
  if ((running || queued) && ["manual", "scheduled"].includes(profile.last_trigger ?? "")) return `本轮结束 ${profile.minutes} 分钟后`
  if (!profile.next_scan) return checkpoint ? "等待手动继续" : "尚未安排"
  if (profile.next_scan * 1000 <= Date.now()) return "等待调度"
  return fmtTime(profile.next_scan)
}

export function triggerStatus(profile: OrganizerProfile) {
  if (!profile.enabled || profile.mode === "external") return ""
  const push = { off: "", connecting: "推送连接中", listening: "推送监听中", retrying: "推送重连中" }
  const poll = { off: "", waiting: "等待轮询", ready: "入口轮询中", retrying: "轮询重试中" }
  return [profile.trigger_label && `触发来源 ${profile.trigger_label}`,
    push[profile.push_state], poll[profile.poll_state], `待核对路径 ${profile.change_count ?? 0}`].filter(Boolean).join(" · ")
}
