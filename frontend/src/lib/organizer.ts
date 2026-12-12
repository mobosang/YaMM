import { fmtTime } from "./api"

export interface OrganizerLive {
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

export interface OrganizerProfile {
  id: number
  name: string
  source: string
  archive: string
  enabled: boolean
  mode: string
  minutes: number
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
  if (checkpoint && !profile.next_scan) return "已暂停"
  if (profile.run_state === "failed") return "上次失败"
  if (checkpoint) return "有断点"
  return "空闲"
}

export function nextScan(profile: OrganizerProfile, { running, queued, checkpoint }: ProfileActivity) {
  if (profile.mode === "external") return "由 MoviePilot 调度"
  if (!profile.enabled) return "未启用"
  if (running?.pausing) return "等待手动继续"
  if (running || queued) return `本轮结束 ${profile.minutes} 分钟后`
  if (!profile.next_scan) return checkpoint ? "等待手动继续" : "尚未安排"
  if (profile.next_scan * 1000 <= Date.now()) return "等待调度"
  return fmtTime(profile.next_scan)
}
