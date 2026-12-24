import type { ReactNode } from "react"
import { CalendarClock, ChevronRight, Clapperboard, FolderInput, FolderOpen } from "lucide-react"
import { fmtTime } from "@/lib/api"
import { Badge } from "@/components/ui/badge"
import { Card } from "@/components/ui/card"

export const runLabels = { running: "生成中", stopping: "正在停止", stopped: "已停止", done: "已完成", failed: "失败", interrupted: "已中断" }

export type StrmPlan = {
  id: number
  name: string
  profile_id: number
  mode: "manual" | "poll" | "push"
  source: string
  output_path: string
  running: boolean
  connection: string
  poll_minutes: number
  push_rescan_enabled: boolean
  next_full: number | null
  next_push: number | null
  pending_count: number
  handoff_count: number
  probe_pending: number
  probing: boolean
  notice_pending: number
  retry_count: number
  generation_retries: number
  today: number
  month: number
  total: number
  last_run: {
    id: number
    trigger: string
    state: keyof typeof runLabels
    started: number
    finished: number | null
    generated: number
    unchanged: number
    issues: number
  } | null
}

function scheduleText(plan: StrmPlan, running: boolean) {
  if (plan.mode === "manual") return "手动触发"
  const full = plan.mode === "poll" || plan.push_rescan_enabled
  const push = plan.mode === "push" ? plan.next_push : null
  if (running && plan.last_run?.trigger !== "push") {
    return full ? `结束 ${plan.poll_minutes} 分钟后` : "等待新推送"
  }
  const due = full ? plan.next_full : null
  if (push != null && (due == null || push < due)) {
    return push * 1000 <= Date.now() ? (running ? "同步中" : "等待同步") : fmtTime(push)
  }
  if (!full) return "等待新推送"
  return due && due * 1000 > Date.now() ? fmtTime(due) : "等待调度"
}

type CardProps = {
  plan: StrmPlan
  detail: boolean
  profileName?: string
  running: boolean
  stopping: boolean
  progress: ReactNode
  children: ReactNode
}

export function StrmPlanCard({ plan, detail, profileName, running, stopping, progress, children }: CardProps) {
  const last = plan.last_run
  const failed = !running && (last?.state === "failed" || last?.state === "interrupted")
  const mode = plan.mode === "manual" ? "手动触发" : plan.mode === "poll" ? "定时轮询" : "推送监听"
  const frequency = plan.mode === "poll" ? `每 ${plan.poll_minutes} 分钟`
    : plan.mode === "push" && plan.push_rescan_enabled ? `每 ${plan.poll_minutes} 分钟补扫` : ""
  const summary = !last ? "尚无生成记录" : `${runLabels[last.state]} · 生成 ${last.generated} · 无变化 ${last.unchanged} · 待核对 ${last.issues}`
  const name = plan.name || `方案 #${plan.id}`
  const current = running && last?.state === "running"

  return (
    <Card className={detail ? "min-w-0 gap-4" : "group relative min-w-0 gap-3.5 transition-all hover:border-emerald-400/45 focus-within:border-emerald-400/55"}>
      {/* Plan Header with Glowing Emerald Icon Orb */}
      <div className="flex items-start gap-3">
        <div className="grid size-10 shrink-0 place-items-center rounded-xl border border-emerald-500/30 bg-emerald-500/12 text-emerald-700 dark:border-emerald-400/30 dark:bg-emerald-400/12 dark:text-emerald-300">
          <Clapperboard className="size-4.5 stroke-[1.7]" />
        </div>
        <div className="min-w-0 flex-1">
          <div className="flex flex-wrap items-center gap-2">
            <h2 className={detail ? "min-w-0 break-all text-base font-semibold" : "min-w-0 truncate text-[15px] font-semibold tracking-tight"}>
              {detail ? name : (
                <a href={`#strm/${plan.id}`} className="after:absolute after:inset-0 after:rounded-2xl hover:text-emerald-600 dark:hover:text-emerald-300 transition-colors" title={name}>
                  {name}
                </a>
              )}
            </h2>
            <Badge dot variant={stopping ? "warning" : running ? "success" : failed ? "destructive" : "success"}>
              {stopping ? "正在停止" : running ? "生成中" : failed ? runLabels[last.state] : mode}
            </Badge>
          </div>
          <div className="mt-1 flex flex-wrap items-center gap-x-2.5 gap-y-0.5 text-xs text-muted-foreground tabular-nums">
            <span>{current ? "本轮开始" : "上次运行"}：{fmtTime(last?.started)}</span>
            <span>·</span>
            <span className="font-mono text-foreground">{plan.total.toLocaleString("zh-CN")} 个有效 STRM</span>
          </div>
        </div>
        {!detail && <ChevronRight className="mt-1 size-4 shrink-0 text-muted-foreground group-hover:text-emerald-400 transition-colors" />}
      </div>

      {/* Recessed Yggdrasil Path Panel */}
      <div className="grid grid-cols-1 sm:grid-cols-2 gap-3 rounded-xl border border-border/75 bg-secondary/45 px-3.5 py-2.5 text-xs">
        <div className="min-w-0">
          <div className="flex items-center gap-1 text-[11px] text-muted-foreground">
            <FolderOpen className="size-3" /> 源归档路径
          </div>
          <div className={detail ? "mt-1 font-mono break-all text-foreground" : "mt-1 font-mono truncate text-foreground"} title={plan.source}>
            {plan.source}
          </div>
        </div>
        <div className="min-w-0">
          <div className="flex items-center gap-1 text-[11px] text-muted-foreground">
            <FolderInput className="size-3" /> 本地挂载输出
          </div>
          <div className={detail ? "mt-1 font-mono break-all text-emerald-700 dark:text-emerald-300" : "mt-1 font-mono truncate text-emerald-700 dark:text-emerald-300"} title={plan.output_path}>
            {plan.output_path}
          </div>
        </div>
        {detail && (
          <>
            <div className="min-w-0">
              <div className="text-[11px] text-muted-foreground">关联整理方案</div>
              <div className="mt-0.5 font-medium break-all">{profileName || `方案 #${plan.profile_id}`}</div>
            </div>
            <div className="min-w-0">
              <div className="text-[11px] text-muted-foreground">同步方式</div>
              <div className="mt-0.5 break-all">{[mode, frequency, plan.mode === "push" && plan.connection].filter(Boolean).join(" · ")}</div>
            </div>
          </>
        )}
      </div>

      {/* Status & Schedule Strip */}
      <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
        <div className={failed ? "text-destructive" : "min-w-0 flex-1"}>
          {running ? progress : <span>{summary}</span>}
        </div>
        <div className="flex shrink-0 items-center gap-2 tabular-nums">
          <span className="inline-flex items-center gap-1">
            <CalendarClock className="size-3.5 text-amber-600 dark:text-amber-300/80" />
            {scheduleText(plan, running)}
          </span>
        </div>
      </div>

      {(detail || plan.pending_count > 0 || plan.probe_pending > 0 || plan.notice_pending > 0 || plan.retry_count > 0) && (
        <div className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs text-muted-foreground tabular-nums" aria-label="STRM 队列">
          <span title="由自动整理交接的目标路径，含正在生成的项目">归档待生成 <b>{plan.handoff_count}</b></span>
          <span title="含目录、字幕、文件变更及延迟复查的路径数">路径待核对 <b>{Math.max(0, plan.pending_count - plan.handoff_count - (plan.generation_retries ?? 0))}</b></span>
          <span title="已生成 STRM，等待 OneMedia 补齐媒体信息">待探测 <b>{plan.probe_pending}</b>{plan.probing && " · 探测中"}</span>
          <span title="等待通知媒体库刷新">待通知 <b>{plan.notice_pending}</b></span>
          <span className={plan.retry_count > 0 ? "text-amber-600 dark:text-amber-300" : ""} title="推送生成、媒体探测和通知失败后的定时重试">待重试 <b>{plan.retry_count}</b></span>
        </div>
      )}

      <div className="relative mt-auto flex flex-wrap items-center gap-x-1.5 gap-y-2 border-t border-border/70 pt-3">
        {children}
      </div>
    </Card>
  )
}
