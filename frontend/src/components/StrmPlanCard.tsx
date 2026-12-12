import type { ReactNode } from "react"
import { CalendarClock, ChevronRight, FolderInput, FolderOpen } from "lucide-react"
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
    return push * 1000 <= Date.now() ? "等待处理推送" : fmtTime(push)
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
    <Card className={detail ? "min-w-0 gap-4" : "group relative min-w-0 gap-4 transition-colors hover:border-primary/50 focus-within:border-primary/60"}>
      <div className="flex items-center gap-2">
        <h2 className={detail ? "min-w-0 flex-1 break-all text-lg font-semibold" : "min-w-0 flex-1 truncate text-base font-semibold tracking-tight"}>
          {detail ? name : (
            <a href={`#strm/${plan.id}`} className="after:absolute after:inset-0 after:rounded-xl hover:text-primary" title={name}>
              {name}
            </a>
          )}
        </h2>
        <Badge dot variant={stopping ? "warning" : running ? "success" : failed ? "destructive" : "outline"}>
          {stopping ? "正在停止" : running ? "生成中" : failed ? runLabels[last.state] : mode}
        </Badge>
        {!detail && <ChevronRight className="size-4 shrink-0 text-muted-foreground group-hover:text-primary" />}
      </div>

      <div className="grid grid-cols-[auto_minmax(0,1fr)] items-center gap-x-3 gap-y-2 text-[13px]">
        <span className="flex items-center gap-1.5 text-xs text-muted-foreground"><FolderOpen className="size-3.5" />源目录</span>
        <span className={detail ? "break-all" : "truncate"} title={plan.source}>{plan.source}</span>
        <span className="flex items-center gap-1.5 text-xs text-muted-foreground"><FolderInput className="size-3.5" />输出至</span>
        <span className={detail ? "break-all" : "truncate"} title={plan.output_path}>{plan.output_path}</span>
        {detail && <>
          <span className="text-xs text-muted-foreground">关联方案</span>
          <span className="break-all">{profileName || `方案 #${plan.profile_id}`}</span>
          <span className="text-xs text-muted-foreground">同步方式</span>
          <span className="break-all">{[mode, frequency, plan.mode === "push" && plan.connection].filter(Boolean).join(" · ")}</span>
        </>}
      </div>

      <div className="rounded-lg bg-secondary/60 px-3 py-2.5">
        <dl className="grid grid-cols-2 gap-2">
          <div>
            <dt className="text-xs text-muted-foreground">{current ? "本轮开始" : "上次运行"}</dt>
            <dd className="mt-1 text-[13px] font-medium tabular-nums">{fmtTime(last?.started)}</dd>
          </div>
          <div>
            <dt className="flex items-center gap-1 text-xs text-muted-foreground"><CalendarClock className="size-3.5" />下次同步</dt>
            <dd className="mt-1 text-[13px] font-medium tabular-nums">{scheduleText(plan, running)}</dd>
          </div>
        </dl>
        <div className="mt-2 space-y-1 border-t border-border/70 pt-2 text-xs text-muted-foreground">
          {running ? progress : <p className={failed ? "text-destructive" : ""}>{summary}</p>}
          <div className="flex flex-wrap justify-between gap-x-2 tabular-nums">
            <span>有效 STRM {plan.total.toLocaleString("zh-CN")}</span>
            {plan.pending_count > 0 ? <span>待处理推送 {plan.pending_count}</span> : !detail && <span>{frequency}</span>}
          </div>
        </div>
      </div>
      <div className="relative mt-auto flex flex-wrap items-center gap-x-1 gap-y-2">
        {children}
      </div>
    </Card>
  )
}
