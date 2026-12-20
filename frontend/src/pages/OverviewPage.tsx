import * as React from "react"
import {
  RefreshCw,
  Plus,
  ArrowUpRight,
  Send,
  ClipboardList,
  Sparkles,
  TvMinimalPlay,
  MonitorPlay,
  Activity,
} from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api, fmtBytes } from "@/lib/api"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Progress } from "@/components/ui/progress"
import { cn } from "@/lib/utils"
import type { PageId } from "@/lib/timeline-nodes"

interface OverviewPageProps {
  state: any
  onRefresh: () => Promise<unknown>
  onNavigate: (page: PageId, jobFilter?: string) => void
  onOpenManualShare: () => void
}

function statusBadge(status: string) {
  switch (status) {
    case "success":
      return <Badge variant="success" dot>已完成</Badge>
    case "running":
    case "preparing":
    case "submitting":
    case "submitted":
      return <Badge variant="warning" dot>转存中</Badge>
    case "queued":
      return <Badge dot>待处理</Badge>
    case "discarded":
      return <Badge variant="outline">已丢弃</Badge>
    default:
      return <Badge variant="destructive" dot>{status === "uncertain" ? "待核对" : "失败"}</Badge>
  }
}

export function OverviewPage({ state, onRefresh, onNavigate, onOpenManualShare }: OverviewPageProps) {
  const [recentJobs, setRecentJobs] = React.useState<any[]>([])
  const [novaStatus, setNovaStatus] = React.useState<any>(null)
  const [refreshing, setRefreshing] = React.useState(false)

  const loadExtras = React.useCallback(async () => {
    try {
      const [jobsRes, novaRes] = await Promise.allSettled([
        api<any>("/api/job-pages?status_filter=all&page=1&page_size=10"),
        api<any>("/api/nova/status"),
      ])
      if (jobsRes.status === "fulfilled") setRecentJobs((jobsRes.value.items || []).slice(0, 5))
      if (novaRes.status === "fulfilled") setNovaStatus(novaRes.value)
    } catch {
      // ignore
    }
  }, [])

  React.useEffect(() => {
    loadExtras()
  }, [loadExtras])

  const counts = state?.counts || {}
  const queued = counts.queued || 0
  const active =
    (counts.preparing || 0) + (counts.submitting || 0) + (counts.submitted || 0) + (counts.running || 0)
  const success = counts.success || 0
  const attention = (counts.failed || 0) + (counts.uncertain || 0)

  const quota = state?.daily_transfer_quota || {}
  const usedBytes = quota.used_bytes || 0
  const limitBytes = quota.limit_bytes ?? (quota.limit_gb ? quota.limit_gb * 1_000_000_000 : 0)
  const remainingBytes =
    quota.remaining_bytes ?? (limitBytes > 0 ? Math.max(0, limitBytes - usedBytes) : 0)
  const completedBytes = quota.completed_bytes || 0
  const pct = limitBytes > 0 ? Math.min(100, (usedBytes / limitBytes) * 100) : 0

  const tgOnline = state?.telegram?.state === "connected" || state?.telegram?.state === "authorized"
  const cloudOk = Boolean(state?.cloud?.configured && !state?.cloud?.expired)

  const pipelineStages: {
    id: PageId
    label: string
    sub: string
    icon: React.ComponentType<{ className?: string }>
    tone: "ok" | "active" | "warn" | "idle"
  }[] = [
    {
      id: "telegram",
      label: "Telegram",
      sub: tgOnline ? "在线" : state?.telegram?.state || "未登录",
      icon: Send,
      tone: tgOnline ? "ok" : "warn",
    },
    {
      id: "jobs",
      label: "转存任务",
      sub: active > 0 ? `进行中 ${active}` : `累计 ${success}`,
      icon: ClipboardList,
      tone: active > 0 ? "active" : "ok",
    },
    {
      id: "organizer",
      label: "自动整理",
      sub: state?.organizer?.running ? "扫描中" : "已就绪",
      icon: Sparkles,
      tone: state?.organizer?.running ? "active" : "idle",
    },
    {
      id: "strm",
      label: "STRM 生成",
      sub: state?.strm?.running ? "同步中" : "已就绪",
      icon: TvMinimalPlay,
      tone: state?.strm?.running ? "active" : "ok",
    },
    {
      id: "media",
      label: "NovaEmby",
      sub: novaStatus?.cd2_compat?.running ? "直链运行中" : "待配置",
      icon: MonitorPlay,
      tone: novaStatus?.cd2_compat?.running ? "ok" : "idle",
    },
  ]

  return (
    <div className="flex flex-col gap-4.5">
      {/* Asymmetric 7/5 Operational Hero (Yggdrasil Sacred Flow + Quota Telemetry) */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-4">
        <Card className="lg:col-span-7 justify-between">
          <div className="flex flex-wrap items-center justify-between gap-2.5">
            <div className="flex items-center gap-2">
              <Activity className="size-4 text-emerald-500 dark:text-emerald-400" />
              <span className="text-sm font-semibold tracking-tight">神圣时间线实时流转</span>
              <span className="hidden sm:inline font-mono text-[11px] uppercase tracking-wider text-muted-foreground">
                Sacred Flow
              </span>
            </div>
            <div className="flex items-center gap-2">
              <Button
                variant="outline"
                size="sm"
                onClick={async () => {
                  setRefreshing(true)
                  await Promise.all([onRefresh(), loadExtras()])
                  setRefreshing(false)
                  toast.success("已刷新全局状态")
                }}
              >
                <RefreshCw className={refreshing ? "animate-spin" : ""} /> 刷新
              </Button>
              <Button size="sm" onClick={onOpenManualShare}>
                <Plus /> 手动添加分享
              </Button>
            </div>
          </div>

          {/* 5-Stage Connected Yggdrasil Timeline Bar */}
          <div className="relative my-2 grid grid-cols-5 gap-2">
            <div className="pointer-events-none absolute left-[10%] right-[10%] top-[22px] h-[1.5px] bg-gradient-to-r from-emerald-500/40 via-amber-400/55 to-emerald-400/45" />
            {pipelineStages.map((stage) => {
              const Icon = stage.icon
              return (
                <button
                  key={stage.id}
                  type="button"
                  onClick={() => onNavigate(stage.id)}
                  className="group relative z-10 flex flex-col items-center gap-1.5 text-center cursor-pointer"
                >
                  <div
                    className={cn(
                      "grid size-11 place-items-center rounded-full border backdrop-blur-md transition-all duration-200 group-hover:scale-105",
                      stage.tone === "active"
                        ? "border-amber-400/70 bg-amber-400/15 text-amber-600 dark:text-amber-200 shadow-[0_0_20px_rgba(240,194,100,0.3)]"
                        : stage.tone === "warn"
                          ? "border-amber-500/45 bg-amber-500/10 text-amber-600 dark:text-amber-300"
                          : "border-emerald-500/35 bg-emerald-500/10 text-emerald-700 dark:border-emerald-400/30 dark:bg-[#0d1c19] dark:text-emerald-300 group-hover:border-emerald-400/65"
                    )}
                  >
                    <Icon className="size-4 stroke-[1.7]" />
                  </div>
                  <span className="text-xs font-medium text-foreground leading-tight">
                    {stage.label}
                  </span>
                  <span
                    className={cn(
                      "text-[11px] font-mono tabular-nums leading-none",
                      stage.tone === "active"
                        ? "text-amber-600 dark:text-amber-300"
                        : stage.tone === "warn"
                          ? "text-amber-600 dark:text-amber-300"
                          : "text-emerald-700 dark:text-emerald-400/90"
                    )}
                  >
                    {stage.sub}
                  </span>
                </button>
              )
            })}
          </div>

          {/* Compact Clickable Telemetry Strip */}
          <div className="grid grid-cols-2 sm:grid-cols-4 gap-2 border-t border-border/80 pt-3">
            <button
              type="button"
              onClick={() => onNavigate("jobs", "queued")}
              className="rounded-xl border border-border/70 bg-secondary/40 px-3 py-2 text-left hover:border-emerald-400/40 transition-colors cursor-pointer"
            >
              <div className="text-[11px] text-muted-foreground">待处理队列</div>
              <div className="mt-0.5 text-lg font-bold font-mono tabular-nums">{queued}</div>
            </button>
            <div className="rounded-xl border border-border/70 bg-secondary/40 px-3 py-2">
              <div className="text-[11px] text-muted-foreground">正在转存</div>
              <div className="mt-0.5 text-lg font-bold font-mono tabular-nums text-emerald-600 dark:text-emerald-300">
                {active}
              </div>
            </div>
            <div className="rounded-xl border border-border/70 bg-secondary/40 px-3 py-2">
              <div className="text-[11px] text-muted-foreground">累计已完成</div>
              <div className="mt-0.5 text-lg font-bold font-mono tabular-nums">
                {success.toLocaleString("zh-CN")}
              </div>
            </div>
            <button
              type="button"
              onClick={() => onNavigate("jobs", "attention")}
              className="rounded-xl border border-border/70 bg-secondary/40 px-3 py-2 text-left hover:border-amber-400/50 transition-colors cursor-pointer"
            >
              <div className="text-[11px] text-muted-foreground">需要处理</div>
              <div
                className={cn(
                  "mt-0.5 text-lg font-bold font-mono tabular-nums",
                  attention > 0 ? "text-destructive" : "text-emerald-600 dark:text-emerald-300"
                )}
              >
                {attention}
              </div>
            </button>
          </div>
        </Card>

        {/* Right (5 cols): Daily Quota & Target */}
        <Card className="lg:col-span-5 justify-between">
          <CardHeader>
            <div>
              <CardTitle>今日光鸭额度与目标</CardTitle>
              <CardDescription>北京时间 00:00 自动重置</CardDescription>
            </div>
            <span className="font-mono text-xs tabular-nums text-emerald-600 dark:text-emerald-300">
              {limitBytes > 0 ? `${pct.toFixed(1)}% 已用` : "不限额度"}
            </span>
          </CardHeader>

          <div className="flex flex-col gap-2.5">
            <div className="flex items-baseline justify-between text-xs">
              <span className="text-muted-foreground">每日转存配额</span>
              <span className="font-mono text-sm font-semibold tabular-nums">
                <span className="text-emerald-600 dark:text-emerald-300">{fmtBytes(usedBytes)}</span>
                <span className="text-muted-foreground">
                  {" "}
                  / {limitBytes > 0 ? fmtBytes(limitBytes) : "不限"}
                </span>
              </span>
            </div>
            <Progress value={pct} />
            <div className="flex flex-wrap items-center justify-between gap-2 text-[11px] text-muted-foreground font-mono tabular-nums">
              <span>剩余 {limitBytes > 0 ? fmtBytes(remainingBytes) : "不限"}</span>
              <span>今日成功合计 {fmtBytes(completedBytes)}</span>
            </div>
          </div>

          <div className="grid grid-cols-2 gap-3 border-t border-border/80 pt-3 text-xs">
            <div className="min-w-0">
              <div className="text-muted-foreground">默认保存目录</div>
              <div className="mt-1 font-mono font-medium truncate text-foreground">
                {state?.target?.name || "/"}
              </div>
            </div>
            <div>
              <div className="text-muted-foreground">单包大小上限</div>
              <div className="mt-1 font-mono font-medium tabular-nums text-amber-600 dark:text-amber-300">
                {state?.share_size_limit_gb ?? 200} GB
              </div>
            </div>
          </div>
        </Card>
      </div>

      {/* Lower Asymmetric 8/4 Split: Recent Transfers + Node Connections */}
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-4">
        <Card className="lg:col-span-8">
          <CardHeader>
            <div>
              <CardTitle>近期转存记录</CardTitle>
              <CardDescription>最新 5 条队列与转存任务动态</CardDescription>
            </div>
            <Button variant="ghost" size="sm" onClick={() => onNavigate("jobs")}>
              查看全部 <ArrowUpRight />
            </Button>
          </CardHeader>

          <div className="divide-y divide-border/80">
            {recentJobs.length === 0 ? (
              <div className="py-10 text-center text-xs text-muted-foreground">暂无转存记录</div>
            ) : (
              recentJobs.map((j) => (
                <div
                  key={j.id}
                  className="flex items-center justify-between gap-3 py-3 first:pt-1 last:pb-0 hover:bg-accent/40 -mx-2 px-2 rounded-lg transition-colors"
                >
                  <div className="min-w-0 flex-1">
                    <div className="text-[13.5px] font-medium truncate">
                      {j.resource_name || j.title || j.share_id || "未命名分享"}
                    </div>
                    <div className="mt-0.5 flex items-center gap-2 text-xs text-muted-foreground">
                      <span className="truncate">{j.source_title || j.source_name || "手动添加"}</span>
                      <span className="opacity-40">·</span>
                      <span className="font-mono truncate">{j.target_name || "/"}</span>
                    </div>
                  </div>
                  <div className="shrink-0">{statusBadge(j.status)}</div>
                </div>
              ))
            )}
          </div>
        </Card>

        <Card className="lg:col-span-4">
          <CardHeader>
            <div>
              <CardTitle>节点连接状态</CardTitle>
              <CardDescription>核心服务实时健康度</CardDescription>
            </div>
          </CardHeader>

          <div className="flex flex-col gap-2 text-[13px]">
            {[
              {
                id: "telegram" as PageId,
                title: "Telegram",
                sub: tgOnline ? "MTProto 已连接" : state?.telegram?.state || "未登录",
                ok: tgOnline,
              },
              {
                id: "cloud" as PageId,
                title: "光鸭云盘授权",
                sub: state?.cloud?.expired ? "需重新扫码" : cloudOk ? "授权有效" : "未登录",
                ok: cloudOk,
              },
              {
                id: "media" as PageId,
                title: "CD2 直链兼容服务",
                sub: novaStatus?.cd2_compat?.enabled
                  ? `:${novaStatus.cd2_compat.listen_port || 19799} · ${novaStatus.cd2_compat.link_provider === "native" ? "原生取链" : "CD2"}`
                  : "未启用",
                ok: Boolean(novaStatus?.cd2_compat?.running),
              },
              {
                id: "media" as PageId,
                title: "NovaEmby 播放路由",
                sub: novaStatus?.play_router?.enabled
                  ? `:${novaStatus.play_router.listen_port || 29991} · 302 分流`
                  : "未启用",
                ok: Boolean(novaStatus?.play_router?.running),
              },
              {
                id: "cleanup" as PageId,
                title: "自动清理回收站",
                sub: `等待 ${state?.cleanup_minutes ?? 60} 分钟 · 间隔 ${state?.cleanup_interval_seconds ?? 30} 秒`,
                ok: Boolean(state?.auto_cleanup),
              },
            ].map((item) => (
              <button
                key={item.title}
                type="button"
                onClick={() => onNavigate(item.id)}
                className="flex items-center justify-between gap-2 rounded-xl border border-border/75 bg-secondary/35 px-3 py-2.5 text-left hover:border-emerald-400/40 hover:bg-accent/50 transition-colors cursor-pointer"
              >
                <div className="flex items-center gap-2.5 min-w-0">
                  <span
                    className={cn(
                      "size-2 shrink-0 rounded-full",
                      item.ok
                        ? "bg-emerald-400 shadow-[0_0_8px_rgba(52,211,153,0.75)]"
                        : "bg-muted-foreground/45"
                    )}
                  />
                  <div className="min-w-0">
                    <div className="font-medium leading-tight truncate">{item.title}</div>
                    <div className="mt-0.5 font-mono text-[11px] text-muted-foreground truncate">
                      {item.sub}
                    </div>
                  </div>
                </div>
                <ArrowUpRight className="size-3.5 shrink-0 text-muted-foreground" />
              </button>
            ))}
          </div>
        </Card>
      </div>
    </div>
  )
}
