import * as React from "react"
import { RefreshCw, Plus, ArrowRight } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api, fmtBytes } from "@/lib/api"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Progress } from "@/components/ui/progress"
import type { PageId } from "@/components/AppShell"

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
  }, [loadExtras, state])

  const counts = state?.counts || {}
  const queued = counts.queued || 0
  const active =
    (counts.preparing || 0) + (counts.submitting || 0) + (counts.submitted || 0) + (counts.running || 0)
  const success = counts.success || 0
  const attention = (counts.failed || 0) + (counts.uncertain || 0)

  const quota = state?.daily_transfer_quota || {}
  const usedBytes = quota.used_bytes || 0
  const limitBytes = quota.limit_bytes ?? (quota.limit_gb ? quota.limit_gb * 1_000_000_000 : 0)
  const pct = limitBytes > 0 ? (usedBytes / limitBytes) * 100 : 0

  return (
    <div className="flex flex-col gap-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">运行概览</h1>
          <p className="text-[13px] text-muted-foreground mt-0.5">
            实时查看转存队列、每日额度消耗、自动整理与集成服务状态。
          </p>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="outline" onClick={onOpenManualShare}>
            <Plus /> 手动添加分享
          </Button>
          <Button
            onClick={async () => {
              setRefreshing(true)
              await Promise.all([onRefresh(), loadExtras()])
              setRefreshing(false)
              toast.success("已刷新全局状态")
            }}
          >
            <RefreshCw className={refreshing ? "animate-spin" : ""} /> 立即同步
          </Button>
        </div>
      </div>

      {/* KPI Grid */}
      <div className="grid grid-cols-1 sm:grid-cols-2 xl:grid-cols-4 gap-3.5">
        <Card
          className="cursor-pointer hover:border-ring transition-colors"
          onClick={() => onNavigate("jobs", "queued")}
        >
          <CardHeader>
            <span className="text-xs font-medium text-muted-foreground">待处理队列</span>
            <Badge>排队中</Badge>
          </CardHeader>
          <div className="text-[26px] font-bold tracking-tight tabular-nums leading-none">{queued}</div>
          <div className="text-xs text-muted-foreground">点击查看待处理记录</div>
        </Card>

        <Card>
          <CardHeader>
            <span className="text-xs font-medium text-muted-foreground">正在转存</span>
            <Badge variant={active > 0 ? "success" : "outline"} dot>
              {active > 0 ? "运行中" : "空闲"}
            </Badge>
          </CardHeader>
          <div className="text-[26px] font-bold tracking-tight tabular-nums leading-none">{active}</div>
          <div className="text-xs text-muted-foreground font-mono truncate">
            默认目录：{state?.target?.name || "/"}
          </div>
        </Card>

        <Card>
          <CardHeader>
            <span className="text-xs font-medium text-muted-foreground">已完成转存</span>
            <Badge>累计</Badge>
          </CardHeader>
          <div className="text-[26px] font-bold tracking-tight tabular-nums leading-none">
            {success.toLocaleString("zh-CN")}
          </div>
          <div className="text-xs text-muted-foreground">
            单包上限：{state?.share_size_limit_gb ?? 200} GB
          </div>
        </Card>

        <Card
          className="cursor-pointer hover:border-ring transition-colors"
          onClick={() => onNavigate("jobs", "attention")}
        >
          <CardHeader>
            <span className="text-xs font-medium text-muted-foreground">需要处理</span>
            <Badge variant={attention > 0 ? "destructive" : "success"}>
              {attention > 0 ? "待核对" : "正常"}
            </Badge>
          </CardHeader>
          <div
            className="text-[26px] font-bold tracking-tight tabular-nums leading-none"
            style={attention > 0 ? { color: "var(--destructive)" } : undefined}
          >
            {attention}
          </div>
          <div className="text-xs text-muted-foreground flex items-center gap-1">
            前往转存记录处理 <ArrowRight className="size-3" />
          </div>
        </Card>
      </div>

      {/* Asymmetric Split */}
      <div className="grid grid-cols-1 lg:grid-cols-[1.35fr_1fr] gap-3.5">
        <Card>
          <CardHeader>
            <div>
              <CardTitle>最近转存动态</CardTitle>
              <CardDescription>最新 5 条队列与转存任务</CardDescription>
            </div>
            <Button variant="ghost" size="sm" onClick={() => onNavigate("jobs")}>
              查看全部
            </Button>
          </CardHeader>
          <div className="rounded-lg border border-border overflow-hidden">
            <table className="w-full text-[13px] border-collapse">
              <thead>
                <tr className="border-b border-border bg-secondary/60 text-xs text-muted-foreground">
                  <th className="py-2.5 px-3 text-left font-medium">资源名称 / 来源</th>
                  <th className="py-2.5 px-3 text-left font-medium hidden sm:table-cell">保存位置</th>
                  <th className="py-2.5 px-3 text-right font-medium">状态</th>
                </tr>
              </thead>
              <tbody>
                {recentJobs.length === 0 ? (
                  <tr>
                    <td colSpan={3} className="py-8 text-center text-xs text-muted-foreground">
                      暂无转存记录
                    </td>
                  </tr>
                ) : (
                  recentJobs.map((j) => (
                    <tr key={j.id} className="border-b border-border last:border-0 hover:bg-accent/50">
                      <td className="py-2.5 px-3 max-w-[260px]">
                        <div className="font-medium truncate">{j.resource_name || j.title || j.share_id || "未命名分享"}</div>
                        <div className="text-xs text-muted-foreground truncate">{j.source_title || j.source_name || "手动添加"}</div>
                      </td>
                      <td className="py-2.5 px-3 font-mono text-xs text-muted-foreground hidden sm:table-cell truncate max-w-[180px]">
                        {j.target_name || "/"}
                      </td>
                      <td className="py-2.5 px-3 text-right">{statusBadge(j.status)}</td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </Card>

        <Card>
          <CardHeader>
            <div>
              <CardTitle>每日额度与服务状态</CardTitle>
              <CardDescription>北京时间 00:00 自动重置</CardDescription>
            </div>
          </CardHeader>

          <div className="flex flex-col gap-2 py-1">
            <div className="flex items-center justify-between text-xs">
              <span className="text-muted-foreground">今日已用转存额度</span>
              <span className="font-mono font-semibold tabular-nums">
                {fmtBytes(usedBytes)} / {limitBytes > 0 ? fmtBytes(limitBytes) : "不限"}
              </span>
            </div>
            <Progress value={pct} />
          </div>

          <div className="divide-y divide-border text-[13px]">
            <div className="flex items-center justify-between py-2.5">
              <div>
                <div className="font-medium">NovaEmby CD2 直链兼容</div>
                <div className="text-xs text-muted-foreground font-mono">
                  {novaStatus?.cd2_compat?.enabled
                    ? `:${novaStatus.cd2_compat.listen_port || 19799} · ${novaStatus.cd2_compat.link_provider === "native" ? "光鸭原生" : "CD2"} 取链`
                    : "未启用"}
                </div>
              </div>
              <Badge variant={novaStatus?.cd2_compat?.running ? "success" : "outline"} dot>
                {novaStatus?.cd2_compat?.running ? "运行中" : novaStatus?.cd2_compat?.enabled ? "已启用" : "关闭"}
              </Badge>
            </div>

            <div className="flex items-center justify-between py-2.5">
              <div>
                <div className="font-medium">播放路径分流代理</div>
                <div className="text-xs text-muted-foreground font-mono">
                  {novaStatus?.play_router?.enabled
                    ? `:${novaStatus.play_router.listen_port || 29991}`
                    : "未启用"}
                </div>
              </div>
              <Badge variant={novaStatus?.play_router?.running ? "success" : "outline"} dot>
                {novaStatus?.play_router?.running ? "运行中" : novaStatus?.play_router?.enabled ? "已启用" : "关闭"}
              </Badge>
            </div>

            <div className="flex items-center justify-between pt-2.5">
              <div>
                <div className="font-medium">自动清理回收站</div>
                <div className="text-xs text-muted-foreground">
                  等待 {state?.cleanup_minutes ?? 60} 分钟 · 间隔 {state?.cleanup_interval_seconds ?? 30} 秒
                </div>
              </div>
              <Badge variant={state?.auto_cleanup ? "success" : "outline"} dot>
                {state?.auto_cleanup ? "已启用" : "已关闭"}
              </Badge>
            </div>
          </div>
        </Card>
      </div>
    </div>
  )
}
