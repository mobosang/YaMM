import * as React from "react"
import { RefreshCw, RotateCcw, Sparkles, Trash2 } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api, fmtBytes, fmtTime } from "@/lib/api"
import { Button } from "@/components/ui/button"
import { Badge } from "@/components/ui/badge"
import { Input } from "@/components/ui/input"
import { cn } from "@/lib/utils"

const FILTERS = [
  { id: "all", label: "全部记录" },
  { id: "queued", label: "待处理" },
  { id: "attention", label: "需要处理" },
  { id: "discarded", label: "已丢弃" },
  { id: "cleanup", label: "待清理 / 清理中" },
]

function renderStatus(job: any) {
  switch (job.status) {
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
    case "uncertain":
      return <Badge variant="destructive" dot>待核对</Badge>
    default:
      return <Badge variant="destructive" dot>失败</Badge>
  }
}

export function JobsPage({ initialFilter = "all" }: { initialFilter?: string }) {
  const [filter, setFilter] = React.useState(initialFilter)
  const [page, setPage] = React.useState(1)
  const [pageSize, setPageSize] = React.useState(20)
  const [search, setSearch] = React.useState("")
  const [data, setData] = React.useState<any>({ items: [], page: 1, pages: 1, total: 0, duplicates: [] })
  const [loading, setLoading] = React.useState(false)
  const reqSeqRef = React.useRef(0)

  React.useEffect(() => {
    setFilter(initialFilter)
    setPage(1)
  }, [initialFilter])

  const load = React.useCallback(async () => {
    const seq = ++reqSeqRef.current
    setLoading(true)
    try {
      const res = await api<any>(
        `/api/job-pages?status_filter=${encodeURIComponent(filter)}&page=${page}&page_size=${pageSize}`
      )
      if (seq === reqSeqRef.current) {
        setData(res)
      }
    } catch (e: any) {
      if (seq === reqSeqRef.current) {
        toast.error(e.message || "加载转存记录失败")
      }
    } finally {
      if (seq === reqSeqRef.current) {
        setLoading(false)
      }
    }
  }, [filter, page, pageSize])

  React.useEffect(() => {
    let alive = true
    let timer: number | undefined
    const tick = async () => {
      await load()
      if (alive) {
        timer = window.setTimeout(tick, 5000)
      }
    }
    tick()
    return () => {
      alive = false
      if (timer !== undefined) window.clearTimeout(timer)
    }
  }, [load])

  const items = React.useMemo(() => {
    const q = search.trim().toLowerCase()
    if (!q) return data.items || []
    return (data.items || []).filter((j: any) =>
      `${j.resource_name || ""} ${j.title || ""} ${j.source_title || ""} ${j.target_name || ""} ${j.share_id || ""}`
        .toLowerCase()
        .includes(q)
    )
  }, [data.items, search])

  const handleRetryBatch = async () => {
    try {
      let version = ""
      const preview = await api<{ ids: number[]; count: number; uncertain: number }>("/api/jobs/retry-preview", {
        onHeaders: headers => { version = headers.get("ETag") || "" },
      })
      if (!preview.count || !preview.ids?.length) {
        toast.info("当前没有需要重试的任务")
        return
      }
      let confirmUncertain = false
      if (preview.uncertain > 0) {
        if (!window.confirm(`其中包含 ${preview.uncertain} 条「结果待核对」任务，请先确认云盘是否已转存。是否连同待核对任务一起重试（可能产生重复转存）？`)) {
          return
        }
        confirmUncertain = true
      }
      const res = await api<{ retried: number; skipped: number }>("/api/jobs/retry-batch", {
        method: "POST",
        headers: confirmUncertain ? { "If-Match": version } : {},
        body: JSON.stringify({ ids: preview.ids, confirm_uncertain: confirmUncertain }),
      })
      toast.success(`已重试 ${res.retried} 条${res.skipped ? `，跳过 ${res.skipped} 条` : ""}`)
      load()
    } catch (e: any) {
      toast.error(e.message)
    }
  }

  const handleDiscardBatch = async () => {
    try {
      const preview = await api<{ ids: number[]; count: number; uncertain: number }>("/api/jobs/discard-preview")
      if (!preview.count || !preview.ids?.length) {
        toast.info("当前没有可丢弃的异常记录")
        return
      }
      if (!window.confirm(`确认一键丢弃 ${preview.count} 条需要处理的记录吗？`)) return
      const res = await api<{ discarded: number; skipped: number }>("/api/jobs/discard-batch", {
        method: "POST",
        body: JSON.stringify({ ids: preview.ids }),
      })
      toast.success(`已丢弃 ${res.discarded} 条${res.skipped ? `，跳过 ${res.skipped} 条` : ""}`)
      load()
    } catch (e: any) {
      toast.error(e.message)
    }
  }

  const handleFillTitles = async () => {
    const missing = (data.items || []).filter((j: any) => !j.resource_name && !j.title)
    if (!missing.length) {
      toast.info("本页记录名称已完整")
      return
    }
    let ok = 0
    for (const j of missing) {
      try {
        await api(`/api/jobs/${j.id}/title`, { method: "POST" })
        ok++
      } catch {
        // continue
      }
    }
    toast.success(`已补全 ${ok} 条记录名称`)
    load()
  }

  const totalPages = data.pages || 1

  return (
    <div className="flex flex-col gap-4">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">转存记录</h1>
          <p className="text-[13px] text-muted-foreground mt-0.5">
            同一分享 ID 仅创建一个任务。提交结果不明时，请先核对云盘。
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2">
          <Button variant="outline" size="sm" onClick={handleFillTitles}>
            <Sparkles /> 补全本页名称
          </Button>
          {filter === "attention" && (
            <>
              <Button variant="outline" size="sm" onClick={handleDiscardBatch}>
                <Trash2 /> 一键丢弃
              </Button>
              <Button size="sm" onClick={handleRetryBatch}>
                <RotateCcw /> 一键重试
              </Button>
            </>
          )}
          <Button variant="outline" size="sm" onClick={load}>
            <RefreshCw className={loading ? "animate-spin" : ""} /> 刷新
          </Button>
        </div>
      </div>

      {/* Yggdrasil Filter & Search Ribbon */}
      <div className="flex flex-wrap items-center justify-between gap-2.5 rounded-2xl border border-border/80 bg-card/80 px-4 py-3">
        <div className="flex flex-wrap items-center gap-1.5">
          {FILTERS.map((f) => (
            <button
              key={f.id}
              type="button"
              onClick={() => {
                setFilter(f.id)
                setPage(1)
              }}
              className={cn(
                "rounded-full border px-3 py-1 text-xs transition-colors cursor-pointer",
                filter === f.id
                  ? "border-amber-500/45 bg-amber-500/14 font-semibold text-amber-800 dark:border-amber-300/45 dark:bg-amber-400/14 dark:text-amber-100"
                  : "border-border bg-secondary/35 text-muted-foreground hover:text-foreground hover:border-emerald-400/35"
              )}
            >
              {f.label}
            </button>
          ))}
        </div>
        <Input
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          placeholder="当前页搜索资源名 / 频道 / 路径…"
          className="w-full sm:w-64 text-xs"
        />
      </div>

      {Array.isArray(data.duplicates) && data.duplicates.length > 0 && (
        <details className="rounded-lg border border-border bg-card px-3.5 py-2 text-xs">
          <summary className="cursor-pointer font-medium text-muted-foreground">
            最近跳过 {data.duplicates.length} 条重复分享
          </summary>
          <ol className="mt-2 flex flex-col gap-1 pl-4 list-decimal text-muted-foreground">
            {data.duplicates.map((d: any, idx: number) => (
              <li key={idx}>
                {d.manual ? "手动添加" : d.source_title || "监听来源"} · {d.title}（原任务 #{d.job_id}，状态：{d.status}，已跳过）
              </li>
            ))}
          </ol>
        </details>
      )}

      {/* High-Contrast Yggdrasil Data Table */}
      <div className="rounded-2xl border border-border bg-card overflow-hidden shadow-[0_6px_24px_rgba(6,24,18,0.04)] dark:shadow-[0_10px_32px_rgba(0,0,0,0.28)]">
        <div className="overflow-x-auto">
          <table className="w-full text-[13px] border-collapse">
            <thead>
              <tr className="border-b border-border bg-secondary/45 text-xs text-muted-foreground">
                <th className="py-2.5 px-3.5 text-left font-medium">资源名称 / 来源</th>
                <th className="py-2.5 px-3.5 text-left font-medium">保存位置</th>
                <th className="py-2.5 px-3.5 text-left font-medium">大小 / 时间</th>
                <th className="py-2.5 px-3.5 text-left font-medium">状态</th>
                <th className="py-2.5 px-3.5 text-right font-medium">操作</th>
              </tr>
            </thead>
            <tbody>
              {items.length === 0 ? (
                <tr>
                  <td colSpan={5} className="py-12 text-center text-xs text-muted-foreground">
                    {loading ? "加载中…" : "暂无符合条件的记录"}
                  </td>
                </tr>
              ) : (
                items.map((j: any) => (
                  <tr key={j.id} className="border-b border-border/80 last:border-0 hover:bg-accent/40 transition-colors">
                    <td className="py-3 px-3.5 max-w-[320px]">
                      <div className="font-semibold text-[13.5px] truncate">{j.resource_name || j.title || j.share_id || "未命名分享"}</div>
                      <div className="mt-0.5 text-xs text-muted-foreground truncate">
                        {j.source_title || j.source_name || "手动添加"}
                        {j.error ? ` · ${j.error}` : ""}
                      </div>
                    </td>
                    <td className="py-3 px-3.5 font-mono text-xs text-emerald-700 dark:text-emerald-300/90 max-w-[220px] truncate">
                      {j.target_name || "/"}
                    </td>
                    <td className="py-3 px-3.5 font-mono text-xs tabular-nums whitespace-nowrap">
                      <div>{fmtBytes(j.size_bytes)}</div>
                      <div className="text-[11px] text-muted-foreground">{fmtTime(j.created)}</div>
                    </td>
                    <td className="py-2.5 px-3.5">{renderStatus(j)}</td>
                    <td className="py-2.5 px-3.5 text-right whitespace-nowrap">
                      <div className="inline-flex items-center gap-1">
                        {(j.status === "failed" || j.status === "uncertain") && (
                          <Button
                            variant="outline"
                            size="sm"
                            onClick={async () => {
                              let confirmUncertain = false
                              if (j.status === "uncertain") {
                                if (!window.confirm("该任务结果待核对，请先检查云盘。确认仍要重试（可能产生重复转存）吗？")) {
                                  return
                                }
                                confirmUncertain = true
                              }
                              const nextCode = window.prompt("提取码（不修改请保持原样或留空）：", j.code || "")
                              if (nextCode === null) return
                              try {
                                await api(`/api/jobs/${j.id}/retry`, {
                                  method: "POST",
                                  headers: confirmUncertain ? { "If-Match": `"${j.id}@${j.updated}"` } : {},
                                  body: JSON.stringify({ code: nextCode.trim(), confirm_uncertain: confirmUncertain }),
                                })
                                toast.success("已重新加入队列")
                                load()
                              } catch (e: any) {
                                toast.error(e.message)
                              }
                            }}
                          >
                            重试
                          </Button>
                        )}
                        {(j.status === "failed" || j.status === "uncertain") && (
                          <Button
                            variant="ghost"
                            size="sm"
                            onClick={async () => {
                              try {
                                await api(`/api/jobs/${j.id}/discard`, { method: "POST" })
                                toast.success("已丢弃任务")
                                load()
                              } catch (e: any) {
                                toast.error(e.message)
                              }
                            }}
                          >
                            丢弃
                          </Button>
                        )}
                      </div>
                    </td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>

        {/* Pagination */}
        <div className="flex flex-wrap items-center justify-between gap-3 border-t border-border bg-secondary/30 px-3.5 py-2.5 text-xs text-muted-foreground">
          <div className="flex items-center gap-2">
            <span>每页</span>
            <select
              value={pageSize}
              onChange={(e) => {
                setPageSize(Number(e.target.value))
                setPage(1)
              }}
              className="h-7 rounded-md border border-border bg-background px-2 text-foreground"
            >
              {[10, 20, 50, 100].map((n) => (
                <option key={n} value={n}>
                  {n} 条
                </option>
              ))}
            </select>
            <span className="tabular-nums">
              第 {data.page || page} / {totalPages} 页 · 共 {data.total || 0} 条
            </span>
          </div>
          <div className="flex items-center gap-1.5">
            <Button
              variant="outline"
              size="sm"
              disabled={page <= 1}
              onClick={() => setPage((p) => Math.max(1, p - 1))}
            >
              上一页
            </Button>
            <Button
              variant="outline"
              size="sm"
              disabled={page >= totalPages}
              onClick={() => setPage((p) => p + 1)}
            >
              下一页
            </Button>
          </div>
        </div>
      </div>
    </div>
  )
}
