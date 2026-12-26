import * as React from "react"
import { ChevronRight, FolderOpen, RefreshCw, Search } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button, buttonVariants } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import { api, fmtTime } from "@/lib/api"

const statuses: Record<string, string> = {
  all: "全部状态", attention: "仅看异常", waiting: "待核对", dependent: "等待优胜版", planned: "待执行",
  moving: "已提交", review: "待确认", receipts: "回执待核对", deferred: "延后复查",
  done: "已入库", retired: "已淘汰", skipped: "已跳过", invalid: "异常",
}
const actions: Record<string, string> = {
  all: "全部动作", identify: "核对与识别", elect: "版本竞选", move: "移动", rename: "改名",
  recycle: "原生回收", finalize: "归档收尾", archive: "归档", retire: "淘汰", skip: "跳过", check: "复核",
}
const runStates: Record<string, string> = {
  running: "整理中", queued: "排队中", stopping: "正在停止", paused: "已暂停", done: "本轮结束",
  stopped: "已停止", failed: "整理失败", interrupted: "已中断",
}
const attention = ["review", "receipts", "deferred", "invalid"]
interface Filters { view: "groups" | "files"; status: string; action: string; q: string; directory: string; page: number }
const initial: Filters = { view: "groups", status: "all", action: "all", q: "", directory: "", page: 1 }
interface Row { action: string; status: string; updated: number; retry_at: number | null }
interface Group extends Row { directory: string; count: number }
interface File extends Row {
  id: number; source: string; destination: string; message: string; retry_count: number
  depends_on_id: number | null; cursor: number; steps: number | null; held: number | null
}
interface Plan {
  profile_name: string; as_of: number; total: number; page: number; page_size: number
  items: (Group | File)[]; counts: Record<string, number>; directories: Record<string, number>
  run: { id: number; state: string; message: string } | null
  attempt: Plan["run"]
  progress: {
    scanned: number; archived: number; per_minute: number; elapsed: number; index: Record<string, number>
    recycle_files: number; recycle_batches: number
    throughput: { move_files: number; move_batches: number; move_fill: number | null; requests: number; per_hundred: number | null }
  } | null
}

function usePlan(profileId: number, filters: Filters) {
  const path = "/api/organizer/plan?" + new URLSearchParams({ ...filters, profile_id: String(profileId), page: String(filters.page) })
  const [revision, refresh] = React.useReducer(n => n + 1, 0)
  const [snapshot, setSnapshot] = React.useState<{ path: string; plan: Plan }>()
  const [loading, setLoading] = React.useState(true)
  const [error, setError] = React.useState("")
  React.useEffect(() => {
    const controller = new AbortController()
    let timer: number | undefined
    let retryMs = 8000
    setError("")
    function schedule(delay: number) {
      timer = window.setTimeout(() => { if (!document.hidden) void load() }, delay)
    }
    async function load() {
      setLoading(true)
      try {
        const plan = await api<Plan>(path, { signal: controller.signal })
        if (controller.signal.aborted) return
        setSnapshot({ path, plan })
        retryMs = 8000
        setError("")
        const latest = plan.attempt ?? plan.run
        if (latest && ["queued", "running", "stopping"].includes(latest.state)) {
          schedule(8000)
        }
      } catch (e) {
        if (controller.signal.aborted) return
        const { message, status } = e as Error & { status?: number }
        setError(message)
        if (!status || status === 408 || status === 429 || status >= 500) {
          schedule(retryMs)
          retryMs = Math.min(60000, retryMs * 2)
        }
      } finally {
        if (!controller.signal.aborted) setLoading(false)
      }
    }
    const onVisible = () => { if (!document.hidden) refresh() }
    document.addEventListener("visibilitychange", onVisible)
    void load()
    return () => {
      controller.abort()
      window.clearTimeout(timer)
      document.removeEventListener("visibilitychange", onVisible)
    }
  }, [path, revision])
  return { data: snapshot?.path === path ? snapshot.plan : undefined, error, loading, refresh }
}

function RunStats({ data }: { data: Plan }) {
  const { progress: p, run, directories } = data
  if (!run) return <Card>还没有本轮统计。首次正式整理核实目录后，这里会显示索引和回写进度。</Card>
  if (!p) return <Card>任务 #{run.id} 的统计暂不可用，仍可查看下方的计划明细。</Card>
  const t = p.throughput, index = p.index
  return (
    <Card className="gap-3">
      <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
        <Badge dot variant={run.state === "failed" ? "destructive" : run.state === "running" ? "success" : "outline"}>
          {runStates[run.state] ?? run.state}
        </Badge>
        <span>{data.attempt && "上次核实的"}任务 #{run.id} · 已运行 {Math.floor(p.elapsed / 60)} 分 {p.elapsed % 60} 秒</span>
        <span className="ml-auto">本轮请求 {t.requests} 次</span>
      </div>
      <dl className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        {([["视频扫描次数", p.scanned], ["本轮入库", p.archived], ["入库 / 分钟", p.per_minute],
          ["请求数 / 百个文件", t.per_hundred ?? "—"]] as const).map(([label, value]) =>
          <div key={label} className="rounded-lg bg-secondary/50 px-3 py-2">
            <dt className="text-xs text-muted-foreground">{label}</dt>
            <dd className="mt-1 text-xl font-semibold tabular-nums">{value}</dd>
          </div>)}
      </dl>
      <p className="text-xs tabular-nums text-muted-foreground">
        本轮进入执行队列 {index.ready ?? 0} 个 · 等待 CD2 身份核验 {index.identity_pending ?? 0} 个
        {" · "}只读预整理 {(index.previewed ?? 0) + (index.preview_reused ?? 0)} 个
        {!!index.cooling_directories && <span> · 冷却中跳过 {index.cooling_directories} 个目录</span>}
      </p>
      {!!(directories.child || directories.identity || directories.incomplete) && (
        <p className="text-xs text-amber-700 dark:text-amber-300">
          方案待扫描子目录 {directories.child ?? 0} 个 · 待核验目录 {directories.identity ?? 0} 个
          （只读视频 {directories.identity_videos ?? 0} 个）
          {" · "}清单不完整 {directories.incomplete ?? 0} 个。只读结果不会触发移动或删除。
        </p>
      )}
      <details className="space-y-1 text-xs leading-relaxed text-muted-foreground">
        <summary className="cursor-pointer font-medium text-foreground">索引与回写 · 已索引 {index.index_directories ?? 0} 个目录 · 归档批移 {t.move_batches} 批</summary>
        <p>本轮索引 {index.indexed_entries ?? 0} 个条目 · 复用 {index.index_reused ?? 0} 个目录 · 同剧聚合 {index.local_series ?? 0} 组</p>
        <p>每入库 100 个文件的请求数 = 本轮 CD2 与原生请求总数（含淘汰）÷ 入库数 × 100。</p>
        <p>批移 {t.move_files} 个 / {t.move_batches} 批{t.move_fill != null && ` · 填充率 ${t.move_fill}%`} · 回收 {p.recycle_files} 个 / {p.recycle_batches} 批</p>
        <p>合并核对断点回执 {index.local_receipt_files ?? 0} 个 / {index.local_receipt_batches ?? 0} 批 · 重新竞选 {index.local_replanned ?? 0} 次 · 暂缓 {index.local_held ?? 0} 次</p>
        <p>当前目录快照 · 完整 {directories.complete ?? 0} · 构建中 {directories.building ?? 0} · 身份待核实 {directories.partial ?? 0}</p>
      </details>
      {!!index.index_incomplete && <p className="text-xs text-amber-700 dark:text-amber-300">本轮有 {index.index_incomplete} 次目录身份不完整，相关快照不能授权回收。</p>}
      {run.message && run.state !== "done" && <p className="break-all text-xs">{run.message}</p>}
    </Card>
  )
}

function FileRow({ row, href, now }: { row: File; href: string; now: number }) {
  const tab = row.status === "review" ? "pending" : row.status === "receipts" ? "receipts" : ""
  return (
    <li className="flex flex-col gap-1.5 py-3 text-xs">
      <div className="flex flex-wrap items-center gap-2">
        <Badge variant={attention.includes(row.status) ? "warning" : "outline"}>{statuses[row.status]}</Badge>
        <span>{actions[row.action]}</span>
        <span className="text-muted-foreground">#{row.id} · {fmtTime(row.updated)}</span>
        {tab && <a className={buttonVariants({ size: "sm", variant: "outline", className: "ml-auto" })}
          href={`${href}/review/${tab}/${row.id}`}>{tab === "pending" ? "去处理" : "查看回执"}<ChevronRight /></a>}
      </div>
      <p className="break-all text-sm font-medium">{row.source.split("/").pop()}</p>
      <p className="break-all text-muted-foreground">{row.source}</p>
      {row.destination && <p className="break-all text-emerald-700 dark:text-emerald-300">目标 {row.destination}</p>}
      {row.message && <p className="break-all">{row.message}</p>}
      {row.status === "invalid" && <p className="text-destructive">无法核实计划，已隔离此记录。请先核对源文件和归档目录，避免重复提交。</p>}
      <div className="flex flex-wrap gap-x-3 gap-y-1 text-muted-foreground empty:hidden">
        {!!row.steps && <span>步骤已核对 {row.cursor} / {row.steps}</span>}
        {row.status === "dependent" && <span>等待优胜版任务 #{row.depends_on_id}，确认前保留源文件</span>}
        {!!row.retry_count && <span>已退避 {row.retry_count} 次</span>}
        {row.held ? <span>已暂停自动核对，保留原回执</span>
          : row.retry_at && row.retry_at > now ? <span>最早复查 {fmtTime(row.retry_at)}</span>
          : row.status === "receipts" && <span>操作结果未确认，请勿重复提交</span>}
      </div>
    </li>
  )
}

export function OrganizerPlan({ profileId }: { profileId: number }) {
  const href = `#organizer/${profileId}`
  const [filters, setFilters] = React.useState(initial)
  const [parent, setParent] = React.useState<Filters>()
  const [search, setSearch] = React.useState("")
  const { data, loading, error, refresh } = usePlan(profileId, filters)
  const update = (patch: Partial<Filters>) => {
    if (patch.directory === "" || patch.view) setParent(undefined)
    setFilters(previous => ({ ...previous, page: 1, ...patch, directory: patch.view ? "" : patch.directory ?? previous.directory }))
  }
  const groups = filters.view === "groups"
  const pages = data ? Math.ceil(data.total / data.page_size) || 1 : 1
  const counts = data?.counts ?? {}
  const issues = attention.reduce((n, key) => n + (counts[key] ?? 0), 0)
  const count = (key: string) => key === "attention" ? issues : counts[key] ?? 0
  const select = "h-8 max-w-full rounded-md border border-border bg-background px-2 text-[13px]"
  return (
    <div className="flex min-w-0 flex-col gap-4">
      <nav aria-label="当前位置" className="flex min-w-0 items-center gap-2 text-xs text-muted-foreground">
        <a className="shrink-0 hover:text-primary" href="#organizer">自动整理</a><ChevronRight className="size-3.5 shrink-0" />
        <a href={href} className="truncate hover:text-primary">{data?.profile_name || `方案 #${profileId}`}</a>
      </nav>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h1 className="text-xl font-semibold">整理计划</h1>
        <div className="flex items-center gap-2 text-xs text-muted-foreground">
          {data && <span>更新于 {fmtTime(data.as_of)}</span>}
          <Button variant="outline" size="sm" disabled={loading} onClick={refresh}>
            <RefreshCw className={loading ? "animate-spin" : ""} /> 刷新
          </Button>
        </div>
      </div>
      {error && <p role="alert" className="break-all text-sm text-destructive">{error}{data && " · 正在显示上次读取的结果"}</p>}
      {data?.attempt && <p role="status" className="break-all text-sm text-amber-700 dark:text-amber-300">
        最新任务 #{data.attempt.id} · {runStates[data.attempt.state] ?? data.attempt.state} · {data.attempt.message || "正在核实目录"}
      </p>}
      {data && <RunStats data={data} />}
      <Card className="gap-3">
        <div className="flex flex-wrap items-center justify-between gap-2">
          <div className="flex items-center gap-1 rounded-lg bg-secondary/60 p-1">
            {(["groups", "files"] as const).map(view => (
              <Button key={view} variant={filters.view === view ? "outline" : "ghost"} size="sm"
                aria-pressed={filters.view === view} onClick={() => update({ view })}>
                {view === "groups" ? "目录汇总" : "文件明细"}
              </Button>
            ))}
          </div>
          <Button size="sm" variant={filters.status === "attention" ? "default" : "outline"}
            aria-pressed={filters.status === "attention"}
            onClick={() => { setSearch(""); update({ view: "files", status: filters.status === "attention" ? "all" : "attention", action: "all", q: "" }) }}>
            仅看异常{data && `（${issues}）`}
          </Button>
        </div>
        <p className="text-xs leading-relaxed text-muted-foreground">
          当前源目录未完成任务及本轮处理记录 · 待确认 {counts.review ?? 0} · 回执待核对 {counts.receipts ?? 0} · 等待优胜版 {counts.dependent ?? 0}
        </p>
        {parent && (
          <div className="flex flex-wrap items-center gap-2 rounded-md bg-secondary/50 p-2 text-xs">
            <Button size="sm" variant="outline" onClick={() => { setFilters(parent); setParent(undefined); setSearch(parent.q) }}>← 返回汇总</Button>
            <span className="break-all">{filters.directory}</span>
          </div>
        )}
        <form className="flex flex-wrap gap-2" onSubmit={e => { e.preventDefault(); update({ q: search.trim(), directory: filters.directory }) }}>
          <select className={select} aria-label="整理动作" value={filters.action} onChange={e => update({ action: e.target.value })}>
            {Object.entries(actions).map(([key, label]) => <option key={key} value={key}>{label}</option>)}
          </select>
          <select className={select} aria-label="计划状态" value={filters.status} onChange={e => update({ status: e.target.value })}>
            {Object.entries(statuses).map(([key, label]) => <option key={key} value={key}>
              {label}{key !== "all" && data && `（${count(key)}）`}
            </option>)}
          </select>
          <Input className="min-w-36 flex-1" placeholder="搜索源路径、目标或原因" aria-label="搜索整理计划" maxLength={200}
            value={search} onChange={e => setSearch(e.target.value)} />
          <Button variant="outline" type="submit"><Search />搜索</Button>
          {(filters.action !== "all" || filters.status !== "all" || filters.q || filters.directory || search) &&
            <Button type="button" variant="ghost" onClick={() => { setSearch(""); update({ status: "all", action: "all", q: "", directory: "" }) }}>重置</Button>}
        </form>
        {!data && loading && <p role="status" className="py-6 text-center text-sm text-muted-foreground">正在读取本地计划…</p>}
        {data && <>
          {!data.total && <p className="py-6 text-center text-sm text-muted-foreground">当前范围暂无匹配的计划</p>}
          <ul className="divide-y divide-border border-y border-border empty:hidden">
            {data.items.map(item => "directory" in item ? (
              <li key={JSON.stringify([item.directory, item.status, item.action])}>
                <button type="button" className="flex w-full items-center gap-3 py-3 text-left hover:text-primary"
                  onClick={() => {
                    setParent({ ...filters, page: data.page })
                    setFilters({ ...filters, page: 1, view: "files", directory: item.directory, action: item.action, status: item.status })
                  }}>
                  <FolderOpen className="size-5 shrink-0 text-primary" />
                  <div className="min-w-0 flex-1">
                    <p className="break-all text-sm font-medium">{item.directory}</p>
                    <div className="mt-1.5 flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                      <Badge variant={attention.includes(item.status) ? "warning" : item.status === "done" ? "success" : "outline"}>{statuses[item.status]}</Badge>
                      {actions[item.action]} · {fmtTime(item.updated)}
                      {!!item.retry_at && item.retry_at > data.as_of && <span>最早复查 {fmtTime(item.retry_at)}</span>}
                    </div>
                  </div>
                  <span className="shrink-0 text-sm font-semibold tabular-nums">{item.count} 个</span><ChevronRight className="size-4 shrink-0" />
                </button>
              </li>
            ) : <FileRow key={item.id} row={item} href={href} now={data.as_of} />)}
          </ul>
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
            <span>共 {data.total} {groups ? "组" : "个文件"} · 第 {data.page} / {pages} 页</span>
            <div className="flex gap-2">
              <Button variant="outline" size="sm" disabled={loading || data.page <= 1} onClick={() => setFilters({ ...filters, page: data.page - 1 })}>上一页</Button>
              <Button variant="outline" size="sm" disabled={loading || data.page >= pages} onClick={() => setFilters({ ...filters, page: data.page + 1 })}>下一页</Button>
            </div>
          </div>
        </>}
      </Card>
    </div>
  )
}
