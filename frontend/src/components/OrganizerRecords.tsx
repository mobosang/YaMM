import * as React from "react"
import { ChevronRight, Pencil, Plus, RefreshCw, RotateCcw, Search, Trash2 } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import { toast } from "@/components/ui/toaster"
import { api, fmtTime } from "@/lib/api"
import { MediaPoster } from "@/components/MediaPoster"

interface RecordsPage<T> {
  items: T[]
  page: number
  page_size?: number
  total: number
  native_recycle?: boolean
  retired?: string
  profile_name?: string
  pending_count?: number
  receipt_count?: number
  can_process?: boolean
}

function useRecords<T>(endpoint: string) {
  const [query, setQuery] = React.useState("")
  const [request, setRequest] = React.useState({ page: 1, query: "" })
  const [result, setResult] = React.useState<RecordsPage<T>>({ items: [], page: 1, total: 0 })
  const [loading, setLoading] = React.useState(true)
  const [error, setError] = React.useState("")

  const load = (page?: number, search?: string) => {
    setLoading(true)
    setError("")
    setRequest(previous => ({ page: page ?? previous.page, query: search ?? previous.query }))
  }

  React.useEffect(() => {
    const controller = new AbortController()
    const params = new URLSearchParams({ page: String(request.page), q: request.query })
    const separator = endpoint.includes("?") ? "&" : "?"
    api<RecordsPage<T>>(`${endpoint}${separator}${params}`, { signal: controller.signal })
      .then(data => {
        if (!controller.signal.aborted) setResult(data)
      })
      .catch(error => {
        if (!controller.signal.aborted) setError(error.message)
      })
      .finally(() => {
        if (!controller.signal.aborted) setLoading(false)
      })
    return () => controller.abort()
  }, [endpoint, request])

  return { ...result, appliedQuery: request.query, query, setQuery, loading, error, load }
}

type RecordsControls = Pick<ReturnType<typeof useRecords>,
  "query" | "setQuery" | "loading" | "error" | "load" | "page" | "page_size" | "total">

function RecordsToolbar({ records, placeholder }: { records: RecordsControls; placeholder: string }) {
  return (
    <>
      <form className="flex items-center gap-2" onSubmit={event => {
        event.preventDefault()
        records.load(1, records.query.trim())
      }}>
        <Input aria-label={placeholder} placeholder={placeholder} value={records.query} maxLength={200}
          onChange={event => records.setQuery(event.target.value)} />
        <Button type="submit" variant="outline"><Search /> 搜索</Button>
        <Button type="button" variant="ghost" size="icon" aria-label="刷新记录"
          disabled={records.loading} onClick={() => records.load()}>
          <RefreshCw className={records.loading ? "animate-spin" : ""} />
        </Button>
      </form>
      {records.error && <p role="alert" className="text-sm text-destructive">{records.error}</p>}
    </>
  )
}

function RecordsPagination({ records }: { records: RecordsControls }) {
  const pages = Math.ceil(records.total / (records.page_size || 20)) || 1
  return (
    <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
      <span>{records.loading ? "正在读取…" : `共 ${records.total} 条 · 第 ${records.page} / ${pages} 页`}</span>
      <div className="flex items-center gap-2">
        <Button variant="outline" size="sm" disabled={records.loading || records.page <= 1}
          onClick={() => records.load(records.page - 1)}>上一页</Button>
        <Button variant="outline" size="sm" disabled={records.loading || records.page >= pages}
          onClick={() => records.load(records.page + 1)}>下一页</Button>
      </div>
    </div>
  )
}

type MediaType = "movie" | "tv"

interface TmdbWork {
  media_type: MediaType
  tmdb_id: number
  title: string
  original_title: string
  year: number | null
}

interface NameMemory extends TmdbWork {
  id: number
  raw_alias: string
  version: string
  source_kind: string
  level: string
  verified_count: number
  rejected_titles: string[]
  hits: number
}

interface MemoryDraft {
  id?: number
  version?: string
  alias: string
  type: MediaType
  tmdbId: string
  work: TmdbWork | null
}

function WorkTitle({ work }: { work: TmdbWork }) {
  return (
    <div className="min-w-0 break-words">
      <div className="text-sm"><span className="font-medium">{work.title}</span>{work.year ? ` (${work.year})` : ""}</div>
      <div className="text-xs text-muted-foreground">
        {work.media_type === "movie" ? "电影" : "剧集"} ·{" "}
        <a href={`https://www.themoviedb.org/${work.media_type}/${work.tmdb_id}`}
          target="_blank" rel="noreferrer" className="underline underline-offset-2">TMDB {work.tmdb_id}</a>
        {work.original_title && work.original_title !== work.title ? ` · 原名 ${work.original_title}` : ""}
      </div>
    </div>
  )
}

export function OrganizerNameMemory() {
  const records = useRecords<NameMemory>("/api/organizer/memory")
  const [draft, setDraft] = React.useState<MemoryDraft | null>(null)
  const [busy, setBusy] = React.useState<"check" | "save" | "reject" | null>(null)
  const [editorError, setEditorError] = React.useState("")
  const busyRef = React.useRef(false)
  const editor = React.useRef<HTMLFormElement>(null)
  const editorOpen = draft !== null

  function start(row?: NameMemory, edit = false) {
    setEditorError("")
    setDraft({
      id: edit ? row?.id : undefined,
      version: edit ? row?.version : undefined,
      alias: edit ? row?.raw_alias ?? "" : "",
      type: row?.media_type ?? "movie",
      tmdbId: row ? String(row.tmdb_id) : "",
      work: row?.source_kind === "manual" ? row : null,
    })
  }

  React.useEffect(() => {
    if (editorOpen && !editor.current?.contains(document.activeElement)) {
      editor.current?.scrollIntoView({ block: "nearest" })
      editor.current?.querySelector("input")?.focus({ preventScroll: true })
    }
  }, [editorOpen])

  async function reject(row: NameMemory) {
    if (busyRef.current || !window.confirm(`排除「${row.raw_alias}」→「${row.title}」(TMDB ${row.tmdb_id})？不会删除视频。重新手动添加此对应可恢复。`)) return
    busyRef.current = true
    setBusy("reject")
    try {
      const params = new URLSearchParams({ expected_version: row.version })
      await api(`/api/organizer/memory/${row.id}?${params}`, { method: "DELETE" })
      records.load()
      toast.success("已排除此对应")
    } catch (error) {
      toast.error((error as Error).message)
    } finally {
      setBusy(null)
      busyRef.current = false
    }
  }

  async function submit(action: "check" | "save") {
    if (!draft || busyRef.current) return
    const tmdbId = Number(draft.tmdbId)
    if (!/^\d+$/.test(draft.tmdbId) || !Number.isSafeInteger(tmdbId) || tmdbId < 1) {
      setEditorError("请输入有效的 TMDB 数字 ID")
      return
    }
    if (action === "save" && (!draft.alias.trim() || !draft.work)) return
    busyRef.current = true
    setBusy(action)
    setEditorError("")
    try {
      if (action === "check") {
        const params = new URLSearchParams({ media_type: draft.type, tmdb_id: String(tmdbId) })
        const work = await api<TmdbWork>(`/api/organizer/memory/tmdb?${params}`, { timeoutMs: 45000 })
        setDraft({ ...draft, work })
        return
      }
      const saved = await api<NameMemory>(draft.id ? `/api/organizer/memory/${draft.id}` : "/api/organizer/memory", {
        method: draft.id ? "PUT" : "POST",
        body: JSON.stringify({ raw_alias: draft.alias.trim(), media_type: draft.type, tmdb_id: tmdbId, expected_version: draft.version }),
        timeoutMs: 45000,
      })
      setDraft(null)
      records.setQuery(saved.raw_alias)
      records.load(1, saved.raw_alias)
      toast.success("片名记忆已保存")
    } catch (error) {
      setEditorError((error as Error).message)
    } finally {
      setBusy(null)
      busyRef.current = false
    }
  }

  return (
    <>
      <div className="flex flex-wrap items-start justify-between gap-2">
        <p className="text-xs text-muted-foreground">L1 人工确认，L2 多次归档核验，L3 仅供 AI 参考。相似片名（L4）不直接决定入库，纠错后排除原对应（L5）。</p>
        <Button variant="outline" disabled={!!draft || !!busy || records.loading} onClick={() => start()}><Plus /> 新增片名</Button>
      </div>
      <RecordsToolbar records={records} placeholder="搜索原始片名、TMDB 片名或 ID" />
      {draft && (
        <form ref={editor} className="rounded-lg border border-border p-3" onSubmit={event => {
          event.preventDefault()
          void submit(draft.work ? "save" : "check")
        }}>
          <fieldset disabled={!!busy} className="flex flex-col gap-3">
            <h3 className="text-sm font-medium">{draft.id ? "编辑对应关系" : "添加原始片名"}</h3>
            <label className="flex flex-col gap-1 text-xs">
              原始片名
              <Input value={draft.alias} maxLength={300} onChange={event => setDraft({ ...draft, alias: event.target.value })} />
            </label>
            <div className="flex flex-wrap items-end gap-2">
              <label className="flex flex-col gap-1 text-xs">
                TMDB 类型
                <select value={draft.type} className="h-8 rounded-md border border-border bg-background px-2"
                  onChange={event => setDraft({ ...draft, type: event.target.value as MediaType, work: null })}>
                  <option value="movie">电影</option>
                  <option value="tv">剧集</option>
                </select>
              </label>
              <label className="flex min-w-32 flex-1 flex-col gap-1 text-xs">
                TMDB ID
                <Input inputMode="numeric" value={draft.tmdbId} maxLength={16}
                  onChange={event => setDraft({ ...draft, tmdbId: event.target.value, work: null })} />
              </label>
              <Button variant="outline" type="button" onClick={() => void submit("check")}>
                {busy === "check" ? "正在核对…" : "核对 TMDB"}
              </Button>
            </div>
            {draft.work && <div className="rounded-md bg-secondary/60 p-2"><WorkTitle work={draft.work} /></div>}
            {editorError && <p role="alert" className="text-xs text-destructive">{editorError}</p>}
            <div className="flex justify-end gap-2">
              <Button variant="outline" type="button" onClick={() => setDraft(null)}>取消</Button>
              <Button type="submit" disabled={!draft.work || !draft.alias.trim()}>{busy === "save" ? "保存中…" : "确认并保存"}</Button>
            </div>
          </fieldset>
        </form>
      )}
      {!records.loading && !records.error && !records.items.length && <p className="text-sm text-muted-foreground">没有匹配的片名记忆。</p>}
      <ul className="divide-y divide-border rounded-lg border border-border empty:hidden">
        {records.items.map(row => (
          <li key={row.id} className="grid gap-2 px-3 py-2.5 sm:grid-cols-[minmax(0,1fr)_minmax(0,1fr)_auto] sm:items-center">
            <div className="flex items-start gap-3 min-w-0 break-words">
              <MediaPoster tmdbId={row.tmdb_id} alt={row.title} />
              <div className="min-w-0 flex-1">
                <div className="text-sm font-medium">{row.raw_alias}</div>
                <div className="mt-1 flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                  <Badge variant={row.source_kind === "manual" ? "success" : "outline"}>
                    {row.level} · {row.source_kind === "manual" ? "人工确认" : row.source_kind === "om" ? "OM 命中" : row.source_kind === "verified" ? "识别记录" : "AI 学习"}
                  </Badge>
                  {row.verified_count >= 0 && <span>独立归档 {row.verified_count} 份</span>}
                  命中 {row.hits} 次
                  {row.rejected_titles?.length > 0 && <span>已排除 {row.rejected_titles.join("、")}</span>}
                </div>
              </div>
            </div>
            <WorkTitle work={row} />
            <div className="flex flex-wrap justify-end gap-1">
              <Button variant="ghost" size="sm" disabled={!!draft || !!busy || records.loading} onClick={() => start(row)}><Plus /> 添加别名</Button>
              <Button variant="outline" size="sm" disabled={!!draft || !!busy || records.loading} onClick={() => start(row, true)}><Pencil /> 编辑对应</Button>
              <Button variant="ghost" size="sm" disabled={!!draft || !!busy || records.loading}
                onClick={() => void reject(row)}>排除此对应</Button>
            </div>
          </li>
        ))}
      </ul>
      <RecordsPagination records={records} />
    </>
  )
}

type ReviewAction = "reprocess" | "remove"
const reprocessHint = "内置整理会先核对文件指纹。启用洗版时，确认重复的源文件会移入回收站或淘汰目录，保留归档副本。未命中时重新识别。"
interface ReviewRecord {
  id: number
  source: string
  destination: string
  state: string
  message: string
  updated: number
  review_action: ReviewAction | ""
  actionable: boolean
}

const reviewState: Record<string, string> = {
  review: "待确认", uncertain: "回执待核对", moving: "移动中", planned: "待移动",
  waiting: "待重新识别", done: "已入库", retired: "已淘汰", skipped: "已跳过",
}

export type ReviewView = "pending" | "receipts" | "history"

export function OrganizerReviewRecords({ profileId, view, jobId }: { profileId: number; view: ReviewView; jobId?: number }) {
  const href = `#organizer/${profileId}`
  const records = useRecords<ReviewRecord>(`/api/organizer/review?profile_id=${profileId}&view=${view}${jobId ? `&job_id=${jobId}` : ""}`)
  const [pending, setPending] = React.useState<number | null>(null)
  const [discardProgress, setDiscardProgress] = React.useState("")
  const discardController = React.useRef<AbortController | null>(null)
  React.useLayoutEffect(() => () => discardController.current?.abort(), [])
  const searchChanged = records.query.trim() !== records.appliedQuery
  const [batchRetrying, setBatchRetrying] = React.useState(false)
  const [selectedIds, setSelectedIds] = React.useState<Set<number>>(() => new Set())
  const pendingRef = React.useRef(false)

  React.useEffect(() => {
    setSelectedIds(new Set())
  }, [view, records.page, records.items])

  const actionableIds = React.useMemo(
    () => (view === "pending" && records.can_process ? records.items.filter(r => r.actionable).map(r => r.id) : []),
    [view, records.can_process, records.items]
  )
  const allPageSelected = actionableIds.length > 0 && actionableIds.every(id => selectedIds.has(id))

  const toggleOne = (id: number) => {
    setSelectedIds(prev => {
      const next = new Set(prev)
      if (next.has(id)) next.delete(id)
      else next.add(id)
      return next
    })
  }

  const toggleAllPage = () => {
    if (allPageSelected) {
      setSelectedIds(new Set())
    } else {
      setSelectedIds(new Set(actionableIds))
    }
  }

  const runBatchSelected = async (action: "reprocess" | "remove") => {
    const ids = Array.from(selectedIds)
    if (!ids.length || pendingRef.current || batchRetrying) return
    const desc = action === "remove"
      ? `确认批量丢弃选中的 ${ids.length} 条任务吗？\n\n源文件存在的将移入${recycleTarget || "回收站"}，源文件已不存在的将直接丢弃任务。`
      : `确认批量重新整理选中的 ${ids.length} 条任务吗？\n\n${reprocessHint}`
    if (!window.confirm(desc)) return
    pendingRef.current = true
    setBatchRetrying(true)
    try {
      const res = await api<{ message: string }>(`/api/organizer/review/batch-action?profile_id=${profileId}`, {
        method: "POST",
        body: JSON.stringify({ action, job_ids: ids }),
        timeoutMs: 90000,
      })
      toast.success(res.message)
      setSelectedIds(new Set())
    } catch (error) {
      toast.error((error as Error).message)
    } finally {
      records.load()
      pendingRef.current = false
      setBatchRetrying(false)
    }
  }
  const recycleTarget = records.native_recycle ? "光鸭原生回收站" : records.retired
  const views = [
    ["pending", "待确认", records.pending_count],
    ["receipts", "回执待核对", records.receipt_count],
    ["history", "处理记录", undefined],
  ] as const

  async function queue(row: ReviewRecord, action: ReviewAction) {
    if (pendingRef.current || !records.can_process || !row.actionable || records.error || records.loading) return
    if (action === "remove" && (!recycleTarget || !window.confirm(`确认丢弃此视频并移入${recycleTarget}？\n\n${row.source}`))) return
    pendingRef.current = true
    setPending(row.id)
    try {
      const receipt = await api<{ message: string }>(`/api/organizer/review/${row.id}?profile_id=${profileId}`, {
        method: "POST",
        body: JSON.stringify({ action, expected_updated: row.updated }),
        timeoutMs: 45000,
      })
      toast.success(receipt.message)
    } catch (error) {
      toast.error((error as Error).message)
    } finally {
      records.load()
      pendingRef.current = false
      setPending(null)
    }
  }

  const discardAll = async () => {
    if (pendingRef.current || !recycleTarget || searchChanged || records.loading || records.error) return
    const controller = new AbortController()
    discardController.current = controller
    const { signal } = controller
    let submitting = false
    pendingRef.current = true
    setBatchRetrying(true)
    setDiscardProgress("正在核对数量…")
    let recycled = 0
    let discarded = 0
    try {
      const q = records.appliedQuery
      const { items, ...target } = await api<{
        items: Pick<ReviewRecord, "id" | "updated">[]
        native_recycle: boolean
        source: string
        retired: string
      }>(`/api/organizer/review/discard-preview?profile_id=${profileId}`, {
        method: "POST", body: JSON.stringify({ q }), signal,
      })
      if (signal.aborted) return
      if (!items.length) return toast.success("当前没有可丢弃的待确认任务")
      const scope = q ? `筛选「${q}」命中的` : "全部"
      const destination = target.native_recycle ? "光鸭原生回收站" : target.retired
      if (!destination || destination !== recycleTarget) throw new Error("回收位置已变化，请重新确认")
      if (!window.confirm(
        `确认丢弃「${records.profile_name || profileId}」${scope} ${items.length} 条待确认任务吗？包含所有分页。\n\n` +
        `源文件将移入${destination}。已缺失的只丢弃任务，无法核实的跳过。回执待核对和处理记录不受影响。\n\n离开页面会停止后续提交，已发出的批次仍可能生效。`
      )) return
      submitting = true
      for (let i = 0; i < items.length; i += 50) {
        if (signal.aborted) return
        setDiscardProgress(`正在提交 ${i} / ${items.length}，请保持页面打开`)
        const expected = Object.fromEntries(items.slice(i, i + 50).map(row => [row.id, row.updated]))
        const result = await api<{ recycled: number; discarded: number }>(
          `/api/organizer/review/discard-batch?profile_id=${profileId}`,
          { method: "POST", body: JSON.stringify({ ...target, expected }), timeoutMs: 90000, signal }
        )
        if (signal.aborted) return
        recycled += result.recycled
        discarded += result.discarded
      }
      toast.success(`回收排队 ${recycled} 条，源文件缺失已丢弃 ${discarded} 条，跳过 ${items.length - recycled - discarded} 条`)
    } catch (error) {
      if (signal.aborted) return
      if (!submitting) {
        toast.error((error as Error).message)
        return
      }
      toast.error(`提交中断，已确认回收排队 ${recycled} 条、直接丢弃 ${discarded} 条。请核对处理记录。${(error as Error).message}`)
    } finally {
      discardController.current = null
      if (!signal.aborted) {
        records.load()
        pendingRef.current = false
        setDiscardProgress("")
        setBatchRetrying(false)
      }
    }
  }

  const retryAll = async () => {
    if (pendingRef.current || batchRetrying) return
    const activeQuery = records.appliedQuery
    const targetCount = records.total ?? 0
    if (!targetCount) return
    const scopeText = activeQuery ? `当前筛选（关键词「${activeQuery}」）的 ${targetCount} 条` : `全部 ${targetCount} 条`
    if (!window.confirm(`确认一键重新整理${scopeText}待确认资源吗？\n\n${reprocessHint}`)) {
      return
    }
    pendingRef.current = true
    setBatchRetrying(true)
    try {
      const res = await api<{ queued: number; message: string }>(`/api/organizer/review/retry-all?profile_id=${profileId}`, {
        method: "POST",
        body: JSON.stringify({ q: activeQuery }),
        timeoutMs: 30000,
      })
      toast.success(res.message)
    } catch (error) {
      toast.error((error as Error).message)
    } finally {
      records.load()
      pendingRef.current = false
      setBatchRetrying(false)
    }
  }

  return (
    <div className="flex min-w-0 flex-col gap-4">
      <nav aria-label="当前位置" className="flex min-w-0 items-center gap-2 text-xs text-muted-foreground">
        <a href="#organizer" className="shrink-0 hover:text-primary">自动整理</a>
        <ChevronRight className="size-3.5 shrink-0" />
        <a href={href} className="truncate hover:text-primary">{records.profile_name || `方案 #${profileId}`}</a>
      </nav>
      <h1 className="break-all text-xl font-semibold tracking-tight">待确认资源{records.profile_name && ` · ${records.profile_name}`}</h1>
      <Card>
        <nav aria-label="资源状态" className="flex flex-wrap gap-x-5 gap-y-1 border-b border-border">
          {views.map(([id, label, count]) => (
            <a key={id} href={id === "pending" ? `${href}/review` : `${href}/review/${id}`}
              aria-current={view === id ? "page" : undefined}
              className={`-mb-px flex items-center gap-1.5 border-b-2 pb-2.5 text-[13px] font-medium ${view === id ? "border-primary text-primary" : "border-transparent text-muted-foreground hover:text-foreground"}`}>
              {label} {count !== undefined && <span className="tabular-nums">{count}</span>}
            </a>
          ))}
        </nav>
        {jobId && (
          <div className="flex flex-wrap items-center justify-between gap-2 text-xs text-muted-foreground">
            <a className="text-primary hover:underline" href={`${href}/plan`}>← 返回整理计划</a>
            仅查看任务 #{jobId}
            <Button size="sm" variant="ghost" onClick={() => records.load()} disabled={records.loading || pending !== null}><RefreshCw /> 刷新</Button>
            {records.error && <p role="alert" className="w-full text-destructive">{records.error}</p>}
          </div>
        )}
        {!jobId && view === "pending" && records.can_process !== undefined && (
          records.can_process ? (
            <div className="flex flex-col gap-2">
              <div className="flex flex-wrap items-center justify-between gap-2">
                <p className="break-all text-xs text-muted-foreground">
                  {reprocessHint}{recycleTarget ? `丢弃时源文件存在会移入${recycleTarget}，不存在则直接丢弃任务。` : "配置淘汰目录后可丢弃资源。"}
                </p>
                {(records.total ?? 0) > 0 && !records.error && (
                  <div className="flex flex-wrap items-center gap-2">
                    <Button
                      size="sm"
                      disabled={pending !== null || batchRetrying || records.loading || searchChanged}
                      onClick={() => void retryAll()}
                    >
                      <RotateCcw className={batchRetrying && !discardProgress ? "animate-spin" : ""} />
                      一键重新整理（{records.appliedQuery ? "筛选" : "全部"} {records.total} 条）
                    </Button>
                    <Button
                      size="sm"
                      variant="destructive"
                      disabled={!recycleTarget || pending !== null || batchRetrying || records.loading || searchChanged}
                      onClick={() => void discardAll()}
                    >
                      <Trash2 /> 一键丢弃任务（{records.appliedQuery ? "筛选" : "全部"} {records.total} 条）
                    </Button>
                    {discardProgress && <span role="status" className="text-xs">{discardProgress}</span>}
                    {searchChanged && !discardProgress && <span className="text-xs">请先搜索以更新操作范围</span>}
                  </div>
                )}
              </div>
              {actionableIds.length > 0 && !records.error && (
                <div className="flex flex-wrap items-center justify-between gap-2 rounded-lg border border-border/80 bg-secondary/30 px-3 py-2 text-xs">
                  <label className="inline-flex items-center gap-2 cursor-pointer font-medium">
                    <input
                      type="checkbox"
                      className="accent-primary"
                      checked={allPageSelected}
                      disabled={pending !== null || batchRetrying || records.loading}
                      onChange={toggleAllPage}
                    />
                    <span>本页全选（已选 {selectedIds.size} / {actionableIds.length}）</span>
                  </label>
                  <div className="flex flex-wrap items-center gap-2">
                    <Button
                      size="sm"
                      variant="outline"
                      disabled={selectedIds.size === 0 || pending !== null || batchRetrying || records.loading}
                      onClick={() => void runBatchSelected("reprocess")}
                    >
                      <RotateCcw /> 批量重新整理（{selectedIds.size}）
                    </Button>
                    <Button
                      size="sm"
                      variant="destructive"
                      disabled={selectedIds.size === 0 || !recycleTarget || pending !== null || batchRetrying || records.loading}
                      onClick={() => void runBatchSelected("remove")}
                    >
                      <Trash2 /> 批量丢弃任务（{selectedIds.size}）
                    </Button>
                  </div>
                </div>
              )}
            </div>
          ) : (
            <p className="text-xs text-muted-foreground">当前方案仅可查看。请在<a href={`${href}/settings`} className="text-primary underline">方案配置</a>中启用本机整理后再处理。</p>
          )
        )}
        {view === "receipts" && <p className="text-xs text-muted-foreground">这些文件的移动或回收结果还未确认。为避免重复操作，暂时不能重新整理或丢弃。</p>}
        {view === "history" && <p className="text-xs text-muted-foreground">查看已提交的重新整理和丢弃请求，以及各文件的最新状态。</p>}
        {!jobId && <fieldset disabled={batchRetrying} className="min-w-0">
          <RecordsToolbar records={records} placeholder="搜索源路径或待确认原因" />
        </fieldset>}
        {!records.loading && !records.error && !records.items.length && <p className="py-6 text-center text-sm text-muted-foreground">{jobId ? "该任务已处理或状态已变化，请返回计划查看。" : "暂无匹配的记录"}</p>}
        <ul className="divide-y divide-border rounded-lg border border-border empty:hidden">
          {records.items.map(row => (
            <li key={row.id} className="flex flex-col gap-3 px-3 py-3 md:flex-row md:items-center md:justify-between">
              <div className="flex items-start gap-3 min-w-0">
                {!jobId && view === "pending" && row.actionable && records.can_process && (
                  <input
                    type="checkbox"
                    aria-label={`选择 #${row.id}`}
                    className="mt-1.5 shrink-0 accent-primary cursor-pointer"
                    checked={selectedIds.has(row.id)}
                    disabled={pending !== null || batchRetrying || records.loading}
                    onChange={() => toggleOne(row.id)}
                  />
                )}
                <MediaPoster text={row.destination || row.source} alt={row.source} />
                <div className="flex min-w-0 flex-1 flex-col gap-1.5">
                  <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                    <Badge variant={row.state === "review" || row.state === "uncertain" ? "warning" : row.state === "done" || row.state === "retired" ? "success" : "outline"}>
                      {view === "receipts" ? "回执待核对" : reviewState[row.state] ?? row.state}
                    </Badge>
                    {view === "history" && <span>{row.review_action === "remove" ? "丢弃" : "重新整理"}</span>}
                    <span className="font-mono">#{row.id}</span>
                    <span className="font-mono">{fmtTime(row.updated)}</span>
                  </div>
                  <div className="break-all text-sm font-medium">{row.source.split("/").pop()}</div>
                  <div className="break-all font-mono text-xs text-muted-foreground">{row.source}</div>
                  {row.destination && <div className="break-all font-mono text-xs text-emerald-700 dark:text-emerald-300/90">目标 {row.destination}</div>}
                  {row.message && <p className="break-all text-xs">{row.message}</p>}
                </div>
              </div>
              {view === "pending" && row.actionable && records.can_process && !records.error && (
                <div className="flex shrink-0 flex-wrap items-center justify-end gap-2">
                  {pending === row.id && <span className="text-xs text-muted-foreground">正在核对源文件…</span>}
                  <Button variant="outline" size="sm" disabled={pending !== null || batchRetrying || records.loading}
                    onClick={() => void queue(row, "reprocess")}><RotateCcw /> 重新整理</Button>
                  <Button variant="destructive" size="sm" disabled={!recycleTarget || pending !== null || batchRetrying || records.loading}
                    title={recycleTarget ? "移入" + recycleTarget : "请先配置淘汰目录"} onClick={() => void queue(row, "remove")}>
                    <Trash2 /> 丢弃
                  </Button>
                </div>
              )}
            </li>
          ))}
        </ul>
        <fieldset disabled={batchRetrying} className="min-w-0">
          <RecordsPagination records={records} />
        </fieldset>
      </Card>
    </div>
  )
}
