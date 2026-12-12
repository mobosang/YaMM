import * as React from "react"
import { Pencil, Plus, RefreshCw, RotateCcw, Search, Trash2 } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { toast } from "@/components/ui/toaster"
import { api, fmtTime } from "@/lib/api"

interface RecordsPage<T> {
  items: T[]
  page: number
  total: number
  native_recycle?: boolean
  retired?: string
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

  return { ...result, query, setQuery, loading, error, load }
}

type RecordsControls = Pick<ReturnType<typeof useRecords>,
  "query" | "setQuery" | "loading" | "error" | "load" | "page" | "total">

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
  const pages = Math.ceil(records.total / 20) || 1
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
            <div className="min-w-0 break-words">
              <div className="text-sm">{row.raw_alias}</div>
              <div className="mt-1 flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
                <Badge variant={row.source_kind === "manual" ? "success" : "outline"}>
                  {row.level} · {row.source_kind === "manual" ? "人工确认" : row.source_kind === "om" ? "OM 命中" : row.source_kind === "verified" ? "识别记录" : "AI 学习"}
                </Badge>
                {row.verified_count >= 0 && <span>独立归档 {row.verified_count} 份</span>}
                命中 {row.hits} 次
                {row.rejected_titles?.length > 0 && <span>已排除 {row.rejected_titles.join("、")}</span>}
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

export function OrganizerReviewRecords({ profileId, onQueued }: { profileId: number; onQueued: () => void }) {
  const records = useRecords<ReviewRecord>(`/api/organizer/review?profile_id=${profileId}`)
  const [pending, setPending] = React.useState<number | null>(null)
  const pendingRef = React.useRef(false)

  const recycleTarget = records.native_recycle ? "光鸭原生回收站" : records.retired

  async function queue(row: ReviewRecord, action: ReviewAction) {
    if (pendingRef.current) return
    if (action === "remove" && !window.confirm(`确认删除此视频？\n\n${row.source}\n→ ${recycleTarget}`)) return
    pendingRef.current = true
    setPending(row.id)
    try {
      const receipt = await api<{ message: string }>(`/api/organizer/review/${row.id}?profile_id=${profileId}`, {
        method: "POST",
        body: JSON.stringify({ action, expected_updated: row.updated }),
        timeoutMs: 45000,
      })
      toast.success(receipt.message)
      onQueued()
    } catch (error) {
      toast.error((error as Error).message)
    } finally {
      records.load()
      pendingRef.current = false
      setPending(null)
    }
  }

  return (
    <>
      <p className="text-xs text-muted-foreground">重新入库会再次识别所选视频，并核对归档目标。删除资源会将所选视频移入{records.native_recycle ? "光鸭原生回收站" : "方案的淘汰目录"}。</p>
      <RecordsToolbar records={records} placeholder="搜索源路径或待确认原因" />
      {!records.loading && !records.error && !records.items.length && <p className="text-sm text-muted-foreground">没有匹配的待确认资源。</p>}
      <ul className="divide-y divide-border rounded-lg border border-border empty:hidden">
        {records.items.map(row => (
          <li key={row.id} className="flex flex-col gap-2 px-3 py-2.5">
            <div className="flex flex-wrap items-center gap-2 text-xs text-muted-foreground">
              <Badge variant={row.state === "review" || row.state === "uncertain" ? "warning" : row.state === "done" || row.state === "retired" ? "success" : "outline"}>
                {reviewState[row.state] ?? row.state}
              </Badge>
              <span>#{row.id}</span>
              <span>{fmtTime(row.updated)}</span>
            </div>
            <div className="break-all text-sm font-medium">{row.source.split("/").pop()}</div>
            <div className="break-all text-xs text-muted-foreground">{row.source}</div>
            {row.destination && <div className="break-all text-xs text-muted-foreground">目标 {row.destination}</div>}
            {row.message && <p className="break-words text-xs">{row.message}</p>}
            {row.actionable && (
              <div className="flex flex-wrap items-center justify-end gap-2">
                {pending === row.id && <span className="text-xs text-muted-foreground">正在核对源文件…</span>}
                <Button variant="outline" size="sm" disabled={pending !== null || records.loading}
                  onClick={() => void queue(row, "reprocess")}><RotateCcw /> 重新入库</Button>
                <Button variant="destructive" size="sm" disabled={!recycleTarget || pending !== null || records.loading}
                  title={recycleTarget ? "移入" + recycleTarget : "请先配置淘汰目录"} onClick={() => void queue(row, "remove")}>
                  <Trash2 /> 删除资源
                </Button>
              </div>
            )}
          </li>
        ))}
      </ul>
      <RecordsPagination records={records} />
    </>
  )
}
