import * as React from "react"
import { CheckSquare, Copy, FolderTree, HardDrive, RefreshCw, Search, ShieldCheck, Trash2 } from "lucide-react"
import { api, fmtBytes } from "@/lib/api"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import { toast } from "@/components/ui/toaster"

type DedupItem = {
  plan_id: number
  plan_name: string
  source: string
  dir: string
  name: string
  file_id: string
  size: number
  mtime: string
  has_strm: boolean
  strm_paths: string[]
  recommended_keep: boolean
}

type DedupGroup = {
  key: string
  hash_type: number
  sha1: string
  size: number
  same_dir: boolean
  reclaimable_bytes: number
  items: DedupItem[]
}

type DedupResponse = {
  summary: {
    indexed_files?: number
    total_groups: number
    total_extra_files: number
    reclaimable_bytes: number
    same_dir_groups: number
    cross_dir_groups: number
  }
  filtered_groups: number
  page: number
  pages: number
  page_size: number
  groups: DedupGroup[]
}

type DeleteResult = {
  deleted: number
  strm_removed: number
  reclaimed_bytes: number
  task_ids: string[]
  errors: string[]
}

const itemKey = (item: Pick<DedupItem, "plan_id" | "source">) => `${item.plan_id}::${item.source}`

function CloudSourceBadge({ hashType }: { hashType: number }) {
  if (hashType === 3) {
    return (
      <span className="inline-flex shrink-0 items-center rounded-md border border-amber-500/30 bg-amber-500/10 px-1.5 py-0.5 text-[11px] font-medium text-amber-700 dark:border-amber-400/30 dark:bg-amber-400/10 dark:text-amber-300">
        光鸭
      </span>
    )
  }
  if (hashType === 2) {
    return (
      <span className="inline-flex shrink-0 items-center rounded-md border border-sky-500/30 bg-sky-500/10 px-1.5 py-0.5 text-[11px] font-medium text-sky-700 dark:border-sky-400/30 dark:bg-sky-400/10 dark:text-sky-300">
        115
      </span>
    )
  }
  return (
    <span className="inline-flex shrink-0 items-center rounded-md border border-border bg-secondary/60 px-1.5 py-0.5 text-[11px] font-medium text-muted-foreground">
      SHA-1
    </span>
  )
}

export function ArchiveDedup() {
  const [scope, setScope] = React.useState<"all" | "same_dir" | "cross_dir">("all")
  const [pageSize, setPageSize] = React.useState<number>(50)
  const [queryInput, setQueryInput] = React.useState("")
  const [query, setQuery] = React.useState("")
  const [page, setPage] = React.useState(1)
  const [loading, setLoading] = React.useState(false)
  const [deleting, setDeleting] = React.useState(false)
  const [data, setData] = React.useState<DedupResponse | null>(null)
  const [error, setError] = React.useState("")
  const [checkedAt, setCheckedAt] = React.useState("")
  const [selected, setSelected] = React.useState<Record<string, DedupItem>>({})
  const seqRef = React.useRef(0)

  const load = React.useCallback(
    async (targetPage = page, targetScope = scope, targetQuery = query, targetSize = pageSize, manual = false) => {
      const seq = ++seqRef.current
      setLoading(true)
      setError("")
      try {
        const params = new URLSearchParams({
          page: String(targetPage),
          page_size: String(targetSize),
          scope: targetScope,
        })
        if (targetQuery.trim()) params.set("q", targetQuery.trim())
        const res = await api<DedupResponse>(`/api/cleanup/duplicates?${params}`, { timeoutMs: 30000, cache: "no-store" })
        if (seq !== seqRef.current) return
        setData(res)
        setPage(res.page)
        setCheckedAt(new Date().toLocaleTimeString("zh-CN", { hour12: false }))
        if (manual) {
          setSelected({})
          toast.success(res.summary.indexed_files === 0
            ? "检测完成，暂无带指纹的已入库记录"
            : `检测完成，发现 ${res.summary.total_groups} 组重复资源，当前筛选命中 ${res.filtered_groups} 组`)
        }
      } catch (e: any) {
        if (seq !== seqRef.current) return
        setError(e?.message || "检测已入库重复资源失败")
      } finally {
        if (seq === seqRef.current) setLoading(false)
      }
    },
    [page, scope, query, pageSize]
  )

  React.useEffect(() => {
    void load(1, scope, query, pageSize)
  }, [scope, query, pageSize])

  const selectedList = React.useMemo(() => Object.values(selected), [selected])
  const selectedBytes = React.useMemo(
    () => selectedList.reduce((acc, it) => acc + (it.size || 0), 0),
    [selectedList]
  )

  const toggleItem = (group: DedupGroup, item: DedupItem) => {
    const k = itemKey(item)
    setSelected((prev) => {
      if (prev[k]) {
        const next = { ...prev }
        delete next[k]
        return next
      }
      const checkedInGroup = group.items.filter((it) => Boolean(prev[itemKey(it)])).length
      if (checkedInGroup + 1 >= group.items.length) {
        toast.info("安全保护：每组重复文件至少须保留 1 份，无法全部勾选")
        return prev
      }
      return { ...prev, [k]: item }
    })
  }

  const selectPageExtras = () => {
    if (!data?.groups.length) return
    const next: Record<string, DedupItem> = { ...selected }
    let added = 0
    for (const group of data.groups) {
      const keepItem = group.items.find((it) => it.recommended_keep) ?? group.items[0]
      for (const item of group.items) {
        if (item === keepItem) {
          delete next[itemKey(item)]
          continue
        }
        const k = itemKey(item)
        if (!next[k]) {
          next[k] = item
          added++
        }
      }
    }
    setSelected(next)
    if (added > 0) {
      toast.success(`已按推荐勾选本页 ${added} 个多余重复文件（每组已保留推荐项）`)
    } else {
      toast.info("本页推荐清理项已全部勾选")
    }
  }

  const executeDelete = async (itemsToDelete: DedupItem[]) => {
    if (!itemsToDelete.length || deleting) return
    const bytes = itemsToDelete.reduce((acc, it) => acc + (it.size || 0), 0)
    const confirmed = window.confirm(
      `确认将这 ${itemsToDelete.length} 个重复文件（共 ${fmtBytes(bytes)}）移入光鸭回收站，并同步删除本地对应的 STRM 文件吗？\n\n云盘文件将进入回收站可恢复，每组至少保留 1 份。`
    )
    if (!confirmed) return
    setDeleting(true)
    try {
      const res = await api<DeleteResult>("/api/cleanup/duplicates/delete", {
        method: "POST",
        timeoutMs: 180000,
        body: JSON.stringify({
          items: itemsToDelete.map((it) => ({ plan_id: it.plan_id, source: it.source })),
        }),
      })
      if (res.deleted > 0) {
        toast.success(
          `已移入回收站 ${res.deleted} 个文件（释放 ${fmtBytes(res.reclaimed_bytes)}），同步清理本地 STRM ${res.strm_removed} 个`
        )
      }
      if (res.errors?.length) {
        toast.error(res.errors.slice(0, 2).join("；"))
      }
      setSelected((prev) => {
        const next = { ...prev }
        for (const it of itemsToDelete) delete next[itemKey(it)]
        return next
      })
      await load(page, scope, query, pageSize)
    } catch (e: any) {
      toast.error(e?.message || "清理重复文件失败")
    } finally {
      setDeleting(false)
    }
  }

  const executeBulkRecommended = async (limit: number) => {
    if (deleting || !data?.filtered_groups) return
    const scopeLabel = scope === "same_dir" ? "仅同目录重复" : scope === "cross_dir" ? "仅跨目录重复" : "全部重复"
    const confirmed = window.confirm(
      `确认按当前筛选（${scopeLabel}${query ? ` · 关键词「${query}」` : ""}）批量清理最多 ${limit} 个推荐多余文件吗？\n\n每组会自动保留 1 份「推荐保留」文件，其余移入光鸭回收站（可恢复）并同步删除本地 STRM。`
    )
    if (!confirmed) return
    setDeleting(true)
    try {
      const res = await api<DeleteResult>("/api/cleanup/duplicates/clean-recommended", {
        method: "POST",
        timeoutMs: 180000,
        body: JSON.stringify({ scope, q: query, limit }),
      })
      if (res.deleted > 0) {
        toast.success(
          `批量清理完成：移入回收站 ${res.deleted} 个文件（释放 ${fmtBytes(res.reclaimed_bytes)}），删除本地 STRM ${res.strm_removed} 个`
        )
      } else {
        toast.info("当前筛选范围内没有可清理的推荐多余文件")
      }
      if (res.errors?.length) {
        toast.error(res.errors.slice(0, 2).join("；"))
      }
      setSelected({})
      await load(1, scope, query, pageSize)
    } catch (e: any) {
      toast.error(e?.message || "批量清理失败")
    } finally {
      setDeleting(false)
    }
  }

  const summary = data?.summary
  const indexLabel = summary?.indexed_files == null
    ? "本地 STRM 索引"
    : `本地 STRM 索引 · ${summary.indexed_files.toLocaleString("zh-CN")} 条带指纹记录`

  return (
    <div className="flex flex-col gap-4">
      <section className="flex flex-wrap items-center gap-x-6 gap-y-2.5 rounded-2xl border border-border/80 bg-card/80 px-4 py-3 text-xs">
        <div className="flex items-center gap-2.5 min-w-[120px]">
          <Copy className="size-4 text-amber-600 dark:text-amber-400 shrink-0" />
          <div>
            <div className="flex items-baseline gap-2">
              <span className="text-muted-foreground">重复资源组</span>
              <span className="font-mono text-base font-bold tabular-nums">
                {summary ? summary.total_groups.toLocaleString("zh-CN") : "—"}
              </span>
            </div>
            <div className="text-[11px] text-muted-foreground">按完全相同 SHA-1 + 文件大小识别</div>
          </div>
        </div>
        <span className="hidden md:inline h-5 w-px bg-border" />
        <div className="flex items-center gap-2.5 min-w-[120px]">
          <FolderTree className="size-4 text-sky-600 dark:text-sky-400 shrink-0" />
          <div>
            <div className="flex items-baseline gap-2">
              <span className="text-muted-foreground">多余重复文件</span>
              <span className="font-mono text-base font-bold tabular-nums">
                {summary ? summary.total_extra_files.toLocaleString("zh-CN") : "—"}
              </span>
            </div>
            <div className="text-[11px] text-muted-foreground">
              {summary ? `同目录 ${summary.same_dir_groups} 组 · 跨目录 ${summary.cross_dir_groups} 组` : "统计中"}
            </div>
          </div>
        </div>
        <span className="hidden md:inline h-5 w-px bg-border" />
        <div className="flex items-center gap-2.5 min-w-[140px]">
          <HardDrive className="size-4 text-emerald-600 dark:text-emerald-400 shrink-0" />
          <div>
            <div className="flex items-baseline gap-2">
              <span className="text-muted-foreground">可释放空间</span>
              <span className="font-mono text-base font-bold tabular-nums text-emerald-600 dark:text-emerald-400">
                {summary ? fmtBytes(summary.reclaimable_bytes) : "—"}
              </span>
            </div>
            <div className="text-[11px] text-muted-foreground">每组保留 1 份，其余移入回收站</div>
          </div>
        </div>
        <div className="ml-auto flex flex-wrap items-center gap-2">
          <span role="status" className="text-xs text-muted-foreground tabular-nums">
            {loading ? "正在核对本地 STRM 指纹…" : error ? "检测失败" : checkedAt && `${checkedAt} 检测完成 · ${indexLabel}`}
          </span>
          <Button type="button" variant="outline" size="sm" disabled={loading || deleting} onClick={() => void load(page, scope, query, pageSize, true)}>
            <RefreshCw className={loading ? "animate-spin" : ""} /> {loading ? "检测中…" : "重新检测"}
          </Button>
        </div>
      </section>

      <Card className="min-w-0">
        <div className="flex flex-wrap items-center justify-between gap-3">
          <form
            className="flex flex-wrap items-center gap-2 flex-1 min-w-[240px]"
            onSubmit={(e) => {
              e.preventDefault()
              setQuery(queryInput)
            }}
          >
            <Input
              className="max-w-xs"
              placeholder="搜索文件名、目录路径或 SHA-1…"
              value={queryInput}
              onChange={(e) => setQueryInput(e.target.value)}
            />
            <Button type="submit" size="sm" variant="outline" disabled={loading}>
              <Search /> 筛选
            </Button>
            {query && (
              <Button
                type="button"
                size="sm"
                variant="ghost"
                onClick={() => {
                  setQueryInput("")
                  setQuery("")
                }}
              >
                清除
              </Button>
            )}
          </form>

          <div className="inline-flex rounded-lg border border-border bg-background/70 p-0.5 text-xs">
            {(
              [
                ["all", "全部重复"],
                ["same_dir", "仅同目录"],
                ["cross_dir", "仅跨目录"],
              ] as const
            ).map(([val, label]) => (
              <button
                key={val}
                type="button"
                onClick={() => setScope(val)}
                className={`rounded-md px-2.5 py-1 font-medium transition-colors ${
                  scope === val
                    ? "bg-primary/15 text-primary"
                    : "text-muted-foreground hover:text-foreground"
                }`}
              >
                {label}
              </button>
            ))}
          </div>
        </div>

        <div className="flex flex-wrap items-center justify-between gap-2 border-t border-border pt-3 text-xs">
          <div className="flex flex-wrap items-center gap-2">
            <label className="inline-flex items-center gap-1.5 text-muted-foreground">
              每页
              <select
                value={pageSize}
                disabled={loading || deleting}
                onChange={(e) => setPageSize(Number(e.target.value))}
                className="h-8 rounded-md border border-input bg-background px-2 text-xs text-foreground"
              >
                <option value={20}>20 组</option>
                <option value={50}>50 组</option>
                <option value={100}>100 组</option>
                <option value={200}>200 组</option>
              </select>
            </label>
            <Button
              type="button"
              size="sm"
              variant="outline"
              disabled={loading || deleting || !data?.groups.length}
              onClick={selectPageExtras}
            >
              <CheckSquare /> 按推荐勾选本页多余项
            </Button>
            {selectedList.length > 0 && (
              <Button
                type="button"
                size="sm"
                variant="ghost"
                disabled={deleting}
                onClick={() => setSelected({})}
              >
                清空已选 ({selectedList.length})
              </Button>
            )}
          </div>
          <div className="flex flex-wrap items-center gap-2">
            <Button
              type="button"
              size="sm"
              variant="outline"
              className="border-destructive/40 text-destructive hover:bg-destructive/10"
              disabled={loading || deleting || !!error || !data?.filtered_groups}
              onClick={() => void executeBulkRecommended(500)}
            >
              <Trash2 /> 按推荐一键清理（最多 500 项）
            </Button>
            <Button
              type="button"
              size="sm"
              variant="destructive"
              disabled={!selectedList.length || deleting || loading || !!error}
              onClick={() => void executeDelete(selectedList)}
            >
              <Trash2 />
              {deleting
                ? "正在移入回收站…"
                : selectedList.length
                  ? `移入回收站并删 STRM（${selectedList.length} 项 · ${fmtBytes(selectedBytes)}）`
                  : "移入回收站并删 STRM"}
            </Button>
          </div>
        </div>

        {error && <p role="alert" className="text-xs text-destructive">{error}</p>}

        {data && (
          <p className="text-xs text-muted-foreground tabular-nums">
            共 {data.filtered_groups.toLocaleString("zh-CN")} 组符合条件 · 第 {data.page} / {data.pages} 页（按可释放空间从大到小排序）
          </p>
        )}

        <div className="flex flex-col gap-3">
          {error ? null : loading && !data ? (
            <div className="py-10 text-center text-xs text-muted-foreground">正在扫描已入库资源指纹…</div>
          ) : data && data.groups.length === 0 ? (
            <div className="rounded-lg border border-dashed border-border py-10 text-center text-xs text-muted-foreground">
              <ShieldCheck className="mx-auto mb-2 size-6 text-emerald-500" />
              {summary?.indexed_files === 0 ? "暂无带指纹的已入库记录，请先同步 STRM" : "未检测到符合条件的重复入库资源"}
            </div>
          ) : (
            data?.groups.map((group) => {
              const checkedInGroup = group.items.filter((it) => Boolean(selected[itemKey(it)])).length
              return (
                <div
                  key={group.key}
                  className="rounded-xl border border-border/80 bg-background/50 overflow-hidden"
                >
                  <div className="flex flex-wrap items-center justify-between gap-2 border-b border-border/70 bg-secondary/40 px-3 py-2 text-xs">
                    <div className="flex flex-wrap items-center gap-2 min-w-0">
                      <CloudSourceBadge hashType={group.hash_type} />
                      <Badge variant={group.same_dir ? "warning" : "outline"}>
                        {group.same_dir ? "同目录重复" : "跨目录重复"}
                      </Badge>
                      <span className="font-mono text-[11px] text-muted-foreground select-all break-all">
                        {group.sha1}
                      </span>
                    </div>
                    <div className="flex items-center gap-2 shrink-0 tabular-nums">
                      <span className="font-mono text-foreground">{fmtBytes(group.size)}</span>
                      <span className="text-muted-foreground">
                        · 共 {group.items.length} 份 · 可释放{" "}
                        <span className="font-mono font-medium text-emerald-600 dark:text-emerald-400">
                          {fmtBytes(group.reclaimable_bytes)}
                        </span>
                      </span>
                    </div>
                  </div>
                  <div className="divide-y divide-border/60">
                    {group.items.map((item) => {
                      const k = itemKey(item)
                      const isChecked = Boolean(selected[k])
                      const wouldDeleteLast = !isChecked && checkedInGroup + 1 >= group.items.length
                      return (
                        <div
                          key={k}
                          className={`flex flex-wrap items-center justify-between gap-2 px-3 py-2 text-xs transition-colors ${
                            isChecked ? "bg-destructive/5" : "hover:bg-accent/40"
                          }`}
                        >
                          <label className="flex items-start gap-2.5 min-w-0 flex-1 cursor-pointer">
                            <input
                              type="checkbox"
                              className="mt-0.5 accent-destructive"
                              checked={isChecked}
                              disabled={deleting || wouldDeleteLast}
                              onChange={() => toggleItem(group, item)}
                            />
                            <div className="min-w-0 flex-1">
                              <div className="flex flex-wrap items-center gap-1.5">
                                <span className="font-medium text-foreground break-all">{item.name}</span>
                                {item.recommended_keep && (
                                  <span className="inline-flex shrink-0 rounded-md border border-emerald-500/30 bg-emerald-500/10 px-1.5 py-0.5 text-[10px] font-medium text-emerald-700 dark:border-emerald-400/30 dark:bg-emerald-400/10 dark:text-emerald-300">
                                    推荐保留
                                  </span>
                                )}
                                {item.has_strm && (
                                  <span className="inline-flex shrink-0 rounded-md border border-border bg-secondary/60 px-1.5 py-0.5 text-[10px] text-muted-foreground">
                                    已生成 STRM
                                  </span>
                                )}
                              </div>
                              <div className="mt-0.5 text-[11px] text-muted-foreground break-all">
                                {item.dir}
                                {item.mtime && <span className="ml-2 font-mono">{item.mtime.replace("T", " ").replace("Z", "")}</span>}
                              </div>
                            </div>
                          </label>
                          <Button
                            type="button"
                            size="sm"
                            variant="ghost"
                            className="shrink-0 text-muted-foreground hover:text-destructive"
                            disabled={deleting || group.items.length <= 1}
                            onClick={() => void executeDelete([item])}
                          >
                            <Trash2 className="size-3.5" /> 移入回收站
                          </Button>
                        </div>
                      )
                    })}
                  </div>
                </div>
              )
            })
          )}
        </div>

        {data && data.pages > 1 && (
          <nav className="flex flex-wrap justify-end gap-2 pt-1">
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={loading || page <= 1}
              onClick={() => void load(page - 1, scope, query)}
            >
              上一页
            </Button>
            <Button
              type="button"
              variant="outline"
              size="sm"
              disabled={loading || page >= data.pages}
              onClick={() => void load(page + 1, scope, query)}
            >
              下一页
            </Button>
          </nav>
        )}
      </Card>
    </div>
  )
}
