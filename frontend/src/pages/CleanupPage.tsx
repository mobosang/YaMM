import * as React from "react"
import { Trash2, Save, History, Copy } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api } from "@/lib/api"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"
import { Badge } from "@/components/ui/badge"
import { Sheet } from "@/components/ui/sheet"
import { ArchiveDedup } from "@/components/ArchiveDedup"

export function CleanupPage({ state, onRefresh }: { state: any; onRefresh: () => Promise<unknown> }) {
  const [tab, setTab] = React.useState<"auto" | "dedup">("auto")
  const [delay, setDelay] = React.useState(String(state?.cleanup_minutes ?? 60))
  const [intervalSec, setIntervalSec] = React.useState(String(state?.cleanup_interval_seconds ?? 30))
  const [dirtyDelay, setDirtyDelay] = React.useState(false)
  const [dirtyInterval, setDirtyInterval] = React.useState(false)
  const [history, setHistory] = React.useState<any[]>([])
  const [selectedCandidates, setSelectedCandidates] = React.useState<Record<number, string>>({})
  const [busyHistoryJobs, setBusyHistoryJobs] = React.useState<Record<number, string>>({})
  const [showHistory, setShowHistory] = React.useState(false)
  const historyOpSeqRef = React.useRef<Record<number, number>>({})
  const historyListSeqRef = React.useRef(0)
  const mountedRef = React.useRef(true)

  React.useEffect(() => {
    mountedRef.current = true
    return () => {
      mountedRef.current = false
    }
  }, [])

  // Clear directory preview state with stale-response guard
  const [targets, setTargets] = React.useState<{ id: string; name: string }[]>([])
  const [selectedTarget, setSelectedTarget] = React.useState("")
  const [clearSheetOpen, setClearSheetOpen] = React.useState(false)
  const [clearPreview, setClearPreview] = React.useState<any>(null)
  const [previewing, setPreviewing] = React.useState(false)
  const previewSeqRef = React.useRef(0)

  React.useEffect(() => {
    if (!dirtyDelay && state?.cleanup_minutes !== undefined) setDelay(String(state.cleanup_minutes))
    if (!dirtyInterval && state?.cleanup_interval_seconds !== undefined)
      setIntervalSec(String(state.cleanup_interval_seconds))
  }, [state, dirtyDelay, dirtyInterval])

  const enabled = Boolean(state?.auto_cleanup)
  const progress = state?.cleanup_progress || {}
  const dirClear = state?.directory_clear

  const toggleCleanup = async (next: boolean) => {
    if (next) {
      if (!window.confirm("启用自动清理后，将立即开始处理已到期的清理任务（移入回收站）。确认启用吗？")) {
        return
      }
    }
    try {
      await api("/api/cleanup/settings", {
        method: "POST",
        body: JSON.stringify({ enabled: next }),
      })
      toast.success(next ? "已启用自动清理" : "已暂停自动清理")
      onRefresh()
    } catch (e: any) {
      toast.error(e.message)
    }
  }

  const loadHistory = async () => {
    const seq = ++historyListSeqRef.current
    try {
      const res = await api<any>("/api/cleanup/history?page=1", { timeoutMs: 55000 })
      if (!mountedRef.current || seq !== historyListSeqRef.current) return
      const rows = res.items || []
      setHistory(rows)
      setSelectedCandidates((previous) => {
        const next: Record<number, string> = {}
        for (const row of rows) {
          const jid = row.job_id || row.id
          const candidates: { id: string | number }[] = Array.isArray(row.candidates) ? row.candidates : []
          const selected = previous[jid]
          if (selected !== undefined) {
            next[jid] = candidates.some((candidate) => String(candidate.id) === selected) ? selected : ""
          } else if (candidates.length === 1) {
            next[jid] = String(candidates[0].id)
          }
        }
        return next
      })
      setShowHistory(true)
    } catch (e: any) {
      if (mountedRef.current && seq === historyListSeqRef.current) {
        toast.error(e.message)
      }
    }
  }

  const openClearSheet = async () => {
    previewSeqRef.current++
    setClearPreview(null)
    setPreviewing(false)
    try {
      const list = await api<{ id: string; name: string }[]>("/api/clear/targets")
      setTargets(list || [])
      const defaultId =
        list.find((t) => t.id === state?.target?.id)?.id || list[0]?.id || state?.target?.id || ""
      setSelectedTarget(defaultId)
      setClearSheetOpen(true)
    } catch (e: any) {
      toast.error(e.message || "加载可清空目录失败")
    }
  }

  const handleClearSheetOpenChange = (open: boolean) => {
    if (!open) {
      previewSeqRef.current++
      setClearPreview(null)
      setPreviewing(false)
    }
    setClearSheetOpen(open)
  }

  const runClearPreview = async () => {
    if (!selectedTarget) {
      toast.error("请先选择要清空的转存目录")
      return
    }
    const targetAtStart = selectedTarget
    const seq = ++previewSeqRef.current
    setClearPreview(null)
    setPreviewing(true)
    try {
      const preview = await api<any>("/api/clear/preview", {
        method: "POST",
        body: JSON.stringify({ id: targetAtStart }),
        timeoutMs: 55000,
      })
      if (seq === previewSeqRef.current && targetAtStart === selectedTarget) {
        setClearPreview({ ...preview, targetId: targetAtStart })
      }
    } catch (e: any) {
      if (seq === previewSeqRef.current) {
        toast.error(e.message)
      }
    } finally {
      if (seq === previewSeqRef.current) {
        setPreviewing(false)
      }
    }
  }

  const confirmClear = async () => {
    if (!clearPreview?.id || clearPreview.targetId !== selectedTarget) {
      toast.error("目录已切换，请重新预览后再确认清空")
      return
    }
    try {
      await api(`/api/clear/${encodeURIComponent(clearPreview.id)}/confirm`, { method: "POST" })
      toast.success("已提交目录清空任务")
      handleClearSheetOpenChange(false)
      onRefresh()
    } catch (e: any) {
      toast.error(e.message)
    }
  }

  return (
    <div className="flex flex-col gap-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">淘汰清理</h1>
          <p className="text-[13px] text-muted-foreground mt-0.5">
            {tab === "auto"
              ? "达到等待时间后自动将转存源移入回收站。存在文件新增、修改或移动时会自动停止清理。"
              : "按完全相同 SHA-1 + 文件大小检测已入库重复资源，保留 1 份后将其余移入光鸭回收站并清理本地 STRM。"}
          </p>
        </div>
        <div className="flex flex-wrap items-center gap-2.5">
          <div role="tablist" aria-label="淘汰清理功能切换" className="inline-flex rounded-xl border border-border bg-card/80 p-1 text-xs">
            <button
              type="button"
              role="tab"
              aria-selected={tab === "auto"}
              onClick={() => setTab("auto")}
              className={`inline-flex items-center gap-1.5 rounded-lg px-3 py-1.5 font-medium transition-colors ${
                tab === "auto"
                  ? "bg-primary/15 text-primary shadow-xs"
                  : "text-muted-foreground hover:text-foreground"
              }`}
            >
              <Trash2 className="size-3.5" /> 自动清理与目录清空
            </button>
            <button
              type="button"
              role="tab"
              aria-selected={tab === "dedup"}
              onClick={() => setTab("dedup")}
              className={`inline-flex items-center gap-1.5 rounded-lg px-3 py-1.5 font-medium transition-colors ${
                tab === "dedup"
                  ? "bg-primary/15 text-primary shadow-xs"
                  : "text-muted-foreground hover:text-foreground"
              }`}
            >
              <Copy className="size-3.5" /> 已入库去重
            </button>
          </div>
          {tab === "auto" && (
            <div className="flex items-center gap-3 rounded-lg border border-border bg-card px-3 py-2">
              <span className="text-xs font-medium">自动清理开关</span>
              <Switch checked={enabled} onCheckedChange={toggleCleanup} />
              <Badge variant={enabled ? "success" : "outline"} dot>
                {enabled ? "已启用" : "已关闭"}
              </Badge>
            </div>
          )}
        </div>
      </div>

      {tab === "dedup" ? (
        <ArchiveDedup />
      ) : (
        <>

      {dirClear && (dirClear.error || dirClear.state === "failed" || dirClear.state === "uncertain") && (
        <div className="rounded-lg border border-red-500/35 bg-red-500/10 px-3.5 py-2.5 text-xs text-red-500">
          最近一次清空目录（{dirClear.parent_name || dirClear.id}）状态：{dirClear.state}
          {dirClear.error ? ` — ${dirClear.error}` : ""}
        </div>
      )}

      <div className="grid grid-cols-1 md:grid-cols-3 gap-3.5">
        <Card>
          <span className="text-xs text-muted-foreground">上一个已清理</span>
          <div className="text-sm font-medium truncate">
            {progress.last?.resource_name || progress.last?.share_id || "暂无清理完成记录"}
          </div>
        </Card>
        <Card>
          <span className="text-xs text-muted-foreground">当前正在清理</span>
          <div className="text-sm font-medium truncate">
            {progress.current?.resource_name || progress.current?.share_id || "当前没有正在处理的清理任务"}
          </div>
        </Card>
        <Card>
          <span className="text-xs text-muted-foreground">下一个待清理</span>
          <div className="text-sm font-medium truncate">
            {progress.next?.resource_name || progress.next?.share_id || "暂无待清理资源"}
          </div>
        </Card>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-12 gap-4">
        <Card className="lg:col-span-5">
          <CardHeader>
            <div>
              <CardTitle>删除时机配置</CardTitle>
              <CardDescription>仅影响尚未提交删除的任务，不突破云盘限速</CardDescription>
            </div>
            <Badge variant="warning" dot>修剪分支</Badge>
          </CardHeader>
          <div className="flex flex-col gap-3">
            <div className="flex items-end gap-2">
              <div className="flex-1 flex flex-col gap-1.5">
                <label className="text-xs font-medium">等待时间（5～600 分钟）</label>
                <Input
                  type="number"
                  min={5}
                  max={600}
                  value={delay}
                  onChange={(e) => {
                    setDelay(e.target.value)
                    setDirtyDelay(true)
                  }}
                />
              </div>
              <Button
                variant="outline"
                onClick={async () => {
                  try {
                    await api("/api/cleanup/delay", {
                      method: "POST",
                      body: JSON.stringify({ minutes: Number(delay) }),
                    })
                    setDirtyDelay(false)
                    toast.success("已保存等待时间")
                    onRefresh()
                  } catch (e: any) {
                    toast.error(e.message)
                  }
                }}
              >
                <Save /> 保存
              </Button>
            </div>

            <div className="flex items-end gap-2">
              <div className="flex-1 flex flex-col gap-1.5">
                <label className="text-xs font-medium">处理间隔（5～600 秒）</label>
                <Input
                  type="number"
                  min={5}
                  max={600}
                  value={intervalSec}
                  onChange={(e) => {
                    setIntervalSec(e.target.value)
                    setDirtyInterval(true)
                  }}
                />
              </div>
              <Button
                variant="outline"
                onClick={async () => {
                  try {
                    await api("/api/cleanup/interval", {
                      method: "POST",
                      body: JSON.stringify({ seconds: Number(intervalSec) }),
                    })
                    setDirtyInterval(false)
                    toast.success("已保存处理间隔")
                    onRefresh()
                  } catch (e: any) {
                    toast.error(e.message)
                  }
                }}
              >
                <Save /> 保存
              </Button>
            </div>
          </div>
        </Card>

        <Card className="lg:col-span-7">
          <CardHeader>
            <div>
              <CardTitle>手动操作与历史清理</CardTitle>
              <CardDescription>手动清空不受等待时间限制，需先预览清单再确认移入回收站</CardDescription>
            </div>
          </CardHeader>
          <div className="flex flex-wrap items-center gap-2.5 pt-2">
            <Button variant="outline" onClick={loadHistory}>
              <History /> 历史记录补清理
            </Button>
            <Button variant="destructive" onClick={openClearSheet}>
              <Trash2 /> 一键清空转存目录
            </Button>
          </div>
          {showHistory && (
            <div className="mt-2 rounded-lg border border-border divide-y divide-border max-h-72 overflow-y-auto">
              {history.length === 0 ? (
                <div className="py-6 text-center text-xs text-muted-foreground">暂无可加入清理的历史成功记录</div>
              ) : (
                history.map((h) => {
                  const jid = h.job_id || h.id
                  const cands: any[] = Array.isArray(h.candidates) ? h.candidates : []
                  const chosenId = selectedCandidates[jid] || ""
                  const chosen = cands.find((c) => String(c.id) === chosenId)
                  return (
                    <div key={jid} className="flex flex-col gap-2 px-3 py-2.5 text-xs">
                      <div className="flex items-start justify-between gap-2">
                        <div className="min-w-0">
                          <div className="font-medium truncate">
                            原任务 #{jid}：{h.resource_name || h.title || h.share_id}
                          </div>
                          {h.note && <div className="text-muted-foreground mt-0.5">{h.note}</div>}
                        </div>
                        <Button
                          size="sm"
                          variant="outline"
                          disabled={!chosen || Boolean(busyHistoryJobs[jid])}
                          onClick={async () => {
                            if (!chosen) return
                            const seq = (historyOpSeqRef.current[jid] || 0) + 1
                            historyOpSeqRef.current[jid] = seq
                            setBusyHistoryJobs((prev) => ({ ...prev, [jid]: "提交中…" }))
                            try {
                              await api(`/api/cleanup/history/${jid}`, {
                                method: "POST",
                                body: JSON.stringify({ file_id: String(chosen.id), name: String(chosen.name) }),
                                timeoutMs: 55000,
                              })
                              if (!mountedRef.current || historyOpSeqRef.current[jid] !== seq) return
                              toast.success(`已加入自动清理队列：${chosen.name}`)
                              loadHistory()
                            } catch (e: any) {
                              if (!mountedRef.current || historyOpSeqRef.current[jid] !== seq) return
                              if (String(e.message || "").includes("超时")) {
                                toast.info("请求超时，正在持续核对任务入队状态…")
                                setBusyHistoryJobs((prev) => ({ ...prev, [jid]: "核对中…" }))
                                let confirmed = false
                                for (let attempt = 0; attempt < 6; attempt++) {
                                  if (!mountedRef.current || historyOpSeqRef.current[jid] !== seq) return
                                  if (attempt > 0) {
                                    await new Promise((r) => window.setTimeout(r, 2000))
                                    if (!mountedRef.current || historyOpSeqRef.current[jid] !== seq) return
                                  }
                                  try {
                                    const st = await api<any>(`/api/cleanup/history/${jid}`)
                                    if (!mountedRef.current || historyOpSeqRef.current[jid] !== seq) return
                                    if (st?.cleanup_enabled && String(st.cleanup_folder) === String(chosen.id)) {
                                      toast.success(`已确认入队清理：${st.cleanup_name || chosen.name}`)
                                      loadHistory()
                                      confirmed = true
                                      break
                                    }
                                    if (st?.cleanup_enabled) {
                                      toast.info(`任务 #${jid} 已加入清理（目标：${st.cleanup_name || st.cleanup_folder}）`)
                                      loadHistory()
                                      confirmed = true
                                      break
                                    }
                                  } catch {
                                    // retry next tick
                                  }
                                }
                                if (!confirmed && mountedRef.current && historyOpSeqRef.current[jid] === seq) {
                                  toast.error("后台尚未确认入队，请稍后重试或刷新核对")
                                }
                              } else if (String(e.message || "").includes("已加入清理")) {
                                try {
                                  const st = await api<any>(`/api/cleanup/history/${jid}`)
                                  if (!mountedRef.current || historyOpSeqRef.current[jid] !== seq) return
                                  if (st?.cleanup_enabled && String(st.cleanup_folder) === String(chosen.id)) {
                                    toast.success(`已确认入队清理：${st.cleanup_name || chosen.name}`)
                                  } else if (st?.cleanup_enabled) {
                                    toast.info(`任务 #${jid} 已加入清理（目标：${st.cleanup_name || st.cleanup_folder}）`)
                                  } else {
                                    toast.error(e.message)
                                  }
                                } catch {
                                  if (!mountedRef.current || historyOpSeqRef.current[jid] !== seq) return
                                  toast.error(e.message)
                                }
                                if (mountedRef.current && historyOpSeqRef.current[jid] === seq) {
                                  loadHistory()
                                }
                              } else {
                                toast.error(e.message)
                              }
                            } finally {
                              if (mountedRef.current && historyOpSeqRef.current[jid] === seq) {
                                setBusyHistoryJobs((prev) => {
                                  const next = { ...prev }
                                  delete next[jid]
                                  return next
                                })
                              }
                            }
                          }}
                        >
                          {busyHistoryJobs[jid] || "加入清理"}
                        </Button>
                      </div>
                      {cands.length > 0 && (
                        <select
                          aria-label={`选择任务 #${jid} 的云盘目标`}
                          value={chosenId}
                          onChange={(e) =>
                            setSelectedCandidates((prev) => ({ ...prev, [jid]: e.target.value }))
                          }
                          className="h-7 rounded-md border border-border bg-background px-2 font-mono text-xs"
                        >
                          {(!chosen || cands.length > 1) && <option value="">请选择要清理的云盘文件/目录…</option>}
                          {cands.map((c) => (
                            <option key={c.id} value={String(c.id)}>
                              {c.folder ? "📁 " : "📄 "}
                              {c.name} ({c.id})
                            </option>
                          ))}
                        </select>
                      )}
                    </div>
                  )
                })
              )}
            </div>
          )}
        </Card>
      </div>

      <Sheet
        open={clearSheetOpen}
        onOpenChange={handleClearSheetOpenChange}
        title="清空转存目录"
        description="选择目标目录并预览待删除清单，确认后全部移入回收站"
        footer={
          <>
            <Button variant="outline" onClick={() => handleClearSheetOpenChange(false)}>
              取消
            </Button>
            {clearPreview && clearPreview.targetId === selectedTarget && (
              <Button variant="destructive" onClick={confirmClear}>
                确认清空（{clearPreview.count ?? 0} 项）
              </Button>
            )}
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <div className="flex flex-col gap-1.5">
            <label className="text-xs font-medium">选择已配置的转存目录</label>
            <select
              value={selectedTarget}
              onChange={(e) => {
                previewSeqRef.current++
                setSelectedTarget(e.target.value)
                setClearPreview(null)
                setPreviewing(false)
              }}
              className="h-8 rounded-md border border-border bg-background px-2.5 text-[13px]"
            >
              {targets.length === 0 ? (
                <option value="">暂无可清空目录</option>
              ) : (
                targets.map((t) => (
                  <option key={t.id} value={t.id}>
                    {t.name} ({t.id})
                  </option>
                ))
              )}
            </select>
          </div>
          <Button variant="outline" onClick={runClearPreview} disabled={!selectedTarget || previewing}>
            {previewing ? "正在预览…" : "预览目录内容"}
          </Button>

          {clearPreview && (
            <div className="rounded-lg border border-border p-3 text-xs flex flex-col gap-2">
              <div className="font-medium">
                目录「{clearPreview.name}」共 {clearPreview.count} 项（{clearPreview.folders} 个文件夹，{clearPreview.files} 个文件）
              </div>
              <div className="max-h-56 overflow-y-auto divide-y divide-border">
                {(clearPreview.items || []).map((it: any, i: number) => (
                  <div key={i} className="py-1.5 font-mono truncate">
                    {it.kind === 2 ? "📁 " : "📄 "}
                    {it.name}
                  </div>
                ))}
              </div>
            </div>
          )}
        </div>
      </Sheet>
        </>
      )}
    </div>
  )
}
