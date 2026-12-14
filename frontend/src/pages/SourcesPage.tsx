import * as React from "react"
import { RefreshCw, Save, Plus, Check } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api } from "@/lib/api"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Badge } from "@/components/ui/badge"

export function SourcesPage({ state, onRefresh }: { state: any; onRefresh: () => Promise<unknown> }) {
  const [sources, setSources] = React.useState<any[]>([])
  const [selected, setSelected] = React.useState<Set<string>>(new Set())
  const [editing, setEditing] = React.useState(false)
  const [shareLimit, setShareLimit] = React.useState(String(state?.share_size_limit_gb ?? 200))
  const [dailyLimit, setDailyLimit] = React.useState(String(state?.daily_transfer_quota?.limit_gb ?? 1000))
  const [dirtyShare, setDirtyShare] = React.useState(false)
  const [dirtyDaily, setDirtyDaily] = React.useState(false)
  const [manualText, setManualText] = React.useState("")
  const [manualSubmitting, setManualSubmitting] = React.useState(false)
  const [loading, setLoading] = React.useState(false)

  React.useEffect(() => {
    if (!dirtyShare && state?.share_size_limit_gb !== undefined) {
      setShareLimit(String(state.share_size_limit_gb))
    }
    if (!dirtyDaily && state?.daily_transfer_quota?.limit_gb !== undefined) {
      setDailyLimit(String(state.daily_transfer_quota.limit_gb))
    }
  }, [state, dirtyShare, dirtyDaily])

  const loadSources = React.useCallback(async () => {
    try {
      const res = await api<any[] | { items?: any[]; sources?: any[] }>("/api/sources")
      const list = Array.isArray(res) ? res : res.items || res.sources || []
      setSources(list)
      setSelected(new Set(list.filter((s) => Boolean(s.enabled)).map((s) => String(s.id))))
    } catch {
      // ignore
    }
  }, [])

  React.useEffect(() => {
    loadSources()
  }, [loadSources])

  const refreshChats = async () => {
    setLoading(true)
    try {
      await api("/api/sources/refresh", { method: "POST" })
      const res = await api<any[] | { items?: any[]; sources?: any[] }>("/api/sources")
      const list = Array.isArray(res) ? res : res.items || res.sources || []
      setSources(list)
      setSelected(new Set(list.filter((s) => Boolean(s.enabled)).map((s) => String(s.id))))
      setEditing(true)
      toast.success(`已获取 ${list.length} 个会话`)
    } catch (e: any) {
      toast.error(e.message || "获取聊天列表失败")
    } finally {
      setLoading(false)
    }
  }

  const saveSources = async () => {
    try {
      const payload = sources.map((s) => ({
        id: Number(s.id),
        enabled: selected.has(String(s.id)),
        target:
          s.target_id !== null && s.target_id !== undefined
            ? { id: String(s.target_id), name: String(s.target_name || "/") }
            : null,
      }))
      await api("/api/sources/save", {
        method: "POST",
        body: JSON.stringify({ sources: payload }),
      })
      setEditing(false)
      toast.success("已保存监听来源")
      loadSources()
    } catch (e: any) {
      toast.error(e.message)
    }
  }

  const submitManual = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!manualText.trim() || manualSubmitting) return
    setManualSubmitting(true)
    try {
      const res = await api<{ created: boolean; job_id: number; status: string }>("/api/jobs/manual", {
        method: "POST",
        body: JSON.stringify({ text: manualText.trim() }),
      })
      setManualText("")
      if (res.created) {
        toast.success(`已加入转存队列（任务 #${res.job_id}）`)
      } else {
        toast.info(`手动添加与原任务 #${res.job_id}（${res.status}）重复，已跳过`)
      }
      onRefresh()
    } catch (err: any) {
      toast.error(err.message)
    } finally {
      setManualSubmitting(false)
    }
  }

  return (
    <div className="flex flex-col gap-5">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">监听来源与转存限制</h1>
        <p className="text-[13px] text-muted-foreground mt-0.5">
          配置单包大小上限、每日额度、Telegram 监听频道与手动分享提交。
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-3.5">
        <Card>
          <CardHeader>
            <div>
              <CardTitle>转存大小与每日额度</CardTitle>
              <CardDescription>Telegram 监听与手动添加共用此限制，保存后立即生效</CardDescription>
            </div>
          </CardHeader>
          <div className="flex flex-col gap-3">
            <div className="flex items-end gap-2">
              <div className="flex-1 flex flex-col gap-1.5">
                <label className="text-xs font-medium">单包大小上限（GB）</label>
                <Input
                  type="number"
                  min={1}
                  value={shareLimit}
                  onChange={(e) => {
                    setShareLimit(e.target.value)
                    setDirtyShare(true)
                  }}
                />
              </div>
              <Button
                variant="outline"
                onClick={async () => {
                  try {
                    await api("/api/shares/limit", {
                      method: "POST",
                      body: JSON.stringify({ gb: Number(shareLimit) }),
                    })
                    setDirtyShare(false)
                    toast.success("已保存单包大小上限")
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
                <label className="text-xs font-medium">每日转存上限（GB）</label>
                <Input
                  type="number"
                  min={1}
                  value={dailyLimit}
                  onChange={(e) => {
                    setDailyLimit(e.target.value)
                    setDirtyDaily(true)
                  }}
                />
              </div>
              <Button
                variant="outline"
                onClick={async () => {
                  try {
                    await api("/api/shares/daily-limit", {
                      method: "POST",
                      body: JSON.stringify({ gb: Number(dailyLimit) }),
                    })
                    setDirtyDaily(false)
                    toast.success("已保存每日转存上限")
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

        <Card>
          <CardHeader>
            <div>
              <CardTitle>手动添加光鸭分享</CardTitle>
              <CardDescription>
                默认保存到 <span className="font-mono">{state?.target?.name || "/"}</span>
              </CardDescription>
            </div>
          </CardHeader>
          <form onSubmit={submitManual} className="flex flex-col gap-3">
            <Input
              value={manualText}
              onChange={(e) => setManualText(e.target.value)}
              placeholder="https://www.guangyapan.com/s/…（可附提取码）"
              required
            />
            <div className="flex justify-end">
              <Button type="submit" disabled={manualSubmitting}>
                <Plus /> 加入转存队列
              </Button>
            </div>
          </form>
        </Card>
      </div>

      <Card>
        <CardHeader>
          <div>
            <CardTitle>监听频道 / 群组</CardTitle>
            <CardDescription>
              {editing ? "勾选需要监听的频道或群，完成后点击保存" : "当前仅显示已启用的监听来源"}
            </CardDescription>
          </div>
          <div className="flex items-center gap-2">
            {!editing ? (
              <Button variant="outline" size="sm" onClick={() => setEditing(true)}>
                编辑监听
              </Button>
            ) : (
              <>
                <Button variant="outline" size="sm" onClick={refreshChats} disabled={loading}>
                  <RefreshCw className={loading ? "animate-spin" : ""} /> 获取聊天列表
                </Button>
                <Button variant="ghost" size="sm" onClick={() => setEditing(false)}>
                  取消
                </Button>
                <Button size="sm" onClick={saveSources}>
                  <Check /> 保存监听
                </Button>
              </>
            )}
          </div>
        </CardHeader>

        <div className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-3 gap-2">
          {(editing ? sources : sources.filter((s) => s.enabled)).length === 0 ? (
            <div className="col-span-full py-8 text-center text-xs text-muted-foreground">
              暂无已保存的监听来源。请先登录 Telegram 并点击「编辑监听 → 获取聊天列表」。
            </div>
          ) : (
            (editing ? sources : sources.filter((s) => s.enabled)).map((s) => {
              const idStr = String(s.id)
              const checked = selected.has(idStr)
              return (
                <button
                  key={idStr}
                  type="button"
                  disabled={!editing}
                  onClick={() => {
                    if (!editing) return
                    const next = new Set(selected)
                    if (next.has(idStr)) next.delete(idStr)
                    else next.add(idStr)
                    setSelected(next)
                  }}
                  className="flex items-center justify-between gap-2 rounded-lg border border-border px-3 py-2.5 text-left text-[13px] hover:bg-accent/50 disabled:cursor-default cursor-pointer"
                >
                  <div className="min-w-0">
                    <div className="font-medium truncate">{s.title || s.name || idStr}</div>
                    <div className="text-xs text-muted-foreground font-mono truncate">
                      {s.target_name ? `目录：${s.target_name}` : idStr}
                    </div>
                  </div>
                  <Badge variant={checked ? "success" : "outline"}>{checked ? "监听中" : "未选"}</Badge>
                </button>
              )
            })
          )}
        </div>
      </Card>
    </div>
  )
}
