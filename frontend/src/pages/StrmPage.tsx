import * as React from "react"
import { Plus, FolderCog, Play, Eye, Trash2, RefreshCw, LoaderCircle } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api, fmtTime } from "@/lib/api"
import { useLiveStatus } from "@/lib/use-live-status"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Input, Textarea } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"
import { Badge } from "@/components/ui/badge"
import { Sheet } from "@/components/ui/sheet"

type PreviewPlan = { id: number; name?: string }
type PreviewItem = { output: string; path: string }
type Preview = { plan: PreviewPlan } & (
  | { status: "loading" }
  | { status: "ready"; items: PreviewItem[] }
  | { status: "error"; message: string }
)

export function StrmPage() {
  const [data, setData] = React.useState<any>({ plans: [], stats: {}, mounts: [], effective_mounts: [], items: [] })
  const [loaded, setLoaded] = React.useState(false)
  const [mountsOpen, setMountsOpen] = React.useState(false)
  const [mountsText, setMountsText] = React.useState("")
  const [planOpen, setPlanOpen] = React.useState(false)
  const [editingPlanId, setEditingPlanId] = React.useState<number | null>(null)
  const [preview, setPreview] = React.useState<Preview | null>(null)
  const progress = useLiveStatus<{ plan_id: number | null; resource: string }>("/api/strm/live")
  const editSeqRef = React.useRef(0)
  const previewRequestRef = React.useRef<{ planId: number; controller: AbortController } | null>(null)

  const [planForm, setPlanForm] = React.useState({
    name: "",
    profile_id: 1,
    source: "",
    mount: "",
    output: "",
    mode: "manual" as "manual" | "poll" | "push",
    poll_minutes: 30,
    push_delay: 30,
    push_token: "",
    probe: false,
    probe_mib: 5,
    emby_notify: false,
    notify_target: "emby" as "emby" | "novaemby",
    emby_url: "",
    emby_token: "",
    emby_root: "",
    nova_series_index: "",
    emby_delay: 10,
  })

  const load = React.useCallback(async () => {
    try {
      const res = await api<any>("/api/strm")
      setData(res)
      if (Array.isArray(res.mounts)) {
        setMountsText(res.mounts.join("\n"))
      }
      setLoaded(true)
    } catch (e: any) {
      toast.error(e.message || "加载 STRM 数据失败")
    }
  }, [])

  const cancelPreviewRequest = React.useCallback(() => {
    const request = previewRequestRef.current
    previewRequestRef.current = null
    request?.controller.abort()
  }, [])

  React.useEffect(() => {
    load()
    return cancelPreviewRequest
  }, [load, cancelPreviewRequest])

  const loadPreview = async (plan: PreviewPlan) => {
    if (previewRequestRef.current?.planId === plan.id) return
    cancelPreviewRequest()
    const request = { planId: plan.id, controller: new AbortController() }
    previewRequestRef.current = request
    setPreview({ plan, status: "loading" })
    try {
      const res = await api<{ items: PreviewItem[] }>(`/api/strm/preview?plan_id=${encodeURIComponent(plan.id)}`, {
        method: "POST",
        signal: request.controller.signal,
        timeoutMs: 60000,
      })
      if (previewRequestRef.current === request) {
        setPreview({ plan, status: "ready", items: res.items || [] })
      }
    } catch (e) {
      if (previewRequestRef.current === request) {
        setPreview({ plan, status: "error", message: e instanceof Error ? e.message : "读取 STRM 预览失败" })
      }
    } finally {
      if (previewRequestRef.current === request) previewRequestRef.current = null
    }
  }

  const closePreview = () => {
    cancelPreviewRequest()
    setPreview(null)
  }

  const openNewPlan = () => {
    editSeqRef.current++
    setEditingPlanId(null)
    setPlanForm({
      name: "",
      profile_id: data.profiles?.[0]?.id || 1,
      source: "",
      mount: "",
      output: "",
      mode: "manual",
      poll_minutes: 30,
      push_delay: 30,
      push_token: "",
      probe: false,
      probe_mib: 5,
      emby_notify: false,
      notify_target: "emby",
      emby_url: "",
      emby_token: "",
      emby_root: "",
      nova_series_index: "",
      emby_delay: 10,
    })
    setPlanOpen(true)
  }

  const openEditPlan = async (p: any) => {
    const seq = ++editSeqRef.current
    try {
      const detail = await api<any>(`/api/strm?plan_id=${encodeURIComponent(p.id)}`)
      if (seq !== editSeqRef.current) return
      const s = detail.settings || p
      setEditingPlanId(Number(p.id))
      setPlanForm({
        name: s.name || "",
        profile_id: Number(s.profile_id || data.profiles?.[0]?.id || 1),
        source: s.source || "",
        mount: s.mount || "",
        output: s.output || "",
        mode: s.mode || "manual",
        poll_minutes: Number(s.poll_minutes ?? 30),
        push_delay: Number(s.push_delay ?? 30),
        push_token: "",
        probe: Boolean(s.probe),
        probe_mib: Number(s.probe_mib ?? 5),
        emby_notify: Boolean(s.emby_notify),
        notify_target: s.notify_target || "emby",
        emby_url: s.emby_url || "",
        emby_token: "",
        emby_root: s.emby_root || "",
        nova_series_index: s.nova_series_index || "",
        emby_delay: Number(s.emby_delay ?? 10),
      })
      setPlanOpen(true)
    } catch (e: any) {
      if (seq === editSeqRef.current) {
        toast.error(e.message || "加载方案详情失败")
      }
    }
  }

  const savePlan = async () => {
    try {
      const qs = editingPlanId ? `?plan_id=${editingPlanId}` : ""
      await api(`/api/strm/settings${qs}`, {
        method: "POST",
        body: JSON.stringify({
          ...planForm,
          profile_id: Number(planForm.profile_id),
          poll_minutes: Number(planForm.poll_minutes),
          push_delay: Number(planForm.push_delay),
          probe_mib: Number(planForm.probe_mib),
          emby_delay: Number(planForm.emby_delay),
        }),
      })
      toast.success("STRM 方案已保存")
      setPlanOpen(false)
      load()
    } catch (e: any) {
      toast.error(e.message)
    }
  }

  const saveMounts = async () => {
    if (!loaded) {
      toast.error("挂载目录尚未加载完成，请稍后再试")
      return
    }
    try {
      await api("/api/strm/mounts", {
        method: "POST",
        body: JSON.stringify({
          mounts: mountsText
            .split(/\r?\n/)
            .map((s) => s.trim())
            .filter(Boolean),
        }),
      })
      toast.success("挂载目录已保存")
      setMountsOpen(false)
      load()
    } catch (e: any) {
      toast.error(e.message)
    }
  }

  const stats = data.stats || {}
  const effectiveMounts = Array.isArray(data.effective_mounts) && data.effective_mounts.length
    ? data.effective_mounts
    : data.mounts || []

  return (
    <div className="flex flex-col gap-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">STRM 生成</h1>
          <p className="text-[13px] text-muted-foreground mt-0.5">
            监听或定时检查 CD2 归档目录，在本地生成 STRM、NFO 与 TMDB 图片。
          </p>
        </div>
        <div className="flex items-center gap-2">
          <Button variant="outline" disabled={!loaded} onClick={() => setMountsOpen(true)}>
            <FolderCog /> 挂载目录管理
          </Button>
          <Button onClick={openNewPlan}>
            <Plus /> 新增方案
          </Button>
        </div>
      </div>

      <div className="grid grid-cols-1 sm:grid-cols-3 gap-3.5">
        <Card>
          <span className="text-xs text-muted-foreground">今日 STRM</span>
          <div className="text-[26px] font-bold tracking-tight tabular-nums leading-none">
            {stats.today ?? 0}
          </div>
        </Card>
        <Card>
          <span className="text-xs text-muted-foreground">本月 STRM</span>
          <div className="text-[26px] font-bold tracking-tight tabular-nums leading-none">
            {stats.month ?? 0}
          </div>
        </Card>
        <Card>
          <span className="text-xs text-muted-foreground">当前有效总计</span>
          <div className="text-[26px] font-bold tracking-tight tabular-nums leading-none">
            {(stats.total ?? 0).toLocaleString("zh-CN")}
          </div>
        </Card>
      </div>

      <Card>
        <CardHeader>
          <div>
            <CardTitle>STRM 同步方案</CardTitle>
            <CardDescription>
              可用本地根目录：{effectiveMounts.length ? effectiveMounts.join("、") : "/strm"}
            </CardDescription>
          </div>
          <Button variant="ghost" size="sm" onClick={load}>
            <RefreshCw /> 刷新
          </Button>
        </CardHeader>

        <div className="rounded-lg border border-border overflow-x-auto">
          <table className="w-full text-[13px] border-collapse">
            <thead>
              <tr className="border-b border-border bg-secondary/60 text-xs text-muted-foreground">
                <th className="py-2.5 px-3 text-left font-medium">方案 / 目录</th>
                <th className="py-2.5 px-3 text-left font-medium">同步状态</th>
                <th className="py-2.5 px-3 text-right font-medium">操作</th>
              </tr>
            </thead>
            <tbody>
              {(data.plans || []).length === 0 ? (
                <tr>
                  <td colSpan={3} className="py-8 text-center text-xs text-muted-foreground">
                    暂无 STRM 方案，点击右上角「新增方案」开始配置
                  </td>
                </tr>
              ) : (
                data.plans.map((p: any) => {
                  const running = progress.data ? progress.data.plan_id === p.id : Boolean(p.running)
                  const resource = running ? progress.data?.resource : undefined
                  return <tr key={p.id} className="border-b border-border last:border-0 hover:bg-accent/50">
                    <td className="py-2.5 px-3">
                      <div className="font-medium">{p.name || `方案 #${p.id}`}</div>
                      <div className="text-xs text-muted-foreground font-mono">
                        {p.source || "—"} → {p.output_path || p.output || "—"}
                      </div>
                    </td>
                    <td className="py-2.5 px-3">
                      <div className="flex flex-wrap items-center gap-2">
                        <Badge variant={running ? "success" : "outline"} dot>
                          {running ? "运行中" : p.mode === "push" ? "推送监听" : p.mode === "poll" ? "定时轮询" : "手动模式"}
                        </Badge>
                        {running && progress.failed && <span className="text-xs text-muted-foreground">进度刷新失败</span>}
                        {running && !progress.failed && progress.data && (
                          <span className="max-w-72 truncate text-xs text-muted-foreground" title={resource}>
                            {resource ? resource.split("/").pop() : "正在检查目录"}
                          </span>
                        )}
                      </div>
                    </td>
                    <td className="py-2.5 px-3 text-right whitespace-nowrap">
                      <div className="inline-flex items-center gap-1">
                        <Button
                          variant="outline"
                          size="sm"
                          disabled={preview?.status === "loading" && preview.plan.id === p.id}
                          onClick={() => loadPreview({ id: p.id, name: p.name })}
                        >
                          <Eye /> 预览
                        </Button>
                        <Button
                          variant="outline"
                          size="sm"
                          onClick={async () => {
                            try {
                              await api(`/api/strm/run?plan_id=${encodeURIComponent(p.id)}`, {
                                method: "POST",
                              })
                              toast.success("已触发 STRM 扫描")
                              load()
                            } catch (e: any) {
                              toast.error(e.message)
                            }
                          }}
                        >
                          <Play /> 扫描
                        </Button>
                        <Button variant="ghost" size="sm" onClick={() => openEditPlan(p)}>
                          编辑
                        </Button>
                        <Button
                          variant="ghost"
                          size="sm"
                          onClick={async () => {
                            if (!window.confirm(`确认删除方案「${p.name || p.id}」吗？`)) return
                            try {
                              await api(`/api/strm/plans/${encodeURIComponent(p.id)}`, { method: "DELETE" })
                              toast.success("已删除方案")
                              load()
                            } catch (e: any) {
                              toast.error(e.message)
                            }
                          }}
                        >
                          <Trash2 />
                        </Button>
                      </div>
                    </td>
                  </tr>
                })
              )}
            </tbody>
          </table>
        </div>
      </Card>

      <Sheet
        open={preview !== null}
        onOpenChange={(open) => { if (!open) closePreview() }}
        title={preview ? `路径预览 · ${preview.plan.name || `方案 #${preview.plan.id}`}` : "路径预览"}
        description="最多展示 20 条路径，仅读取 CD2 目录与文件属性。"
        className="w-[min(760px,calc(100vw-16px))]"
        footer={<Button variant="outline" onClick={closePreview}>关闭</Button>}
      >
        {preview?.status === "loading" && (
          <p role="status" className="flex items-center gap-2 py-4 text-sm text-muted-foreground">
            <LoaderCircle className="size-4 animate-spin" /> 正在读取 CD2 目录…
          </p>
        )}
        {preview?.status === "error" && (
          <div className="flex items-start justify-between gap-3">
            <p role="alert" className="py-1 text-sm text-destructive">{preview.message}</p>
            <Button variant="outline" size="sm" onClick={() => loadPreview(preview.plan)}>重试</Button>
          </div>
        )}
        {preview?.status === "ready" && (
          preview.items.length === 0 ? (
            <p role="status" className="py-4 text-sm text-muted-foreground">归档目录中没有视频</p>
          ) : (
            <div className="rounded-lg border border-border overflow-hidden">
              <table className="w-full table-fixed text-xs border-collapse">
                <thead>
                  <tr className="border-b border-border bg-secondary/60 text-muted-foreground">
                    <th className="py-2 px-3 text-left font-medium">本地输出文件</th>
                    <th className="py-2 px-3 text-left font-medium">写入 STRM 原片路径</th>
                  </tr>
                </thead>
                <tbody>
                  {preview.items.map((item) => (
                    <tr key={item.path} className="border-b border-border last:border-0">
                      <td className="py-2 px-3 align-top break-all font-mono">{item.output}</td>
                      <td className="py-2 px-3 align-top break-all font-mono text-muted-foreground">{item.path}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )
        )}
      </Sheet>

      {Array.isArray(data.items) && data.items.length > 0 && (
        <Card>
          <CardHeader>
            <div>
              <CardTitle>最近生成记录</CardTitle>
              <CardDescription>最新生成的 STRM、OneMedia 读取与 Emby 通知状态</CardDescription>
            </div>
          </CardHeader>
          <div className="rounded-lg border border-border overflow-x-auto">
            <table className="w-full text-xs border-collapse">
              <thead>
                <tr className="border-b border-border bg-secondary/60 text-muted-foreground">
                  <th className="py-2 px-3 text-left font-medium">CD2 文件</th>
                  <th className="py-2 px-3 text-left font-medium">生成结果</th>
                  <th className="py-2 px-3 text-left font-medium">时间</th>
                </tr>
              </thead>
              <tbody>
                {data.items.slice(0, 10).map((it: any, i: number) => (
                  <tr key={i} className="border-b border-border last:border-0">
                    <td className="py-2 px-3 font-mono truncate max-w-[320px]">{it.source || it.name}</td>
                    <td className="py-2 px-3">
                      <Badge variant={it.state === "ok" || it.state === "done" ? "success" : "outline"}>
                        {it.state || "完成"}
                      </Badge>
                    </td>
                    <td className="py-2 px-3 tabular-nums text-muted-foreground">{fmtTime(it.updated)}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </Card>
      )}

      {/* Sheet: Mounts */}
      <Sheet
        open={mountsOpen}
        onOpenChange={setMountsOpen}
        title="本地 STRM 挂载目录管理"
        description="登记容器内已挂载的本地 STRM 根目录（每行一个），免配环境变量"
        footer={
          <>
            <Button variant="outline" onClick={() => setMountsOpen(false)}>
              取消
            </Button>
            <Button disabled={!loaded} onClick={saveMounts}>
              保存挂载目录
            </Button>
          </>
        }
      >
        <div className="flex flex-col gap-1.5">
          <label className="text-xs font-medium">容器内绝对路径</label>
          <Textarea
            rows={5}
            className="font-mono"
            placeholder={"/strm\n/app/strm"}
            value={mountsText}
            onChange={(e) => setMountsText(e.target.value)}
          />
        </div>
      </Sheet>

      {/* Sheet: Plan */}
      <Sheet
        open={planOpen}
        onOpenChange={(open) => {
          if (!open) editSeqRef.current++
          setPlanOpen(open)
        }}
        title={editingPlanId ? "编辑 STRM 方案" : "新增 STRM 方案"}
        description="配置 CD2 归档源目录、写入挂载前缀与本地 STRM 输出目录"
        footer={
          <>
            <Button variant="outline" onClick={() => setPlanOpen(false)}>
              取消
            </Button>
            <Button onClick={savePlan}>保存方案</Button>
          </>
        }
      >
        <div className="flex flex-col gap-3">
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">方案名称</label>
            <Input
              value={planForm.name}
              onChange={(e) => setPlanForm((f) => ({ ...f, name: e.target.value }))}
              placeholder="例如：光雅剧集库"
            />
          </div>
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">关联整理方案</label>
            <select
              value={planForm.profile_id}
              onChange={(e) => setPlanForm((f) => ({ ...f, profile_id: Number(e.target.value) }))}
              className="h-8 rounded-md border border-border bg-background px-2.5 text-xs"
            >
              {(data.profiles || []).map((prof: any) => (
                <option key={prof.id} value={prof.id}>
                  {prof.name}
                </option>
              ))}
            </select>
          </div>
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">CD2 归档源目录</label>
            <Input
              className="font-mono"
              value={planForm.source}
              onChange={(e) => setPlanForm((f) => ({ ...f, source: e.target.value }))}
              placeholder="/光鸭云盘/Media/TV"
            />
          </div>
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">本地输出目录</label>
            <Input
              className="font-mono"
              value={planForm.output}
              onChange={(e) => setPlanForm((f) => ({ ...f, output: e.target.value }))}
              placeholder="/strm/tv"
            />
          </div>
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">STRM 写入前缀（mount）</label>
            <Input
              className="font-mono"
              value={planForm.mount}
              onChange={(e) => setPlanForm((f) => ({ ...f, mount: e.target.value }))}
              placeholder="留空默认沿用 CD2 原路径"
            />
          </div>
          <div className="flex flex-col gap-1">
            <label className="text-xs font-medium">同步模式</label>
            <select
              value={planForm.mode}
              onChange={(e) => setPlanForm((f) => ({ ...f, mode: e.target.value as any }))}
              className="h-8 rounded-md border border-border bg-background px-2.5 text-xs"
            >
              <option value="manual">手动触发</option>
              <option value="poll">定时轮询</option>
              <option value="push">CD2 推送监听</option>
            </select>
          </div>
          <div className="flex items-center justify-between py-1 text-xs">
            <span>启用 OneMedia 媒体探测</span>
            <Switch
              checked={planForm.probe}
              onCheckedChange={(v) => setPlanForm((f) => ({ ...f, probe: v }))}
            />
          </div>
          <div className="flex items-center justify-between py-1 text-xs">
            <span>生成后通知 Emby / NovaEmby</span>
            <Switch
              checked={planForm.emby_notify}
              onCheckedChange={(v) => setPlanForm((f) => ({ ...f, emby_notify: v }))}
            />
          </div>
        </div>
      </Sheet>
    </div>
  )
}
