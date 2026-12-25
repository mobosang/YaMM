import * as React from "react"
import {
  RefreshCw,
  Trash2,
  Save,
  ChevronDown,
  ArrowRight,
  PlayCircle,
  GitBranch,
  Link2,
  Server,
  Layers,
  Zap,
} from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api, fmtTime } from "@/lib/api"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Input, Textarea } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"
import { Badge } from "@/components/ui/badge"
import { PlaybackTrace } from "@/components/PlaybackTrace"

function shortHostPort(url: string, fallback: string): string {
  const raw = (url || "").trim()
  if (!raw) return fallback
  try {
    const u = new URL(raw)
    return u.port ? `:${u.port}` : u.host
  } catch {
    return raw.replace(/^https?:\/\//, "").slice(0, 24)
  }
}

export function MediaPage() {
  const [status, setStatus] = React.useState<any>(null)
  const [cd2Loaded, setCd2Loaded] = React.useState(false)
  const [routerLoaded, setRouterLoaded] = React.useState(false)
  const [cachePage, setCachePage] = React.useState<any>({ items: [], page: 1, pages: 1, total: 0 })
  const [telemetryTab, setTelemetryTab] = React.useState<"trace" | "cache" | "attempts">("trace")
  const [cd2Form, setCd2Form] = React.useState({
    enabled: false,
    listen_host: "0.0.0.0",
    listen_port: 19799,
    upstream_cd2_url: "",
    link_provider: "cd2",
    prefetch_next: false,
    native_client_token: "",
    reset_native_token: false,
    auto_sync_organizer_archives: true,
    source_roots: "",
  })
  const [routerForm, setRouterForm] = React.useState({
    enabled: false,
    startup_acceleration: true,
    guangya_simulcast: false,
    startup_115: false,
    listen_host: "0.0.0.0",
    listen_port: 29991,
    default_upstream: "",
    direct_upstream: "",
    nova_api_key: "",
    auto_sync_strm_prefixes: true,
    extra_direct_prefixes: "",
  })

  const loadCache = React.useCallback(async (page = 1) => {
    try {
      const cache = await api<any>(`/api/media/cache?page=${page}`).catch(() => ({
        items: [],
        page: 1,
        pages: 1,
        total: 0,
      }))
      setCachePage(cache)
    } catch (e: any) {
      toast.error(e.message)
    }
  }, [])

  const loadStatus = React.useCallback(async () => {
    try {
      const st = await api<any>("/api/nova/status")
      setStatus(st)
      if (st?.cd2_compat) {
        const c = st.cd2_compat
        setCd2Form({
          enabled: Boolean(c.enabled),
          listen_host: c.listen_host || "0.0.0.0",
          listen_port: c.listen_port || 19799,
          upstream_cd2_url: c.upstream_cd2_url || "",
          link_provider: c.link_provider || "cd2",
          prefetch_next: Boolean(c.prefetch_next),
          native_client_token: "",
          reset_native_token: false,
          auto_sync_organizer_archives: c.auto_sync_organizer_archives !== false,
          source_roots: Array.isArray(c.source_roots) ? c.source_roots.join("\n") : c.source_roots || "",
        })
        setCd2Loaded(true)
      }
      if (st?.play_router) {
        const r = st.play_router
        setRouterForm({
          enabled: Boolean(r.enabled),
          startup_acceleration: r.startup_acceleration !== false,
          guangya_simulcast: r.guangya_simulcast === true,
          startup_115: r.startup_115 === true,
          listen_host: r.listen_host || "0.0.0.0",
          listen_port: r.listen_port || 29991,
          default_upstream: r.default_upstream || "",
          direct_upstream: r.direct_upstream || "",
          nova_api_key: "",
          auto_sync_strm_prefixes: r.auto_sync_strm_prefixes !== false,
          extra_direct_prefixes: Array.isArray(r.extra_direct_prefixes)
            ? r.extra_direct_prefixes.join("\n")
            : r.extra_direct_prefixes || "",
        })
        setRouterLoaded(true)
      }
    } catch (e: any) {
      toast.error(e.message)
    }
  }, [])

  const loadAll = React.useCallback(
    async (page = 1) => {
      await Promise.all([loadStatus(), loadCache(page)])
    },
    [loadStatus, loadCache]
  )

  React.useEffect(() => {
    loadAll(1)
  }, [loadAll])

  const saveCd2 = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!cd2Loaded) {
      toast.error("CD2 兼容配置尚未加载完成，请稍后再试")
      return
    }
    try {
      const res = await api<any>("/api/nova/cd2-compat", {
        method: "POST",
        body: JSON.stringify({
          ...cd2Form,
          listen_port: Number(cd2Form.listen_port),
          source_roots: cd2Form.source_roots
            .split(/\r?\n/)
            .map((s) => s.trim())
            .filter(Boolean),
        }),
      })
      const errMsg = res?.error || res?.cd2_compat?.error
      if (errMsg) {
        toast.error(errMsg)
      } else {
        toast.success("光鸭取链与预取配置已保存并应用")
      }
      loadAll(cachePage.page || 1)
    } catch (err: any) {
      toast.error(err.message)
    }
  }

  const saveRouter = async (e: React.FormEvent) => {
    e.preventDefault()
    if (!routerLoaded) {
      toast.error("播放分流配置尚未加载完成，请稍后再试")
      return
    }
    try {
      const res = await api<any>("/api/nova/play-router", {
        method: "POST",
        body: JSON.stringify({
          ...routerForm,
          listen_port: Number(routerForm.listen_port),
          extra_direct_prefixes: routerForm.extra_direct_prefixes
            .split(/\r?\n/)
            .map((s) => s.trim())
            .filter(Boolean),
        }),
      })
      const errMsg = res?.error || res?.play_router?.error
      if (errMsg) {
        toast.error(errMsg)
      } else {
        toast.success("入口分流与起播加速配置已保存并应用")
      }
      loadAll(cachePage.page || 1)
    } catch (err: any) {
      toast.error(err.message)
    }
  }

  const routerRunning = Boolean(status?.play_router?.running)
  const cd2Running = Boolean(status?.cd2_compat?.running)
  const novaAddrLabel = shortHostPort(routerForm.direct_upstream, ":8098")
  const resourceToolLabel = shortHostPort(routerForm.default_upstream, ":29990")
  const startupCacheMb = status?.play_router?.startup
    ? `${((status.play_router.startup.cache_bytes || 0) / 1048576).toFixed(1)}/${Math.round((status.play_router.startup.max_bytes || 33554432) / 1048576)} MiB`
    : "—"

  return (
    <div className="flex flex-col gap-4">
      {/* Ecosystem Dependency & Live Routing Topology: YaMM × NovaEmby × ResourceTool × MediaTidy */}
      <Card className="p-4">
        <div className="flex flex-wrap items-center justify-between gap-2 pb-3 border-b border-border/70">
          <div className="flex items-center gap-2 min-w-0">
            <GitBranch className="size-4 text-emerald-600 dark:text-emerald-400 shrink-0" />
            <span className="text-[13px] font-semibold tracking-tight">
              协同播放链路 · YaMM × NovaEmby × ResourceTool × MediaTidy
            </span>
          </div>
          <div className="flex items-center gap-2.5 text-xs">
            <span className="inline-flex items-center gap-1.5 rounded-full border border-border/80 bg-secondary/50 px-2.5 py-0.5 text-muted-foreground">
              直链缓存
              <span className="font-mono tabular-nums font-semibold text-emerald-700 dark:text-emerald-300">
                {cachePage.total}
              </span>
              条
            </span>
            <Button variant="outline" size="sm" onClick={() => loadAll(cachePage.page || 1)}>
              <RefreshCw /> {!cd2Loaded || !routerLoaded ? "重新加载配置" : "刷新"}
            </Button>
          </div>
        </div>

        {/* Two-Track Dependency Flow */}
        <div className="mt-3 grid grid-cols-1 gap-2.5 text-xs">
          {/* Shared Entry Row */}
          <div className="flex flex-wrap items-center gap-2 rounded-xl border border-border/70 bg-secondary/35 px-3 py-2">
            <span className="inline-flex items-center gap-1.5 rounded-lg border border-border bg-background/80 px-2.5 py-1 font-medium">
              <PlayCircle className="size-3.5 text-amber-600 dark:text-amber-300" />
              播放器 (SenPlayer / Emby)
            </span>
            <ArrowRight className="size-3.5 text-muted-foreground shrink-0" />
            <span
              className={`inline-flex items-center gap-1.5 rounded-lg border px-2.5 py-1 font-medium ${
                routerRunning
                  ? "border-emerald-500/40 bg-emerald-500/10 text-emerald-800 dark:text-emerald-200"
                  : "border-border bg-background/70 text-muted-foreground"
              }`}
            >
              <span
                className={`size-1.5 rounded-full ${
                  routerRunning ? "bg-emerald-500 shadow-[0_0_6px_rgba(16,185,129,0.85)]" : "bg-muted-foreground/40"
                }`}
              />
              ① YaMM 入口分流
              <span className="font-mono">:{routerForm.listen_port}</span>
            </span>
            <span className="text-[11px] text-muted-foreground ml-auto">
              按 STRM 路径自动分流光鸭与 115
            </span>
          </div>

          {/* Branch 1: Guangya Track (YaMM -> NovaEmby -> YaMM Linker) */}
          <div className="grid grid-cols-1 md:grid-cols-2 gap-2.5">
            <div className="rounded-xl border border-emerald-500/25 bg-emerald-500/[0.04] dark:bg-emerald-500/[0.06] px-3 py-2.5 flex flex-col gap-1.5">
              <div className="flex items-center justify-between gap-2">
                <span className="font-semibold text-emerald-800 dark:text-emerald-200 flex items-center gap-1.5">
                  <Layers className="size-3.5" /> 光鸭片源轨（YaMM 整理 / STRM）
                </span>
                <Badge variant={routerForm.startup_acceleration ? "success" : "outline"}>
                  {routerForm.startup_acceleration ? "光鸭加速已开" : "加速未开"}
                </Badge>
              </div>
              <div className="flex flex-wrap items-center gap-1.5 text-[11.5px] text-muted-foreground">
                <span className="rounded-md border border-border/80 bg-background/75 px-2 py-0.5 text-foreground font-medium">
                  NovaEmby <span className="font-mono text-[11px] opacity-80">{novaAddrLabel}</span>
                </span>
                <ArrowRight className="size-3 shrink-0 text-emerald-600 dark:text-emerald-400" />
                <span
                  className={`inline-flex items-center gap-1 rounded-md border px-2 py-0.5 font-medium ${
                    cd2Running
                      ? "border-amber-500/35 bg-amber-500/12 text-amber-800 dark:text-amber-200"
                      : "border-border/80 bg-background/70 text-muted-foreground"
                  }`}
                >
                  <Link2 className="size-3" />
                  ② YaMM 光鸭取链 <span className="font-mono">:{cd2Form.listen_port}</span>
                  <span>· {cd2Form.link_provider === "native" ? "原生" : "CD2"}</span>
                </span>
              </div>
              <p className="text-[11px] text-muted-foreground leading-relaxed">
                光鸭请求直达 NovaEmby，由 YaMM :19799 签发直链并复用本地 OneMedia 片段实现秒开。
              </p>
            </div>

            {/* Branch 2: 115 / Other Track (MediaTidy -> ResourceTool) */}
            <div className="rounded-xl border border-amber-500/25 bg-amber-500/[0.04] dark:bg-amber-500/[0.06] px-3 py-2.5 flex flex-col gap-1.5">
              <div className="flex items-center justify-between gap-2">
                <span className="font-semibold text-amber-800 dark:text-amber-200 flex items-center gap-1.5">
                  <Server className="size-3.5" /> 115 / 其他片源轨（MediaTidy 整理）
                </span>
                <Badge variant={routerForm.startup_115 ? "success" : "outline"}>
                  {status?.play_router?.startup_115_active
                    ? "115 加速运行中"
                    : routerForm.startup_115
                      ? "115 加速已开"
                      : "透传默认上游"}
                </Badge>
              </div>
              <div className="flex flex-wrap items-center gap-1.5 text-[11.5px] text-muted-foreground">
                <span className="rounded-md border border-border/80 bg-background/75 px-2 py-0.5 text-foreground font-medium">
                  MediaTidy 媒体库
                </span>
                <ArrowRight className="size-3 shrink-0 text-amber-600 dark:text-amber-400" />
                <span className="rounded-md border border-border/80 bg-background/75 px-2 py-0.5 text-foreground font-medium">
                  ResourceTool <span className="font-mono text-[11px] opacity-80">{resourceToolLabel}</span>
                </span>
              </div>
              <p className="text-[11px] text-muted-foreground leading-relaxed">
                非光鸭路径透明转发至默认上游 ResourceTool；开启 115 起播加速后由 YaMM 协同复用本地文件头与续播片段。
              </p>
            </div>
          </div>
        </div>
      </Card>

      {/* Main 7/5 Control Workbench */}
      <div className="grid grid-cols-1 xl:grid-cols-12 gap-4">
        {/* Left (7 cols): ① Entry Play Router & Startup Acceleration (:29991) */}
        <Card className="xl:col-span-7">
          <form onSubmit={saveRouter} className="flex flex-col gap-3.5">
            <CardHeader>
              <div>
                <CardTitle className="flex items-center gap-2">
                  <span>① 入口分流与起播加速</span>
                  <span className="font-mono text-xs font-normal text-muted-foreground">
                    :{routerForm.listen_port}
                  </span>
                </CardTitle>
                <CardDescription>
                  SenPlayer / Emby 接入此端口；光鸭直达 NovaEmby，115 等转发至 ResourceTool
                </CardDescription>
              </div>
              <div className="flex items-center gap-2">
                <Badge variant={routerRunning ? "success" : "outline"} dot>
                  {routerRunning ? "运行中" : "未运行"}
                </Badge>
                <Switch
                  aria-label="启用播放路径分流代理"
                  checked={routerForm.enabled}
                  onCheckedChange={(v) => setRouterForm((f) => ({ ...f, enabled: v }))}
                />
              </div>
            </CardHeader>

            {/* Sub-card 1: Guangya Startup Acceleration */}
            <div className="rounded-xl border border-border/80 bg-secondary/25 p-3 flex flex-col gap-2">
              <div className="flex items-center justify-between gap-3">
                <div className="min-w-0">
                  <div className="flex items-center gap-1.5 text-[13px] font-medium">
                    <Zap className="size-3.5 text-emerald-600 dark:text-emerald-400" />
                    光鸭起播加速
                  </div>
                  <p className="text-[11.5px] text-muted-foreground mt-0.5">
                    复用本机 OneMedia 已读片段并提前取链；清空直链缓存会保留起播片段和布局（可在 OM 缓存中心单独管理）。
                  </p>
                </div>
                <Switch
                  aria-label="启用光鸭起播加速"
                  checked={routerForm.startup_acceleration}
                  onCheckedChange={(v) => setRouterForm((f) => ({ ...f, startup_acceleration: v, guangya_simulcast: v && f.guangya_simulcast }))}
                />
              </div>

              <div className="flex items-center justify-between gap-3 border-t border-border/60 pt-2">
                <div className="min-w-0">
                  <div className="text-[13px] font-medium">光鸭同播复制</div>
                  <p className="text-[11.5px] text-muted-foreground mt-0.5">
                    需开启光鸭原生取链。不同登录凭证同时播放同一文件时，为后来的播放端在光鸭根目录创建临时副本。同一账号在不同设备登录也可能触发。副本占用网盘空间，首次取链最多等约 12 秒，失败沿用原直链。到期核对后移入回收站。
                  </p>
                  {!!status?.play_router?.simulcast?.copies && (
                    <p className="text-xs mt-1">
                      临时记录 {status.play_router.simulcast.copies} 条 · 需手动核对 {status.play_router.simulcast.review} 条
                    </p>
                  )}
                </div>
                <Switch
                  aria-label="启用光鸭同播复制"
                  checked={routerForm.guangya_simulcast}
                  disabled={!routerForm.startup_acceleration}
                  onCheckedChange={(v) => setRouterForm((f) => ({ ...f, guangya_simulcast: v }))}
                />
              </div>

              {status?.play_router && (
                <div className="flex flex-wrap items-center gap-x-3 gap-y-1 border-t border-border/60 pt-2 text-[11px] font-mono tabular-nums text-muted-foreground">
                  <span>
                    直连 <strong className="text-foreground">{status.play_router.direct_hits || 0}</strong>
                  </span>
                  <span>
                    默认上游 <strong className="text-foreground">{status.play_router.default_hits || 0}</strong>
                  </span>
                  {status.play_router.startup && (
                    <>
                      <span>
                        提前取链{" "}
                        <strong className="text-emerald-700 dark:text-emerald-300">
                          {status.play_router.startup.prefetch_hits || 0}
                        </strong>
                      </span>
                      <span>
                        分段命中{" "}
                        <strong className="text-emerald-700 dark:text-emerald-300">
                          {status.play_router.startup.hits || 0}
                        </strong>
                      </span>
                      <span>
                        CDN 读取 <strong className="text-foreground">{status.play_router.startup.reads || 0}</strong>
                      </span>
                      <span>
                        缓存 <strong className="text-amber-700 dark:text-amber-300">{startupCacheMb}</strong>
                      </span>
                    </>
                  )}
                </div>
              )}
            </div>

            {/* Sub-card 2: 115 Startup Acceleration */}
            <div className="rounded-xl border border-border/80 bg-secondary/25 p-3 flex flex-col gap-1.5">
              <div className="flex items-center justify-between gap-3">
                <div className="min-w-0">
                  <div className="flex items-center gap-2 text-[13px] font-medium">
                    <span>115 起播加速</span>
                    {status?.play_router?.startup_115_active && (
                      <Badge variant="success">115 加速运行中</Badge>
                    )}
                  </div>
                  <p className="text-[11.5px] text-muted-foreground mt-0.5">
                    配合 ResourceTool 与 MediaTidy 媒体库复用文件头/索引并预读后两集，独立于光鸭。
                  </p>
                </div>
                <Switch
                  aria-label="启用 115 起播加速"
                  checked={routerForm.startup_115}
                  onCheckedChange={(v) => setRouterForm((f) => ({ ...f, startup_115: v }))}
                />
              </div>
              {status?.play_router?.startup_115_error && (
                <div className="text-[11px] text-destructive">{status.play_router.startup_115_error}</div>
              )}
            </div>

            {/* Collapsible Advanced Settings for Router */}
            <details className="group rounded-xl border border-border/75 bg-background/40 px-3 py-2.5">
              <summary className="flex cursor-pointer list-none items-center justify-between text-xs font-medium text-muted-foreground hover:text-foreground">
                <span>
                  高级设置：监听端口、ResourceTool / NovaEmby 上游与路径同步 (:{routerForm.listen_port})
                </span>
                <ChevronDown className="size-4 transition-transform group-open:rotate-180" />
              </summary>
              <div className="mt-3 flex flex-col gap-3 border-t border-border/60 pt-3">
                <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                  <div className="space-y-1">
                    <label className="text-xs font-medium">监听地址</label>
                    <Input
                      value={routerForm.listen_host}
                      onChange={(e) => setRouterForm((f) => ({ ...f, listen_host: e.target.value }))}
                    />
                  </div>
                  <div className="space-y-1">
                    <label className="text-xs font-medium">监听端口</label>
                    <Input
                      type="number"
                      value={routerForm.listen_port}
                      onChange={(e) => setRouterForm((f) => ({ ...f, listen_port: Number(e.target.value) }))}
                    />
                  </div>
                </div>

                <div className="space-y-1">
                  <label className="text-xs font-medium">默认上游地址（ResourceTool · 115 / MediaTidy）</label>
                  <Input
                    value={routerForm.default_upstream}
                    onChange={(e) => setRouterForm((f) => ({ ...f, default_upstream: e.target.value }))}
                    placeholder="http://127.0.0.1:29990"
                  />
                </div>

                <div className="space-y-1">
                  <label className="text-xs font-medium">NovaEmby 直连地址（光鸭片源）</label>
                  <Input
                    value={routerForm.direct_upstream}
                    onChange={(e) => setRouterForm((f) => ({ ...f, direct_upstream: e.target.value }))}
                    placeholder="http://127.0.0.1:8098"
                  />
                </div>

                <div className="space-y-1">
                  <label className="text-xs font-medium">NovaEmby API Key（可选，留空保持）</label>
                  <Input
                    type="password"
                    autoComplete="off"
                    value={routerForm.nova_api_key}
                    onChange={(e) => setRouterForm((f) => ({ ...f, nova_api_key: e.target.value }))}
                    placeholder={status?.play_router?.nova_api_key_set ? "已设置，留空保持" : "选填"}
                  />
                </div>

                <div className="flex items-center justify-between pt-0.5">
                  <span className="text-xs font-medium">自动同步所有 STRM 方案路径前缀</span>
                  <Switch
                    checked={routerForm.auto_sync_strm_prefixes}
                    onCheckedChange={(v) => setRouterForm((f) => ({ ...f, auto_sync_strm_prefixes: v }))}
                  />
                </div>

                <div className="space-y-1">
                  <label className="text-xs font-medium">额外直连路径前缀（每行一个）</label>
                  <Textarea
                    rows={2}
                    value={routerForm.extra_direct_prefixes}
                    onChange={(e) => setRouterForm((f) => ({ ...f, extra_direct_prefixes: e.target.value }))}
                    placeholder="/data/strm/guangya"
                  />
                </div>
              </div>
            </details>

            <div className="flex flex-wrap items-center justify-between gap-2 pt-1">
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={async () => {
                  try {
                    await api("/api/nova/play-router/cache/clear", { method: "POST" })
                    toast.success("已清空播放分流缓存")
                    loadStatus()
                  } catch (err: any) {
                    toast.error(err.message)
                  }
                }}
              >
                <Trash2 /> 清空分流缓存
              </Button>
              <Button type="submit" disabled={!routerLoaded}>
                <Save /> 保存分流配置
              </Button>
            </div>
          </form>
        </Card>

        {/* Right (5 cols): ② Guangya Linker & Prefetch (:19799) */}
        <Card className="xl:col-span-5">
          <form onSubmit={saveCd2} className="flex flex-col gap-3.5 h-full">
            <CardHeader>
              <div>
                <CardTitle className="flex items-center gap-2">
                  <span>② 光鸭取链与预取</span>
                  <span className="font-mono text-xs font-normal text-muted-foreground">
                    :{cd2Form.listen_port}
                  </span>
                </CardTitle>
                <CardDescription>供 NovaEmby 调用的 CD2 兼容直链签发服务</CardDescription>
              </div>
              <div className="flex items-center gap-2">
                <Badge variant={cd2Running ? "success" : "outline"} dot>
                  {cd2Running ? "运行中" : "未运行"}
                </Badge>
                <Switch
                  aria-label="启用光鸭播放取链"
                  checked={cd2Form.enabled}
                  onCheckedChange={(v) => setCd2Form((f) => ({ ...f, enabled: v }))}
                />
              </div>
            </CardHeader>

            {/* 2-Option Segmented Link Provider */}
            <div className="space-y-1.5">
              <div className="grid grid-cols-2 gap-2" role="group" aria-label="取链方式">
                {([["cd2", "CD2 取链"], ["native", "光鸭原生接口"]] as const).map(([value, label]) => (
                  <Button
                    key={value}
                    type="button"
                    variant={cd2Form.link_provider === value ? "default" : "outline"}
                    aria-pressed={cd2Form.link_provider === value}
                    onClick={() =>
                      setCd2Form((f) =>
                        f.link_provider === value
                          ? f
                          : { ...f, link_provider: value, native_client_token: "", reset_native_token: false }
                      )
                    }
                  >
                    {label}
                  </Button>
                ))}
              </div>
              <p className="text-[11.5px] text-muted-foreground leading-relaxed">
                {cd2Form.link_provider === "native"
                  ? "直接使用 YaMM 记录的光鸭文件 ID 签发原生直链，无需频繁穿透上游 CD2。"
                  : "通过上游 CD2 兼容接口为 NovaEmby 转发并缓存光鸭播放直链。"}
              </p>
            </div>

            {/* Next Episode Prefetch Toggle Card */}
            <div className="rounded-xl border border-border/80 bg-secondary/25 p-3 flex items-center justify-between gap-3">
              <div className="min-w-0">
                <div className="text-[13px] font-medium">预取同季下一集</div>
                <p className="text-[11.5px] text-muted-foreground mt-0.5">
                  取链成功 3 秒后自动预取下一集直链，光鸭繁忙或退避期间自动跳过。
                </p>
              </div>
              <Switch
                aria-label="预取同季下一集"
                checked={cd2Form.prefetch_next}
                onCheckedChange={(v) => setCd2Form((f) => ({ ...f, prefetch_next: v }))}
              />
            </div>

            {/* Collapsible Advanced Settings for Linker */}
            <details className="group rounded-xl border border-border/75 bg-background/40 px-3 py-2.5">
              <summary className="flex cursor-pointer list-none items-center justify-between text-xs font-medium text-muted-foreground hover:text-foreground">
                <span>
                  高级设置：监听端口、CD2 上游、令牌与目录 (:{cd2Form.listen_port})
                </span>
                <ChevronDown className="size-4 transition-transform group-open:rotate-180" />
              </summary>
              <div className="mt-3 flex flex-col gap-3 border-t border-border/60 pt-3">
                <div className="space-y-1">
                  <label htmlFor="native-link-token" className="text-xs font-medium">
                    NovaEmby 中配置的 CD2 令牌（可选）
                  </label>
                  <Input
                    id="native-link-token" type="password"
                    autoComplete="off"
                    value={cd2Form.native_client_token}
                    onChange={(e) =>
                      setCd2Form((f) => ({ ...f, native_client_token: e.target.value, reset_native_token: false }))
                    }
                    placeholder={
                      cd2Form.reset_native_token
                        ? "保存后改用整理方案令牌"
                        : status?.cd2_compat?.native_client_token_set
                          ? "已单独设置，留空保持"
                          : "留空则复用整理方案的 CD2 令牌"
                    }
                  />
                  {status?.cd2_compat?.native_client_token_set && (
                    <button
                      type="button"
                      className="text-[11px] underline text-muted-foreground hover:text-foreground cursor-pointer"
                      onClick={() =>
                        setCd2Form((f) => ({
                          ...f,
                          native_client_token: "",
                          reset_native_token: !f.reset_native_token,
                        }))
                      }
                    >
                      {cd2Form.reset_native_token ? "取消恢复" : "恢复使用整理方案令牌"}
                    </button>
                  )}
                </div>

                <div className="grid grid-cols-1 sm:grid-cols-2 gap-3">
                  <div className="space-y-1">
                    <label className="text-xs font-medium">监听地址</label>
                    <Input
                      value={cd2Form.listen_host}
                      onChange={(e) => setCd2Form((f) => ({ ...f, listen_host: e.target.value }))}
                    />
                  </div>
                  <div className="space-y-1">
                    <label className="text-xs font-medium">监听端口</label>
                    <Input
                      type="number"
                      value={cd2Form.listen_port}
                      onChange={(e) => setCd2Form((f) => ({ ...f, listen_port: Number(e.target.value) }))}
                    />
                  </div>
                </div>

                <div className="space-y-1">
                  <label className="text-xs font-medium">上游 CD2 地址（可选）</label>
                  <Input
                    value={cd2Form.upstream_cd2_url}
                    onChange={(e) => setCd2Form((f) => ({ ...f, upstream_cd2_url: e.target.value }))}
                    placeholder="http://127.0.0.1:19798"
                  />
                </div>

                <div className="flex items-center justify-between pt-0.5">
                  <span className="text-xs font-medium">自动包含所有整理方案的归档目录</span>
                  <Switch
                    checked={cd2Form.auto_sync_organizer_archives}
                    onCheckedChange={(v) => setCd2Form((f) => ({ ...f, auto_sync_organizer_archives: v }))}
                  />
                </div>

                <div className="space-y-1">
                  <label className="text-xs font-medium">额外缓存目录前缀（每行一个）</label>
                  <Textarea
                    rows={2}
                    value={cd2Form.source_roots}
                    onChange={(e) => setCd2Form((f) => ({ ...f, source_roots: e.target.value }))}
                    placeholder="/光鸭云盘/Media"
                  />
                </div>
              </div>
            </details>

            <div className="mt-auto flex justify-end pt-1">
              <Button type="submit" disabled={!cd2Loaded}>
                <Save /> 保存取链配置
              </Button>
            </div>
          </form>
        </Card>
      </div>

      {/* Unified 3-Tab Telemetry Console */}
      <Card>
        <div className="flex flex-wrap items-center justify-between gap-2 pb-3 border-b border-border/70">
          <div className="inline-flex items-center gap-1 rounded-full border border-border/80 bg-secondary/45 p-1 text-xs">
            <button
              type="button"
              onClick={() => setTelemetryTab("trace")}
              className={`rounded-full px-3 py-1 font-medium transition-colors cursor-pointer ${
                telemetryTab === "trace"
                  ? "bg-amber-500/18 text-amber-800 dark:bg-amber-300/18 dark:text-amber-100 border border-amber-500/35"
                  : "text-muted-foreground hover:text-foreground"
              }`}
            >
              起播时间线
            </button>
            <button
              type="button"
              onClick={() => setTelemetryTab("cache")}
              className={`rounded-full px-3 py-1 font-medium transition-colors cursor-pointer ${
                telemetryTab === "cache"
                  ? "bg-amber-500/18 text-amber-800 dark:bg-amber-300/18 dark:text-amber-100 border border-amber-500/35"
                  : "text-muted-foreground hover:text-foreground"
              }`}
            >
              光鸭直链缓存 ({cachePage.total || 0})
            </button>
            <button
              type="button"
              onClick={() => setTelemetryTab("attempts")}
              className={`rounded-full px-3 py-1 font-medium transition-colors cursor-pointer ${
                telemetryTab === "attempts"
                  ? "bg-amber-500/18 text-amber-800 dark:bg-amber-300/18 dark:text-amber-100 border border-amber-500/35"
                  : "text-muted-foreground hover:text-foreground"
              }`}
            >
              最近取链请求 ({cachePage.attempts?.length || 0})
            </button>
          </div>

          <div className="flex items-center gap-1.5">
            {telemetryTab === "cache" && (
              <Button
                variant="outline"
                size="sm"
                onClick={async () => {
                  try {
                    await api("/api/media/cache/clear", { method: "POST" })
                    toast.success("已清空直链缓存")
                    loadCache(1)
                  } catch (err: any) {
                    toast.error(err.message)
                  }
                }}
              >
                <Trash2 /> 清空直链缓存
              </Button>
            )}
            <Button variant="outline" size="sm" onClick={() => loadAll(cachePage.page || 1)}>
              <RefreshCw /> 刷新
            </Button>
          </div>
        </div>

        {/* Tab 1: Playback Trace */}
        {telemetryTab === "trace" && (
          <div className="pt-3">
            {status?.play_router?.engine === "go" ? <PlaybackTrace /> : (
              <div className="py-8 text-center text-xs text-muted-foreground">
                启用 Go 入口分流引擎后，此处将实时记录每次起播的耗时与缓存复用详情。
              </div>
            )}
          </div>
        )}

        {/* Tab 2: Direct Link Cache */}
        {telemetryTab === "cache" && (
          <div className="pt-3 flex flex-col gap-3">
            <div className="rounded-lg border border-border overflow-x-auto">
              <table className="w-full text-[13px] border-collapse">
                <thead>
                  <tr className="border-b border-border bg-secondary/60 text-xs text-muted-foreground">
                    <th className="py-2 px-3 text-left font-medium">光鸭路径</th>
                    <th className="py-2 px-3 text-left font-medium">获取时间</th>
                    <th className="py-2 px-3 text-left font-medium">到期时间</th>
                    <th className="py-2 px-3 text-right font-medium">命中次数</th>
                  </tr>
                </thead>
                <tbody>
                  {(cachePage.items || []).length === 0 ? (
                    <tr>
                      <td colSpan={4} className="py-8 text-center text-xs text-muted-foreground">
                        暂无直链缓存记录
                      </td>
                    </tr>
                  ) : (
                    cachePage.items.map((item: any, idx: number) => (
                      <tr key={idx} className="border-b border-border last:border-0 hover:bg-accent/50">
                        <td className="py-2 px-3 font-mono text-xs truncate max-w-[320px]">{item.path || item.key}</td>
                        <td className="py-2 px-3 text-xs tabular-nums">{fmtTime(item.created)}</td>
                        <td className="py-2 px-3 text-xs tabular-nums">{fmtTime(item.expires_at)}</td>
                        <td className="py-2 px-3 text-right text-xs tabular-nums font-medium">{item.hits ?? 0}</td>
                      </tr>
                    ))
                  )}
                </tbody>
              </table>
            </div>

            <div className="flex items-center justify-between text-xs text-muted-foreground">
              <span className="tabular-nums">
                第 {cachePage.page || 1} / {cachePage.pages || cachePage.total_pages || 1} 页
              </span>
              <div className="flex items-center gap-1.5">
                <Button
                  variant="outline"
                  size="sm"
                  disabled={(cachePage.page || 1) <= 1}
                  onClick={() => loadCache(Math.max(1, (cachePage.page || 1) - 1))}
                >
                  上一页
                </Button>
                <Button
                  variant="outline"
                  size="sm"
                  disabled={(cachePage.page || 1) >= (cachePage.pages || cachePage.total_pages || 1)}
                  onClick={() => loadCache((cachePage.page || 1) + 1)}
                >
                  下一页
                </Button>
              </div>
            </div>
          </div>
        )}

        {/* Tab 3: Recent Link Attempts */}
        {telemetryTab === "attempts" && (
          <div className="pt-3">
            <div className="divide-y rounded-lg border text-xs">
              {!cachePage.attempts?.length && (
                <div className="p-6 text-center text-muted-foreground">暂无取链记录</div>
              )}
              {cachePage.attempts?.map((item: any) => (
                <div key={item.id} className="flex flex-wrap items-center gap-2 px-3 py-2">
                  <span className="text-muted-foreground tabular-nums">{fmtTime(item.created)}</span>
                  <span>
                    {item.provider === "native" ? "光鸭原生" : "CD2"} · {item.prefetch ? "预取" : "播放"}
                  </span>
                  <Badge variant={item.result === "error" ? "outline" : "success"}>
                    {({ hit: "命中缓存", fetch: "获取成功", refresh: "刷新成功", pass: "透传", error: "取链失败" } as Record<string, string>)[item.result]}
                  </Badge>
                  <span className="tabular-nums">{item.elapsed_ms} ms</span>
                  <span className="min-w-0 max-w-full truncate flex-1 basis-48" title={item.path}>
                    {item.path.split("/").pop()}
                  </span>
                  {item.reason && <span className="text-muted-foreground">{item.reason}</span>}
                </div>
              ))}
            </div>
          </div>
        )}
      </Card>
    </div>
  )
}
