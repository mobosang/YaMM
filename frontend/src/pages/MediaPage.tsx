import * as React from "react"
import { RefreshCw, Trash2, Save } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api, fmtTime } from "@/lib/api"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Input, Textarea } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"
import { Badge } from "@/components/ui/badge"
import { PlaybackTrace } from "@/components/PlaybackTrace"

export function MediaPage() {
  const [status, setStatus] = React.useState<any>(null)
  const [cd2Loaded, setCd2Loaded] = React.useState(false)
  const [routerLoaded, setRouterLoaded] = React.useState(false)
  const [cachePage, setCachePage] = React.useState<any>({ items: [], page: 1, pages: 1, total: 0 })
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
        toast.success("光鸭播放取链设置已保存并应用")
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
        toast.success("播放路径分流代理配置已保存并应用")
      }
      loadAll(cachePage.page || 1)
    } catch (err: any) {
      toast.error(err.message)
    }
  }

  return (
    <div className="flex flex-col gap-4.5">
      {/* Yggdrasil Live Playback Telemetry Strip */}
      <div className="flex flex-wrap items-center justify-between gap-3 rounded-2xl border border-border/80 bg-card/80 px-4 py-3 text-xs">
        <div className="flex flex-wrap items-center gap-x-5 gap-y-2">
          <div className="flex items-center gap-2">
            <span className={`size-2 rounded-full ${status?.cd2_compat?.running ? "bg-emerald-400 shadow-[0_0_8px_rgba(52,211,153,0.8)]" : "bg-muted-foreground/40"}`} />
            <span className="text-muted-foreground">光鸭取链</span>
            <span className="font-mono text-foreground">
              {status?.cd2_compat?.running ? `:${cd2Form.listen_port}` : "未运行"}
            </span>
          </div>
          <span className="hidden sm:inline h-3.5 w-px bg-border" />
          <div className="flex items-center gap-2">
            <span className={`size-2 rounded-full ${status?.play_router?.running ? "bg-emerald-400 shadow-[0_0_8px_rgba(52,211,153,0.8)]" : "bg-muted-foreground/40"}`} />
            <span className="text-muted-foreground">播放分流</span>
            <span className="font-mono text-foreground">
              {status?.play_router?.running ? `:${routerForm.listen_port}` : "未运行"}
            </span>
          </div>
          <span className="hidden sm:inline h-3.5 w-px bg-border" />
          <div className="flex items-center gap-2">
            <span className="text-muted-foreground">直链缓存</span>
            <span className="font-mono tabular-nums text-emerald-700 dark:text-emerald-300">
              {cachePage.total} 条
            </span>
          </div>
        </div>
        <Button variant="outline" size="sm" onClick={() => loadAll(cachePage.page || 1)}>
          <RefreshCw /> {!cd2Loaded || !routerLoaded ? "重新加载配置" : "刷新全部"}
        </Button>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-4">
        <Card>
          <form onSubmit={saveCd2} className="flex flex-col gap-3.5">
            <CardHeader>
              <div>
                <CardTitle>光鸭播放取链</CardTitle>
                <CardDescription>NovaEmby 继续使用原有 CD2 兼容地址</CardDescription>
              </div>
              <div className="flex items-center gap-2">
                <Badge variant={status?.cd2_compat?.running ? "success" : "outline"} dot>
                  {status?.cd2_compat?.running ? "运行中" : "未运行"}
                </Badge>
                <Switch
                  aria-label="启用光鸭播放取链"
                  checked={cd2Form.enabled}
                  onCheckedChange={(v) => setCd2Form((f) => ({ ...f, enabled: v }))}
                />
              </div>
            </CardHeader>

            <div className="grid grid-cols-2 gap-2.5" role="group" aria-label="取链方式">
              {([["cd2", "CD2 取链"], ["native", "光鸭原生接口"]] as const).map(([value, label]) => (
                <Button key={value} type="button" variant={cd2Form.link_provider === value ? "default" : "outline"}
                  aria-pressed={cd2Form.link_provider === value}
                  onClick={() => setCd2Form((f) => f.link_provider === value ? f :
                    { ...f, link_provider: value, native_client_token: "", reset_native_token: false })}>{label}</Button>
              ))}
            </div>
            {cd2Form.link_provider === "native" ? (
              <div className="flex flex-col gap-2">
                <p className="text-xs text-muted-foreground">YaMM 管理的目录使用已生成 STRM 的文件 ID。其他手工添加的目录需填写下方令牌，由 CD2 按路径查询文件 ID，再由光鸭签发直链。鉴权失败时停止取链。</p>
                {status?.cd2_compat?.native_account_changed &&
                  <p role="alert" className="text-xs text-destructive">光鸭账号已变更，请核实当前账号与文件索引一致后重新保存。</p>}
                <label htmlFor="native-link-token" className="text-xs font-medium">NovaEmby 中配置的 CD2 令牌（可选）</label>
                <Input id="native-link-token" type="password" autoComplete="new-password"
                  value={cd2Form.native_client_token}
                  placeholder={status?.cd2_compat?.native_token_saved && !cd2Form.reset_native_token ? "已单独设置，留空保持" : "默认使用对应整理方案的 CD2 令牌"}
                  onChange={(e) => setCd2Form((f) => ({...f, native_client_token: e.target.value, reset_native_token: false}))}/>
                <p className="text-xs text-muted-foreground">令牌与整理方案不同或无 CD2 上游时请填写。只保存摘要，用于验证 NovaEmby 请求。</p>
                {status?.cd2_compat?.native_token_saved && !cd2Form.reset_native_token &&
                  <button type="button" className="text-left text-xs underline" onClick={() => setCd2Form((f) => ({...f, native_client_token: "", reset_native_token: true}))}>恢复使用整理方案令牌</button>}
              </div>
            ) : <p className="text-xs text-muted-foreground">通过 CD2 获取光鸭直链。签名到期时间未知时缓存 5 分钟。</p>}
            <div className="flex items-center justify-between gap-3">
              <div>
                <div className="text-xs font-medium">预取同季下一集</div>
                <p className="mt-1 text-xs text-muted-foreground">{cd2Form.link_provider === "native"
                  ? "取链成功 3 秒后尝试预取下一集。光鸭繁忙时最多再等 7 秒，退避期间跳过。"
                  : "按本地时长估算，在片尾前 3 分钟预取。"} 额外光鸭目录在取链 3 秒后仅查看当前目录，版本无法区分时跳过。</p>
              </div>
              <Switch aria-label="预取同季下一集" checked={cd2Form.prefetch_next}
                onCheckedChange={(v) => setCd2Form((f) => ({ ...f, prefetch_next: v }))} />
            </div>

            <div className="grid grid-cols-2 gap-2.5">
              <div className="flex flex-col gap-1">
                <label className="text-xs font-medium">监听地址</label>
                <Input
                  className="font-mono"
                  value={cd2Form.listen_host}
                  onChange={(e) => setCd2Form((f) => ({ ...f, listen_host: e.target.value }))}
                />
              </div>
              <div className="flex flex-col gap-1">
                <label className="text-xs font-medium">监听端口</label>
                <Input
                  type="number"
                  className="font-mono"
                  value={cd2Form.listen_port}
                  onChange={(e) => setCd2Form((f) => ({ ...f, listen_port: Number(e.target.value) }))}
                />
              </div>
            </div>

            <div className="flex flex-col gap-1">
              <label className="text-xs font-medium">上游 CD2 地址（可选）</label>
              <Input
                className="font-mono"
                placeholder="留空自动沿用首个整理方案的 CD2 地址"
                value={cd2Form.upstream_cd2_url}
                onChange={(e) => setCd2Form((f) => ({ ...f, upstream_cd2_url: e.target.value }))}
              />
            </div>

            <div className="flex items-center justify-between py-1 text-xs">
              <span>自动包含所有整理方案的归档目录</span>
              <Switch
                checked={cd2Form.auto_sync_organizer_archives}
                onCheckedChange={(v) => setCd2Form((f) => ({ ...f, auto_sync_organizer_archives: v }))}
              />
            </div>

            <div className="flex flex-col gap-1">
              <label className="text-xs font-medium">额外缓存目录前缀（每行一个）</label>
              <Textarea
                rows={2}
                className="font-mono"
                placeholder="/光鸭云盘/Media/"
                value={cd2Form.source_roots}
                onChange={(e) => setCd2Form((f) => ({ ...f, source_roots: e.target.value }))}
              />
            </div>

            <div className="flex justify-end">
              <Button type="submit" disabled={!cd2Loaded}>
                <Save /> 保存并应用
              </Button>
            </div>
          </form>
        </Card>

        <Card>
          <form onSubmit={saveRouter} className="flex flex-col gap-3.5">
            <CardHeader>
              <div>
                <CardTitle>播放路径分流代理</CardTitle>
                <CardDescription>光鸭的播放准备和视频请求直达 NovaEmby，其余走默认上游</CardDescription>
              </div>
              <div className="flex items-center gap-2">
                <Badge variant={status?.play_router?.running ? "success" : "outline"} dot>
                  {status?.play_router?.running ? "运行中" : "未运行"}
                </Badge>
                <Switch
                  checked={routerForm.enabled}
                  onCheckedChange={(v) => setRouterForm((f) => ({ ...f, enabled: v }))}
                />
              </div>
            </CardHeader>

            <div className="grid grid-cols-2 gap-2.5">
              <div className="flex flex-col gap-1">
                <label className="text-xs font-medium">监听地址</label>
                <Input
                  className="font-mono"
                  value={routerForm.listen_host}
                  onChange={(e) => setRouterForm((f) => ({ ...f, listen_host: e.target.value }))}
                />
              </div>
              <div className="flex flex-col gap-1">
                <label className="text-xs font-medium">监听端口</label>
                <Input
                  type="number"
                  className="font-mono"
                  value={routerForm.listen_port}
                  onChange={(e) => setRouterForm((f) => ({ ...f, listen_port: Number(e.target.value) }))}
                />
              </div>
            </div>

            <div className="flex flex-col gap-1">
              <label className="text-xs font-medium">默认上游地址（如 115 / resource-tool）</label>
              <Input
                className="font-mono"
                placeholder="http://resource-tool:29990"
                value={routerForm.default_upstream}
                onChange={(e) => setRouterForm((f) => ({ ...f, default_upstream: e.target.value }))}
              />
            </div>

            <div className="flex flex-col gap-1">
              <label className="text-xs font-medium">NovaEmby 直连地址（可选）</label>
              <Input
                className="font-mono"
                placeholder="留空自动沿用 STRM 方案的 NovaEmby 地址"
                value={routerForm.direct_upstream}
                onChange={(e) => setRouterForm((f) => ({ ...f, direct_upstream: e.target.value }))}
              />
            </div>

            <div className="flex items-center justify-between py-1 text-xs">
              <span>自动同步所有 STRM 方案路径前缀</span>
              <Switch
                checked={routerForm.auto_sync_strm_prefixes}
                onCheckedChange={(v) => setRouterForm((f) => ({ ...f, auto_sync_strm_prefixes: v }))}
              />
            </div>

            <div className="flex flex-col gap-2 rounded-lg bg-muted/50 p-3 text-xs">
              <div className="flex items-center justify-between gap-2">
                <span className="font-medium">115 起播加速</span>
                <Switch
                  aria-label="115 起播加速"
                  checked={routerForm.startup_115}
                  onCheckedChange={(v) => setRouterForm((f) => ({ ...f, startup_115: v }))}
                />
              </div>
              <p className="text-muted-foreground leading-relaxed">
                默认上游请填写 ResourceTool 直连地址。启用后由 Go 分流复用本机文件头、索引和续播片段，并预读后两集。
                整剧预测、提前校验和 MP4 续播预读需要 SenPlayer。支持 /media/、/media-3d/、/115open/ 和 /CloudNAS/CloudDrive/115open/ 下的片源。
                其他播放器仍可按请求复用通过校验的普通片段。关闭后直接走默认上游，保留磁盘缓存。此开关不影响光鸭。
              </p>
              {status?.play_router?.startup_115 && (
                <span role="status">{status.play_router.startup_115_running ? "115 加速运行中" : "115 加速未运行，走默认上游"}</span>
              )}
            </div>

            <div className="flex flex-col gap-2 rounded-lg bg-muted/50 p-3 text-xs">
              <div className="flex items-center justify-between gap-2">
                <span className="font-medium">光鸭起播加速</span>
                <Switch
                  aria-label="光鸭起播加速"
                  checked={routerForm.startup_acceleration}
                  onCheckedChange={(v) => setRouterForm((f) => ({ ...f, startup_acceleration: v }))}
                />
              </div>
              <p className="text-muted-foreground leading-relaxed">
                将 SenPlayer 的服务器端口设为 {status?.play_router?.bound_port || routerForm.listen_port}，其他片源仍走默认上游。
                空闲时提前取链，优先复用本机 OneMedia 已读片段。MKV 前置附件达到 8 MiB 时，大范围读取由播放器直连 CDN，保留原始字幕和字体。
                原生取链会按文件指纹在本机记住大附件位置，复播时可跳过文件头预读。需启用 Go 分流和 CD2 兼容服务。清空直链缓存会保留起播片段和布局，可在 OM 缓存中心单独管理。
              </p>
              {status?.play_router?.running && (
                <div className="flex flex-wrap gap-x-4 gap-y-1 tabular-nums text-muted-foreground">
                  <span>直连 {status.play_router.direct_hits ?? 0} 次</span>
                  <span>默认上游 {status.play_router.default_hits ?? 0} 次</span>
                  {status.play_router.startup?.active ? <>
                    <span>提前取链 {status.play_router.startup.links} 次</span>
                    <span>分段命中 {status.play_router.startup.hits} 次</span>
                    <span>CDN 读取 {status.play_router.startup.reads} 次</span>
                    <span>缓存 {(status.play_router.startup.bytes / 1048576).toFixed(1)} / 32 MiB</span>
                  </> : <span>起播加速未启用</span>}
                </div>
              )}
            </div>

            <div className="flex items-center justify-between gap-2">
              <Button
                type="button"
                variant="outline"
                size="sm"
                onClick={async () => {
                  try {
                    await api("/api/nova/play-router/clear-cache", { method: "POST" })
                    toast.success("已清空分流缓存")
                  } catch (err: any) {
                    toast.error(err.message)
                  }
                }}
              >
                <Trash2 /> 清空分流缓存
              </Button>
              <Button type="submit" disabled={!routerLoaded}>
                <Save /> 保存并应用
              </Button>
            </div>
          </form>
        </Card>
      </div>

      {status?.play_router?.engine === "go" && status.play_router.running && <PlaybackTrace />}

      {/* Link Cache Table */}
      <Card>
        <CardHeader>
          <div>
            <CardTitle>光鸭直链缓存</CardTitle>
            <CardDescription>按签名有效期缓存，未知时保留 5 分钟。当前有效 {cachePage.total || 0} 条</CardDescription>
          </div>
          <div className="flex items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => loadCache(cachePage.page || 1)}>
              <RefreshCw /> 刷新
            </Button>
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
          </div>
        </CardHeader>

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
                    <td className="py-2 px-3 font-mono text-xs truncate max-w-[360px]">{item.path || item.key}</td>
                    <td className="py-2 px-3 text-xs tabular-nums">{fmtTime(item.created)}</td>
                    <td className="py-2 px-3 text-xs tabular-nums">{fmtTime(item.expires_at)}</td>
                    <td className="py-2 px-3 text-right text-xs tabular-nums font-medium">{item.hits ?? 0}</td>
                  </tr>
                ))
              )}
            </tbody>
          </table>
        </div>

        <div className="flex items-center justify-between text-xs text-muted-foreground pt-1">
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
      </Card>
      <Card>
        <CardHeader>
          <div>
            <CardTitle>最近取链请求</CardTitle>
            <CardDescription>最近 20 条，耗时包含排队和失效检查。预取单独标记。</CardDescription>
          </div>
          <Button variant="outline" size="sm" onClick={() => loadCache(cachePage.page || 1)}><RefreshCw /> 刷新</Button>
        </CardHeader>
        <div className="divide-y rounded-lg border text-xs">
          {!cachePage.attempts?.length && <div className="p-5 text-center text-muted-foreground">暂无取链记录</div>}
          {cachePage.attempts?.map((item: any) => (
            <div key={item.id} className="flex flex-wrap items-center gap-2 px-3 py-2">
              <span className="text-muted-foreground tabular-nums">{fmtTime(item.created)}</span>
              <span>{item.provider === "native" ? "光鸭原生" : "CD2"} · {item.prefetch ? "预取" : "播放"}</span>
              <Badge variant={item.result === "error" ? "outline" : "success"}>
                {({ hit: "命中缓存", fetch: "获取成功", refresh: "刷新成功", pass: "透传", error: "取链失败" } as Record<string, string>)[item.result]}
              </Badge>
              <span className="tabular-nums">{item.elapsed_ms} ms</span>
              <span className="min-w-0 max-w-full truncate flex-1 basis-56" title={item.path}>{item.path.split("/").pop()}</span>
              {item.reason && <span className="text-muted-foreground">{item.reason}</span>}
            </div>
          ))}
        </div>
      </Card>
    </div>
  )
}
