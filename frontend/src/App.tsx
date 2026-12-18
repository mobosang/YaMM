import * as React from "react"
import { Toaster, toast } from "@/components/ui/toaster"
import { api } from "@/lib/api"
import { type PageId } from "@/lib/timeline-nodes"
import { SacredTimelineStage } from "@/components/SacredTimelineStage"
import { FloatingWorkspace } from "@/components/FloatingWorkspace"
import {
  PosterWallBackground,
  PosterWallPopover,
  loadPosterWallConfig,
  savePosterWallConfig,
  type PosterWallConfig,
} from "@/components/PosterWallBackground"
import { Sheet } from "@/components/ui/sheet"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { OverviewPage } from "@/pages/OverviewPage"
import { JobsPage } from "@/pages/JobsPage"
import { SourcesPage } from "@/pages/SourcesPage"
import { OrganizerPage } from "@/pages/OrganizerPage"
import { StrmPage } from "@/pages/StrmPage"
import { OmCachePage } from "@/pages/OmCachePage"
import { CleanupPage } from "@/pages/CleanupPage"
import { TelegramPage } from "@/pages/TelegramPage"
import { CloudPage } from "@/pages/CloudPage"
import { MediaPage } from "@/pages/MediaPage"

const VALID_PAGES = new Set<PageId>([
  "overview",
  "jobs",
  "sources",
  "organizer",
  "strm",
  "om-cache",
  "cleanup",
  "telegram",
  "cloud",
  "media",
])

function readHashPage(hash: string): PageId | null {
  if (!hash || hash === "#" || hash === "#home") return null
  if (hash.startsWith("#organizer/")) return "organizer"
  if (hash.startsWith("#strm/")) return "strm"
  const h = hash.replace(/^#/, "") as PageId
  return VALID_PAGES.has(h) ? h : null
}

export function App() {
  const [route, setRoute] = React.useState(() => window.location.hash)
  const page = readHashPage(route)
  const [bloomOrigin, setBloomOrigin] = React.useState<{ x: number; y: number } | null>(null)
  const [dark, setDark] = React.useState(() => {
    const saved = localStorage.getItem("yamm-theme")
    return saved ? saved === "dark" : true
  })

  const [jobFilter, setJobFilter] = React.useState<string>("all")
  const [state, setState] = React.useState<any>(null)
  const stateSeqRef = React.useRef(0)
  const [mountSaving, setMountSaving] = React.useState(false)
  const mountSaveSeqRef = React.useRef(0)
  const [manualOpen, setManualOpen] = React.useState(false)
  const [manualLink, setManualLink] = React.useState("")
  const [manualSubmitting, setManualSubmitting] = React.useState(false)
  const [posterCfg, setPosterCfg] = React.useState<PosterWallConfig>(() => loadPosterWallConfig())
  const [posterWallOpen, setPosterWallOpen] = React.useState(false)
  const [posterRefreshSeq, setPosterRefreshSeq] = React.useState(0)
  const [hasPosters, setHasPosters] = React.useState(false)

  const updatePosterCfg = React.useCallback((next: PosterWallConfig) => {
    setPosterCfg(next)
    savePosterWallConfig(next)
  }, [])

  React.useEffect(() => {
    document.documentElement.classList.toggle("dark", dark)
    document.documentElement.removeAttribute("data-skin")
    localStorage.setItem("yamm-theme", dark ? "dark" : "light")
  }, [dark])

  const loadState = React.useCallback(async (): Promise<boolean> => {
    const seq = ++stateSeqRef.current
    try {
      const s = await api<any>("/api/state")
      if (seq === stateSeqRef.current) {
        setState(s)
      }
      return true
    } catch {
      return false
    }
  }, [])

  const patchState = React.useCallback((patch: Record<string, any>) => {
    stateSeqRef.current++
    setState((prev: any) => (prev ? { ...prev, ...patch } : prev))
  }, [])

  const saveGuangyaMount = React.useCallback(
    async (path: string): Promise<{ path?: string; refreshed: boolean } | null> => {
      if (mountSaving) return null
      const seq = ++mountSaveSeqRef.current
      setMountSaving(true)
      try {
        const res = await api<{ guangya_mount?: string }>("/api/settings/guangya-mount", {
          method: "POST",
          body: JSON.stringify({ path }),
        })
        if (seq !== mountSaveSeqRef.current) return null
        if (res?.guangya_mount) {
          patchState({ guangya_mount: res.guangya_mount })
        }
        toast.success("已更新光鸭挂载根路径")
        const refreshed = await loadState()
        return { path: res?.guangya_mount, refreshed }
      } catch (e: any) {
        if (seq === mountSaveSeqRef.current) {
          toast.error(e.message)
        }
        return null
      } finally {
        if (seq === mountSaveSeqRef.current) {
          setMountSaving(false)
        }
      }
    },
    [mountSaving, patchState, loadState]
  )

  React.useEffect(() => {
    let alive = true
    let timer: number | undefined
    const tick = async () => {
      await loadState()
      if (alive) {
        timer = window.setTimeout(tick, 5000)
      }
    }
    tick()
    return () => {
      alive = false
      if (timer !== undefined) window.clearTimeout(timer)
    }
  }, [loadState])

  React.useEffect(() => {
    const onHash = () => setRoute(window.location.hash)
    window.addEventListener("hashchange", onHash)
    return () => window.removeEventListener("hashchange", onHash)
  }, [])

  const navigate = React.useCallback(
    (nextPage: PageId, nextJobFilter?: string, origin?: { x: number; y: number }) => {
      if (nextJobFilter) setJobFilter(nextJobFilter)
      if (origin) setBloomOrigin(origin)
      window.location.hash = nextPage
      setRoute(window.location.hash)
    },
    []
  )

  const closeWorkspace = React.useCallback(() => {
    window.history.replaceState(null, "", window.location.pathname + window.location.search)
    setRoute("")
  }, [])

  const submitManualShare = async () => {
    if (!manualLink.trim() || manualSubmitting) return
    setManualSubmitting(true)
    try {
      const res = await api<{ created: boolean; job_id: number; status: string }>("/api/jobs/manual", {
        method: "POST",
        body: JSON.stringify({ text: manualLink.trim() }),
      })
      setManualLink("")
      setManualOpen(false)
      if (res.created) {
        toast.success(`已加入转存队列（任务 #${res.job_id}）`)
      } else {
        toast.info(`手动添加与原任务 #${res.job_id}（${res.status}）重复，已跳过`)
      }
      loadState()
    } catch (e: any) {
      toast.error(e.message)
    } finally {
      setManualSubmitting(false)
    }
  }

  return (
    <>
      <PosterWallBackground
        config={posterCfg}
        dark={dark}
        refreshSeq={posterRefreshSeq}
        onHasPostersChange={setHasPosters}
      />

      <SacredTimelineStage
        activePage={page}
        state={state}
        dark={dark}
        posterWallActive={posterCfg.enabled && hasPosters}
        posterWallOpen={posterWallOpen}
        onTogglePosterWall={() => setPosterWallOpen((v) => !v)}
        onToggleTheme={() => setDark((d) => !d)}
        onSelectPage={(nextPage, origin) => navigate(nextPage, undefined, origin)}
        onOpenManualShare={() => setManualOpen(true)}
      />

      <FloatingWorkspace
        page={page}
        origin={bloomOrigin}
        state={state}
        dark={dark}
        posterWallOpen={posterWallOpen}
        onTogglePosterWall={() => setPosterWallOpen((v) => !v)}
        onToggleTheme={() => setDark((d) => !d)}
        onSelectPage={(nextPage) => navigate(nextPage)}
        onClose={closeWorkspace}
        onOpenManualShare={() => setManualOpen(true)}
      >
        {state?.cloud?.expired && (
          <div
            role="alert"
            className="mb-4 rounded-xl border border-red-400/40 bg-red-500/10 p-4 text-sm text-red-700 dark:text-red-200"
          >
            光鸭授权已失效。播放时将尝试 CD2 取链，转存和原生清理仍需重新授权。
            <a className="ml-2 font-medium underline" href="#cloud">
              重新扫码
            </a>
            <p className="mt-1 opacity-90">
              原账号验证通过后自动恢复排队转存，无需重新保存原生取链设置。
            </p>
          </div>
        )}
        {state?.cloud?.path_error && (
          <div
            role="alert"
            className="mb-4 rounded-xl border border-amber-400/40 bg-amber-500/10 p-4 text-sm text-amber-800 dark:text-amber-200"
          >
            最近一次额外目录查询失败。{state.cloud.path_error}。请先检查 CD2 中的光鸭挂载是否需要重新登录，再核对 NovaEmby 调用令牌和 FindFileByPath 权限。
          </div>
        )}
        {page === "overview" && (
          <OverviewPage
            state={state}
            onRefresh={loadState}
            onNavigate={(p, f) => navigate(p, f)}
            onOpenManualShare={() => setManualOpen(true)}
          />
        )}
        {page === "jobs" && <JobsPage initialFilter={jobFilter} />}
        {page === "sources" && <SourcesPage state={state} onRefresh={loadState} />}
        {page === "organizer" && <OrganizerPage route={route} />}
        {page === "strm" && <StrmPage key={route} route={route} />}
        {page === "om-cache" && <OmCachePage />}
        {page === "cleanup" && <CleanupPage state={state} onRefresh={loadState} />}
        {page === "telegram" && <TelegramPage state={state} onRefresh={loadState} />}
        {page === "cloud" && (
          <CloudPage
            state={state}
            onRefresh={loadState}
            mountSaving={mountSaving}
            onSaveMount={saveGuangyaMount}
          />
        )}
        {page === "media" && <MediaPage />}
      </FloatingWorkspace>

      <Sheet
        open={manualOpen}
        onOpenChange={setManualOpen}
        title="手动添加光鸭分享"
        description={`将保存到默认目录：${state?.target?.name || "/"}`}
        footer={
          <>
            <Button variant="outline" onClick={() => setManualOpen(false)}>
              取消
            </Button>
            <Button disabled={manualSubmitting} onClick={submitManualShare}>
              加入转存队列
            </Button>
          </>
        }
      >
        <div className="flex flex-col gap-2">
          <label className="text-xs font-medium">分享链接（可附提取码）</label>
          <Input
            autoFocus
            value={manualLink}
            onChange={(e) => setManualLink(e.target.value)}
            placeholder="https://www.guangyapan.com/s/…"
            onKeyDown={(e) => {
              if (e.key === "Enter") submitManualShare()
            }}
          />
          <p className="text-xs text-muted-foreground">
            与 Telegram 监听任务共用转存队列、去重规则及每日额度上限。
          </p>
        </div>
      </Sheet>

      <PosterWallPopover
        open={posterWallOpen}
        config={posterCfg}
        onChange={updatePosterCfg}
        onRefresh={() => setPosterRefreshSeq((n) => n + 1)}
        onClose={() => setPosterWallOpen(false)}
      />

      <Toaster />
    </>
  )
}

export default App
