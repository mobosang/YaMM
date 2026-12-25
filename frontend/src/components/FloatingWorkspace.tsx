import * as React from "react"
import {
  X,
  ArrowLeft,
  ArrowRight,
  ArrowUpRight,
  Sun,
  Moon,
  Plus,
  Search,
  Image as ImageIcon,
} from "lucide-react"
import { cn } from "@/lib/utils"
import {
  NODE_BY_ID,
  TIMELINE_NODES,
  getNodeStatus,
  type PageId,
} from "@/lib/timeline-nodes"
import { getPortalRadius } from "@/lib/timeline-canvas"

interface FloatingWorkspaceProps {
  page: PageId | null
  origin: { x: number; y: number } | null
  state: any
  dark: boolean
  posterWallOpen?: boolean
  onTogglePosterWall?: () => void
  onToggleTheme: () => void
  onSelectPage: (page: PageId) => void
  onClose: () => void
  onOpenManualShare: () => void
  children: React.ReactNode
}

export function FloatingWorkspace({
  page,
  origin,
  state,
  dark,
  posterWallOpen = false,
  onTogglePosterWall,
  onToggleTheme,
  onSelectPage,
  onClose,
  onOpenManualShare,
  children,
}: FloatingWorkspaceProps) {
  const [cmdOpen, setCmdOpen] = React.useState(false)
  const [cmdQuery, setCmdQuery] = React.useState("")
  const [portalDiameter, setPortalDiameter] = React.useState(() => {
    if (typeof window === "undefined") return 760
    return Math.round(getPortalRadius(window.innerWidth, window.innerHeight) * 2 - 34)
  })

  React.useEffect(() => {
    const updateSize = () => {
      if (document.hidden || !window.innerWidth || !window.innerHeight) return
      const r = getPortalRadius(window.innerWidth, window.innerHeight)
      setPortalDiameter(Math.round(r * 2 - 34))
    }
    updateSize()
    window.addEventListener("resize", updateSize)
    window.addEventListener("pageshow", updateSize)
    document.addEventListener("visibilitychange", updateSize)
    return () => {
      window.removeEventListener("resize", updateSize)
      window.removeEventListener("pageshow", updateSize)
      document.removeEventListener("visibilitychange", updateSize)
    }
  }, [])

  React.useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") {
        e.preventDefault()
        setCmdQuery("")
        setCmdOpen((v) => !v)
      } else if (e.key === "Escape") {
        if (cmdOpen) {
          setCmdOpen(false)
        } else if (page) {
          onClose()
        }
      }
    }
    window.addEventListener("keydown", onKey)
    return () => window.removeEventListener("keydown", onKey)
  }, [cmdOpen, page, onClose])

  // Compute CSS transform-origin relative to the centered floating modal so it blooms from the clicked bubble
  const transformOrigin = React.useMemo(() => {
    if (!origin || typeof window === "undefined") return "50% 50%"
    const px = Math.max(8, Math.min(92, (origin.x / window.innerWidth) * 100))
    const py = Math.max(8, Math.min(92, (origin.y / window.innerHeight) * 100))
    return `${px.toFixed(1)}% ${py.toFixed(1)}%`
  }, [origin])

  const filteredNodes = React.useMemo(() => {
    const q = cmdQuery.trim().toLowerCase()
    if (!q) return TIMELINE_NODES
    return TIMELINE_NODES.filter(
      (n) =>
        n.label.toLowerCase().includes(q) ||
        n.enLabel.toLowerCase().includes(q) ||
        n.group.toLowerCase().includes(q) ||
        n.id.includes(q)
    )
  }, [cmdQuery])

  if (!page && !cmdOpen) return null

  const meta = page ? NODE_BY_ID[page] : null
  const Icon = meta?.icon
  const status = page ? getNodeStatus(page, state) : null

  return (
    <>
      {page && meta && Icon && (
        <>
          {/* Subtle click-outside backdrop (sits behind both the circular portal and the orbiting bubbles) */}
          <div
            className="fixed inset-0 z-20 bg-slate-950/15 dark:bg-[#02050c]/32 workspace-backdrop-enter cursor-pointer"
            onClick={onClose}
            aria-hidden="true"
          />

          {/* Concentric Circular Portal Shell framed directly inside the rotating top-down Sacred Timeline ring */}
          <div
            className="pointer-events-none fixed inset-0 z-30 flex items-center justify-center"
            role="dialog"
            aria-modal="true"
            aria-label={meta.label}
          >
            <div
              style={{
                width: `${portalDiameter}px`,
                height: `${portalDiameter}px`,
                transformOrigin,
                background: dark
                  ? "radial-gradient(circle at 50% 44%, rgba(12, 17, 34, 0.90) 0%, rgba(7, 11, 24, 0.88) 68%, rgba(4, 7, 16, 0.92) 100%)"
                  : "radial-gradient(circle at 50% 42%, rgba(255, 254, 250, 0.94) 0%, rgba(251, 248, 242, 0.90) 68%, rgba(246, 241, 232, 0.86) 100%)",
              }}
              className={cn(
                "pointer-events-auto relative flex flex-col overflow-hidden rounded-full text-foreground backdrop-blur-2xl",
                "workspace-portal-enter",
                "border border-amber-500/30 shadow-[0_0_70px_rgba(206,152,56,0.18),inset_0_0_45px_rgba(255,255,255,0.68)]",
                "dark:border-amber-200/24 dark:shadow-[0_0_90px_rgba(255,194,96,0.16),0_0_45px_rgba(130,212,255,0.08),inset_0_0_55px_rgba(255,204,112,0.05)]"
              )}
            >
              {/* Astrolabe / Chrono-Dial SVG Overlay: concentric golden hairline rings, 60 radial ticks & upper bezel arc */}
              <svg
                aria-hidden="true"
                viewBox="0 0 1000 1000"
                className="pointer-events-none absolute inset-0 h-full w-full"
              >
                {/* Outer & inner concentric chronometer hairlines */}
                <circle
                  cx="500"
                  cy="500"
                  r="486"
                  fill="none"
                  stroke={dark ? "rgba(255, 212, 134, 0.22)" : "rgba(200, 145, 40, 0.24)"}
                  strokeWidth="1.2"
                />
                <circle
                  cx="500"
                  cy="500"
                  r="462"
                  fill="none"
                  stroke={dark ? "rgba(130, 212, 255, 0.14)" : "rgba(74, 155, 224, 0.16)"}
                  strokeWidth="1"
                  strokeDasharray="4 6"
                />
                <circle
                  cx="500"
                  cy="500"
                  r="438"
                  fill="none"
                  stroke={dark ? "rgba(255, 212, 134, 0.10)" : "rgba(200, 145, 40, 0.12)"}
                  strokeWidth="0.9"
                />
                {/* 60 Precision Radial Chronometer Degree Ticks */}
                {Array.from({ length: 60 }, (_, idx) => {
                  const angle = (idx / 60) * Math.PI * 2 - Math.PI / 2
                  const major = idx % 5 === 0
                  const r1 = major ? 444 : 451
                  const r2 = 461
                  const x1 = 500 + Math.cos(angle) * r1
                  const y1 = 500 + Math.sin(angle) * r1
                  const x2 = 500 + Math.cos(angle) * r2
                  const y2 = 500 + Math.sin(angle) * r2
                  return (
                    <line
                      key={idx}
                      x1={x1}
                      y1={y1}
                      x2={x2}
                      y2={y2}
                      stroke={
                        major
                          ? dark
                            ? "rgba(255, 206, 114, 0.58)"
                            : "rgba(200, 145, 40, 0.55)"
                          : dark
                            ? "rgba(255, 212, 134, 0.22)"
                            : "rgba(200, 145, 40, 0.22)"
                      }
                      strokeWidth={major ? "2.4" : "1.1"}
                      strokeLinecap="round"
                    />
                  )
                })}
                {/* Sweeping Upper Bezel Golden Progress Arc (hugged cleanly to the inner chronometer bezel — never crosses content) */}
                <path
                  d="M 272 126 A 438 438 0 0 1 728 126"
                  fill="none"
                  stroke={dark ? "rgba(255, 204, 108, 0.20)" : "rgba(200, 145, 40, 0.20)"}
                  strokeWidth="3.5"
                  strokeLinecap="round"
                />
                <path
                  d="M 272 126 A 438 438 0 0 1 560 66"
                  fill="none"
                  stroke={dark ? "rgba(255, 204, 108, 0.78)" : "rgba(206, 146, 38, 0.74)"}
                  strokeWidth="3.5"
                  strokeLinecap="round"
                  className={status?.tone === "active" ? "animate-pulse" : undefined}
                />
              </svg>

              {/* Compact Curved Top Arc Header (Astrolabe Bezel Crown) */}
              <header
                style={{
                  width: `${Math.round(portalDiameter * 0.50)}px`,
                  paddingTop: `${Math.round(portalDiameter * 0.085)}px`,
                }}
                className="relative z-10 mx-auto flex shrink-0 flex-col items-center gap-1.5 pb-2"
              >
                {/* Centered Title Pill */}
                <div className="inline-flex items-center gap-2 rounded-full border border-amber-500/25 dark:border-amber-200/22 bg-white/75 dark:bg-white/[0.06] px-3.5 py-1 shadow-xs backdrop-blur-md">
                  <span
                    className={cn(
                      "size-2 rounded-full shrink-0",
                      status?.tone === "active"
                        ? "bg-amber-500 animate-pulse"
                        : status?.tone === "warn"
                          ? "bg-amber-600"
                          : "bg-sky-500 dark:bg-sky-400"
                    )}
                  />
                  <Icon className="size-3.5 text-amber-700 dark:text-amber-200 shrink-0" />
                  <h1 className="text-[13.5px] sm:text-[14.5px] font-semibold tracking-tight whitespace-nowrap">
                    {meta.label}
                  </h1>
                  {status && (
                    <span className="hidden sm:inline text-[11px] text-muted-foreground border-l border-amber-500/20 pl-2 whitespace-nowrap">
                      {status.text}
                    </span>
                  )}
                </div>

                {/* Compact Circular Tool Orbs + Cross-Bubble Portal Switcher */}
                <div className="flex flex-wrap items-center justify-center gap-1.5">
                  <nav
                    aria-label="时间线关联传送门"
                    className="hidden sm:flex items-center gap-1 rounded-full border border-amber-500/18 dark:border-white/10 bg-white/55 dark:bg-white/[0.04] px-1.5 py-0.5"
                  >
                    {meta.upstream.slice(0, 1).map((upId) => (
                      <button
                        key={`up-${upId}`}
                        type="button"
                        onClick={() => onSelectPage(upId)}
                        className="inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[11px] text-muted-foreground hover:bg-amber-500/10 hover:text-foreground transition-colors cursor-pointer whitespace-nowrap"
                      >
                        <ArrowLeft className="size-2.5 opacity-70" />
                        {NODE_BY_ID[upId].label}
                      </button>
                    ))}
                    {meta.downstream.slice(0, 1).map((downId) => (
                      <button
                        key={`down-${downId}`}
                        type="button"
                        onClick={() => onSelectPage(downId)}
                        className="inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[11px] text-muted-foreground hover:bg-amber-500/10 hover:text-foreground transition-colors cursor-pointer whitespace-nowrap"
                      >
                        {NODE_BY_ID[downId].label}
                        <ArrowRight className="size-2.5 opacity-70" />
                      </button>
                    ))}
                    {meta.related.slice(0, 1).map((relId) => (
                      <button
                        key={`rel-${relId}`}
                        type="button"
                        onClick={() => onSelectPage(relId)}
                        className="inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[11px] text-muted-foreground/85 hover:bg-amber-500/10 hover:text-foreground transition-colors cursor-pointer whitespace-nowrap"
                      >
                        {NODE_BY_ID[relId].label}
                        <ArrowUpRight className="size-2.5 opacity-65" />
                      </button>
                    ))}
                  </nav>

                  <div className="flex items-center gap-1">
                    <button
                      type="button"
                      onClick={() => {
                        setCmdQuery("")
                        setCmdOpen(true)
                      }}
                      title="快速跳转其他水泡 (Ctrl+K)"
                      className="grid size-6.5 place-items-center rounded-full border border-amber-500/20 dark:border-white/12 bg-white/65 dark:bg-white/[0.06] text-muted-foreground hover:text-foreground hover:bg-amber-500/12 transition-colors cursor-pointer"
                    >
                      <Search className="size-3" />
                    </button>
                    <button
                      type="button"
                      onClick={onOpenManualShare}
                      title="手动添加光鸭分享"
                      className="grid size-6.5 place-items-center rounded-full border border-amber-500/20 dark:border-white/12 bg-white/65 dark:bg-white/[0.06] text-muted-foreground hover:text-foreground hover:bg-amber-500/12 transition-colors cursor-pointer"
                    >
                      <Plus className="size-3.5" />
                    </button>
                    {onTogglePosterWall && (
                      <button
                        type="button"
                        onClick={onTogglePosterWall}
                        title="海报墙背景设置"
                        className={cn(
                          "grid size-6.5 place-items-center rounded-full border transition-colors cursor-pointer",
                          posterWallOpen
                            ? "border-amber-500/45 bg-amber-500/18 text-amber-800 dark:text-amber-200"
                            : "border-amber-500/20 dark:border-white/12 bg-white/65 dark:bg-white/[0.06] text-muted-foreground hover:text-foreground hover:bg-amber-500/12"
                        )}
                      >
                        <ImageIcon className="size-3" />
                      </button>
                    )}
                    <button
                      type="button"
                      onClick={onToggleTheme}
                      title={dark ? "切换到浅色主题" : "切换到深色主题"}
                      className="grid size-6.5 place-items-center rounded-full border border-amber-500/20 dark:border-white/12 bg-white/65 dark:bg-white/[0.06] text-muted-foreground hover:text-foreground hover:bg-amber-500/12 transition-colors cursor-pointer"
                    >
                      {dark ? <Sun className="size-3" /> : <Moon className="size-3" />}
                    </button>
                    <button
                      type="button"
                      onClick={onClose}
                      title="收起返回 3D 神圣时间线 (Esc)"
                      className="grid size-6.5 place-items-center rounded-full border border-amber-500/35 dark:border-amber-200/30 bg-amber-500/14 dark:bg-amber-300/16 text-foreground hover:bg-amber-500/24 transition-colors cursor-pointer"
                    >
                      <X className="size-3.5" />
                    </button>
                  </div>
                </div>
              </header>

              {/* Bubble-Safe Inscribed Scrollable Area (strictly inside chronometer bezel — zero text clipping) */}
              <main
                data-circular-portal
                style={{
                  width: `${Math.round(portalDiameter * 0.675)}px`,
                  marginTop: `${Math.round(portalDiameter * 0.015)}px`,
                  marginBottom: `${Math.round(portalDiameter * 0.165)}px`,
                }}
                className="relative z-10 mx-auto flex-1 min-h-0 overflow-y-auto scrollbar-none portal-scroll-mask py-3 px-2"
              >
                <div key={page} className="w-full page-enter">
                  {children}
                </div>
              </main>
            </div>
          </div>
        </>
      )}

      {/* Quick Node Switcher Palette (Ctrl+K) */}
      {cmdOpen && (
        <div
          className="fixed inset-0 z-[60] flex items-start justify-center bg-black/45 pt-[14vh] backdrop-blur-sm px-4"
          onClick={() => setCmdOpen(false)}
        >
          <div
            className="w-full max-w-md overflow-hidden rounded-2xl border border-border bg-popover/95 shadow-2xl backdrop-blur-xl"
            onClick={(e) => e.stopPropagation()}
          >
            <div className="flex items-center gap-2 border-b border-border px-3.5 py-2.5">
              <Search className="size-4 text-muted-foreground" />
              <input
                autoFocus
                value={cmdQuery}
                onChange={(e) => setCmdQuery(e.target.value)}
                placeholder="搜索时间线水泡节点…"
                className="w-full bg-transparent text-sm outline-none placeholder:text-muted-foreground"
              />
              <kbd className="rounded border border-border px-1.5 py-0.5 text-[10px] text-muted-foreground">
                ESC
              </kbd>
            </div>
            <div className="max-h-80 overflow-y-auto p-1.5">
              {filteredNodes.map((n) => {
                const NIcon = n.icon
                return (
                  <button
                    key={n.id}
                    type="button"
                    onClick={() => {
                      setCmdOpen(false)
                      onSelectPage(n.id)
                    }}
                    className={cn(
                      "flex w-full items-center gap-2.5 rounded-xl px-3 py-2 text-left text-sm transition-colors cursor-pointer",
                      page === n.id
                        ? "bg-amber-500/12 text-amber-700 dark:text-amber-200 font-medium"
                        : "hover:bg-accent"
                    )}
                  >
                    <NIcon className="size-4 opacity-80" />
                    <span className="flex-1">{n.label}</span>
                    <span className="text-[11px] text-muted-foreground">{n.group}</span>
                  </button>
                )
              })}
              {filteredNodes.length === 0 && (
                <div className="py-6 text-center text-xs text-muted-foreground">没有匹配的节点</div>
              )}
            </div>
          </div>
        </div>
      )}
    </>
  )
}
