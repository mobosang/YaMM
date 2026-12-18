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
} from "lucide-react"
import { cn } from "@/lib/utils"
import {
  NODE_BY_ID,
  TIMELINE_NODES,
  getNodeStatus,
  type PageId,
} from "@/lib/timeline-nodes"
import { getPortalRadius } from "@/components/SacredTimelineStage"

interface FloatingWorkspaceProps {
  page: PageId | null
  origin: { x: number; y: number } | null
  state: any
  dark: boolean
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
      const r = getPortalRadius(window.innerWidth, window.innerHeight)
      setPortalDiameter(Math.round(r * 2 - 34))
    }
    updateSize()
    window.addEventListener("resize", updateSize)
    return () => window.removeEventListener("resize", updateSize)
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
              }}
              className={cn(
                "pointer-events-auto relative flex flex-col overflow-hidden rounded-full",
                "workspace-portal-enter",
                // Luxury Yggdrasil Emerald × Sacred Timeline Gold optical-glass circular portal
                "border border-amber-500/30 bg-[#f8fbf9]/92 text-foreground shadow-[0_0_70px_rgba(206,152,56,0.18),inset_0_0_40px_rgba(255,255,255,0.65)] backdrop-blur-2xl",
                "dark:border-amber-200/22 dark:bg-[#07110e]/90 dark:shadow-[0_0_90px_rgba(255,194,96,0.16),0_0_45px_rgba(16,185,129,0.12),inset_0_0_50px_rgba(16,185,129,0.06)]"
              )}
            >
              {/* Inner Sacred Timeline luminous hairline ring */}
              <div className="pointer-events-none absolute inset-[3px] rounded-full border border-emerald-500/18 dark:border-amber-200/14" />

              {/* Compact Curved Top Header (mathematically inscribed in upper arc — never clipped) */}
              <header
                style={{
                  width: `${Math.round(portalDiameter * 0.56)}px`,
                  paddingTop: `${Math.round(portalDiameter * 0.068)}px`,
                }}
                className="relative z-10 mx-auto flex shrink-0 flex-col items-center gap-2 border-b border-emerald-950/8 dark:border-emerald-200/10 pb-2.5"
              >
                <div className="flex w-full items-center justify-between gap-2">
                  {/* Left: Current Node Orb + Title */}
                  <div className="flex items-center gap-2 min-w-0">
                    <div
                      className={cn(
                        "grid size-7 sm:size-8 shrink-0 place-items-center rounded-full border shadow-sm",
                        "border-emerald-600/30 bg-gradient-to-br from-emerald-500/15 to-amber-400/15 text-emerald-700",
                        "dark:border-emerald-300/30 dark:from-emerald-400/20 dark:to-amber-300/20 dark:text-emerald-200 dark:shadow-[0_0_16px_rgba(52,211,153,0.22)]"
                      )}
                    >
                      <Icon className="size-3.5 sm:size-4 stroke-[1.7]" />
                    </div>
                    <div className="min-w-0">
                      <div className="flex items-center gap-1.5">
                        <h1 className="text-[13.5px] sm:text-[15px] font-semibold tracking-tight truncate">
                          {meta.label}
                        </h1>
                        {status && (
                          <span
                            className={cn(
                              "hidden md:inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[10.5px] font-medium border shrink-0",
                              status.tone === "active"
                                ? "border-amber-500/35 bg-amber-500/12 text-amber-700 dark:text-amber-200"
                                : status.tone === "warn"
                                  ? "border-amber-500/40 bg-amber-500/15 text-amber-700 dark:text-amber-300"
                                  : "border-border/80 bg-secondary/70 text-muted-foreground"
                            )}
                          >
                            <span
                              className={cn(
                                "size-1.5 rounded-full",
                                status.tone === "active"
                                  ? "bg-amber-400 animate-pulse"
                                  : status.tone === "warn"
                                    ? "bg-amber-500"
                                    : "bg-emerald-500"
                              )}
                            />
                            {status.text}
                          </span>
                        )}
                      </div>
                    </div>
                  </div>

                  {/* Right: Quick Tools & Close back to 3D Tilted Timeline Ring */}
                  <div className="flex items-center gap-1 shrink-0">
                    <button
                      type="button"
                      onClick={() => {
                        setCmdQuery("")
                        setCmdOpen(true)
                      }}
                      title="快速跳转其他水泡 (Ctrl+K)"
                      className="grid size-7 place-items-center rounded-full border border-slate-900/10 dark:border-white/10 bg-slate-900/[0.03] dark:bg-white/[0.05] text-muted-foreground hover:text-foreground hover:bg-slate-900/6 dark:hover:bg-white/10 transition-colors cursor-pointer"
                    >
                      <Search className="size-3.5" />
                    </button>
                    <button
                      type="button"
                      onClick={onOpenManualShare}
                      title="手动添加光鸭分享"
                      className="grid size-7 place-items-center rounded-full border border-slate-900/10 dark:border-white/10 text-muted-foreground hover:text-foreground hover:bg-slate-900/6 dark:hover:bg-white/10 transition-colors cursor-pointer"
                    >
                      <Plus className="size-3.5" />
                    </button>
                    <button
                      type="button"
                      onClick={onToggleTheme}
                      title={dark ? "切换到浅色主题" : "切换到深色主题"}
                      className="grid size-7 place-items-center rounded-full border border-slate-900/10 dark:border-white/10 text-muted-foreground hover:text-foreground hover:bg-slate-900/6 dark:hover:bg-white/10 transition-colors cursor-pointer"
                    >
                      {dark ? <Sun className="size-3.5" /> : <Moon className="size-3.5" />}
                    </button>
                    <button
                      type="button"
                      onClick={onClose}
                      title="收起返回 3D 神圣时间线 (Esc)"
                      className="grid size-7 place-items-center rounded-full border border-amber-500/25 dark:border-amber-200/25 bg-amber-500/10 dark:bg-amber-300/12 text-foreground hover:bg-amber-500/20 dark:hover:bg-amber-300/22 transition-colors cursor-pointer"
                    >
                      <X className="size-3.5" />
                    </button>
                  </div>
                </div>

                {/* Compact Cross-Bubble Timeline Portal Switcher */}
                <nav
                  aria-label="时间线关联传送门"
                  className="hidden sm:flex items-center gap-1 rounded-full border border-slate-900/8 dark:border-white/10 bg-slate-900/[0.03] dark:bg-white/[0.04] px-1.5 py-0.5 max-w-full overflow-x-auto scrollbar-none"
                >
                  {meta.upstream.slice(0, 1).map((upId) => (
                    <button
                      key={`up-${upId}`}
                      type="button"
                      onClick={() => onSelectPage(upId)}
                      className="inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[11px] text-muted-foreground hover:bg-slate-900/6 dark:hover:bg-white/10 hover:text-foreground transition-colors cursor-pointer whitespace-nowrap"
                    >
                      <ArrowLeft className="size-2.5 opacity-70" />
                      {NODE_BY_ID[upId].label}
                    </button>
                  ))}

                  <span className="inline-flex items-center gap-1 rounded-full border border-amber-500/35 bg-amber-500/12 dark:border-amber-200/30 dark:bg-amber-300/14 px-2.5 py-0.5 text-[11px] font-semibold text-amber-800 dark:text-amber-100 whitespace-nowrap">
                    <span className="size-1.5 rounded-full bg-amber-500 dark:bg-amber-200" />
                    {meta.label}
                  </span>

                  {meta.downstream.slice(0, 1).map((downId) => (
                    <button
                      key={`down-${downId}`}
                      type="button"
                      onClick={() => onSelectPage(downId)}
                      className="inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[11px] text-muted-foreground hover:bg-slate-900/6 dark:hover:bg-white/10 hover:text-foreground transition-colors cursor-pointer whitespace-nowrap"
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
                      className="inline-flex items-center gap-1 rounded-full px-2 py-0.5 text-[11px] text-muted-foreground/85 hover:bg-slate-900/6 dark:hover:bg-white/10 hover:text-foreground transition-colors cursor-pointer whitespace-nowrap"
                    >
                      {NODE_BY_ID[relId].label}
                      <ArrowUpRight className="size-2.5 opacity-65" />
                    </button>
                  ))}
                </nav>
              </header>

              {/* Mathematically-Inscribed Safe-Zone Scrollable Body (Zero clipped corners, Zero ugly scrollbar) */}
              <main
                style={{
                  width: `${Math.round(portalDiameter * 0.715)}px`,
                  marginBottom: `${Math.round(portalDiameter * 0.145)}px`,
                }}
                className="relative mx-auto flex-1 min-h-0 overflow-y-auto scrollbar-none portal-scroll-mask py-4 px-1"
              >
                <div key={page} className="w-full page-enter">
                  {children}
                </div>
              </main>

              {/* Soft lower circular arc fade so scrolling content melts into the Sacred Timeline rim */}
              <div className="pointer-events-none absolute inset-x-0 bottom-0 h-12 bg-gradient-to-t from-[#f8fbf9] via-[#f8fbf9]/75 to-transparent dark:from-[#07110e] dark:via-[#07110e]/75" />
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
