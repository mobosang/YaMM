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
        <div
          className="fixed inset-0 z-50 flex items-center justify-center p-2.5 sm:p-5 md:p-7"
          role="dialog"
          aria-modal="true"
          aria-label={meta.label}
        >
          {/* Clickable blurred ambient backdrop — returns smoothly to the Sacred Timeline Ring */}
          <div
            className="fixed inset-0 bg-slate-950/25 dark:bg-[#02040a]/55 backdrop-blur-[6px] workspace-backdrop-enter"
            onClick={onClose}
          />

          {/* Suspended Liquid-Glass Floating Workspace (Loki S2 Yggdrasil × Sacred Timeline) */}
          <div
            key={page}
            style={{ transformOrigin }}
            className={cn(
              "relative z-10 flex h-[90vh] sm:h-[86vh] w-full max-w-[1360px] flex-col overflow-hidden rounded-[26px]",
              "workspace-bloom-enter",
              // Luxury Yggdrasil Emerald × Sacred Timeline Gold glass shell
              "border border-emerald-950/12 bg-[#f8fbf9]/90 text-foreground shadow-[0_28px_90px_rgba(12,32,26,0.16)] backdrop-blur-2xl",
              "dark:border-emerald-200/14 dark:bg-[#091210]/88 dark:shadow-[0_32px_100px_rgba(0,0,0,0.78),0_0_60px_rgba(16,185,129,0.08)]"
            )}
          >
            {/* Signature Yggdrasil Emerald -> Sacred Timeline Gold top-edge refraction hairline */}
            <div className="pointer-events-none absolute inset-x-0 top-0 h-[1.5px] bg-gradient-to-r from-transparent via-emerald-400/75 to-amber-300/75 opacity-85 dark:opacity-95" />

            {/* Top Glass Header with Cross-Bubble Timeline Portals */}
            <header className="flex shrink-0 flex-wrap items-center justify-between gap-2.5 border-b border-emerald-950/8 dark:border-emerald-200/10 px-4 sm:px-6 py-3.5">
              {/* Left: Current Node Orb + Title */}
              <div className="flex items-center gap-3 min-w-0">
                <div
                  className={cn(
                    "grid size-9 shrink-0 place-items-center rounded-full border shadow-sm",
                    "border-emerald-600/30 bg-gradient-to-br from-emerald-500/15 to-amber-400/15 text-emerald-700",
                    "dark:border-emerald-300/30 dark:from-emerald-400/20 dark:to-amber-300/20 dark:text-emerald-200 dark:shadow-[0_0_18px_rgba(52,211,153,0.22)]"
                  )}
                >
                  <Icon className="size-4.5 stroke-[1.7]" />
                </div>
                <div className="min-w-0">
                  <div className="flex items-center gap-2">
                    <h1 className="text-[15px] font-semibold tracking-tight truncate">
                      {meta.label}
                    </h1>
                    <span className="hidden sm:inline text-xs text-muted-foreground font-mono">
                      {meta.enLabel}
                    </span>
                    {status && (
                      <span
                        className={cn(
                          "hidden md:inline-flex items-center gap-1.5 rounded-full px-2.5 py-0.5 text-[11px] font-medium border",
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

              {/* Center: Cross-Bubble Timeline Portal Switcher (Upstream / Current / Downstream / Branch) */}
              <nav
                aria-label="时间线关联传送门"
                className="hidden lg:flex items-center gap-1 rounded-full border border-slate-900/8 dark:border-white/10 bg-slate-900/[0.03] dark:bg-white/[0.04] px-1.5 py-1"
              >
                {meta.upstream.slice(0, 2).map((upId) => (
                  <button
                    key={`up-${upId}`}
                    type="button"
                    onClick={() => onSelectPage(upId)}
                    className="inline-flex items-center gap-1 rounded-full px-2.5 py-1 text-xs text-muted-foreground hover:bg-slate-900/6 dark:hover:bg-white/10 hover:text-foreground transition-colors cursor-pointer"
                  >
                    <ArrowLeft className="size-3 opacity-70" />
                    {NODE_BY_ID[upId].label}
                  </button>
                ))}

                <span className="inline-flex items-center gap-1.5 rounded-full border border-amber-500/35 bg-amber-500/12 dark:border-amber-200/30 dark:bg-amber-300/14 px-3 py-1 text-xs font-semibold text-amber-800 dark:text-amber-100">
                  <span className="size-1.5 rounded-full bg-amber-500 dark:bg-amber-200" />
                  {meta.label}
                </span>

                {meta.downstream.slice(0, 2).map((downId) => (
                  <button
                    key={`down-${downId}`}
                    type="button"
                    onClick={() => onSelectPage(downId)}
                    className="inline-flex items-center gap-1 rounded-full px-2.5 py-1 text-xs text-muted-foreground hover:bg-slate-900/6 dark:hover:bg-white/10 hover:text-foreground transition-colors cursor-pointer"
                  >
                    {NODE_BY_ID[downId].label}
                    <ArrowRight className="size-3 opacity-70" />
                  </button>
                ))}

                {meta.related.slice(0, 1).map((relId) => (
                  <button
                    key={`rel-${relId}`}
                    type="button"
                    onClick={() => onSelectPage(relId)}
                    className="inline-flex items-center gap-1 rounded-full px-2.5 py-1 text-xs text-muted-foreground/85 hover:bg-slate-900/6 dark:hover:bg-white/10 hover:text-foreground transition-colors cursor-pointer"
                  >
                    {NODE_BY_ID[relId].label}
                    <ArrowUpRight className="size-3 opacity-65" />
                  </button>
                ))}
              </nav>

              {/* Right: Quick Tools & Close back to Timeline Ring */}
              <div className="flex items-center gap-1.5">
                <button
                  type="button"
                  onClick={() => {
                    setCmdQuery("")
                    setCmdOpen(true)
                  }}
                  title="快速跳转其他水泡 (Ctrl+K)"
                  className="inline-flex items-center gap-1.5 rounded-full border border-slate-900/10 dark:border-white/10 bg-slate-900/[0.03] dark:bg-white/[0.05] px-2.5 py-1.5 text-xs text-muted-foreground hover:text-foreground hover:bg-slate-900/6 dark:hover:bg-white/10 transition-colors cursor-pointer"
                >
                  <Search className="size-3.5" />
                  <span className="hidden sm:inline">切换节点</span>
                </button>
                <button
                  type="button"
                  onClick={onOpenManualShare}
                  title="手动添加光鸭分享"
                  className="grid size-8 place-items-center rounded-full border border-slate-900/10 dark:border-white/10 text-muted-foreground hover:text-foreground hover:bg-slate-900/6 dark:hover:bg-white/10 transition-colors cursor-pointer"
                >
                  <Plus className="size-4" />
                </button>
                <button
                  type="button"
                  onClick={onToggleTheme}
                  title={dark ? "切换到浅色主题" : "切换到深色主题"}
                  className="grid size-8 place-items-center rounded-full border border-slate-900/10 dark:border-white/10 text-muted-foreground hover:text-foreground hover:bg-slate-900/6 dark:hover:bg-white/10 transition-colors cursor-pointer"
                >
                  {dark ? <Sun className="size-3.5" /> : <Moon className="size-3.5" />}
                </button>
                <button
                  type="button"
                  onClick={onClose}
                  title="收起返回神圣时间线 (Esc)"
                  className="grid size-8 place-items-center rounded-full border border-slate-900/10 dark:border-white/14 bg-slate-900/[0.04] dark:bg-white/[0.08] text-foreground hover:bg-slate-900/10 dark:hover:bg-white/16 transition-colors cursor-pointer"
                >
                  <X className="size-4" />
                </button>
              </div>
            </header>

            {/* Scrollable Page Content */}
            <main className="flex-1 overflow-y-auto px-4 sm:px-6 md:px-7 py-5">
              <div className="mx-auto max-w-[1220px] page-enter">{children}</div>
            </main>
          </div>
        </div>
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
