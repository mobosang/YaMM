import * as React from "react"
import {
  LayoutDashboard,
  ClipboardList,
  Radio,
  ListChecks,
  TvMinimalPlay,
  Database,
  Trash2,
  Send,
  Cloud,
  MonitorPlay,
  PanelLeft,
  Search,
  Sun,
  Moon,
  ChevronDown,
  Menu,
  X,
} from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { cn } from "@/lib/utils"
import { Badge } from "@/components/ui/badge"
import { YammLogo } from "@/components/ui/yamm-logo"

export type PageId =
  | "overview"
  | "jobs"
  | "sources"
  | "organizer"
  | "strm"
  | "om-cache"
  | "cleanup"
  | "telegram"
  | "cloud"
  | "media"

export const NAV_GROUPS: {
  label: string
  items: { id: PageId; label: string; icon: React.ComponentType<{ className?: string }> }[]
}[] = [
  {
    label: "监控与任务",
    items: [
      { id: "overview", label: "概览", icon: LayoutDashboard },
      { id: "jobs", label: "转存记录", icon: ClipboardList },
    ],
  },
  {
    label: "自动化流水线",
    items: [
      { id: "sources", label: "监听来源", icon: Radio },
      { id: "organizer", label: "自动整理", icon: ListChecks },
      { id: "strm", label: "STRM 生成", icon: TvMinimalPlay },
      { id: "om-cache", label: "OM 缓存中心", icon: Database },
      { id: "cleanup", label: "自动清理", icon: Trash2 },
    ],
  },
  {
    label: "连接与集成",
    items: [
      { id: "telegram", label: "Telegram", icon: Send },
      { id: "cloud", label: "光鸭云盘", icon: Cloud },
      { id: "media", label: "NovaEmby 集成", icon: MonitorPlay },
    ],
  },
]

const SKINS = [
  { id: "neutral", label: "极简石墨", color: "#52525b" },
  { id: "mint", label: "薄荷青釉", color: "#14b8a6" },
  { id: "sky", label: "晴空蔚蓝", color: "#38bdf8" },
  { id: "sage", label: "鼠尾草绿", color: "#4ade80" },
  { id: "peach", label: "蜜桃珊瑚", color: "#fb7185" },
] as const

interface AppShellProps {
  page: PageId
  onPageChange: (page: PageId) => void
  state: any
  onOpenManualShare?: () => void
  children: React.ReactNode
}

export function AppShell({ page, onPageChange, state, onOpenManualShare, children }: AppShellProps) {
  const [collapsed, setCollapsed] = React.useState(false)
  const [mobileOpen, setMobileOpen] = React.useState(false)
  const [dark, setDark] = React.useState(() => {
    const saved = localStorage.getItem("yamm-theme")
    return saved ? saved === "dark" : true
  })
  const [skin, setSkin] = React.useState(() => localStorage.getItem("yamm-skin") || "mint")
  const [skinOpen, setSkinOpen] = React.useState(false)
  const [cmdOpen, setCmdOpen] = React.useState(false)
  const [cmdQuery, setCmdQuery] = React.useState("")

  React.useEffect(() => {
    document.documentElement.classList.toggle("dark", dark)
    localStorage.setItem("yamm-theme", dark ? "dark" : "light")
  }, [dark])

  React.useEffect(() => {
    if (skin === "neutral") {
      document.documentElement.removeAttribute("data-skin")
    } else {
      document.documentElement.setAttribute("data-skin", skin)
    }
    localStorage.setItem("yamm-skin", skin)
  }, [skin])

  React.useEffect(() => {
    const close = () => setSkinOpen(false)
    window.addEventListener("click", close)
    return () => window.removeEventListener("click", close)
  }, [])

  React.useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      if ((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === "k") {
        e.preventDefault()
        setCmdQuery("")
        setCmdOpen((v) => !v)
      } else if (e.key === "Escape") {
        setCmdOpen(false)
        setMobileOpen(false)
      }
    }
    window.addEventListener("keydown", onKey)
    return () => window.removeEventListener("keydown", onKey)
  }, [])

  const currentMeta = React.useMemo(() => {
    for (const g of NAV_GROUPS) {
      const found = g.items.find((i) => i.id === page)
      if (found) return { group: g.label, label: found.label }
    }
    return { group: "YaMM", label: page }
  }, [page])

  const counts = state?.counts || {}
  const attentionCount = (counts.failed || 0) + (counts.uncertain || 0)
  const tgOnline = state?.telegram?.state === "connected" || state?.telegram?.state === "authorized"
  const cloudConfigured = Boolean(state?.cloud?.configured && !state?.cloud?.expired)
  const currentSkin = SKINS.find((s) => s.id === skin) || SKINS[1]

  const navContent = (isMobile = false) => (
    <>
      <button
        type="button"
        onClick={() => {
          onPageChange("overview")
          if (isMobile) setMobileOpen(false)
        }}
        className={cn(
          "flex items-center gap-2.5 rounded-lg p-1.5 text-left hover:bg-sidebar-accent transition-colors cursor-pointer w-full",
          collapsed && !isMobile && "justify-center"
        )}
      >
        <div className="shrink-0 overflow-hidden rounded-lg">
          <YammLogo size={32} />
        </div>
        {(!collapsed || isMobile) && (
          <div className="min-w-0 flex-1">
            <div className="text-[13px] font-semibold leading-tight truncate">鸭妈妈 YaMM</div>
            {state?.version && (
              <div title={state.version} className="text-[11px] text-muted-foreground font-mono mt-0.5 truncate">
                {state.version}
              </div>
            )}
          </div>
        )}
      </button>

      <div className="flex-1 overflow-y-auto mt-3 flex flex-col gap-4">
        {NAV_GROUPS.map((group) => (
          <div key={group.label}>
            {(!collapsed || isMobile) && (
              <div className="px-2 pb-1 text-[11px] font-medium text-muted-foreground tracking-wide">
                {group.label}
              </div>
            )}
            <div className="flex flex-col gap-0.5">
              {group.items.map((item) => {
                const Icon = item.icon
                const active = page === item.id
                return (
                  <button
                    key={item.id}
                    type="button"
                    onClick={() => {
                      onPageChange(item.id)
                      if (isMobile) setMobileOpen(false)
                    }}
                    title={collapsed && !isMobile ? item.label : undefined}
                    className={cn(
                      "group flex items-center gap-2.5 w-full rounded-md px-2.5 py-1.75 text-[13px] font-medium transition-[background-color,color,transform] duration-120 active:scale-[0.98] cursor-pointer text-left",
                      active
                        ? "bg-sidebar-accent text-foreground font-semibold"
                        : "text-muted-foreground hover:bg-sidebar-accent hover:text-sidebar-accent-foreground",
                      collapsed && !isMobile && "justify-center px-2"
                    )}
                  >
                    <Icon className="size-4 shrink-0 stroke-[1.65] transition-transform duration-200 group-hover:translate-x-[1.5px]" />
                    {(!collapsed || isMobile) && <span className="truncate">{item.label}</span>}
                    {item.id === "jobs" && attentionCount > 0 && (!collapsed || isMobile) && (
                      <span className="ml-auto rounded-full bg-red-500/15 px-1.5 py-0.5 text-[11px] font-semibold text-red-500 tabular-nums">
                        {attentionCount}
                      </span>
                    )}
                  </button>
                )
              })}
            </div>
          </div>
        ))}
      </div>

      {(!collapsed || isMobile) && (
        <div className="mt-2.5 border-t border-sidebar-border pt-2.5 flex flex-col gap-1.5">
          <div className="flex items-center justify-between px-2 py-0.5 text-xs text-muted-foreground">
            <span>Telegram</span>
            <Badge variant={tgOnline ? "success" : "outline"} dot>
              {tgOnline ? "在线" : state?.telegram?.state || "未登录"}
            </Badge>
          </div>
          <div className="flex items-center justify-between px-2 py-0.5 text-xs text-muted-foreground">
            <span>光鸭云盘</span>
            <Badge variant={cloudConfigured ? "success" : "warning"} dot>
              {state?.cloud?.expired ? "需重新扫码" : cloudConfigured ? "已授权" : "未登录"}
            </Badge>
          </div>
        </div>
      )}
    </>
  )

  return (
    <div className="flex min-h-screen w-full bg-sidebar text-foreground">
      {/* Desktop Sidebar */}
      <aside
        className={cn(
          "hidden md:flex shrink-0 flex-col py-3 px-2.5 bg-sidebar text-sidebar-foreground transition-[width] duration-200 select-none",
          collapsed ? "w-16 px-2" : "w-[248px]"
        )}
      >
        {navContent(false)}
      </aside>

      {/* Mobile Drawer */}
      {mobileOpen && (
        <div className="fixed inset-0 z-50 flex md:hidden">
          <div className="fixed inset-0 bg-black/55 backdrop-blur-[2px]" onClick={() => setMobileOpen(false)} />
          <aside className="relative z-10 flex w-64 flex-col bg-sidebar p-3 border-r border-border">
            <button
              type="button"
              onClick={() => setMobileOpen(false)}
              className="absolute right-2.5 top-2.5 grid size-7 place-items-center rounded-md text-muted-foreground hover:bg-accent"
            >
              <X className="size-4" />
            </button>
            {navContent(true)}
          </aside>
        </div>
      )}

      {/* Main Inset */}
      <div className="flex-1 min-w-0 md:p-2 md:pl-0 flex">
        <div className="flex-1 min-w-0 bg-[var(--canvas)] md:border md:border-border md:rounded-[14px] flex flex-col overflow-hidden">
          <header className="h-[52px] shrink-0 border-b border-border bg-background px-4 md:px-5 flex items-center justify-between gap-3">
            <div className="flex items-center gap-2.5 min-w-0">
              <button
                type="button"
                onClick={() => setMobileOpen(true)}
                className="grid md:hidden size-7.5 place-items-center rounded-md text-muted-foreground hover:bg-accent hover:text-foreground cursor-pointer"
              >
                <Menu className="size-4" />
              </button>
              <button
                type="button"
                onClick={() => setCollapsed((v) => !v)}
                title="折叠侧边栏"
                className="hidden md:grid size-7.5 place-items-center rounded-md text-muted-foreground hover:bg-accent hover:text-foreground cursor-pointer"
              >
                <PanelLeft className="size-4" />
              </button>
              <div className="h-4 w-px bg-border" />
              <div className="flex items-center gap-1.5 text-[13px] text-muted-foreground truncate">
                <span className="hidden sm:inline">YaMM</span>
                <span className="hidden sm:inline">/</span>
                <span className="hidden sm:inline">{currentMeta.group}</span>
                <span className="hidden sm:inline">/</span>
                <span className="text-foreground font-medium truncate">{currentMeta.label}</span>
              </div>
            </div>

            <div className="flex items-center gap-2">
              <button
                type="button"
                onClick={() => {
                  setCmdQuery("")
                  setCmdOpen(true)
                }}
                className="hidden sm:inline-flex items-center gap-2 h-7.5 px-2.5 rounded-md border border-border bg-secondary text-muted-foreground hover:text-foreground hover:border-ring text-xs cursor-pointer"
              >
                <Search className="size-3.5" />
                <span>快速跳转或操作…</span>
                <kbd className="font-mono text-[10px] px-1.5 py-0.5 rounded border border-border bg-background">
                  Ctrl K
                </kbd>
              </button>

              {/* 5-Skin Selector */}
              <div className="relative" onClick={(e) => e.stopPropagation()}>
                <button
                  type="button"
                  onClick={() => setSkinOpen((v) => !v)}
                  className="inline-flex items-center gap-1.5 h-7.5 px-2.5 rounded-md border border-border bg-background hover:bg-accent text-xs font-medium cursor-pointer active:scale-[0.97] transition-transform"
                >
                  <span
                    className="size-2.5 rounded-full border border-black/20"
                    style={{ background: currentSkin.color }}
                  />
                  <span className="hidden sm:inline">{currentSkin.label}</span>
                  <ChevronDown className="size-3 text-muted-foreground" />
                </button>
                {skinOpen && (
                  <div className="absolute right-0 top-[calc(100%+6px)] z-50 w-48 rounded-lg border border-border bg-popover p-1.5 shadow-xl page-enter">
                    <div className="px-2 py-1 text-[11px] font-medium text-muted-foreground">
                      清新皮肤配色（5 套）
                    </div>
                    {SKINS.map((s) => (
                      <button
                        key={s.id}
                        type="button"
                        onClick={() => {
                          setSkin(s.id)
                          setSkinOpen(false)
                          toast.success(`已切换皮肤配色：${s.label}`)
                        }}
                        className={cn(
                          "flex items-center gap-2 w-full rounded-md px-2 py-1.5 text-xs text-left hover:bg-accent cursor-pointer",
                          skin === s.id && "bg-accent font-semibold"
                        )}
                      >
                        <span className="size-2.5 rounded-full shrink-0" style={{ background: s.color }} />
                        <span>{s.label}</span>
                        {skin === s.id && <span className="ml-auto text-primary">✓</span>}
                      </button>
                    ))}
                  </div>
                )}
              </div>

              <button
                type="button"
                onClick={() => {
                  const next = !dark
                  setDark(next)
                  toast.success(next ? "已切换至深色模式" : "已切换至浅色模式")
                }}
                title="切换明暗主题"
                className="grid size-7.5 place-items-center rounded-md border border-border bg-background text-muted-foreground hover:bg-accent hover:text-foreground cursor-pointer"
              >
                {dark ? <Sun className="size-3.5" /> : <Moon className="size-3.5" />}
              </button>
            </div>
          </header>

          <main key={page} className="flex-1 overflow-y-auto p-4 md:p-6 flex flex-col gap-5 page-enter">
            {children}
          </main>
        </div>
      </div>

      {/* Command Palette */}
      {cmdOpen && (
        <div
          className="fixed inset-0 z-50 bg-black/55 backdrop-blur-[2px] flex items-start justify-center pt-[16vh] px-4"
          onClick={() => setCmdOpen(false)}
        >
          <div
            onClick={(e) => e.stopPropagation()}
            className="w-full max-w-lg rounded-xl border border-border bg-popover text-popover-foreground shadow-2xl overflow-hidden page-enter"
          >
            <input
              autoFocus
              value={cmdQuery}
              onChange={(e) => setCmdQuery(e.target.value)}
              placeholder="输入模块名称或动作，例如：转存、STRM、主题…"
              className="w-full border-b border-border bg-transparent px-4 py-3 text-sm outline-none placeholder:text-muted-foreground"
            />
            <div className="max-h-72 overflow-y-auto p-2 flex flex-col gap-0.5">
              {NAV_GROUPS.flatMap((g) => g.items)
                .filter((i) => !cmdQuery.trim() || i.label.toLowerCase().includes(cmdQuery.toLowerCase()))
                .map((i) => (
                  <button
                    key={i.id}
                    type="button"
                    onClick={() => {
                      onPageChange(i.id)
                      setCmdOpen(false)
                    }}
                    className="flex items-center justify-between rounded-md px-3 py-2 text-[13px] hover:bg-accent cursor-pointer text-left"
                  >
                    <span>跳转：{i.label}</span>
                    <kbd className="font-mono text-[10px] px-1.5 py-0.5 rounded border border-border bg-background text-muted-foreground">
                      {i.id}
                    </kbd>
                  </button>
                ))}
              {onOpenManualShare && (
                <button
                  type="button"
                  onClick={() => {
                    setCmdOpen(false)
                    onOpenManualShare()
                  }}
                  className="flex items-center justify-between rounded-md px-3 py-2 text-[13px] hover:bg-accent cursor-pointer text-left"
                >
                  <span>动作：手动添加光鸭分享</span>
                  <kbd className="font-mono text-[10px] px-1.5 py-0.5 rounded border border-border bg-background text-muted-foreground">
                    Action
                  </kbd>
                </button>
              )}
              <button
                type="button"
                onClick={() => {
                  setDark((v) => !v)
                  setCmdOpen(false)
                }}
                className="flex items-center justify-between rounded-md px-3 py-2 text-[13px] hover:bg-accent cursor-pointer text-left"
              >
                <span>动作：切换明暗主题</span>
                <kbd className="font-mono text-[10px] px-1.5 py-0.5 rounded border border-border bg-background text-muted-foreground">
                  Theme
                </kbd>
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  )
}
