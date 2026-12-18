import type * as React from "react"
import {
  LayoutDashboard,
  ClipboardList,
  Radio,
  Sparkles,
  TvMinimalPlay,
  Database,
  Trash2,
  Send,
  Cloud,
  MonitorPlay,
} from "lucide-react"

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

export interface TimelineNodeMeta {
  id: PageId
  label: string
  enLabel: string
  group: string
  icon: React.ComponentType<{ className?: string }>
  upstream: PageId[]
  downstream: PageId[]
  related: PageId[]
  accent: "gold" | "cyan" | "violet" | "amber"
}

export const TIMELINE_NODES: TimelineNodeMeta[] = [
  {
    id: "sources",
    label: "监听来源",
    enLabel: "Sources",
    group: "资源入口",
    icon: Radio,
    upstream: ["telegram"],
    downstream: ["jobs"],
    related: ["overview"],
    accent: "cyan",
  },
  {
    id: "telegram",
    label: "Telegram",
    enLabel: "Telegram",
    group: "资源入口",
    icon: Send,
    upstream: [],
    downstream: ["sources", "jobs"],
    related: ["overview"],
    accent: "cyan",
  },
  {
    id: "jobs",
    label: "转存任务",
    enLabel: "Transfer Jobs",
    group: "入库流转",
    icon: ClipboardList,
    upstream: ["sources", "telegram"],
    downstream: ["organizer"],
    related: ["cloud", "overview"],
    accent: "gold",
  },
  {
    id: "organizer",
    label: "自动整理",
    enLabel: "Auto Organizer",
    group: "核心枢纽",
    icon: Sparkles,
    upstream: ["jobs"],
    downstream: ["strm", "cleanup"],
    related: ["cloud", "overview"],
    accent: "gold",
  },
  {
    id: "strm",
    label: "STRM 生成",
    enLabel: "STRM & OneMedia",
    group: "媒体生成",
    icon: TvMinimalPlay,
    upstream: ["organizer"],
    downstream: ["media", "om-cache"],
    related: ["cloud", "overview"],
    accent: "cyan",
  },
  {
    id: "media",
    label: "媒体与播放",
    enLabel: "NovaEmby",
    group: "播放终端",
    icon: MonitorPlay,
    upstream: ["strm", "om-cache"],
    downstream: [],
    related: ["cloud", "overview"],
    accent: "violet",
  },
  {
    id: "om-cache",
    label: "OM 缓存",
    enLabel: "OM Cache",
    group: "加速分支",
    icon: Database,
    upstream: ["strm"],
    downstream: ["media"],
    related: ["overview"],
    accent: "violet",
  },
  {
    id: "cleanup",
    label: "淘汰清理",
    enLabel: "Prune & Cleanup",
    group: "修剪分支",
    icon: Trash2,
    upstream: ["organizer"],
    downstream: [],
    related: ["cloud"],
    accent: "amber",
  },
  {
    id: "cloud",
    label: "云盘设置",
    enLabel: "Guangya Cloud",
    group: "存储底座",
    icon: Cloud,
    upstream: [],
    downstream: ["jobs", "organizer", "strm"],
    related: ["cleanup", "media"],
    accent: "cyan",
  },
  {
    id: "overview",
    label: "系统总览",
    enLabel: "Overview",
    group: "全局观测",
    icon: LayoutDashboard,
    upstream: [],
    downstream: ["jobs", "organizer", "strm"],
    related: ["telegram", "cloud", "media"],
    accent: "gold",
  },
]

export const NODE_BY_ID: Record<PageId, TimelineNodeMeta> = Object.fromEntries(
  TIMELINE_NODES.map((n) => [n.id, n])
) as Record<PageId, TimelineNodeMeta>

export function getNodeStatus(
  id: PageId,
  state: any
): { text: string; tone: "idle" | "active" | "warn" | "ok" } {
  const counts = state?.counts || {}
  const attention = (counts.failed || 0) + (counts.uncertain || 0)
  const tgOnline =
    state?.telegram?.state === "connected" || state?.telegram?.state === "authorized"
  const cloudOk = Boolean(state?.cloud?.configured && !state?.cloud?.expired)

  switch (id) {
    case "sources": {
      const total = Array.isArray(state?.sources)
        ? state.sources.filter((s: any) => s?.enabled !== false).length
        : null
      return { text: total !== null ? `${total} 个监听源` : "频道监听", tone: total ? "ok" : "idle" }
    }
    case "telegram":
      return {
        text: tgOnline ? "已连接" : state?.telegram?.state || "未登录",
        tone: tgOnline ? "ok" : "warn",
      }
    case "jobs": {
      const running = counts.running || counts.queued || 0
      if (attention > 0) return { text: `${attention} 项需关注`, tone: "warn" }
      if (running > 0) return { text: `进行中 · ${running}`, tone: "active" }
      return { text: counts.done ? `已完成 ${counts.done}` : "队列空闲", tone: "idle" }
    }
    case "organizer": {
      const active = Boolean(state?.organizer?.running)
      return { text: active ? "整理运行中" : "自动归档", tone: active ? "active" : "idle" }
    }
    case "strm": {
      const active = Boolean(state?.strm?.running)
      return { text: active ? "生成同步中" : "STRM 媒体", tone: active ? "active" : "idle" }
    }
    case "media":
      return { text: "NovaEmby", tone: "idle" }
    case "om-cache":
      return { text: "首播与缓存", tone: "idle" }
    case "cleanup":
      return { text: "修剪淘汰", tone: "idle" }
    case "cloud":
      if (state?.cloud?.expired) return { text: "授权已失效", tone: "warn" }
      return { text: cloudOk ? "光鸭已授权" : "待扫码登录", tone: cloudOk ? "ok" : "warn" }
    case "overview":
      if (state?.cloud?.expired || attention > 0) return { text: "有待处理项", tone: "warn" }
      return { text: "运行正常", tone: "ok" }
  }
}
