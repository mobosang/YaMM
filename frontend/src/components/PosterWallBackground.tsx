import * as React from "react"
import { Image as ImageIcon, RefreshCw, X } from "lucide-react"
import { api } from "@/lib/api"
import { cn } from "@/lib/utils"
import { Switch } from "@/components/ui/switch"

export interface PosterWallConfig {
  enabled: boolean
  count: number
  blur: number
}

const STORAGE_KEY = "yamm-poster-wall-v1"
const PRESET_COUNTS = [12, 24, 36, 48] as const

export function loadPosterWallConfig(): PosterWallConfig {
  try {
    const raw = localStorage.getItem(STORAGE_KEY)
    if (raw) {
      const parsed = JSON.parse(raw)
      return {
        enabled: parsed.enabled !== false,
        count: Math.max(4, Math.min(96, Number(parsed.count) || 24)),
        blur: Math.max(0, Math.min(12, Number(parsed.blur ?? 3))),
      }
    }
  } catch {
    // ignore
  }
  return { enabled: true, count: 24, blur: 3 }
}

export function savePosterWallConfig(cfg: PosterWallConfig) {
  try {
    localStorage.setItem(STORAGE_KEY, JSON.stringify(cfg))
  } catch {
    // ignore
  }
}

function gridDimsForCount(count: number): { cols: number; rows: number } {
  if (count <= 12) return { cols: 4, rows: 3 }
  if (count <= 18) return { cols: 6, rows: 3 }
  if (count <= 24) return { cols: 6, rows: 4 }
  if (count <= 36) return { cols: 6, rows: 6 }
  if (count <= 48) return { cols: 8, rows: 6 }
  const cols = Math.ceil(Math.sqrt(count * 1.45))
  const rows = Math.ceil(count / cols)
  return { cols, rows }
}

interface PosterItem {
  url: string
  title: string
}

interface PosterWallBackgroundProps {
  config: PosterWallConfig
  dark: boolean
  refreshSeq: number
  onHasPostersChange?: (hasPosters: boolean) => void
}

export function PosterWallBackground({
  config,
  dark,
  refreshSeq,
  onHasPostersChange,
}: PosterWallBackgroundProps) {
  const [items, setItems] = React.useState<PosterItem[]>([])

  React.useEffect(() => {
    if (!config.enabled) {
      onHasPostersChange?.(false)
      return
    }
    let alive = true
    const timer = window.setTimeout(() => {
      api<{ items?: PosterItem[] }>(`/api/om-cache/random-posters?count=${config.count}`)
        .then((res) => {
          if (!alive) return
          const list = Array.isArray(res?.items) ? res.items : []
          setItems(list)
          onHasPostersChange?.(list.length > 0)
        })
        .catch(() => {
          if (!alive) return
          onHasPostersChange?.(false)
        })
    }, 180)
    return () => {
      alive = false
      window.clearTimeout(timer)
    }
  }, [config.enabled, config.count, refreshSeq, onHasPostersChange])

  if (!config.enabled || items.length === 0) return null

  const { cols, rows } = gridDimsForCount(config.count)
  const totalCells = cols * rows
  const cells: PosterItem[] = Array.from({ length: totalCells }, (_, idx) => items[idx % items.length])

  return (
    <div
      aria-hidden="true"
      className="pointer-events-none fixed inset-0 z-0 overflow-hidden select-none"
    >
      {/* Strictly FLAT, straight, full-bleed orthogonal poster grid — NO tilt, NO skew */}
      <div
        style={{
          gridTemplateColumns: `repeat(${cols}, minmax(0, 1fr))`,
          gridTemplateRows: `repeat(${rows}, minmax(0, 1fr))`,
          filter: config.blur > 0 ? `blur(${config.blur}px)` : undefined,
          transform: config.blur > 0 ? "scale(1.03)" : undefined,
        }}
        className="grid h-full w-full gap-[2px] bg-slate-200/40 dark:bg-[#04060f] transition-[filter] duration-300"
      >
        {cells.map((item, idx) => (
          <div key={`${item.url}-${idx}`} className="relative h-full w-full overflow-hidden">
            <img
              src={item.url}
              alt=""
              loading="lazy"
              decoding="async"
              className="h-full w-full object-cover object-center"
            />
          </div>
        ))}
      </div>

      {/* Sacred Timeline atmospheric veil (keeps foreground ring & bubbles luminous and razor-clear) */}
      {dark ? (
        <div
          className="absolute inset-0"
          style={{
            background:
              "radial-gradient(circle at 50% 50%, rgba(6, 9, 20, 0.56) 0%, rgba(5, 7, 16, 0.74) 55%, rgba(2, 3, 10, 0.88) 100%)",
          }}
        />
      ) : (
        <div
          className="absolute inset-0"
          style={{
            background:
              "radial-gradient(circle at 50% 50%, rgba(252, 251, 248, 0.78) 0%, rgba(246, 245, 242, 0.84) 55%, rgba(235, 238, 246, 0.90) 100%)",
          }}
        />
      )}
    </div>
  )
}

interface PosterWallPopoverProps {
  open: boolean
  config: PosterWallConfig
  onChange: (next: PosterWallConfig) => void
  onRefresh: () => void
  onClose: () => void
}

export function PosterWallPopover({
  open,
  config,
  onChange,
  onRefresh,
  onClose,
}: PosterWallPopoverProps) {
  const [draftCount, setDraftCount] = React.useState(String(config.count))

  React.useEffect(() => {
    setDraftCount(String(config.count))
  }, [config.count])

  const commitDraftCount = React.useCallback(() => {
    const parsed = Number.parseInt(draftCount.trim(), 10)
    const clamped = Number.isFinite(parsed) ? Math.max(4, Math.min(96, parsed)) : config.count
    setDraftCount(String(clamped))
    if (clamped !== config.count) {
      onChange({ ...config, count: clamped })
    }
  }, [draftCount, config, onChange])

  if (!open) return null

  return (
    <div
      data-timeline-control
      className={cn(
        "fixed bottom-20 right-6 z-50 w-[268px] rounded-2xl p-3.5 backdrop-blur-2xl transition-all duration-200",
        "border border-amber-500/25 bg-[#fdfcf9]/92 text-slate-800 shadow-[0_16px_48px_rgba(15,23,42,0.14)]",
        "dark:border-amber-200/20 dark:bg-[#0a0f1f]/90 dark:text-slate-100 dark:shadow-[0_20px_56px_rgba(0,0,0,0.65)]"
      )}
    >
      <div className="flex items-center justify-between gap-2 pb-2.5 border-b border-amber-500/15 dark:border-white/10">
        <div className="flex items-center gap-1.5 text-xs font-semibold">
          <ImageIcon className="size-3.5 text-amber-600 dark:text-amber-300" />
          <span>海报墙背景设置</span>
        </div>
        <button
          type="button"
          onClick={onClose}
          className="grid size-6 place-items-center rounded-full text-muted-foreground hover:text-foreground hover:bg-black/5 dark:hover:bg-white/10 cursor-pointer"
        >
          <X className="size-3.5" />
        </button>
      </div>

      <div className="mt-3 flex flex-col gap-3 text-xs">
        <div className="flex items-center justify-between">
          <span className="text-muted-foreground">启用库海报墙</span>
          <Switch
            aria-label="启用库海报墙"
            checked={config.enabled}
            onCheckedChange={(v) => onChange({ ...config, enabled: v })}
          />
        </div>

        <div className="space-y-1.5">
          <div className="flex items-center justify-between">
            <span className="text-muted-foreground">随机海报数量</span>
            <span className="font-mono tabular-nums font-medium text-amber-700 dark:text-amber-200">
              {config.count} 张
            </span>
          </div>
          <div className="grid grid-cols-4 gap-1.5">
            {PRESET_COUNTS.map((n) => (
              <button
                key={n}
                type="button"
                onClick={() => onChange({ ...config, count: n })}
                className={cn(
                  "rounded-full py-1 text-[11px] font-mono tabular-nums transition-colors cursor-pointer border",
                  config.count === n
                    ? "border-amber-500/50 bg-amber-500/18 text-amber-800 dark:border-amber-300/50 dark:bg-amber-300/20 dark:text-amber-100 font-semibold"
                    : "border-border/70 bg-background/50 text-muted-foreground hover:text-foreground"
                )}
              >
                {n}
              </button>
            ))}
          </div>
          <div className="flex items-center gap-2 pt-0.5">
            <span className="text-[11px] text-muted-foreground shrink-0">自定义</span>
            <input
              type="number"
              min={4}
              max={96}
              value={draftCount}
              onChange={(e) => setDraftCount(e.target.value)}
              onBlur={commitDraftCount}
              onKeyDown={(e) => {
                if (e.key === "Enter") {
                  e.preventDefault()
                  commitDraftCount()
                }
              }}
              className="w-full rounded-lg border border-border/80 bg-background/60 px-2 py-1 text-[11px] font-mono tabular-nums outline-none focus:border-amber-500/60"
            />
          </div>
        </div>

        <div className="space-y-1">
          <div className="flex items-center justify-between">
            <span className="text-muted-foreground">背景模糊度</span>
            <span className="font-mono tabular-nums text-[11px]">{config.blur}px</span>
          </div>
          <input
            type="range"
            min={0}
            max={12}
            step={1}
            value={config.blur}
            onChange={(e) => onChange({ ...config, blur: Number(e.target.value) })}
            className="w-full accent-amber-500 cursor-pointer"
          />
        </div>

        <button
          type="button"
          onClick={onRefresh}
          disabled={!config.enabled}
          className={cn(
            "flex w-full items-center justify-center gap-1.5 rounded-full py-1.5 text-xs font-medium transition-colors cursor-pointer border",
            "border-amber-500/35 bg-amber-500/12 text-amber-800 hover:bg-amber-500/20",
            "dark:border-amber-300/30 dark:bg-amber-300/14 dark:text-amber-100 dark:hover:bg-amber-300/22",
            !config.enabled && "opacity-45 pointer-events-none"
          )}
        >
          <RefreshCw className="size-3.5" />
          换一批海报
        </button>
      </div>
    </div>
  )
}
