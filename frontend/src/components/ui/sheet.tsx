import * as React from "react"
import { createPortal } from "react-dom"
import { X } from "lucide-react"
import { cn } from "@/lib/utils"

interface SheetProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  title: string
  description?: string
  children: React.ReactNode
  footer?: React.ReactNode
  className?: string
}

export function Sheet({ open, onOpenChange, title, description, children, footer, className }: SheetProps) {
  const asideRef = React.useRef<HTMLElement>(null)

  React.useEffect(() => {
    if (asideRef.current) {
      ;(asideRef.current as any).inert = !open
    }
  }, [open])

  React.useEffect(() => {
    if (!open) return
    const onKey = (e: KeyboardEvent) => {
      if (e.key === "Escape") {
        e.preventDefault()
        e.stopImmediatePropagation()
        onOpenChange(false)
      }
    }
    // Register in capture phase so Escape closes only the top-most Sheet and does not also close FloatingWorkspace
    window.addEventListener("keydown", onKey, true)
    return () => window.removeEventListener("keydown", onKey, true)
  }, [open, onOpenChange])

  const content = (
    <>
      <div
        onClick={() => onOpenChange(false)}
        className={cn(
          "fixed inset-0 z-[55] bg-slate-950/30 dark:bg-black/45 backdrop-blur-[3px] transition-opacity",
          open ? "opacity-100 duration-250 pointer-events-auto" : "opacity-0 duration-170 pointer-events-none invisible"
        )}
      />
      <aside
        ref={asideRef}
        aria-hidden={!open}
        style={{
          transitionTimingFunction: open ? "var(--ease-out-expo)" : "var(--ease-out-quint)",
        }}
        className={cn(
          "fixed left-1/2 top-1/2 z-[60] flex w-[min(460px,calc(min(100vw,100vh)*0.62))] max-h-[min(580px,calc(min(100vw,100vh)*0.60))] -translate-x-1/2 -translate-y-1/2 flex-col gap-3.5 rounded-[24px] p-5 backdrop-blur-2xl transition-[transform,opacity,visibility]",
          "border border-amber-500/30 bg-[#fffefb]/95 text-foreground shadow-[0_24px_70px_rgba(15,23,42,0.18)]",
          "dark:border-amber-200/22 dark:bg-[#0b1022]/94 dark:shadow-[0_28px_80px_rgba(0,0,0,0.72),0_0_40px_rgba(255,198,102,0.10)]",
          open
            ? "scale-100 opacity-100 duration-250 pointer-events-auto visible"
            : "scale-95 opacity-0 duration-170 pointer-events-none invisible",
          className
        )}
      >
        <div className="flex items-start justify-between gap-3 border-b border-amber-500/15 dark:border-amber-200/12 pb-3">
          <div className="min-w-0">
            <h2 className="text-[15px] font-semibold tracking-tight">{title}</h2>
            {description && <p className="text-xs text-muted-foreground mt-0.5 leading-relaxed">{description}</p>}
          </div>
          <button
            type="button"
            tabIndex={open ? 0 : -1}
            onClick={() => onOpenChange(false)}
            className="grid size-7 shrink-0 place-items-center rounded-full border border-amber-500/20 dark:border-white/12 text-muted-foreground hover:bg-amber-500/12 hover:text-foreground cursor-pointer"
          >
            <X className="size-3.5" />
          </button>
        </div>
        <div className="flex-1 min-h-0 overflow-y-auto scrollbar-none pr-0.5 flex flex-col gap-3.5">{children}</div>
        {footer && (
          <div className="flex items-center justify-end gap-2 border-t border-amber-500/15 dark:border-amber-200/12 pt-3">
            {footer}
          </div>
        )}
      </aside>
    </>
  )

  return typeof document !== "undefined" ? createPortal(content, document.body) : content
}
