import * as React from "react"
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
      if (e.key === "Escape") onOpenChange(false)
    }
    window.addEventListener("keydown", onKey)
    return () => window.removeEventListener("keydown", onKey)
  }, [open, onOpenChange])

  return (
    <>
      <div
        onClick={() => onOpenChange(false)}
        className={cn(
          "fixed inset-0 z-40 bg-black/55 backdrop-blur-[2px] transition-opacity",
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
          "fixed top-2 right-2 bottom-2 z-50 flex w-[min(460px,calc(100vw-16px))] flex-col gap-4 rounded-xl border border-border bg-background p-5 shadow-2xl transition-[transform,opacity,visibility]",
          open
            ? "translate-x-0 opacity-100 duration-250 pointer-events-auto visible"
            : "translate-x-[calc(100%+16px)] opacity-0 duration-170 pointer-events-none invisible",
          className
        )}
      >
        <div className="flex items-start justify-between gap-3">
          <div>
            <h2 className="text-base font-semibold tracking-tight">{title}</h2>
            {description && <p className="text-xs text-muted-foreground mt-1">{description}</p>}
          </div>
          <button
            type="button"
            tabIndex={open ? 0 : -1}
            onClick={() => onOpenChange(false)}
            className="grid size-7 place-items-center rounded-md text-muted-foreground hover:bg-accent hover:text-foreground cursor-pointer"
          >
            <X className="size-4" />
          </button>
        </div>
        <div className="flex-1 overflow-y-auto pr-1 flex flex-col gap-4">{children}</div>
        {footer && <div className="flex items-center justify-end gap-2 border-t border-border pt-3">{footer}</div>}
      </aside>
    </>
  )
}
