import * as React from "react"
import { CheckCircle2, AlertCircle, Info, X } from "lucide-react"
import { cn } from "@/lib/utils"

type ToastKind = "success" | "error" | "info"
interface ToastItem {
  id: number
  kind: ToastKind
  message: string
}

type Listener = (items: ToastItem[]) => void

let nextId = 1
let items: ToastItem[] = []
const listeners = new Set<Listener>()

function emit() {
  const snapshot = [...items]
  listeners.forEach((fn) => fn(snapshot))
}

function push(kind: ToastKind, message: string) {
  const id = nextId++
  items = [...items, { id, kind, message }].slice(-4)
  emit()
  window.setTimeout(() => dismiss(id), 3200)
}

function dismiss(id: number) {
  items = items.filter((t) => t.id !== id)
  emit()
}

export const toast = {
  success: (message: string) => push("success", message),
  error: (message: string) => push("error", message),
  info: (message: string) => push("info", message),
}

export function Toaster() {
  const [list, setList] = React.useState<ToastItem[]>(items)

  React.useEffect(() => {
    listeners.add(setList)
    return () => {
      listeners.delete(setList)
    }
  }, [])

  if (list.length === 0) return null

  return (
    <div
      role="status"
      aria-live="polite"
      className="fixed bottom-4 right-4 z-[60] flex flex-col gap-2 max-w-[360px] pointer-events-none"
    >
      {list.map((t) => (
        <div
          key={t.id}
          className={cn(
            "pointer-events-auto flex items-center gap-2.5 rounded-lg border px-3.5 py-2.5 text-[13px] shadow-xl page-enter",
            t.kind === "error"
              ? "border-red-500/35 bg-popover text-red-500"
              : t.kind === "success"
                ? "border-emerald-500/35 bg-popover text-foreground"
                : "border-border bg-popover text-popover-foreground"
          )}
        >
          {t.kind === "success" && <CheckCircle2 className="size-4 text-emerald-500 shrink-0" />}
          {t.kind === "error" && <AlertCircle className="size-4 text-red-500 shrink-0" />}
          {t.kind === "info" && <Info className="size-4 text-primary shrink-0" />}
          <span className="flex-1 leading-snug">{t.message}</span>
          <button
            type="button"
            onClick={() => dismiss(t.id)}
            className="text-muted-foreground hover:text-foreground cursor-pointer"
          >
            <X className="size-3.5" />
          </button>
        </div>
      ))}
    </div>
  )
}
