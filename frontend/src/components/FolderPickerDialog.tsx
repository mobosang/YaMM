import * as React from "react"
import { Folder, ChevronRight, Loader2, ArrowLeft, X } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api } from "@/lib/api"
import { Button } from "@/components/ui/button"

interface FolderItem {
  id: string
  name: string
  path?: string
}

interface FolderPickerDialogProps {
  open: boolean
  onOpenChange: (open: boolean) => void
  title?: string
  initialId?: string
  initialName?: string
  onSelect: (folder: { id: string; name: string }) => void
}

export function FolderPickerDialog({
  open,
  onOpenChange,
  title = "选择光鸭云盘目录",
  initialId = "",
  initialName = "/",
  onSelect,
}: FolderPickerDialogProps) {
  const [stack, setStack] = React.useState<{ id: string; name: string }[]>([
    { id: initialId, name: initialName || "/" },
  ])
  const [items, setItems] = React.useState<FolderItem[]>([])
  const [loading, setLoading] = React.useState(false)
  const reqSeqRef = React.useRef(0)

  const current = stack[stack.length - 1]

  const load = React.useCallback(async (parentId: string) => {
    const seq = ++reqSeqRef.current
    setLoading(true)
    try {
      const data = await api<FolderItem[] | { items?: FolderItem[]; folders?: FolderItem[] }>(
        `/api/folders?parent=${encodeURIComponent(parentId || "")}`,
        { timeoutMs: 50000 }
      )
      if (seq === reqSeqRef.current) {
        setItems(Array.isArray(data) ? data : data.items || data.folders || [])
      }
    } catch (e: any) {
      if (seq === reqSeqRef.current) {
        toast.error(e.message || "获取目录列表失败")
        setItems([])
      }
    } finally {
      if (seq === reqSeqRef.current) {
        setLoading(false)
      }
    }
  }, [])

  React.useEffect(() => {
    if (open) {
      setStack([{ id: initialId || "", name: initialName || "/" }])
      load(initialId || "")
    } else {
      reqSeqRef.current++
    }
  }, [open, initialId, initialName, load])

  if (!open) return null

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/55 backdrop-blur-[2px] p-4">
      <div className="w-full max-w-md rounded-xl border border-border bg-popover text-popover-foreground shadow-2xl overflow-hidden page-enter">
        <div className="flex items-center justify-between border-b border-border px-4 py-3">
          <div>
            <h3 className="text-sm font-semibold">{title}</h3>
            <p className="text-xs text-muted-foreground font-mono mt-0.5 truncate max-w-[320px]">
              当前：{current.name || "/"}
            </p>
          </div>
          <button
            type="button"
            onClick={() => onOpenChange(false)}
            className="grid size-7 place-items-center rounded-md text-muted-foreground hover:bg-accent hover:text-foreground cursor-pointer"
          >
            <X className="size-4" />
          </button>
        </div>

        <div className="flex items-center gap-2 border-b border-border bg-secondary/40 px-4 py-2">
          <Button
            type="button"
            variant="ghost"
            size="sm"
            disabled={stack.length <= 1 || loading}
            onClick={() => {
              const next = stack.slice(0, -1)
              setStack(next)
              load(next[next.length - 1].id)
            }}
          >
            <ArrowLeft className="size-3.5" /> 返回上级
          </Button>
          <Button
            type="button"
            variant="ghost"
            size="sm"
            disabled={loading}
            onClick={() => {
              setStack([{ id: "", name: "/" }])
              load("")
            }}
          >
            根目录
          </Button>
        </div>

        <div className="max-h-72 overflow-y-auto p-2">
          {loading ? (
            <div className="flex items-center justify-center gap-2 py-10 text-xs text-muted-foreground">
              <Loader2 className="size-4 animate-spin" /> 正在读取目录…
            </div>
          ) : items.length === 0 ? (
            <div className="py-10 text-center text-xs text-muted-foreground">当前目录下没有子文件夹</div>
          ) : (
            <div className="flex flex-col gap-0.5">
              {items.map((f) => (
                <button
                  key={f.id}
                  type="button"
                  onClick={() => {
                    const nextName =
                      current.name === "/" ? `/${f.name}` : `${current.name.replace(/\/$/, "")}/${f.name}`
                    setStack([...stack, { id: f.id, name: f.path || nextName }])
                    load(f.id)
                  }}
                  className="flex items-center justify-between rounded-md px-2.5 py-2 text-left text-[13px] hover:bg-accent cursor-pointer"
                >
                  <span className="flex items-center gap-2 min-w-0">
                    <Folder className="size-4 text-primary shrink-0" />
                    <span className="truncate">{f.name}</span>
                  </span>
                  <ChevronRight className="size-3.5 text-muted-foreground shrink-0" />
                </button>
              ))}
            </div>
          )}
        </div>

        <div className="flex items-center justify-end gap-2 border-t border-border px-4 py-3 bg-secondary/30">
          <Button type="button" variant="outline" onClick={() => onOpenChange(false)}>
            取消
          </Button>
          <Button
            type="button"
            onClick={() => {
              onSelect(current)
              onOpenChange(false)
            }}
          >
            选择当前目录
          </Button>
        </div>
      </div>
    </div>
  )
}
