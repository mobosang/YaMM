import * as React from "react"
import { QrCode, FolderOpen, Save } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api } from "@/lib/api"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Badge } from "@/components/ui/badge"
import { FolderPickerDialog } from "@/components/FolderPickerDialog"

export function CloudPage({
  state,
  onRefresh,
  mountSaving = false,
  onSaveMount,
}: {
  state: any
  onRefresh: () => Promise<boolean>
  mountSaving?: boolean
  onSaveMount?: (path: string) => Promise<{ path?: string; refreshed: boolean } | null>
}) {
  const cloud = state?.cloud || {}
  const stateLoaded = state !== null
  const [pickerOpen, setPickerOpen] = React.useState(false)
  const [mountPath, setMountPath] = React.useState(state?.guangya_mount || "/光鸭云盘")
  const [dirtyMount, setDirtyMount] = React.useState(false)
  const [qrLoading, setQrLoading] = React.useState(false)

  React.useEffect(() => {
    if (!dirtyMount && state?.guangya_mount) setMountPath(state.guangya_mount)
  }, [state?.guangya_mount, dirtyMount])

  const startQr = async () => {
    if (qrLoading) return
    setQrLoading(true)
    try {
      await api("/api/cloud/qr", { method: "POST" })
      toast.info("请使用光鸭云盘 App 扫描二维码")
      onRefresh()
    } catch (e: any) {
      toast.error(e.message)
    } finally {
      setQrLoading(false)
    }
  }

  return (
    <div className="flex flex-col gap-4.5">
      <div className="grid grid-cols-1 lg:grid-cols-12 gap-4">
        <Card className="lg:col-span-7">
          <CardHeader>
            <div>
              <CardTitle>账号授权与保存位置</CardTitle>
              <CardDescription>到期前 5 分钟自动续期，原账号重新扫码后自动恢复排队转存</CardDescription>
            </div>
            <Badge variant={cloud.configured && !cloud.expired ? "success" : "warning"} dot>
              {cloud.expired ? "需重新扫码" : cloud.configured ? "已登录" : "未登录"}
            </Badge>
          </CardHeader>

          <div className="flex flex-wrap items-center gap-2">
            <Button onClick={startQr} disabled={qrLoading}>
              <QrCode /> {qrLoading ? "生成中…" : "生成登录二维码"}
            </Button>
            <Button variant="outline" onClick={() => setPickerOpen(true)}>
              <FolderOpen /> 选择默认保存目录
            </Button>
          </div>

          <div className="rounded-xl border border-border/80 bg-secondary/45 px-3.5 py-2.5 flex items-center justify-between gap-2 text-xs">
            <span className="text-muted-foreground">当前默认保存位置</span>
            <span className="font-mono font-semibold text-emerald-700 dark:text-emerald-300 truncate">{state?.target?.name || "/"}</span>
          </div>

          {cloud.qr && (
            <div className="flex flex-col items-center gap-2 rounded-xl border border-amber-400/40 bg-white p-4 w-fit shadow-md">
              <img src={cloud.qr} alt="光鸭云盘登录二维码" className="size-44" />
              <span className="text-xs text-zinc-600">使用光鸭云盘 App 扫码授权</span>
            </div>
          )}

          {cloud.error && <p className="text-xs text-destructive">{cloud.error}</p>}
        </Card>

        <Card className="lg:col-span-5">
          <CardHeader>
            <div>
              <CardTitle>CD2 光鸭挂载根路径</CardTitle>
              <CardDescription>
                该挂载下的 CD2 文件请求共用每秒 5 次的发起上限，默认 <span className="font-mono">/光鸭云盘</span>
              </CardDescription>
            </div>
          </CardHeader>
          <div className="flex items-end gap-2">
            <div className="flex-1 flex flex-col gap-1.5">
              <label className="text-xs font-medium">挂载根路径</label>
              <Input
                value={mountPath}
                onChange={(e) => {
                  setMountPath(e.target.value)
                  setDirtyMount(true)
                }}
                className="font-mono"
                placeholder="/光鸭云盘"
              />
            </div>
            <Button
              variant="outline"
              disabled={!stateLoaded || mountSaving}
              onClick={async () => {
                if (!stateLoaded || mountSaving || !onSaveMount) return
                const res = await onSaveMount(mountPath)
                if (res?.path) setMountPath(res.path)
                if (res?.refreshed) setDirtyMount(false)
              }}
            >
              <Save /> {mountSaving ? "保存中…" : "保存"}
            </Button>
          </div>
        </Card>
      </div>

      <FolderPickerDialog
        open={pickerOpen}
        onOpenChange={setPickerOpen}
        initialId={state?.target?.id || ""}
        initialName={state?.target?.name || "/"}
        onSelect={async (folder) => {
          try {
            await api("/api/target", {
              method: "POST",
              body: JSON.stringify({ id: folder.id, name: folder.name }),
            })
            toast.success(`默认保存目录已设为：${folder.name}`)
            onRefresh()
          } catch (e: any) {
            toast.error(e.message)
          }
        }}
      />
    </div>
  )
}
