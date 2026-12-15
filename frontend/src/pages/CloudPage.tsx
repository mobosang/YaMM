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
    <div className="flex flex-col gap-5">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">光鸭云盘</h1>
        <p className="text-[13px] text-muted-foreground mt-0.5">
          原账号重新扫码并验证通过后，保留原生取链设置，排队转存自动继续。换号或无法确认身份时，旧任务不会转入新账号。
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-3.5">
        <Card>
          <CardHeader>
            <div>
              <CardTitle>账号授权与保存位置</CardTitle>
              <CardDescription>到期前 5 分钟尝试续期，授权失效时通知 Telegram 收藏夹</CardDescription>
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

          <div className="rounded-lg border border-border bg-secondary/40 px-3 py-2.5 flex items-center justify-between gap-2 text-xs">
            <span className="text-muted-foreground">当前默认保存位置</span>
            <span className="font-mono font-semibold truncate">{state?.target?.name || "/"}</span>
          </div>

          {cloud.qr && (
            <div className="flex flex-col items-center gap-2 rounded-lg border border-border bg-white p-4 w-fit">
              <img src={cloud.qr} alt="光鸭云盘登录二维码" className="size-44" />
              <span className="text-xs text-zinc-600">使用光鸭云盘 App 扫码授权</span>
            </div>
          )}

          {cloud.error && <p className="text-xs text-destructive">{cloud.error}</p>}
        </Card>

        <Card>
          <CardHeader>
            <div>
              <CardTitle>CD2 光雅挂载根路径</CardTitle>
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
