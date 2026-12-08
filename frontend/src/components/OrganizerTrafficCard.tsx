import * as React from "react"
import { api, fmtBytes } from "@/lib/api"
import { useLiveStatus } from "@/lib/use-live-status"
import { Button } from "@/components/ui/button"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Sheet } from "@/components/ui/sheet"
import { Switch } from "@/components/ui/switch"
import { toast } from "@/components/ui/toaster"

type TrafficPeriod = {
  bytes: number | null
  probe_bytes: number | null
  onemedia_bytes: number
  onemedia_unknown: number
  onemedia_reads?: number
  onemedia_movie_reads: number
  onemedia_tv_reads: number
  directory_bytes: number | null
  seconds: number
  resets: number
}

type TrafficStatus = {
  settings: { enabled: boolean; cloud_path: string }
  periods: { day: TrafficPeriod; month: TrafficPeriod }
  current: [sampledAt: number, bytesPerSecond: number, probeBytesPerSecond: number] | null
  configured: boolean
  error: string
  engine: "go" | "python"
}

const trafficPath = "/api/organizer/traffic"
const summaries = [
  ["光鸭读取估算", "bytes"],
  ["OneMedia 实际读取", "onemedia_bytes"],
  ["CD2 目录元数据", "directory_bytes"],
] as const
const trafficTime = new Intl.DateTimeFormat("zh-CN", {
  timeZone: "Asia/Shanghai", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hourCycle: "h23",
})

export function OrganizerTrafficCard() {
  const status = useLiveStatus<TrafficStatus>(trafficPath, 5000)
  const traffic = status.data
  const [detailsOpen, setDetailsOpen] = React.useState(false)
  const [saving, setSaving] = React.useState(false)
  const savingRef = React.useRef(false)

  const saveEnabled = async (enabled: boolean) => {
    if (!traffic || savingRef.current) return
    savingRef.current = true
    setSaving(true)
    try {
      await api(trafficPath, { method: "POST", body: JSON.stringify({ enabled }) })
      status.updateData((previous) => ({ ...previous, settings: { ...previous.settings, enabled }, current: null, error: "" }))
      toast.success(enabled ? "已启用流量采样" : "已暂停流量采样")
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "保存流量设置失败")
    } finally {
      savingRef.current = false
      setSaving(false)
    }
  }

  const [sampledAt = 0, bytesPerSecond = 0] = traffic?.settings.enabled ? traffic.current ?? [] : []
  const hasSample = sampledAt > 0
  const sampling = !traffic ? "正在读取统计…"
    : !traffic.settings.enabled ? "CD2 下载采样已暂停"
    : !traffic.configured ? "待配置 CD2"
    : traffic.error ? "采样中断"
    : hasSample ? `采样中 · ${traffic.engine === "go" ? "Go 数据面" : "Python"} · ${fmtBytes(bytesPerSecond)}/s` : "等待首个采样"

  return (
    <>
      <Card>
        <CardHeader>
          <div>
            <CardTitle>流量统计</CardTitle>
            {!status.failed && <CardDescription>{sampling}</CardDescription>}
          </div>
          <Switch aria-label="采样 CD2 光鸭下载任务" checked={traffic?.settings.enabled ?? false} disabled={!traffic || saving} onCheckedChange={saveEnabled} />
        </CardHeader>
        {status.failed && <p role="status" className="text-xs text-muted-foreground">统计刷新失败，稍后重试。</p>}
        {traffic && (
          <>
            <table className="w-full text-xs tabular-nums">
              <thead className="text-muted-foreground">
                <tr><th scope="col" className="py-1 text-left font-medium">项目</th><th scope="col" className="text-right font-medium">本日</th><th scope="col" className="text-right font-medium">本月</th></tr>
              </thead>
              <tbody>
                {summaries.map(([label, key]) => (
                  <tr key={key} className="border-t border-border">
                    <th scope="row" className="py-1.5 pr-2 text-left font-normal">{label}</th>
                    <td className="whitespace-nowrap text-right">{fmtBytes(traffic.periods.day[key])}</td>
                    <td className="whitespace-nowrap pl-2 text-right">{fmtBytes(traffic.periods.month[key])}</td>
                  </tr>
                ))}
              </tbody>
            </table>
            <Button variant="outline" size="sm" className="self-start" onClick={() => setDetailsOpen(true)}>流量明细</Button>
          </>
        )}
      </Card>
      <Sheet
        open={detailsOpen}
        onOpenChange={setDetailsOpen}
        title="光鸭读取流量"
        description="CD2 下载流量按任务速度估算，统计周期按北京时间清零。"
        className="w-[min(760px,calc(100vw-16px))]"
        footer={<Button variant="outline" onClick={() => setDetailsOpen(false)}>关闭</Button>}
      >
        {traffic && (
          <>
            <p className="text-sm text-muted-foreground">
              {sampling}{hasSample && ` · 最近采样 ${trafficTime.format(sampledAt * 1000)}`}
            </p>
            {traffic.error && <p role="alert" className="text-sm text-destructive">{traffic.error}</p>}
            <div className="grid gap-3 sm:grid-cols-2">
              {([["本日", traffic.periods.day], ["本月", traffic.periods.month]] as const).map(([label, period]) => (
                <Card key={label}>
                  <CardTitle>{label}</CardTitle>
                  <dl className="flex flex-col gap-2 text-xs">
                    {summaries.map(([name, key]) => (
                      <div key={key} className="flex justify-between gap-2">
                        <dt>{name}</dt><dd className="tabular-nums">{fmtBytes(period[key])}</dd>
                      </div>
                    ))}
                    <div className="flex justify-between gap-2">
                      <dt>其中 ffprobe / MediaInfo</dt><dd>{fmtBytes(period.probe_bytes)}</dd>
                    </div>
                    <div className="flex justify-between gap-2">
                      <dt>OneMedia 提取次数</dt><dd>{(period.onemedia_reads ?? period.onemedia_movie_reads + period.onemedia_tv_reads).toLocaleString("zh-CN")} 次</dd>
                    </div>
                  </dl>
                  <p className="text-xs text-muted-foreground">
                      电影 {period.onemedia_movie_reads.toLocaleString("zh-CN")} · 剧集 {period.onemedia_tv_reads.toLocaleString("zh-CN")}
                      {period.onemedia_unknown > 0 && ` · 读量未知 ${period.onemedia_unknown.toLocaleString("zh-CN")} 次`}
                  </p>
                  <p className="text-xs text-muted-foreground">
                    已采样 {Math.floor(period.seconds / 60).toLocaleString("zh-CN")} 分 {Math.floor(period.seconds % 60)} 秒 · 下次清零 {trafficTime.format(period.resets * 1000)}
                  </p>
                </Card>
              ))}
            </div>
          </>
        )}
      </Sheet>
    </>
  )
}
