import * as React from "react"
import { Cloud, CloudUpload, Database, HardDrive, KeyRound, RefreshCw, SearchX, Settings2 } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Progress } from "@/components/ui/progress"
import { toast } from "@/components/ui/toaster"
import { OmLibrary } from "@/components/OmLibrary"
import { OmConnection, OmClients, type OmStatus } from "@/components/OmConnection"
import { api, fmtTime } from "@/lib/api"
import { useLiveStatus } from "@/lib/use-live-status"

const number = (value: number) => value.toLocaleString("zh-CN")

function Summary({ data }: { data: OmStatus }) {
  const { local, remote, miss } = data.lookups
  const total = local + remote + miss
  const rate = total ? ((local + remote) * 100 / total).toFixed(1) + "%" : "—"
  const stats = [
    { label: "指纹命中率", value: rate, icon: Database, hint: `共查询 ${number(total)} 次` },
    { label: "本地命中", value: number(local), icon: HardDrive, hint: "本地已有文件身份" },
    { label: "远程命中", value: number(remote), icon: Cloud, hint: "由共享库提供身份" },
    { label: "未命中", value: number(miss), icon: SearchX, hint: "进入常规识别流程" },
  ]
  return (
    <section aria-label="本次运行的整理指纹查询统计" className="grid grid-cols-2 gap-2 sm:gap-3.5 lg:grid-cols-4">
      {stats.map(({ label, value, icon: Icon, hint }) => (
        <Card key={label} className="min-w-0 gap-2 max-sm:p-3">
          <div className="flex items-center justify-between text-xs text-muted-foreground">
            {label}<Icon className="size-4" aria-hidden />
          </div>
          <div className="text-xl font-semibold leading-tight tracking-tight tabular-nums sm:text-[26px]">{value}</div>
          <span className="text-xs text-muted-foreground">{hint}</span>
        </Card>
      ))}
    </section>
  )
}

const modeName = { local: "仅本地", read: "远程只读", write: "远程读写" }
const scopeNames: Record<string, string> = {
  lookup: "指纹查询", publish: "元数据回填", download: "素材下载", upload: "素材上传", global: "全部远程请求",
}

function Sharing({ data, reload }: { data: OmStatus; reload: () => void }) {
  const [clients, setClients] = React.useState(false)
  const [submitting, setSubmitting] = React.useState(false)
  const queue = data.progress
  const run = queue?.history
  const done = run ? run.sent + run.skipped + run.conflicts : 0
  const running = !!run && done < run.total

  async function sync() {
    if (submitting || running || !window.confirm(
      `将本地 ${number(data.total)} 条历史记录的身份、归档资料和可用素材同步到 ${data.url}？\n不会上传视频或 STRM 指针。冲突记录会保留两侧原值。`
    )) return
    setSubmitting(true)
    try {
      const result = await api<{ queued: number }>("/api/om-cache/sync", {
        method: "POST", body: JSON.stringify({ url: data.url }),
      })
      toast.success(`已加入历史同步队列，共 ${number(result.queued)} 条`)
    } catch (error: any) {
      toast.error(error.message)
    } finally {
      setSubmitting(false)
      reload()
    }
  }

  return (
    <Card>
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div className="min-w-0">
          <div className="flex flex-wrap items-center gap-2">
            <h2 className="text-sm font-semibold">远程共享</h2>
            <Badge variant={data.cooling ? "warning" : "default"}>
              {data.cooling ? "连接异常，稍后重试" : modeName[data.mode]}
            </Badge>
            {data.from_env && <span className="text-xs text-muted-foreground">来自环境变量</span>}
          </div>
          <p className="mt-1 break-all text-xs text-muted-foreground">
            {data.url || "配置远程服务后，可与其他实例共享文件身份、NFO、媒体流信息和图片。"}
          </p>
          {Object.entries(data.limits ?? {}).map(([scope, seconds]) => (
            <p key={scope} className="mt-1 text-xs text-amber-700 dark:text-amber-400" role="status">
              {scopeNames[scope] ?? scope}已限流，约 {seconds} 秒后恢复
            </p>
          ))}
        </div>
        {data.url && (
          <div className="flex flex-wrap gap-2">
            <Button variant="outline" size="sm" onClick={() => setClients(true)}><KeyRound /> 客户端管理</Button>
            {queue && <Button variant="outline" size="sm" onClick={sync} disabled={submitting || running || data.total === 0}>
              <CloudUpload /> {running ? "历史同步中" : "同步历史缓存"}
            </Button>}
          </div>
        )}
      </div>
      {queue && (
        <div className="space-y-2 border-t border-border pt-3 text-xs text-muted-foreground tabular-nums">
          <div className="flex flex-wrap justify-between gap-2">
            <span>全部回填任务 · 待处理 {number(queue.pending)} 条，其中 {number(queue.retrying)} 条等待重试</span>
            {run && <span>历史同步{running ? "中" : "已结束"} · {fmtTime(run.started)} 开始</span>}
          </div>
          {run && <>
            <Progress value={100 * done / run.total} />
            <div role="status" className="flex flex-wrap gap-x-4 gap-y-1">
              <span>历史进度 {number(done)} / {number(run.total)}</span>
              <span>已确认 {number(run.sent)}</span>
              <span title="同一 SHA-1 对应不同身份或文件指纹">冲突 {number(run.conflicts)}</span>
              <span title="本地记录或素材缺失、无效">跳过 {number(run.skipped)}</span>
            </div>
          </>}
        </div>
      )}
      {clients && <OmClients url={data.url} close={() => setClients(false)} />}
    </Card>
  )
}

export function OmCachePage() {
  const live = useLiveStatus<OmStatus>("/api/om-cache/status", 5000)
  const [settings, setSettings] = React.useState(false)
  const [refresh, setRefresh] = React.useState(0)
  const data = live.data

  return (
    <div className="flex min-w-0 flex-col gap-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">OM 缓存中心</h1>
          <p className="mt-0.5 text-[13px] text-muted-foreground">
            按 SHA-1 查询文件身份，统计本次启动后的整理请求。
          </p>
        </div>
        <div className="flex gap-2">
          <Button variant="outline" onClick={() => { live.refresh(); setRefresh(v => v + 1) }}>
            <RefreshCw /> 刷新
          </Button>
          <Button disabled={!data?.available} onClick={() => setSettings(true)}><Settings2 /> 远程设置</Button>
        </div>
      </div>
      {(live.failed || data?.issue || data?.available === false) && (
        <p role="alert" className="text-sm text-destructive">
          {live.failed ? "无法刷新缓存状态，请检查 YaMM 服务" : data?.issue || "本地 OM 缓存库暂不可用"}
        </p>
      )}
      {data?.available && <>
        <Summary data={data} />
        <Sharing key={data.url} data={data} reload={live.refresh} />
      </>}
      <OmLibrary refresh={refresh} />
      {data && settings && <OmConnection status={data} close={() => setSettings(false)}
        saved={next => { live.updateData(() => next); setSettings(false) }} />}
    </div>
  )
}
