import * as React from "react"
import { Cloud, Database, HardDrive, KeyRound, RefreshCw, SearchX, Settings2 } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { OmLibrary } from "@/components/OmLibrary"
import { OmConnection, OmClients, type OmStatus } from "@/components/OmConnection"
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
    <section
      aria-label="本次运行的整理指纹查询统计"
      className="flex flex-wrap items-center gap-x-6 gap-y-2.5 rounded-2xl border border-border/80 bg-card/80 px-4 py-3 text-xs"
    >
      {stats.map(({ label, value, icon: Icon, hint }, idx) => (
        <React.Fragment key={label}>
          {idx > 0 && <span className="hidden md:inline h-5 w-px bg-border" />}
          <div className="flex items-center gap-2.5 min-w-[120px]">
            <Icon className="size-4 text-emerald-600 dark:text-emerald-400 shrink-0" aria-hidden />
            <div>
              <div className="flex items-baseline gap-2">
                <span className="text-muted-foreground">{label}</span>
                <span className="font-mono text-base font-bold tabular-nums text-foreground">{value}</span>
              </div>
              <div className="text-[11px] text-muted-foreground">{hint}</div>
            </div>
          </div>
        </React.Fragment>
      ))}
    </section>
  )
}

const modeName = { local: "仅本地", read: "远程只读", write: "远程读写" }
const scopeNames: Record<string, string> = {
  lookup: "指纹查询", publish: "元数据回填", download: "素材下载", upload: "素材上传", global: "全部远程请求",
}

function Sharing({ data }: { data: OmStatus }) {
  const [clients, setClients] = React.useState(false)
  const queue = data.progress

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
          </div>
        )}
      </div>
      {data.url && (
        <div className="space-y-1 border-t border-border pt-3 text-xs text-muted-foreground tabular-nums">
          <p>本地优先，只下载缺少的缓存。{queue ? "两端都未命中且整理入库成功后，自动回填该文件的记录和素材。" : "当前为只读模式，不上传本地记录。"}</p>
          {queue && <p role="status">入库回填 · 待处理 {number(queue.pending)} 条，其中 {number(queue.retrying)} 条等待重试</p>}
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
        <Sharing key={data.url} data={data} />
      </>}
      <OmLibrary refresh={refresh} />
      {data && settings && <OmConnection status={data} close={() => setSettings(false)}
        saved={next => { live.updateData(() => next); setSettings(false) }} />}
    </div>
  )
}
