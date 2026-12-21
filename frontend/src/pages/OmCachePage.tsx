import * as React from "react"
import { ArrowUpRight, Cloud, Database, HardDrive, KeyRound, RefreshCw, SearchX, Settings2 } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { OmLibrary } from "@/components/OmLibrary"
import { ShenyiPanel } from "@/components/ShenyiPanel"
import { OmConnection, OmClients, type OmActivity, type OmStatus } from "@/components/OmConnection"
import { fmtBytes, fmtTime } from "@/lib/api"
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

const hitMeta: Record<OmActivity["hit"], { label: string; cls: string }> = {
  local: {
    label: "本地命中",
    cls: "border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:border-emerald-400/30 dark:bg-emerald-400/10 dark:text-emerald-300",
  },
  remote: {
    label: "远程命中",
    cls: "border-sky-500/30 bg-sky-500/10 text-sky-700 dark:border-sky-400/30 dark:bg-sky-400/10 dark:text-sky-300",
  },
  miss: {
    label: "未命中",
    cls: "border-amber-500/30 bg-amber-500/10 text-amber-700 dark:border-amber-400/30 dark:bg-amber-400/10 dark:text-amber-300",
  },
}

const uploadMeta: Record<OmActivity["upload_status"], { label: string; cls: string }> = {
  uploaded: {
    label: "已回填远程",
    cls: "border-emerald-500/30 bg-emerald-500/10 text-emerald-700 dark:border-emerald-400/30 dark:bg-emerald-400/10 dark:text-emerald-300",
  },
  pending: {
    label: "待上传",
    cls: "border-amber-500/30 bg-amber-500/10 text-amber-700 dark:border-amber-400/30 dark:bg-amber-400/10 dark:text-amber-300",
  },
  awaiting_archive: {
    label: "待入库确认",
    cls: "border-amber-500/30 bg-amber-500/10 text-amber-700 dark:border-amber-400/30 dark:bg-amber-400/10 dark:text-amber-300",
  },
  retrying: {
    label: "重试中",
    cls: "border-orange-500/30 bg-orange-500/10 text-orange-700 dark:border-orange-400/30 dark:bg-orange-400/10 dark:text-orange-300",
  },
  failed: {
    label: "上传失败",
    cls: "border-destructive/35 bg-destructive/10 text-destructive",
  },
  conflict: {
    label: "冲突保留",
    cls: "border-border bg-secondary/60 text-muted-foreground",
  },
  skipped: {
    label: "无需重复上传",
    cls: "border-border bg-secondary/60 text-muted-foreground",
  },
  readonly: {
    label: "远程只读",
    cls: "border-border bg-secondary/60 text-muted-foreground",
  },
  local_only: {
    label: "仅本地",
    cls: "border-border bg-secondary/60 text-muted-foreground",
  },
  unavailable: {
    label: "未入队",
    cls: "border-border bg-secondary/60 text-muted-foreground",
  },
  none: {
    label: "无需上传",
    cls: "border-border bg-secondary/40 text-muted-foreground",
  },
}

function CloudBadge({ hashType }: { hashType: number }) {
  if (hashType === 3) {
    return (
      <span className="inline-flex shrink-0 items-center rounded-md border border-amber-500/30 bg-amber-500/10 px-1.5 py-0.5 text-[11px] font-medium text-amber-700 dark:border-amber-400/30 dark:bg-amber-400/10 dark:text-amber-300">
        光鸭
      </span>
    )
  }
  if (hashType === 2) {
    return (
      <span className="inline-flex shrink-0 items-center rounded-md border border-sky-500/30 bg-sky-500/10 px-1.5 py-0.5 text-[11px] font-medium text-sky-700 dark:border-sky-400/30 dark:bg-sky-400/10 dark:text-sky-300">
        115
      </span>
    )
  }
  return (
    <span className="inline-flex shrink-0 items-center rounded-md border border-border bg-secondary/60 px-1.5 py-0.5 text-[11px] font-medium text-muted-foreground">
      SHA-1
    </span>
  )
}

function RecentActivity({ items }: { items: OmActivity[] }) {
  return (
    <Card className="min-w-0">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex items-center gap-2">
          <ArrowUpRight className="size-4 text-emerald-600 dark:text-emerald-400" aria-hidden />
          <h2 className="text-sm font-semibold">最近入库命中与回填动态</h2>
        </div>
        <span className="text-xs text-muted-foreground tabular-nums">
          {items.length ? `最近 ${items.length} 条 · 自动刷新` : "实时记录本次启动后的入库命中与上传状态"}
        </span>
      </div>
      {items.length ? (
        <div className="max-h-72 overflow-y-auto rounded-lg border border-border divide-y divide-border/70">
          {items.map(item => {
            const hit = hitMeta[item.hit] ?? hitMeta.miss
            const up = uploadMeta[item.upload_status] ?? uploadMeta.none
            const displayTitle = item.title || item.name || item.sha1.slice(0, 12)
            return (
              <div key={item.sha1} className="flex flex-wrap items-center justify-between gap-x-3 gap-y-1.5 px-3 py-2 text-xs hover:bg-accent/40">
                <div className="min-w-0 flex-1">
                  <div className="flex flex-wrap items-center gap-1.5">
                    <CloudBadge hashType={item.hash_type} />
                    <span className="truncate font-medium text-foreground" title={displayTitle}>{displayTitle}</span>
                    {item.tmdb_id && (
                      <span className="font-mono text-[11px] text-amber-700 dark:text-amber-300/90">TMDB {item.tmdb_id}</span>
                    )}
                    {item.size > 0 && (
                      <span className="font-mono text-[11px] text-muted-foreground">{fmtBytes(item.size)}</span>
                    )}
                  </div>
                  <div className="mt-0.5 flex flex-wrap items-center gap-x-2 gap-y-0.5 text-[11px] text-muted-foreground">
                    {item.name && item.name !== displayTitle && (
                      <span className="max-w-xs truncate" title={item.name}>{item.name}</span>
                    )}
                    {item.detail && <span>{item.detail}</span>}
                  </div>
                </div>
                <div className="flex shrink-0 flex-wrap items-center gap-1.5">
                  <span className={`inline-flex rounded-md border px-1.5 py-0.5 text-[11px] font-medium ${hit.cls}`}>
                    {hit.label}
                  </span>
                  <span className={`inline-flex rounded-md border px-1.5 py-0.5 text-[11px] font-medium ${up.cls}`}>
                    {up.label}
                  </span>
                  <span className="font-mono text-[11px] tabular-nums text-muted-foreground">
                    {fmtTime(item.time)}
                  </span>
                </div>
              </div>
            )
          })}
        </div>
      ) : (
        <p className="rounded-lg border border-dashed border-border/80 bg-muted/20 px-3 py-4 text-center text-xs text-muted-foreground">
          本次启动后尚无新的入库指纹查询；新资源触发整理时，这里会实时展示网盘来源（光鸭 / 115）、命中状态及未命中后的远程回填进度。
        </p>
      )}
    </Card>
  )
}

export function OmCachePage() {
  const live = useLiveStatus<OmStatus>("/api/om-cache/status", 5000)
  const [settings, setSettings] = React.useState(false)
  const [sync, setSync] = React.useState(false)
  const [refresh, setRefresh] = React.useState(0)
  const data = live.data

  return (
    <div className="flex min-w-0 flex-col gap-5">
      <div className="flex flex-wrap items-end justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">OM 缓存中心</h1>
          <p className="mt-0.5 text-[13px] text-muted-foreground">
            {sync ? "从 MediaTidy 的本地导出中匹配 115 文件，向远程 OM 补充媒体信息。" : "按 SHA-1 查询文件身份，统计本次启动后的整理请求。"}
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
      <nav aria-label="OM 缓存管理" className="flex w-fit gap-1 rounded-full border bg-card p-1">
        <Button variant={sync ? "ghost" : "secondary"} className="rounded-full" aria-pressed={!sync} onClick={() => setSync(false)}>
          <Database /> 缓存概览
        </Button>
        <Button variant={sync ? "secondary" : "ghost"} className="rounded-full" aria-pressed={sync} onClick={() => setSync(true)}>
          <Cloud /> 神医缓存同步
        </Button>
      </nav>
      {sync ? <ShenyiPanel refresh={refresh} /> : <>
        {data?.available && <>
          <Summary data={data} />
          <Sharing key={data.url} data={data} />
          <RecentActivity items={data.recent ?? []} />
        </>}
        <OmLibrary refresh={refresh} />
      </>}
      {data && settings && <OmConnection status={data} close={() => setSettings(false)}
        saved={next => { live.updateData(() => next); setRefresh(v => v + 1); setSettings(false) }} />}
    </div>
  )
}
