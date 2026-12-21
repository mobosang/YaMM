import * as React from "react"
import { CloudUpload, History, Radio, RotateCw } from "lucide-react"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Switch } from "@/components/ui/switch"
import { toast } from "@/components/ui/toaster"
import { api, fmtTime } from "@/lib/api"
import { useLiveStatus } from "@/lib/use-live-status"

interface Failure {
  ticket: string
  name: string
  reason: string
  attempts: number
  due: number
  history: boolean
  queued: boolean
}

interface Dashboard {
  revision: string
  writable: boolean
  mounts: { strm: boolean; cd2: boolean; tidy: boolean }
  enabled: boolean
  backfill: boolean
  cooldown: number
  rate: number
  effective_rate: number
  throughput: number
  queue: null | {
    total: number
    counts: Record<string, number>
    remote_hits: number
    protected: number
    retryable: number
    local_hits: number
    failed: number
    failures: Failure[]
    history: number
    history_pending: number
    page: number
    pages: number
    last_poll: number | null
    last_scan: number | null
    scanning: boolean
    scanned: number
    issue: string
  }
}

const endpoint = "/api/om-cache/shenyi"
const reasons: Record<string, string> = {
  invalid: "指针或媒体信息格式不符",
  unmatched: "文件未就绪或 115 指纹无法唯一匹配",
  io: "本地文件或索引暂不可读",
  remote: "远程 OM 未确认写入，请检查连接、接口支持和限流",
  pending: "等待重试",
}
const actions = {
  rate: "已调整同步速度",
  enable: "已开启监听", disable: "已关闭监听，队列已保留",
  backfill: "已启动历史补录", pause: "已暂停历史补录，新增监听继续",
  retry: "已重新排队", retry_all: "已重新排队",
}
const num = (n: number) => n.toLocaleString("zh-CN")

export function ShenyiPanel({ refresh }: { refresh: number }) {
  const [page, setPage] = React.useState(1)
  const [posting, setPosting] = React.useState(false)
  const live = useLiveStatus<Dashboard>(endpoint + "?page=" + page, 5000)
  const reload = live.refresh
  const previousRefresh = React.useRef(refresh)
  React.useEffect(() => {
    if (previousRefresh.current === refresh) return
    previousRefresh.current = refresh
    reload()
  }, [refresh, reload])
  const busy = posting || live.refreshing
  const data = live.data

  async function act(action: keyof typeof actions, ticket?: string, rate?: number) {
    if (!data || busy || live.failed) return
    setPosting(true)
    try {
      const result = await api<{ retried: number }>(endpoint, {
        method: "POST", body: JSON.stringify({ action, revision: data.revision, ticket, rate }),
      })
      toast.success(actions[action] + (result.retried ? " · " + num(result.retried) + " 条" : ""))
      if (action === "retry_all") setPage(1)
    } catch (err) {
      toast.error(err instanceof Error ? err.message : "操作失败")
    } finally {
      reload()
      setPosting(false)
    }
  }

  if (!data) return <Card role="status">{live.failed ? "无法获取神医同步状态，请刷新重试" : "正在读取同步状态…"}</Card>
  const q = data.queue
  const counts = q?.counts ?? {}
  const total = q?.total ?? 0
  const pending = counts.pending ?? 0
  const processed = total - pending
  const local = q?.local_hits ?? 0
  const remote = q?.remote_hits ?? 0
  const uploaded = counts.uploaded ?? 0
  const resolved = local + remote + uploaded
  const blocked = !data.mounts.strm || !data.mounts.cd2
  const disabled = busy || live.failed || !data.writable
  const canRetry = data.enabled && !disabled
  const speed = data.throughput ?? 0
  const minutes = speed > 0 ? Math.ceil(pending / (60 * speed)) : 0
  const state = !data.enabled ? "已关闭" : data.cooldown ? "等待限流恢复" : q?.issue ? "需检查" : "监听中"
  return <div className="flex min-w-0 flex-col gap-4 text-[13px]">
    {live.failed && <p role="alert" className="text-destructive">刷新失败，当前显示上次数据。</p>}
    <Card>
      <div className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h2 className="flex items-center gap-2 text-base font-semibold"><Radio className="size-4 text-emerald-600" />新增监听
            <span className="rounded-full bg-muted px-2 py-1 text-xs font-normal">{state}</span>
          </h2>
          <p className="mt-1 text-muted-foreground">每 10 秒检查任务，定期核对本地文件。只发送转换后的媒体信息，不读取视频。重新开启后会补查停用期间的新增文件。</p>
        </div>
        <Switch aria-label="新增监听" checked={data.enabled} disabled={disabled || (!data.enabled && blocked)}
          onCheckedChange={value => act(value ? "enable" : "disable")} />
      </div>
      {!data.writable && <p role="status" className="text-amber-700 dark:text-amber-300">请在「远程设置」中配置可写的 OM 连接。</p>}
      {blocked && <p className="text-amber-700 dark:text-amber-300">请检查只读挂载和读取权限
        {!data.mounts.strm && <code className="ml-2 break-all">/import/shenyi/strm</code>}
        {!data.mounts.cd2 && <code className="ml-2 break-all">/import/shenyi/cd2/dir_cache.sqlite</code>}
      </p>}
      {!data.mounts.tidy && <p className="text-muted-foreground">未检测到 MediaTidy 任务库，挂载输出和 CD2 缓存后可用文件巡检。</p>}
      {q?.issue && <p role="alert" className="text-amber-700 dark:text-amber-300">{q.issue}</p>}
      {data.cooldown > 0 && <p role="status">远端冷却剩余约 {data.cooldown} 秒，重试仍遵守限流。</p>}
      <div className="flex flex-wrap items-center justify-between gap-3 border-t pt-3">
        <div>
          <label htmlFor="shenyi-rate" className="font-medium">同步速度上限</label>
          <p className="mt-1 text-muted-foreground tabular-nums">
            近 60 秒处理 {speed.toFixed(2)} 条/秒
            {data.enabled && data.effective_rate < data.rate && ` · 限流降至 ${data.effective_rate} 条/秒`}
            {data.backfill && pending > 0 && speed > 0 && !data.cooldown &&
              ` · 已发现队列预计还需 ${num(minutes)} 分钟${q?.scanning ? "（仍在巡检）" : ""}`}
          </p>
        </div>
        <select id="shenyi-rate" className="rounded-lg border bg-background px-3 py-2"
          disabled={disabled} value={data.rate ?? 8}
          onChange={event => act("rate", undefined, Number(event.target.value))}>
          {[1, 5, 8, 10, 15].map(rate =>
            <option key={rate} value={rate}>{rate} 条/秒{rate === 8 ? "（默认）" : ""}</option>)}
        </select>
      </div>
      <div className="flex flex-wrap items-center justify-between gap-3 border-t pt-3">
        <div>
          <h3 className="flex items-center gap-2 font-medium"><History className="size-4" />历史补录
            <span className="text-xs text-muted-foreground">{data.backfill ? q?.scanning ? "巡检中" : q?.history_pending ? "补录中" : q?.last_scan ? "本轮处理结束" : "准备中" : q?.history_pending ? "已暂停" : "未开启"}</span>
          </h3>
          <p className="mt-1 text-muted-foreground">新增优先。开启后将检查已有 115 侧车文件，跳过完整 OneMedia 记录。关闭监听会一并暂停补录。</p>
          <p className="mt-1 tabular-nums">历史已处理 {num((q?.history ?? 0) - (q?.history_pending ?? 0))} / {num(q?.history ?? 0)} · 待处理 {num(q?.history_pending ?? 0)}</p>
        </div>
        <Button variant="outline" disabled={disabled || !data.enabled || (!data.backfill && blocked)}
          onClick={() => act(data.backfill ? "pause" : "backfill")}>
          {data.backfill ? "暂停补录" : q?.history_pending ? "继续补录" : "开始补录"}
        </Button>
      </div>
    </Card>

    <Card>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="flex items-center gap-2 text-base font-semibold"><CloudUpload className="size-4 text-emerald-600" />同步进度</h2>
        <span className="tabular-nums">已处理 {num(processed)} / {num(total)} · 待处理 {num(pending)}</span>
      </div>
      <progress aria-label="已发现文件处理进度" className="h-2 w-full accent-emerald-600" max={total || 1} value={processed} />
      <div className="flex flex-wrap justify-between gap-1 text-xs text-muted-foreground">
        <span>{q?.scanning ? "正在巡检 · 已发现 " + num(q.scanned) + " 份媒体信息，分母会随发现增加" : "上次巡检完成 " + fmtTime(q?.last_scan)}</span>
        <span>上次任务检查 {fmtTime(q?.last_poll)}</span>
      </div>
      <div className="grid grid-cols-2 gap-2 sm:grid-cols-4">
        {[["缓存命中率", resolved ? ((local + remote) * 100 / resolved).toFixed(1) + "%" : "—"],
          ["本机命中", num(local)], ["云端命中", num(remote)], ["新上传", num(uploaded)]].map(([label, value]) =>
          <div className="rounded-xl bg-muted/50 p-3" key={label}>
            <div className="text-xs text-muted-foreground">{label}</div>
            <div className="mt-1 text-xl font-semibold tabular-nums">{value}</div>
          </div>)}
      </div>
      <p className="text-xs text-muted-foreground">按当前连接的文件最新状态统计。命中率 = 本机和云端命中数 ÷（命中数 + 新上传数）。重复 {num(counts.duplicate ?? 0)} 条和其他保护跳过 {num(q?.protected ?? 0)} 条不参与计算。</p>
    </Card>

    <Card>
      <div className="flex flex-wrap items-center justify-between gap-2">
        <h2 className="text-base font-semibold">失败与待重试 · {num(q?.failed ?? 0)}</h2>
        <Button variant="outline" disabled={!canRetry || !q?.retryable} onClick={() => act("retry_all")}><RotateCw />批量重试 ({num(q?.retryable ?? 0)})</Button>
      </div>
      {!q?.failed ? <p className="text-muted-foreground">暂无失败记录</p> : <>
        <p className="text-xs text-muted-foreground">批量重试覆盖所有页，跳过暂停的历史任务和正在处理的文件。</p>
        <ul className="divide-y">{q.failures.map(row => <li key={row.ticket} className="flex items-center justify-between gap-3 py-3">
          <div className="min-w-0">
            <p className="break-all font-medium">{row.name}</p>
            <p className="mt-1 text-xs text-muted-foreground">{row.history ? "历史" : "新增"} · {reasons[row.reason] ?? "处理失败"} · 尝试 {row.attempts} 次 · {row.queued ? "已排队" : row.due ? "计划重试 " + fmtTime(row.due) : "等待手动重试"}</p>
          </div>
          <Button size="sm" variant="outline" disabled={!canRetry || row.queued || (row.history && !data.backfill)} onClick={() => act("retry", row.ticket)}>重试</Button>
        </li>)}</ul>
        {q.pages > 1 && <div className="flex items-center justify-end gap-3">
          <Button variant="ghost" disabled={busy || q.page <= 1} onClick={() => setPage(q.page - 1)}>上一页</Button>
          {q.page} / {q.pages}
          <Button variant="ghost" disabled={busy || q.page >= q.pages} onClick={() => setPage(q.page + 1)}>下一页</Button>
        </div>}
      </>}
    </Card>
  </div>
}
