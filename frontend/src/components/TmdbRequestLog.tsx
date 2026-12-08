import { useState } from "react"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { fmtTime } from "@/lib/api"
import { useLiveStatus } from "@/lib/use-live-status"

const statusLabels: Record<string, string> = {
  running: "请求中",
  success: "成功",
  no_result: "无结果",
  rate_limited: "限流",
  timeout: "超时",
  network_error: "网络错误",
  http_error: "HTTP 错误",
  invalid_response: "响应异常",
  failed: "失败",
  interrupted: "已中断",
}

type RequestHistory = {
  before: number | null
  next_before: number | null
  items: {
    id: number
    started: number
    run_id: number | null
    preview: number
    operation: string
    filename: string
    state: string
    http_status: number | null
    elapsed_ms: number | null
    credential_mask: string
  }[]
}

export function TmdbRequestLog({ endpoint }: { endpoint: string }) {
  const [before, setBefore] = useState<number | null>(null)
  const { data, failed } = useLiveStatus<RequestHistory>(
    before === null ? endpoint : `${endpoint}&before=${before}`, 3000
  )
  const history = data?.before === before ? data : null

  return (
    <div className="space-y-3 text-sm">
      {failed && <p role="status" className="text-xs text-muted-foreground">TMDB 请求记录读取失败，正在重试</p>}
      {!history && !failed && <p role="status" className="text-xs text-muted-foreground">正在读取 TMDB 请求记录…</p>}
      {history && (history.items.length ? (
        <ul className="divide-y divide-border rounded-md border border-border">
          {history.items.map((request) => (
            <li key={request.id} className="space-y-1.5 px-3 py-2.5">
              <div className="flex flex-wrap items-center gap-x-2 gap-y-1 text-xs tabular-nums text-muted-foreground">
                <Badge variant={request.state === "success" ? "success" : request.state === "rate_limited" ? "warning" : "outline"}>
                  {statusLabels[request.state] || request.state}
                </Badge>
                <span>{fmtTime(request.started)}</span>
                {request.http_status !== null && <span>HTTP {request.http_status}</span>}
                {request.elapsed_ms !== null && <span>{request.elapsed_ms.toLocaleString("zh-CN")} ms</span>}
                {request.preview ? <span>预览</span> : request.run_id !== null && <span>任务 #{request.run_id}</span>}
              </div>
              {request.filename && <p className="break-all">{request.filename}</p>}
              <div className="flex flex-wrap items-baseline justify-between gap-x-4 gap-y-1 break-all text-xs text-muted-foreground">
                <code>GET {request.operation}</code>
                <span>凭据 <code className="text-foreground">{request.credential_mask || "未记录"}</code></span>
              </div>
            </li>
          ))}
        </ul>
      ) : <p className="py-4 text-xs text-muted-foreground">暂无 TMDB 请求记录</p>)}
      {(before !== null || history?.next_before) && (
        <div className="flex justify-end gap-2">
          {before !== null && <Button variant="ghost" size="sm" onClick={() => setBefore(null)}>返回最新</Button>}
          {history?.next_before && (
            <Button variant="outline" size="sm" onClick={() => setBefore(history.next_before)}>更早的记录</Button>
          )}
        </div>
      )}
    </div>
  )
}
