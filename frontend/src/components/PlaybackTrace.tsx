import * as React from "react"
import { RefreshCw } from "lucide-react"
import { api } from "@/lib/api"
import { Badge } from "@/components/ui/badge"
import { Button } from "@/components/ui/button"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"

type PlayEvent = {
  id: number
  parent?: number
  at_ms: number
  item_id: string
  session?: string
  client?: string
  variant?: string
  simulcast?: "original" | "replica"
  simulcast_ms?: number
  kind: string
  method: string
  route: "direct" | "default" | "cdn"
  range?: string
  result?: string
  status?: number
  upstream_status?: number
  lookup_ms?: number
  upstream_ms: number
  gate_ms?: number
  join_ms?: number
  bytes?: number
  transfer_ms?: number
  om_bytes?: number
  attachment_bytes?: number
  layout?: "early" | "saved"
  hint?: "first" | "previous" | "single" | "series"
  first_byte_ms?: number
  elapsed_ms: number
  info_to_play_ms?: number
  get_to_play_ms?: number
}

const stages: Record<string, string> = {
  series_lookup: "查询追剧进度",
  detail: "打开详情", playback_info: "播放信息", warm_head: "提前取链", stream: "视频请求",
  cdn_head: "预读文件头", cdn_index: "预读索引", cdn_subtitle: "读取字幕块", cdn_continue: "接续读取",
  playing: "开始播放上报", progress: "首次进度上报", stopped: "停止上报",
}
const decisions: Record<string, string> = {
  series_pending: "等待确认整剧浏览", series_unknown: "未确定唯一可预热剧集",
  range_absent: "无 Range，保留直连", range_multiple: "多段请求直连", range_invalid: "无法解析范围",
  range_if_range: "If-Range 条件直连", range_conditional: "其他条件请求直连",
  range_suffix: "片尾范围直连", suffix_hit: "片尾范围命中",
  warm_started: "启动预取", warm_skipped: "预取已合并或限频", link_ready: "直链就绪",
  gate_denied: "未获请求额度", invalid_request: "无法构造请求", upstream_error: "上游请求失败",
  canceled: "已取消", no_link: "未取得可预读直链",
  series_timeout: "追剧进度查询超时", series_oversize: "剧集响应超过上限", series_invalid: "剧集响应无法解析",
  loading: "分段预读中", cold: "分段未缓存", no_index: "未找到尾部索引", passthrough: "直连读取",
  head_hit: "文件头命中", index_hit: "索引命中", subtitle_hit: "字幕块命中", subtitle_read: "字幕块回源",
  attachment_direct: "大附件直连", cluster_hit: "首个音视频块命中", p2_hit: "P2 已复用精简字体",
  detail_pending: "等待确认单片浏览", head_join: "复用在途文件头", index_join: "复用在途索引",
  block_read: "分段已读取", first_data: "收到首字节", invalid_range: "分段校验失败", read_error: "读取中断",
}
const routes = { direct: "NovaEmby 直连", default: "默认上游", cdn: "光鸭 CDN" }
const ms = (n?: number) => n == null ? "—" : n + " ms"
const hints = { first: "首个版本", previous: "上次播放版本", single: "指定版本", series: "整剧详情预热" }
function bytes(n?: number) {
  if (n == null) return "—"
  if (n < 1024) return n + " B"
  if (n < 1048576) return Number((n / 1024).toFixed(1)) + " KiB"
  return Number((n / 1048576).toFixed(2)) + " MiB"
}
function clock(at: number) {
  const date = new Date(at)
  return date.toTimeString().slice(0, 8) + "." + String(date.getMilliseconds()).padStart(3, "0")
}

export function PlaybackTrace() {
  const [events, setEvents] = React.useState<PlayEvent[]>([])
  const [item, setItem] = React.useState("")
  const [busy, setBusy] = React.useState(false)
  const [error, setError] = React.useState("")
  const [refresh, setRefresh] = React.useState(0)

  React.useEffect(() => {
    const abort = new AbortController()
    setBusy(true)
    api<{ events: PlayEvent[] }>("/api/nova/play-router/trace", { signal: abort.signal })
      .then(data => {
        if (!abort.signal.aborted) {
          setEvents(data.events)
          setError("")
        }
      })
      .catch(err => { if (!abort.signal.aborted) setError(err.message) })
      .finally(() => { if (!abort.signal.aborted) setBusy(false) })
    return () => abort.abort()
  }, [refresh])

  const items = [...new Set(events.map(e => e.item_id))]
  const selected = items.includes(item) ? item : ""
  const rows = selected ? events.filter(e => e.item_id === selected) : events
  const latest = rows.find(e => e.kind === "playing" && e.status && e.status >= 200 && e.status < 300)

  return (
    <Card className="min-w-0">
      <CardHeader className="flex-wrap gap-y-2">
        <div>
          <CardTitle>起播时间线</CardTitle>
          <CardDescription>最近 30 分钟，最多 512 条，按请求开始时间倒序。播放上报与手机显示首帧可能有时间差。</CardDescription>
        </div>
        <div className="flex items-center gap-2">
          <select aria-label="按影片 ID 筛选" value={selected} onChange={e => setItem(e.target.value)}
            className="h-7 rounded-md border border-border bg-background px-2 text-xs">
            <option value="">全部影片</option>
            {items.map(id => <option key={id} value={id}>#{id}</option>)}
          </select>
          <Button type="button" variant="outline" size="sm" disabled={busy} onClick={() => setRefresh(n => n + 1)}>
            <RefreshCw /> 刷新记录
          </Button>
        </div>
      </CardHeader>
      {error ? <p className="text-xs text-destructive" role="alert">{error}</p> : !rows.length ? (
        <p className="text-xs text-muted-foreground">{busy ? "正在读取记录…" : "还没有播放请求。通过分流端口播放后，点击刷新记录。"}</p>
      ) : <>
        {latest && <div className="flex flex-wrap gap-x-6 gap-y-1 rounded-lg bg-muted/50 px-3 py-2 text-xs tabular-nums">
          <span>最近播放 #{latest.item_id} · {clock(latest.at_ms)}</span>
          <span>PlaybackInfo 到上报 <strong>{ms(latest.info_to_play_ms)}</strong></span>
          <span>首次视频 GET 到上报 <strong>{ms(latest.get_to_play_ms)}</strong></span>
        </div>}
        <div className="max-h-96 overflow-auto rounded-lg border border-border">
          <table className="w-full whitespace-nowrap text-left text-xs tabular-nums">
            <thead className="sticky top-0 bg-muted text-muted-foreground">
              <tr>{["开始时间", "影片 / 请求", "阶段", "路径", "响应", "Range（字节）", "已传输", "复用等待", "分流", "等额度", "上游响应头", "CDN 首字节", "耗时"].map(h =>
                <th key={h} className="px-3 py-2 font-medium">{h}</th>)}</tr>
            </thead>
            <tbody>{rows.map(e => (
              <tr key={e.id} className="border-t border-border hover:bg-muted/40 [&_td]:px-3 [&_td]:py-2">
                <td>{clock(e.at_ms)}</td>
                <td title={e.session ? "会话 " + e.session.slice(0, 8) : undefined}>
                  <button type="button" className="hover:underline" onClick={() => setItem(e.item_id)}>#{e.item_id}</button>
                  <span className="ml-2 text-muted-foreground">{e.parent ? e.parent + " → " : ""}{e.id}</span>
                  {e.client && <span className="block text-muted-foreground">
                    客户端 {e.client.slice(0, 6)}{e.variant && " · 版本 " + e.variant.slice(0, 6)}
                  </span>}
                </td>
                <td><span className="mr-1.5 text-muted-foreground">{e.method}</span>{stages[e.kind] ?? e.kind}</td>
                <td>{routes[e.route]}</td>
                <td>
                  <Badge variant={(e.status ?? 0) >= 400 ? "destructive" : e.status === 206 ? "success" : "outline"}>
                    {e.upstream_status && e.upstream_status !== e.status ? e.upstream_status + " → " : ""}{e.status ?? "—"}
                  </Badge>
                  {e.result && <span className="ml-2">{decisions[e.result] ?? e.result}</span>}
                  {e.simulcast && <Badge className="ml-2" variant={e.simulcast === "replica" ? "success" : "outline"}>
                    {e.simulcast === "replica" ? "同播副本" : "原始直链"} · {ms(e.simulcast_ms ?? 0)}
                  </Badge>}
                  {e.layout && <Badge variant="success" className="ml-2">{e.layout === "saved" ? "布局命中" : "提前识别"}</Badge>}
                  {!!e.attachment_bytes && <span className="ml-2 text-muted-foreground">MKV 前置附件 {bytes(e.attachment_bytes)}</span>}
                  {e.hint && <span className="ml-2 text-muted-foreground">{hints[e.hint]}</span>}
                  {!!e.om_bytes && <Badge variant="success" className="ml-2">OM 复用 {bytes(e.om_bytes)}</Badge>}
                </td>
                <td>{e.range === "other" ? "其他范围" : e.range ?? "—"}
                  {e.range && Number(e.range.split("-")[0]) >= 1048576 &&
                    <span className="ml-2 text-muted-foreground">从 {bytes(Number(e.range.split("-")[0]))} 开始</span>}
                </td>
                <td title={e.bytes == null ? undefined : e.bytes + " 字节" + (e.transfer_ms == null ? "" : " · 用时 " + ms(e.transfer_ms))}>{bytes(e.bytes)}</td>
                <td>{ms(e.join_ms)}</td>
                <td>{e.route === "cdn" ? "—" : ms(e.lookup_ms ?? 0)}</td>
                <td>{e.route === "cdn" || e.kind === "warm_head" ? ms(e.gate_ms ?? 0) : "—"}</td>
                <td>{e.status ? ms(e.upstream_ms) : "—"}</td>
                <td>{ms(e.first_byte_ms)}</td>
                <td>{ms(e.elapsed_ms)}</td>
              </tr>
            ))}</tbody>
          </table>
        </div>
        <p className="text-xs leading-relaxed text-muted-foreground">
          302 后播放器直连 CDN，后续耗时不可见。CDN 首字节从 YaMM 发出分段请求起算，包含等待响应头的时间。
          Range 显示请求位置。已传输在请求结束后更新，CDN 行统计读入量，视频请求行统计写出量，两者可能包含同一段数据。
          视频请求计时到决定返回响应，预读计时到分段读完，接续读取计时到首字节。无法关联的区间显示为 —。
        </p>
      </>}
    </Card>
  )
}
