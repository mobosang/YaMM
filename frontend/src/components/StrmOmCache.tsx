import * as React from "react"
import { RefreshCw, Search } from "lucide-react"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import { api, fmtBytes } from "@/lib/api"

type CacheQuery = { page: number; filters: URLSearchParams }
type CachePage = {
  available?: boolean
  page: number
  pages: number
  total: number
  hits: number
  items: {
    sha1: string
    hash_type: number
    media_name: string
    strm_name: string
    size: number
    tmdb_id: number | null
    assets: string[]
    hits: number
  }[]
}
type CacheResult = { request: CacheQuery } & ({ data: CachePage; error?: never } | { error: string; data?: never })

const assetLabels: Record<string, string> = {
  nfo: "NFO", tvshow: "剧集 NFO", mediainfo: "媒体流 JSON",
  poster: "海报", fanart: "背景图", logo: "标志图", still: "剧照",
}

export function StrmOmCache() {
  const [request, setRequest] = React.useState<CacheQuery | null>(null)
  const [result, setResult] = React.useState<CacheResult | null>(null)
  const current = result?.request === request ? result : null
  const data = current?.data
  const loading = request !== null && current === null
  const page = data?.page ?? request?.page ?? 1

  React.useEffect(() => {
    if (!request) return
    const controller = new AbortController()
    const params = new URLSearchParams(request.filters)
    params.set("page", String(request.page))
    api<CachePage>(`/api/strm/om-cache?${params}`, { signal: controller.signal })
      .then(data => {
        if (!controller.signal.aborted) setResult({ request, data })
      })
      .catch(error => {
        if (!controller.signal.aborted) {
          setResult({ request, error: error instanceof Error ? error.message : "查询 OM 缓存失败" })
        }
      })
    return () => controller.abort()
  }, [request])

  const load = (nextPage = page, filters = request?.filters ?? new URLSearchParams()) => {
    setRequest({ page: nextPage, filters })
  }

  const search = (event: React.FormEvent<HTMLFormElement>) => {
    event.preventDefault()
    const filters = new URLSearchParams()
    for (const [field, input] of new FormData(event.currentTarget)) {
      const value = String(input).trim()
      if (value) filters.set(field, field === "tmdb_id" ? String(Number(value)) : value)
    }
    load(1, filters)
  }

  return (
    <Card>
      <details onToggle={event => { if (event.currentTarget.open) load() }}>
        <summary className="cursor-pointer text-sm font-semibold">OM 缓存库</summary>
        <div className="mt-3 space-y-3">
          <form onSubmit={search} onReset={() => load(1, new URLSearchParams())}
            className="grid grid-cols-1 gap-2 sm:grid-cols-3 lg:grid-cols-[minmax(0,5fr)_minmax(0,3fr)_minmax(0,5fr)_auto] lg:items-end">
            <label className="grid gap-1.5 text-xs font-medium">
              媒体资源名称
              <Input name="name" placeholder="例如 蜘蛛侠" maxLength={256} />
            </label>
            <label className="grid gap-1.5 text-xs font-medium">
              TMDB 号
              <Input name="tmdb_id" type="number" min={1} max={2147483647} step={1} placeholder="例如 969681" />
            </label>
            <label className="grid gap-1.5 text-xs font-medium">
              SHA-1
              <Input name="sha1" placeholder="40 位文件哈希" maxLength={40} pattern="[0-9A-Fa-f]{40}"
                spellCheck={false} autoComplete="off" />
            </label>
            <div className="flex items-center gap-2">
              <Button type="submit"><Search /> 查询</Button>
              <Button type="reset" variant="outline">清除条件</Button>
            </div>
          </form>

          {current?.error && <p role="alert" className="text-xs text-destructive">{current.error}</p>}
          {(loading || data) && (
            <p role="status" className="text-xs tabular-nums text-muted-foreground">
              {loading ? "正在查询 OM 缓存…" : data?.available === false ? "OM 缓存库暂不可用" :
                data && `第 ${page} / ${data.pages} 页 · ${data.total.toLocaleString("zh-CN")} 个版本 · 命中 ${data.hits.toLocaleString("zh-CN")} 次`}
            </p>
          )}
          {data && data.available !== false && (
            <div className="overflow-x-auto rounded-lg border border-border">
              <table aria-label="OM 缓存版本" className="w-full min-w-[42rem] border-collapse text-[13px]">
                <thead>
                  <tr className="border-b border-border bg-secondary/60 text-xs text-muted-foreground">
                    <th scope="col" className="px-3 py-2.5 text-left font-medium">资源 / 版本</th>
                    <th scope="col" className="px-3 py-2.5 text-left font-medium">TMDB 号</th>
                    <th scope="col" className="px-3 py-2.5 text-left font-medium">光鸭文件哈希</th>
                    <th scope="col" className="px-3 py-2.5 text-left font-medium">缓存内容</th>
                    <th scope="col" className="px-3 py-2.5 text-right font-medium">命中次数</th>
                  </tr>
                </thead>
                <tbody>
                  {data.items.length ? data.items.map(item => (
                    <tr key={item.sha1} className="border-b border-border last:border-0 hover:bg-accent/50">
                      <td className="break-all px-3 py-2.5">
                        <div className="font-medium">{item.media_name}</div>
                        <div className="text-xs text-muted-foreground">{item.strm_name} · {fmtBytes(item.size)}</div>
                      </td>
                      <td className="px-3 py-2.5 tabular-nums">{item.tmdb_id ?? "—"}</td>
                      <td className="whitespace-nowrap px-3 py-2.5">
                        <span className="font-mono text-xs">{item.sha1}</span>
                        <div className="text-xs text-muted-foreground">{item.hash_type === 3 ? "PikPak SHA-1" : "SHA-1"}</div>
                      </td>
                      <td className="px-3 py-2.5 text-xs">{item.assets.map(asset => assetLabels[asset]).filter(Boolean).join("、") || "—"}</td>
                      <td className="px-3 py-2.5 text-right tabular-nums">{item.hits}</td>
                    </tr>
                  )) : (
                    <tr>
                      <td colSpan={5} className="py-8 text-center text-xs text-muted-foreground">
                        {request?.filters.size ? "没有符合条件的缓存" : "暂无光鸭 OM 缓存"}
                      </td>
                    </tr>
                  )}
                </tbody>
              </table>
            </div>
          )}
          <nav aria-label="OM 缓存分页" className="flex flex-wrap justify-end gap-2">
            <Button type="button" variant="outline" size="sm" disabled={!data || page <= 1} onClick={() => load(page - 1)}>上一页</Button>
            <Button type="button" variant="outline" size="sm" disabled={!data || page >= data.pages} onClick={() => load(page + 1)}>下一页</Button>
            <Button type="button" variant="ghost" size="sm" disabled={loading} onClick={() => load()}><RefreshCw /> 刷新</Button>
          </nav>
        </div>
      </details>
    </Card>
  )
}
