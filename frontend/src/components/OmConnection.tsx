import * as React from "react"
import { createPortal } from "react-dom"
import { Cable, KeyRound, Plus, Save, Trash2 } from "lucide-react"
import { Sheet } from "@/components/ui/sheet"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"
import { toast } from "@/components/ui/toaster"
import { api, fmtTime } from "@/lib/api"

export interface OmStatus {
  available: boolean
  issue: string
  total: number
  lookups: { local: number; remote: number; miss: number }
  mode: "local" | "read" | "write"
  url: string
  from_env: boolean
  has_env: boolean
  cooling: boolean
  limits?: Record<string, number>
  progress: null | {
    pending: number
    retrying: number
    history: null | { started: number; total: number; sent: number; conflicts: number; skipped: number }
  }
}

type TestResult = { ms: number; writable: boolean; clients: boolean }
type Mode = OmStatus["mode"] | "environment"
const modes: [Mode, string][] = [["local", "仅本地"], ["read", "远程只读"], ["write", "远程读写"], ["environment", "环境变量"]]

export function OmConnection({ status, close, saved }: {
  status: OmStatus; close: () => void; saved: (value: OmStatus) => void
}) {
  const [mode, setMode] = React.useState<Mode>(status.from_env ? "environment" : status.mode)
  const [url, setUrl] = React.useState(status.url)
  const [token, setToken] = React.useState("")
  const [writeToken, setWriteToken] = React.useState("")
  const [busy, setBusy] = React.useState<"test" | "settings" | null>(null)
  const [error, setError] = React.useState("")
  const [test, setTest] = React.useState<TestResult | null>(null)
  const same = !!status.url && url.trim().replace(/\/+$/, "") === status.url
  const custom = mode === "read" || mode === "write"
  function resetFeedback() { setError(""); setTest(null) }

  async function submit(action: "test" | "settings") {
    if (busy) return
    resetFeedback()
    setBusy(action)
    const payload = custom ? { mode, url: url.trim(), token, write_token: mode === "write" ? writeToken : "" } : { mode }
    const options = { method: "POST", body: JSON.stringify(payload) }
    try {
      if (action === "test") {
        setTest(await api<TestResult>("/api/om-cache/test", options))
      } else {
        const next = await api<OmStatus>("/api/om-cache/settings", options)
        saved(next)
        toast.success("OM 缓存设置已生效")
      }
    } catch (e: any) {
      setError(e.message)
    } finally {
      setBusy(null)
    }
  }

  return createPortal(
    <Sheet open onOpenChange={v => { if (!v && !busy) close() }} title="远程缓存设置"
      description="本地优先，远程库不可用时沿用本地识别流程。"
      footer={<>
        {mode !== "local" && <Button variant="outline" disabled={!!busy} onClick={() => submit("test")}>
          <Cable /> {busy === "test" ? "验证中…" : "测试连接"}
        </Button>}
        <Button onClick={() => submit("settings")} disabled={!!busy}><Save /> {busy === "settings" ? "保存中…" : "保存设置"}</Button>
      </>}>
      <fieldset disabled={!!busy} onChange={resetFeedback} className="flex min-w-0 flex-col gap-4 text-[13px]">
        <legend className="mb-2 text-xs font-medium">连接模式</legend>
        <div className="flex flex-wrap gap-1.5">
          {modes.filter(([id]) => id !== "environment" || status.has_env).map(([id, label]) => (
            <Button type="button" key={id} size="sm" aria-pressed={mode === id}
              variant={mode === id ? "default" : "outline"} onClick={() => { setMode(id); resetFeedback() }}>{label}</Button>
          ))}
        </div>
        {mode === "local" && <p className="text-muted-foreground">保存后停止远程查询和回填，清除页面保存的连接设置。本地缓存及待回填队列保留。</p>}
        {mode === "environment" && <p className="break-all text-muted-foreground">
          使用容器中的 YAMM_OM_URL 和令牌。保存后将清除页面设置，改为跟随环境变量。
          {status.from_env && status.url && <span className="mt-1 block font-mono">{status.url}</span>}
        </p>}
        {custom && <>
          <label className="grid gap-1.5">服务根地址
            <Input type="url" placeholder="https://om.example.com" autoComplete="off"
              value={url} onChange={e => setUrl(e.target.value)} />
            <span className="text-xs text-muted-foreground">无需填写 API 路径。跨主机建议使用 HTTPS。</span>
          </label>
          <label className="grid gap-1.5">读取令牌
            <Input type="password" autoComplete="new-password" value={token} onChange={e => setToken(e.target.value)}
              placeholder={same ? "已配置，留空保持不变" : "输入远程读取令牌"} />
          </label>
          {mode === "write" && <label className="grid gap-1.5">写入令牌
            <Input type="password" autoComplete="new-password" value={writeToken} onChange={e => setWriteToken(e.target.value)}
              placeholder={same && status.mode === "write" ? "已配置，留空保持不变" : "需与读取令牌不同"} />
          </label>}
          <p className="text-xs leading-relaxed text-muted-foreground">
            令牌至少 24 个字符。更换地址需重新输入令牌。
            {mode === "write" ? "确认归档和生成 STRM 后自动回填新增资料，历史缓存需手动同步。" : "只查询及下载远程素材，停止向远程库上传。"}
          </p>
        </>}
      </fieldset>
      {test && <p role="status" className="rounded-lg bg-emerald-500/10 p-3 text-xs text-emerald-700 dark:text-emerald-400">
        {test.writable ? "读取和写入权限验证通过" : "读取权限验证通过"} · {test.ms} ms · 客户端管理{test.clients ? "已开启" : "未开启"}
      </p>}
      {error && <p role="alert" className="text-sm text-destructive">{error}</p>}
    </Sheet>, document.body
  )
}

type Client = { id: string; name: string; writable: boolean; created: number }
type Issued = { client: Client; token: string; write_token: string }

export function OmClients({ url, close }: { url: string; close: () => void }) {
  const [admin, setAdmin] = React.useState("")
  const [list, setList] = React.useState<Client[] | null>(null)
  const [issued, setIssued] = React.useState<Issued | null>(null)
  const [name, setName] = React.useState("")
  const [writable, setWritable] = React.useState(false)
  const [busy, setBusy] = React.useState(false)
  const [error, setError] = React.useState("")

  async function act(action: "list" | "create" | "revoke", client?: Client) {
    if (busy || (client && !window.confirm(`撤销「${client.name}」的访问权限？该客户端的所有令牌将立即失效。`))) return
    setBusy(true)
    setError("")
    const payload = { action, url, admin_token: admin.trim(), name: name.trim(), writable, client_id: client?.id }
    const options = { method: "POST", body: JSON.stringify(payload) }
    try {
      if (action === "create") {
        const result = await api<Issued>("/api/om-cache/clients", options)
        setIssued(result)
        setList(prev => [result.client, ...(prev ?? [])])
        setName("")
        setWritable(false)
      } else if (action === "revoke") {
        await api("/api/om-cache/clients", options)
        setList(prev => prev?.filter(item => item.id !== client?.id) ?? [])
        toast.success("已撤销客户端权限")
      } else {
        const result = await api<{ clients: Client[] }>("/api/om-cache/clients", options)
        setList(result.clients)
      }
    } catch (e: any) {
      setError(e.message)
    } finally {
      setBusy(false)
    }
  }

  return createPortal(
    <Sheet open title="客户端管理" onOpenChange={v => {
      if (!v && !busy && (!issued || window.confirm("新令牌只显示一次，确认已保存并关闭？"))) close()
    }}>
      <div className="break-all text-xs text-muted-foreground">远程服务 <span className="font-mono">{url}</span></div>
      {!list ? (
        <form className="space-y-3" onSubmit={e => { e.preventDefault(); act("list") }}>
          <label className="grid gap-1.5 text-[13px]">管理令牌
            <Input type="password" value={admin} onChange={e => setAdmin(e.target.value)} autoComplete="new-password"
              placeholder="输入服务端管理令牌" disabled={busy} />
          </label>
          <p className="text-xs leading-relaxed text-muted-foreground">
            在可写的 OM 服务端单独设置 YAMM_OM_ADMIN_TOKEN 后可用。管理令牌仅在此面板打开期间使用。
          </p>
          <Button type="submit" disabled={busy || !admin.trim()}><KeyRound /> {busy ? "验证中…" : "验证并查看客户端"}</Button>
        </form>
      ) : issued ? (
        <div className="space-y-3 rounded-lg border border-border p-3 text-[13px]">
          <p className="break-all font-medium">{issued.client.name} 的令牌只显示一次，请立即保存。</p>
          {([["读取令牌", issued.token], ["写入令牌", issued.write_token]] as const).map(([label, value]) => value && (
            <label key={label} className="grid gap-1.5">{label}
              <Input readOnly className="font-mono text-xs" value={value} onFocus={e => e.target.select()} />
            </label>
          ))}
          <Button type="button" onClick={() => setIssued(null)}>已保存令牌</Button>
        </div>
      ) : (
        <>
          <form className="space-y-3" onSubmit={e => { e.preventDefault(); act("create") }}>
            <label className="grid gap-1.5 text-[13px]">客户端名称
              <Input maxLength={60} disabled={busy} value={name} onChange={e => setName(e.target.value)} placeholder="例如 家庭媒体库" />
            </label>
            <div className="flex items-center justify-between gap-2">
              <div className="flex items-center gap-2 text-xs">
                <Switch aria-label="允许写入" checked={writable} disabled={busy} onCheckedChange={setWritable} /> 允许写入
              </div>
              <Button type="submit" disabled={busy || !name.trim()}><Plus /> 签发令牌</Button>
            </div>
          </form>
          <div className="divide-y divide-border border-t border-border">
            {!list.length && <p className="py-4 text-center text-xs text-muted-foreground">暂无独立客户端</p>}
            {list.map(item => (
              <div key={item.id} className="flex items-center justify-between gap-2 py-3">
                <div className="min-w-0 text-[13px]">
                  <p className="break-all font-medium">{item.name}</p>
                  <div className="text-xs text-muted-foreground">{item.writable ? "读写" : "只读"} · {fmtTime(item.created)} · {item.id.slice(0, 8)}</div>
                </div>
                <Button variant="ghost" size="sm" disabled={busy} onClick={() => act("revoke", item)}>
                  <Trash2 /> 撤销
                </Button>
              </div>
            ))}
          </div>
        </>
      )}
      {error && <p role="alert" className="text-xs text-destructive">{error}</p>}
    </Sheet>, document.body
  )
}
