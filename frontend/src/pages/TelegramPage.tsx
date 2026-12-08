import * as React from "react"
import { QrCode, LogOut, Save, RotateCcw } from "lucide-react"
import { toast } from "@/components/ui/toaster"
import { api } from "@/lib/api"
import { Card, CardDescription, CardHeader, CardTitle } from "@/components/ui/card"
import { Button } from "@/components/ui/button"
import { Input } from "@/components/ui/input"
import { Badge } from "@/components/ui/badge"

export function TelegramPage({ state, onRefresh }: { state: any; onRefresh: () => Promise<unknown> }) {
  const tg = state?.telegram || {}
  const [apiId, setApiId] = React.useState("")
  const [apiHash, setApiHash] = React.useState("")
  const [password, setPassword] = React.useState("")
  const [proxyUrl, setProxyUrl] = React.useState(tg.proxy?.url || "")

  React.useEffect(() => {
    if (tg.proxy?.url !== undefined) setProxyUrl(tg.proxy.url || "")
  }, [tg.proxy?.url])

  const isOnline = tg.state === "connected" || tg.state === "authorized"

  const saveCredentials = async (e: React.FormEvent) => {
    e.preventDefault()
    try {
      await api("/api/telegram/config", {
        method: "POST",
        body: JSON.stringify({ api_id: Number(apiId), api_hash: apiHash.trim() }),
      })
      toast.success("Telegram 应用凭据已保存")
      onRefresh()
    } catch (err: any) {
      toast.error(err.message)
    }
  }

  const startQr = async () => {
    try {
      await api("/api/telegram/qr", { method: "POST" })
      toast.info("请使用手机 Telegram 扫描二维码")
      onRefresh()
    } catch (err: any) {
      toast.error(err.message)
    }
  }

  const submitPassword = async (e: React.FormEvent) => {
    e.preventDefault()
    try {
      await api("/api/telegram/password", {
        method: "POST",
        body: JSON.stringify({ password }),
      })
      setPassword("")
      toast.success("两步验证已提交")
      onRefresh()
    } catch (err: any) {
      toast.error(err.message)
    }
  }

  const logout = async () => {
    if (!window.confirm("确认退出当前 Telegram 账号吗？")) return
    try {
      await api("/api/telegram/logout", { method: "POST" })
      toast.success("已退出 Telegram 账号")
      onRefresh()
    } catch (err: any) {
      toast.error(err.message)
    }
  }

  const saveProxy = async (url: string) => {
    try {
      await api("/api/telegram/proxy", {
        method: "POST",
        body: JSON.stringify({ url: url.trim() }),
      })
      toast.success(url.trim() ? "代理已保存并立即重连" : "已恢复直连")
      onRefresh()
    } catch (err: any) {
      toast.error(err.message)
    }
  }

  return (
    <div className="flex flex-col gap-5">
      <div>
        <h1 className="text-xl font-semibold tracking-tight">Telegram 连接</h1>
        <p className="text-[13px] text-muted-foreground mt-0.5">
          在手机 Telegram 中打开「设置 → 设备 → 扫描二维码」。应用凭据仅需填写一次。
        </p>
      </div>

      <div className="grid grid-cols-1 lg:grid-cols-2 gap-3.5">
        <Card>
          <CardHeader>
            <div>
              <CardTitle>账号授权</CardTitle>
              <CardDescription>
                {tg.configured ? "已保存 API 凭据" : "请先展开并填写 API ID 与 API Hash"}
              </CardDescription>
            </div>
            <Badge variant={isOnline ? "success" : "outline"} dot>
              {isOnline ? "在线" : tg.state || "未配置"}
            </Badge>
          </CardHeader>

          <details className="rounded-lg border border-border bg-secondary/30 p-3 text-xs">
            <summary className="cursor-pointer font-medium">设置应用凭据（my.telegram.org/apps）</summary>
            <form onSubmit={saveCredentials} className="mt-3 flex flex-col gap-2.5">
              <div className="flex flex-col gap-1">
                <label className="font-medium">API ID</label>
                <Input
                  type="number"
                  min={1}
                  required
                  value={apiId}
                  onChange={(e) => setApiId(e.target.value)}
                  placeholder="例如：12345678"
                />
              </div>
              <div className="flex flex-col gap-1">
                <label className="font-medium">API Hash（32 位十六进制）</label>
                <Input
                  type="password"
                  required
                  value={apiHash}
                  onChange={(e) => setApiHash(e.target.value)}
                  placeholder="32 位 API Hash"
                />
              </div>
              <div className="flex justify-end">
                <Button type="submit" size="sm">
                  <Save /> 保存凭据
                </Button>
              </div>
            </form>
          </details>

          <div className="flex flex-wrap items-center gap-2">
            <Button onClick={startQr}>
              <QrCode /> 生成登录二维码
            </Button>
            <Button variant="outline" onClick={logout}>
              <LogOut /> 退出账号
            </Button>
          </div>

          {tg.qr && (
            <div className="flex flex-col items-center gap-2 rounded-lg border border-border bg-white p-4 w-fit">
              <img src={tg.qr} alt="Telegram 登录二维码" className="size-44" />
              <span className="text-xs text-zinc-600">使用手机 Telegram 扫码</span>
            </div>
          )}

          {tg.state === "password_required" && (
            <form onSubmit={submitPassword} className="flex items-end gap-2 pt-1">
              <div className="flex-1 flex flex-col gap-1">
                <label className="text-xs font-medium">两步验证密码（不保存）</label>
                <Input type="password" required value={password} onChange={(e) => setPassword(e.target.value)} />
              </div>
              <Button type="submit">完成登录</Button>
            </form>
          )}

          {tg.error && <p className="text-xs text-destructive">{tg.error}</p>}
        </Card>

        <Card>
          <CardHeader>
            <div>
              <CardTitle>Telegram 代理（可选）</CardTitle>
              <CardDescription>仅作用于 Telegram 连接，不影响光鸭直连；保存后立即热重连</CardDescription>
            </div>
          </CardHeader>

          <div className="flex flex-col gap-3">
            <div className="flex flex-col gap-1.5">
              <label className="text-xs font-medium">HTTP CONNECT 代理地址</label>
              <Input
                value={proxyUrl}
                onChange={(e) => setProxyUrl(e.target.value)}
                placeholder="http://192.168.1.100:7890（留空保存即直连）"
                className="font-mono"
              />
            </div>
            <div className="flex flex-wrap items-center gap-2">
              <Button onClick={() => saveProxy(proxyUrl)}>
                <Save /> 保存代理并生效
              </Button>
              <Button
                variant="outline"
                onClick={() => {
                  setProxyUrl("")
                  saveProxy("")
                }}
              >
                <RotateCcw /> 恢复直连
              </Button>
            </div>
          </div>
        </Card>
      </div>
    </div>
  )
}
