import * as React from "react"
import { CalendarClock, ChevronRight, ClipboardList, Database, FolderInput, FolderOpen, Pause, Play, Plus, RefreshCw, RotateCcw, Settings2, Square, Trash2, Workflow } from "lucide-react"
import { Badge } from "@/components/ui/badge"
import { Button, buttonVariants } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Input } from "@/components/ui/input"
import { Sheet } from "@/components/ui/sheet"
import { toast } from "@/components/ui/toaster"
import { api, fmtTime } from "@/lib/api"
import { nextScan, organizerStrategies, profileActivity, profileStatus, triggerStatus, type OrganizerLive, type OrganizerProfile, type OrganizerStrategy, type ProfileActivity } from "@/lib/organizer"
import { useLiveStatus } from "@/lib/use-live-status"

interface ProfilesOverview {
  profiles: OrganizerProfile[]
  live: OrganizerLive
}

interface RunControls {
  profile: OrganizerProfile
  activity: ProfileActivity
  disabled: boolean
  onChange: () => void
  detail?: boolean
}

export function OrganizerRunButtons({ profile, activity, disabled, onChange, detail }: RunControls) {
  const { running, queued, checkpoint } = activity
  const [pending, setPending] = React.useState(false)
  const busy = React.useRef(false)
  const locked = disabled || pending

  async function submit(action: "run" | "fresh" | "pause" | "stop") {
    if (busy.current || locked) return
    const params = new URLSearchParams({ profile_id: String(profile.id) })
    if (action === "stop") {
      if (!queued) return
      params.set("queued_run_id", String(queued.run_id))
    }
    if (action === "fresh") {
      if (!window.confirm(`放弃「${profile.name}」已保存的断点，从头开始整理？`)) return
      params.set("fresh", "true")
    }
    busy.current = true
    setPending(true)
    try {
      const endpoint = action === "fresh" ? "run" : action
      await api(`/api/organizer/${endpoint}?${params}`, { method: "POST" })
      toast.info(action === "pause" ? "正在暂停并保存断点" : action === "stop" ? "已取消排队" : "已提交整理任务")
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "整理操作未成功")
    } finally {
      busy.current = false
      setPending(false)
      onChange()
    }
  }

  if (running) return (
    <Button variant="outline" disabled={locked || running.state === "stopping"}
      onClick={() => void submit("pause")} title="先核对已提交的移动，再保存断点">
      <Pause /> {running.state === "stopping" ? profileStatus(profile, activity) : "暂停整理"}
    </Button>
  )
  if (queued) return (
    <Button variant="outline" disabled={locked} onClick={() => void submit("stop")}><Square /> 取消排队</Button>
  )
  if (!profile.enabled || profile.mode === "external") return null
  return (
    <>
      <Button disabled={locked} onClick={() => void submit("run")}><Play /> {checkpoint ? "继续整理" : "立即整理"}</Button>
      {detail && checkpoint && (
        <Button variant="outline" disabled={locked} onClick={() => void submit("fresh")}><RotateCcw /> 全新整理</Button>
      )}
    </>
  )
}

interface ProfileCardProps extends RunControls {
  lastProfile: boolean
  onDeleted: (id: number) => void
}

function ProfileCard({ profile, activity, disabled, onChange, lastProfile, onDeleted }: ProfileCardProps) {
  const { running, queuePosition, checkpoint } = activity
  const [deleting, setDeleting] = React.useState(false)
  const deleteBlocked = disabled ? "请等待方案状态刷新"
    : lastProfile ? "至少保留一个整理方案"
    : running ? "请先暂停整理，等待断点保存完成"
    : activity.queued ? "请先取消排队"
    : ""
  const href = `#organizer/${profile.id}`
  const status = profileStatus(profile, activity)
  const failed = !running && !queuePosition && profile.run_state === "failed"
  const summary = running
    ? `${running.phase_label} · 已发现 ${running.scanned} · 已入库 ${running.counts.done}`
    : queuePosition ? `排队第 ${queuePosition} 位`
    : checkpoint ? `已保存断点 · 发现 ${checkpoint.scanned} · 处理 ${checkpoint.processed}`
    : profile.run_message || (profile.mode === "external" ? "由 MoviePilot 执行整理" : profile.enabled ? "尚无整理记录" : "启用后可自动整理")
  const local = profile.mode !== "external"

  async function deleteProfile() {
    if (deleting || deleteBlocked) return
    if (!window.confirm(
      `确认删除整理方案「${profile.name}」 (#${profile.id})？\n\n` +
      "该方案的整理记录、待确认项和断点将一并删除，无法恢复。\n源文件和已归档的媒体文件会保留。"
    )) return
    setDeleting(true)
    try {
      await api(`/api/organizer/profiles/${profile.id}`, { method: "DELETE" })
      onDeleted(profile.id)
      toast.success(`已删除方案「${profile.name}」`)
    } catch (error) {
      toast.error(error instanceof Error ? error.message : "删除方案未成功")
      setDeleting(false)
      onChange()
    }
  }

  return (
    <Card className="group relative min-w-0 gap-4 transition-colors hover:border-primary/50 focus-within:border-primary/60">
      <div className="flex items-center gap-2">
        <h2 className="min-w-0 flex-1 truncate text-base font-semibold tracking-tight">
          <a href={href} className="after:absolute after:inset-0 after:rounded-xl hover:text-primary" title={profile.name}>
            {profile.name}
          </a>
        </h2>
        <Badge dot variant={running ? "success" : failed ? "destructive" : queuePosition || checkpoint ? "warning" : "outline"}>
          {status}
        </Badge>
        <ChevronRight className="size-4 shrink-0 text-muted-foreground group-hover:text-primary" />
      </div>

      <div className="grid grid-cols-[auto_minmax(0,1fr)] items-center gap-x-3 gap-y-2 text-[13px]">
        {local && <>
          <span className="flex items-center gap-1.5 text-xs text-muted-foreground"><Workflow className="size-3.5" />整理策略</span>
          <div className="flex flex-wrap items-center justify-between gap-1">
            {organizerStrategies[profile.organizer_strategy ?? "pipeline"]}
            {profile.guangya_native && " · 光鸭原生"}
            {profile.organizer_strategy === "local_index" && (
              <a className="relative font-medium text-xs text-primary hover:underline" href={`${href}/plan`}>查看计划 →</a>
            )}
          </div>
        </>}
        <span className="flex items-center gap-1.5 text-xs text-muted-foreground"><FolderOpen className="size-3.5" />源目录</span>
        <span className="truncate" title={profile.source}>{profile.source || "未配置"}</span>
        <span className="flex items-center gap-1.5 text-xs text-muted-foreground"><FolderInput className="size-3.5" />归档至</span>
        <span className="truncate" title={profile.archive}>{profile.archive || "未配置"}</span>
      </div>

      <div className="rounded-lg bg-secondary/60 px-3 py-2.5">
        <dl className="grid grid-cols-2 gap-2">
          <div>
            <dt className="text-xs text-muted-foreground">{running ? "本轮开始" : "上次整理"}</dt>
            <dd className="mt-1 text-[13px] font-medium tabular-nums">{fmtTime(profile.last_scan)}</dd>
          </div>
          <div>
            <dt className="flex items-center gap-1 text-xs text-muted-foreground"><CalendarClock className="size-3.5" />下次全量补扫</dt>
            <dd className="mt-1 text-[13px] font-medium tabular-nums">{nextScan(profile, activity)}</dd>
          </div>
        </dl>
        {local && profile.enabled && <p className="mt-2 text-xs leading-relaxed text-muted-foreground">{triggerStatus(profile)}</p>}
        <div className="mt-2 flex items-center justify-between gap-2 border-t border-border/70 pt-2 text-xs">
          <p className={`truncate ${failed ? "text-destructive" : "text-muted-foreground"}`} title={summary}>
            {summary}
          </p>
          {profile.receipt_count > 0 && (
            <a className="relative shrink-0 text-muted-foreground underline decoration-dotted underline-offset-4 hover:text-primary" href={`${href}/review/receipts`}>
              回执待核对 {profile.receipt_count}
            </a>
          )}
        </div>
      </div>

      <div className="mt-auto flex flex-wrap items-center justify-between gap-x-1 gap-y-2">
        <a href={`${href}/review`} className={buttonVariants({ variant: "outline", size: "sm", className: "relative max-sm:px-1.5" })}>
          <ClipboardList /> 待确认
          <span className={profile.pending_count ? "font-semibold text-amber-700 dark:text-amber-400" : "text-muted-foreground"}>{profile.pending_count}</span>
        </a>
        <div className="relative ml-auto flex items-center sm:gap-1">
          <span title={deleteBlocked || "删除方案"}>
            <Button type="button" variant="ghost" size="sm" className="hover:text-destructive max-sm:px-1.5"
              aria-label={`删除方案「${profile.name}」`} disabled={deleting || !!deleteBlocked}
              onClick={() => void deleteProfile()}>
              <Trash2 /> {deleting ? "删除中…" : "删除"}
            </Button>
          </span>
          <a href={`${href}/settings`} className={buttonVariants({ variant: "ghost", size: profile.enabled || !local ? "icon" : "default" })}
            aria-label={`配置${profile.name}`} title="方案配置">
            <Settings2 />{!profile.enabled && local && "方案配置"}
          </a>
          <OrganizerRunButtons profile={profile} activity={activity} disabled={disabled || deleting} onChange={onChange} />
        </div>
      </div>
    </Card>
  )
}

export function OrganizerStrategyPicker({ value, onChange, locked }: {
  value: OrganizerStrategy
  onChange: (strategy: OrganizerStrategy) => void
  locked?: boolean
}) {
  const name = React.useId()
  return (
    <fieldset className="min-w-0" disabled={locked}>
      <legend className="mb-2 text-xs font-medium">整理策略</legend>
      <div className="grid gap-2 sm:grid-cols-2">
        {(["pipeline", "local_index"] as const).map(strategy => {
          const Icon = strategy === "pipeline" ? Workflow : Database
          return (
            <label key={strategy} className={`flex min-w-0 flex-col gap-1.5 rounded-lg border p-3 transition-colors focus-within:ring-2 focus-within:ring-ring ${locked ? "opacity-75" : "cursor-pointer hover:border-primary/60"} ${value === strategy ? "border-primary bg-primary/5" : "border-border"}`}>
              <span className="flex items-center gap-1.5 text-sm font-medium">
                <Icon className="size-4 shrink-0 text-primary" />
                {organizerStrategies[strategy]}
                <input className="ml-auto shrink-0 accent-primary" type="radio" name={name} value={strategy}
                  checked={value === strategy} onChange={() => onChange(strategy)} />
              </span>
              <span className="text-xs leading-relaxed text-muted-foreground">
                {strategy === "pipeline" ? "边扫描边整理，适合日常追剧和零散入库。" : "按目录建索引并聚合同剧。光鸭内置洗版会先选出同一版本槽位的优胜文件，归档后再核对其他版本。"}
              </span>
            </label>
          )
        })}
      </div>
      {locked && <p className="mt-1.5 text-xs text-muted-foreground">请先完成原任务并核对回执，再切换整理策略。</p>}
    </fieldset>
  )
}

function CreateProfile({ profiles, close }: { profiles: OrganizerProfile[]; close: () => void }) {
  const [name, setName] = React.useState("")
  const [source, setSource] = React.useState("")
  const [strategy, setStrategy] = React.useState<OrganizerStrategy>("pipeline")
  const [native, setNative] = React.useState(false)
  const builtin = !source || profiles.find(p => p.id === Number(source))?.mode === "builtin"
  const external = profiles.find(p => p.id === Number(source))?.mode === "external"
  const [saving, setSaving] = React.useState(false)

  async function create(event: React.FormEvent) {
    event.preventDefault()
    if (!name.trim() || saving) return
    setSaving(true)
    try {
      const result = await api<{ id: number }>("/api/organizer/profiles", {
        method: "POST",
        body: JSON.stringify({ name: name.trim(), copy_from: source ? Number(source) : undefined,
          organizer_strategy: external ? "pipeline" : strategy, guangya_native: builtin && native }),
      })
      window.location.hash = `organizer/${result.id}/settings`
    } catch (error) {
      toast.error((error as Error).message)
      setSaving(false)
    }
  }

  return (
    <Sheet open onOpenChange={open => { if (!open && !saving) close() }} title="新建整理方案"
      description="新方案默认停用，确认目录和轮询间隔后再启用。">
      <form onSubmit={create} className="flex flex-col gap-4 text-sm">
        <label className="flex flex-col gap-1.5">方案名称
          <Input autoFocus required maxLength={100} value={name} onChange={event => setName(event.target.value)} />
        </label>
        <label className="flex flex-col gap-1.5">初始配置
          <select className="h-9 rounded-md border border-border bg-background px-2" value={source} onChange={e => {
            setSource(e.target.value)
            setNative(!!profiles.find(p => p.id === Number(e.target.value))?.guangya_native)
            setStrategy(profiles.find(p => p.id === Number(e.target.value))?.organizer_strategy ?? "pipeline")
          }}>
            <option value="">空白方案</option>
            {profiles.map(p => <option key={p.id} value={p.id}>复制「{p.name}」的配置</option>)}
          </select>
        </label>
        {external ? <p className="text-xs text-muted-foreground">外部整理方案由 MoviePilot 调度。</p>
          : <OrganizerStrategyPicker value={strategy} onChange={setStrategy} />}
        {builtin && <label className="flex items-center gap-2 text-xs">
          <input type="checkbox" checked={native} onChange={e => setNative(e.target.checked)} />
          光鸭原生整理（含洗版和回收，核验失败时保留原件）
        </label>}
        <div className="flex justify-end gap-2">
          <Button type="button" variant="outline" disabled={saving} onClick={close}>取消</Button>
          <Button type="submit" disabled={saving || !name.trim()}>{saving ? "正在创建…" : "创建并配置"}</Button>
        </div>
      </form>
    </Sheet>
  )
}

export function OrganizerProfiles() {
  const { data, failed, refresh, updateData } = useLiveStatus<ProfilesOverview>("/api/organizer/profiles", 4000)
  const [creating, setCreating] = React.useState(false)
  const profiles = data?.profiles ?? []
  const total = profiles.reduce((sum, p) => sum + p.pending_count, 0)

  function removeCard(id: number) {
    updateData(current => ({ ...current, profiles: current.profiles.filter(p => p.id !== id) }))
  }

  return (
    <div className="flex flex-col gap-5">
      <header className="flex flex-wrap items-center justify-between gap-3">
        <div>
          <h1 className="text-xl font-semibold tracking-tight">自动整理</h1>
          {data && <p className="mt-0.5 text-[13px] text-muted-foreground">
            {profiles.length} 个方案 · {data.live.running ? 1 : 0} 个整理中 · {data.live.queued.length} 个排队中 · {total} 个待确认
          </p>}
        </div>
        <div className="flex items-center gap-2">
          <Button variant="ghost" onClick={refresh}><RefreshCw /> 刷新</Button>
          <Button disabled={!data} onClick={() => setCreating(true)}><Plus /> 新建方案</Button>
        </div>
      </header>
      {failed && <p role="alert" className="text-sm text-destructive">无法更新方案状态，正在重试。</p>}
      {!data && !failed && <p className="text-sm text-muted-foreground">正在加载整理方案…</p>}
      <div className="grid grid-cols-[repeat(auto-fill,minmax(min(100%,360px),1fr))] gap-4">
        {data && profiles.map(profile => (
          <ProfileCard key={profile.id} profile={profile} activity={profileActivity(data.live, profile.id)}
            disabled={failed} onChange={refresh} lastProfile={profiles.length <= 1} onDeleted={removeCard} />
        ))}
      </div>
      {creating && <CreateProfile profiles={profiles} close={() => setCreating(false)} />}
    </div>
  )
}
