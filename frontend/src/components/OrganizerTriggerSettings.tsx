import { Input } from "@/components/ui/input"
import { Switch } from "@/components/ui/switch"

export const triggerDefaults = {
  transfer_trigger: true,
  push_trigger: true,
  poll_trigger: false,
  poll_seconds: 30,
  merge_seconds: 15,
  merge_max_seconds: 60,
  full_scan: true,
  minutes: 60,
}

type TriggerForm = {
  [K in keyof typeof triggerDefaults]: (typeof triggerDefaults)[K] extends boolean ? boolean : number | string
} & { guangya_native?: boolean }

const switches = [
  ["transfer_trigger", "YaMM 转存成功触发", "收到成功回执后，核对转存到源目录的资源。"],
  ["push_trigger", "CD2 推送监听", "监听新增和移入的资源，令牌需有推送消息权限。"],
  ["poll_trigger", "入口目录轮询", "首次记录基线，之后只检查源目录第一层的变化。"],
  ["full_scan", "定时全量补扫", "递归检查全部子目录，补上未收到通知的资源。"],
] as const

const intervals = {
  poll_seconds: ["入口轮询间隔（秒）", 10, 3600],
  minutes: ["全量补扫间隔（分钟）", 1, 1440],
  merge_seconds: ["事件合并等待时间（秒）", 0, 600],
  merge_max_seconds: ["最大合并等待时间（秒）", 1, 3600],
} as const

function invalidInterval(form: TriggerForm, key: keyof typeof intervals) {
  const [, min, max] = intervals[key]
  const value = Number(form[key])
  return form[key] === "" || !Number.isInteger(value) || value < min || value > max
}

export function triggerError(form: TriggerForm) {
  for (const key of Object.keys(intervals) as (keyof typeof intervals)[]) {
    const [title, min, max] = intervals[key]
    if (invalidInterval(form, key)) return `${title}需要填写 ${min} 到 ${max} 之间的整数`
  }
  if (Number(form.merge_seconds) > Number(form.merge_max_seconds)) return "最大合并等待时间不能小于事件合并等待时间"
  return ""
}

export function OrganizerTriggerSettings({ form, update }: {
  form: TriggerForm
  update: (patch: Partial<TriggerForm>) => void
}) {
  function interval(key: keyof typeof intervals) {
    const [title, min, max] = intervals[key]
    return (
      <label className="flex flex-col gap-1 text-xs font-medium">
        {title}
        <Input type="number" min={min} max={max} step={1} value={form[key]}
          onChange={e => update({ [key]: e.target.value })} />
      </label>
    )
  }

  const incremental = form.transfer_trigger || (!form.guangya_native && form.push_trigger) || form.poll_trigger
  return (
    <section className="space-y-3 rounded-lg border p-3">
      <h3 className="text-sm font-semibold">整理触发方式</h3>
      {switches.filter(([key]) => !form.guangya_native || key !== "push_trigger").map(([key, label, description]) => (
        <div key={key} className="space-y-2">
          <div className="flex items-start justify-between gap-3">
            <div className="space-y-1">
              <p className="text-xs font-medium">{label}</p>
              <p className="text-xs text-muted-foreground">{description}</p>
            </div>
            <Switch aria-label={label} checked={form[key]} onCheckedChange={value => update({ [key]: value })} />
          </div>
          {key === "poll_trigger" && (form.poll_trigger || invalidInterval(form, "poll_seconds")) && interval("poll_seconds")}
          {key === "full_scan" && (form.full_scan || invalidInterval(form, "minutes")) && interval("minutes")}
        </div>
      ))}
      {(incremental || invalidInterval(form, "merge_seconds") || invalidInterval(form, "merge_max_seconds")
        || Number(form.merge_seconds) > Number(form.merge_max_seconds)) && (
        <div className="space-y-2 border-t pt-3">
          <div className="grid grid-cols-2 gap-2.5">
            {interval("merge_seconds")}
            {interval("merge_max_seconds")}
          </div>
          <p className="text-xs text-muted-foreground">每次变化后重新计时。达到最长等待时间就提交这一批，暂停期间只记录变化。</p>
        </div>
      )}
      {!form.full_scan && <p className="text-xs text-amber-700 dark:text-amber-400">
        {incremental ? "关闭全量补扫后，漏掉的深层目录变更需要手动整理。" : "已关闭自动发现新资源，仍可手动整理和复核待处理项。"}
      </p>}
    </section>
  )
}
