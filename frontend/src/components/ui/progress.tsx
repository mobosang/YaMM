import { cn } from "@/lib/utils"

export function Progress({ value, className }: { value: number; className?: string }) {
  const clamped = Math.max(0, Math.min(100, value || 0))
  return (
    <div className={cn("h-2 w-full overflow-hidden rounded-full bg-secondary/90", className)}>
      <div
        className="h-full rounded-full bg-gradient-to-r from-emerald-500 via-emerald-400 to-amber-300 transition-[width] duration-300"
        style={{ width: `${clamped}%` }}
      />
    </div>
  )
}
