import * as React from "react"
import { cn } from "@/lib/utils"

interface SwitchProps {
  checked: boolean
  onCheckedChange: (checked: boolean) => void
  disabled?: boolean
  className?: string
  "aria-label"?: string
}

export function Switch({ checked, onCheckedChange, disabled, className, ...props }: SwitchProps) {
  return (
    <button
      type="button"
      role="switch"
      aria-checked={checked}
      disabled={disabled}
      onClick={() => onCheckedChange(!checked)}
      className={cn(
        "relative inline-flex h-5 w-9 shrink-0 cursor-pointer items-center rounded-full border border-border transition-colors duration-150 disabled:cursor-not-allowed disabled:opacity-50",
        checked
          ? "bg-emerald-500 border-emerald-400/80 shadow-[0_0_12px_rgba(16,185,129,0.35)]"
          : "bg-input",
        className
      )}
      {...props}
    >
      <span
        style={{ transitionTimingFunction: "var(--ease-spring)" }}
        className={cn(
          "pointer-events-none block size-3.5 rounded-full bg-background shadow-xs transition-transform duration-200",
          checked ? "translate-x-[17px]" : "translate-x-[2px]"
        )}
      />
    </button>
  )
}
