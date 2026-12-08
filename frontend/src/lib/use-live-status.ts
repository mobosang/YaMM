import { useEffect, useState } from "react"
import { api } from "./api"

export function useLiveStatus<T>(path: string) {
  const [status, setStatus] = useState<{ data: T | null; updatedAt: number | null; failed: boolean }>({
    data: null,
    updatedAt: null,
    failed: false,
  })

  useEffect(() => {
    let active = true
    let timer: number | undefined
    let request: AbortController | undefined

    const tick = async () => {
      request = new AbortController()
      try {
        const data = await api<T>(path, { signal: request.signal, timeoutMs: 5000 })
        if (active) setStatus({ data, updatedAt: Date.now(), failed: false })
      } catch {
        if (active) setStatus((previous) => ({ ...previous, failed: true }))
      } finally {
        if (active) timer = window.setTimeout(tick, 2000)
      }
    }

    void tick()
    return () => {
      active = false
      request?.abort()
      if (timer !== undefined) window.clearTimeout(timer)
    }
  }, [path])

  return status
}
