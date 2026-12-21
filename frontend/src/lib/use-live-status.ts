import { useCallback, useEffect, useRef, useState } from "react"
import { api } from "./api"

export function useLiveStatus<T>(path: string, intervalMs = 2000) {
  const [status, setStatus] = useState<{ data: T | null; updatedAt: number | null; failed: boolean; settled: number }>({
    settled: -1,
    data: null,
    updatedAt: null,
    failed: false,
  })
  const requestRef = useRef<AbortController | null>(null)
  const [revision, setRevision] = useState(0)

  const refresh = useCallback(() => {
    requestRef.current?.abort()
    setRevision((previous) => previous + 1)
  }, [])

  const updateData = useCallback((update: (data: T) => T) => {
    setStatus((previous) => previous.data === null ? previous : { ...previous, data: update(previous.data) })
    refresh()
  }, [refresh])

  useEffect(() => {
    let active = true
    let timer: number | undefined
    const tick = async () => {
      const request = new AbortController()
      requestRef.current = request
      try {
        const data = await api<T>(path, { signal: request.signal, timeoutMs: 5000 })
        if (active && !request.signal.aborted) setStatus({ data, updatedAt: Date.now(), failed: false, settled: revision })
      } catch {
        if (active && !request.signal.aborted) setStatus((previous) => ({ ...previous, failed: true, settled: revision }))
      } finally {
        if (active && !request.signal.aborted) timer = window.setTimeout(tick, intervalMs)
      }
    }

    void tick()
    return () => {
      active = false
      requestRef.current?.abort()
      if (timer !== undefined) window.clearTimeout(timer)
    }
  }, [path, intervalMs, revision])

  const { settled, ...result } = status
  return { ...result, refreshing: settled !== revision, updateData, refresh }
}
