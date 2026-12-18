import * as React from "react"
import { Film } from "lucide-react"
import { cn } from "@/lib/utils"

const TMDB_PATTERN = /(?:\{tmdb-|\[tmdbid[-=]|tmdb[-=_])(\d{1,9})/i

export function extractTmdbId(...texts: (string | null | undefined)[]): number | null {
  for (const text of texts) {
    if (!text) continue
    const match = TMDB_PATTERN.exec(text)
    if (match) {
      const id = Number(match[1])
      if (Number.isInteger(id) && id > 0) return id
    }
  }
  return null
}

interface MediaPosterProps {
  tmdbId?: number | null
  sha1?: string | null
  text?: string | null
  alt?: string
  className?: string
}

export function MediaPoster({ tmdbId, sha1, text, alt = "", className }: MediaPosterProps) {
  const resolvedTmdb =
    typeof tmdbId === "number" && tmdbId > 0 ? tmdbId : extractTmdbId(text)
  const validSha1 = typeof sha1 === "string" && /^[0-9a-fA-F]{40}$/.test(sha1) ? sha1 : ""

  const src = React.useMemo(() => {
    if (!validSha1 && !resolvedTmdb) return ""
    const params = new URLSearchParams()
    if (validSha1) params.set("sha1", validSha1)
    if (resolvedTmdb) params.set("tmdb_id", String(resolvedTmdb))
    return `/api/om-cache/poster?${params.toString()}`
  }, [validSha1, resolvedTmdb])

  const [failed, setFailed] = React.useState(false)

  React.useEffect(() => {
    setFailed(false)
  }, [src])

  return (
    <div
      className={cn(
        "relative shrink-0 overflow-hidden rounded-md border w-9 h-[52px] grid place-items-center shadow-xs",
        "border-emerald-600/20 bg-gradient-to-br from-emerald-500/10 via-white/80 to-amber-500/10",
        "dark:border-emerald-300/20 dark:from-emerald-950/55 dark:via-[#0d1c19] dark:to-amber-950/35",
        className
      )}
    >
      {src && !failed ? (
        <img
          src={src}
          alt={alt}
          loading="lazy"
          decoding="async"
          onError={() => setFailed(true)}
          className="h-full w-full object-cover"
        />
      ) : (
        <Film className="size-4 text-emerald-700/45 dark:text-emerald-300/45 stroke-[1.6]" />
      )}
    </div>
  )
}
