import * as React from "react"
import { Plus, Pause, Play, Sun, Moon, Image as ImageIcon, Sparkles } from "lucide-react"
import { cn } from "@/lib/utils"
import {
  TIMELINE_NODES,
  NODE_BY_ID,
  getNodeStatus,
  type PageId,
} from "@/lib/timeline-nodes"

interface SacredTimelineStageProps {
  activePage: PageId | null
  state: any
  dark: boolean
  posterWallActive?: boolean
  posterWallOpen?: boolean
  onTogglePosterWall?: () => void
  onToggleTheme: () => void
  onSelectPage: (page: PageId, origin: { x: number; y: number }) => void
  onOpenManualShare: () => void
}

interface Strand {
  phase: number
  freq1: number
  freq2: number
  ampR: number
  ampY: number
  speed: number
  width: number
  hueType: "gold" | "white" | "cyan" | "violet"
  alpha: number
}

interface Particle {
  angle: number
  speed: number
  strandIdx: number
  radialJitter: number
  yJitter: number
  size: number
  twinklePhase: number
  hueType: "gold" | "white" | "cyan" | "violet"
}

interface Star {
  x: number
  y: number
  size: number
  phase: number
  speed: number
}

interface BubblePos {
  x: number
  y: number
  z: number
  scale: number
  depthNorm: number // 0 (back) -> 1 (front)
  anchorX: number
  anchorY: number
}

// 3D perspective defaults tuned to match the dramatic low-angle tilted Loki Sacred Timeline
const DEFAULT_TILT_X = 0.305 // ~17.5 deg grazing elevation -> cinematic wide 3D tilted ellipse
const MIN_TILT_X = 0.12
const MAX_TILT_X = 1.15
const ROLL_Z = -0.175 // ~-10 deg diagonal sweep (lower-left to upper-right)
const FOV = 1100

/** Shared circular portal radius used by both the top-down Sacred Timeline ring and FloatingWorkspace */
export function getPortalRadius(w: number, h: number): number {
  return Math.max(230, Math.min(w, h) * 0.46)
}

function project3D(
  x: number,
  y: number,
  z: number,
  cx: number,
  cy: number,
  cosX: number,
  sinX: number,
  cosZ: number,
  sinZ: number
): { sx: number; sy: number; pz: number; scale: number } {
  // Pitch around X axis (controlled by vertical drag or top-down portal morph)
  const y1 = y * cosX - z * sinX
  const z1 = y * sinX + z * cosX
  // Roll around Z axis (morphs smoothly to 0 in top-down portal view)
  const x2 = x * cosZ - y1 * sinZ
  const y2 = x * sinZ + y1 * cosZ

  const scale = FOV / (FOV + z1)
  return {
    sx: cx + x2 * scale,
    sy: cy + y2 * scale,
    pz: z1,
    scale,
  }
}

function createStrands(): Strand[] {
  const strands: Strand[] = []
  const count = 20
  for (let i = 0; i < count; i++) {
    const t = i / count
    let hueType: Strand["hueType"] = "gold"
    if (i % 5 === 0) hueType = "white"
    else if (i % 5 === 3) hueType = "cyan"
    else if (i === count - 1 || i === count - 2) hueType = "violet"

    strands.push({
      phase: t * Math.PI * 2 * 1.7,
      freq1: 2 + (i % 4),
      freq2: 3 + ((i * 2) % 5),
      ampR: 12 + (i % 5) * 9,
      ampY: 6 + (i % 4) * 5,
      speed: (0.28 + (i % 5) * 0.08) * (i % 2 === 0 ? 1 : -0.7),
      width: hueType === "white" ? 1.8 : hueType === "gold" ? 1.5 : 1.15,
      hueType,
      alpha: hueType === "white" ? 0.62 : hueType === "gold" ? 0.52 : 0.36,
    })
  }
  return strands
}

function createParticles(strandCount: number): Particle[] {
  const list: Particle[] = []
  const count = 340
  for (let i = 0; i < count; i++) {
    const r = (i * 0.61803398875) % 1
    let hueType: Particle["hueType"] = "gold"
    if (i % 6 === 0) hueType = "white"
    else if (i % 9 === 0) hueType = "cyan"
    else if (i % 15 === 0) hueType = "violet"
    list.push({
      angle: (i / count) * Math.PI * 2 + r * 0.4,
      speed: 0.055 + (i % 7) * 0.014,
      strandIdx: i % strandCount,
      radialJitter: (Math.sin(i * 12.9898) * 0.5) * 28,
      yJitter: (Math.cos(i * 78.233) * 0.5) * 16,
      size: 0.9 + (i % 4) * 0.62,
      twinklePhase: i * 0.73,
      hueType,
    })
  }
  return list
}

function createStars(): Star[] {
  const stars: Star[] = []
  for (let i = 0; i < 150; i++) {
    const h1 = Math.abs(Math.sin(i * 127.1 + 311.7) * 43758.5453) % 1
    const h2 = Math.abs(Math.sin(i * 269.5 + 183.3) * 43758.5453) % 1
    stars.push({
      x: h1,
      y: h2,
      size: 0.5 + (i % 3) * 0.55,
      phase: i * 1.17,
      speed: 0.6 + (i % 4) * 0.35,
    })
  }
  return stars
}

function strandColor(hueType: Strand["hueType"], dark: boolean, alpha: number): string {
  if (dark) {
    switch (hueType) {
      case "white":
        return `rgba(255, 249, 235, ${alpha})`
      case "gold":
        return `rgba(255, 196, 102, ${alpha})`
      case "cyan":
        return `rgba(130, 212, 255, ${alpha})`
      case "violet":
        return `rgba(176, 128, 255, ${alpha})`
    }
  } else {
    switch (hueType) {
      case "white":
        return `rgba(255, 255, 255, ${Math.min(1, alpha * 1.25)})`
      case "gold":
        return `rgba(196, 134, 34, ${Math.min(0.88, alpha * 1.1)})`
      case "cyan":
        return `rgba(56, 146, 214, ${Math.min(0.75, alpha * 1.05)})`
      case "violet":
        return `rgba(126, 98, 212, ${Math.min(0.68, alpha)})`
    }
  }
}

export function SacredTimelineStage({
  activePage,
  state,
  dark,
  posterWallActive = false,
  posterWallOpen = false,
  onTogglePosterWall,
  onToggleTheme,
  onSelectPage,
  onOpenManualShare,
}: SacredTimelineStageProps) {
  const canvasRef = React.useRef<HTMLCanvasElement | null>(null)
  const bubbleRefs = React.useRef<(HTMLButtonElement | null)[]>([])

  const [paused, setPaused] = React.useState(false)
  const [branchEnabled, setBranchEnabled] = React.useState(() => {
    try {
      const saved = localStorage.getItem("yamm-cursor-branch-v1")
      return saved ? saved === "1" : true
    } catch {
      return true
    }
  })
  const [hoveredId, setHoveredId] = React.useState<PageId | null>(null)
  const [dragging, setDragging] = React.useState(false)

  // Mutable animation state inside refs for silky 60fps without React re-render overhead
  const ringAngleRef = React.useRef(-0.42)
  const velocityRef = React.useRef(0)
  const tiltXRef = React.useRef(DEFAULT_TILT_X)
  const tiltVelRef = React.useRef(0)
  // Smooth camera morph progress: 0 = 3D tilted home view, 1 = top-down circular portal border
  const portalProgressRef = React.useRef(activePage ? 1 : 0)
  const hoveredRef = React.useRef<PageId | null>(null)
  const pausedRef = React.useRef(false)
  const branchEnabledRef = React.useRef(branchEnabled)
  const activePageRef = React.useRef<PageId | null>(activePage)
  const darkRef = React.useRef(dark)
  const posterWallActiveRef = React.useRef(posterWallActive)
  const dragStateRef = React.useRef<{
    active: boolean
    pointerId: number
    startX: number
    startY: number
    lastX: number
    lastY: number
    moved: number
    lastTime: number
  }>({ active: false, pointerId: -1, startX: 0, startY: 0, lastX: 0, lastY: 0, moved: 0, lastTime: 0 })

  const strandsRef = React.useRef<Strand[]>(createStrands())
  const particlesRef = React.useRef<Particle[]>(createParticles(20))
  const starsRef = React.useRef<Star[]>(createStars())
  const mouseRef = React.useRef<{ active: boolean; x: number; y: number }>({
    active: false,
    x: 0,
    y: 0,
  })
  const branchAnimRef = React.useRef<{
    initialized: boolean
    sourceIdx: number
    growth: number
    rootX: number
    rootY: number
    tipX: number
    tipY: number
  }>({
    initialized: false,
    sourceIdx: -1,
    growth: 0,
    rootX: 0,
    rootY: 0,
    tipX: 0,
    tipY: 0,
  })
  const bubblePosRef = React.useRef<BubblePos[]>(
    TIMELINE_NODES.map(() => ({
      x: 0,
      y: 0,
      z: 0,
      scale: 1,
      depthNorm: 0.5,
      anchorX: 0,
      anchorY: 0,
    }))
  )

  React.useEffect(() => {
    hoveredRef.current = hoveredId
  }, [hoveredId])

  React.useEffect(() => {
    pausedRef.current = paused
  }, [paused])

  React.useEffect(() => {
    branchEnabledRef.current = branchEnabled
    try {
      localStorage.setItem("yamm-cursor-branch-v1", branchEnabled ? "1" : "0")
    } catch {
      // ignore
    }
  }, [branchEnabled])

  React.useEffect(() => {
    activePageRef.current = activePage
  }, [activePage])

  React.useEffect(() => {
    darkRef.current = dark
  }, [dark])

  React.useEffect(() => {
    posterWallActiveRef.current = posterWallActive
  }, [posterWallActive])

  // Related nodes set for hover highlight
  const relatedSet = React.useMemo(() => {
    if (!hoveredId) return null
    const meta = NODE_BY_ID[hoveredId]
    const set = new Set<PageId>([hoveredId, ...meta.upstream, ...meta.downstream, ...meta.related])
    return set
  }, [hoveredId])

  // Main 60fps Canvas + 3D Orbital Bubble loop
  React.useEffect(() => {
    const canvas = canvasRef.current
    if (!canvas) return
    const ctx = canvas.getContext("2d")
    if (!ctx) return

    let rafId = 0
    let lastTs = performance.now()
    let elapsed = 0

    const resize = () => {
      const dpr = Math.min(window.devicePixelRatio || 1, 2)
      const w = window.innerWidth
      const h = window.innerHeight
      canvas.width = Math.round(w * dpr)
      canvas.height = Math.round(h * dpr)
      canvas.style.width = `${w}px`
      canvas.style.height = `${h}px`
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0)
    }
    resize()
    window.addEventListener("resize", resize)

    const onWindowPointerMove = (e: PointerEvent) => {
      mouseRef.current.active = true
      mouseRef.current.x = e.clientX
      mouseRef.current.y = e.clientY
    }
    const onWindowPointerLeave = () => {
      mouseRef.current.active = false
    }
    window.addEventListener("pointermove", onWindowPointerMove, { passive: true })
    window.addEventListener("pointerleave", onWindowPointerLeave)
    window.addEventListener("blur", onWindowPointerLeave)

    const render = (now: number) => {
      const dt = Math.min(0.05, (now - lastTs) / 1000)
      lastTs = now

      const isDark = darkRef.current
      const isPaused = pausedRef.current
      const modalOpen = activePageRef.current !== null
      const isDragging = dragStateRef.current.active
      const isHovering = hoveredRef.current !== null

      // Smooth camera morph between 3D tilted home view (0) and top-down circular portal border (1)
      const targetPortal = modalOpen ? 1 : 0
      const morphRate = modalOpen ? 5.2 : 5.8
      portalProgressRef.current += (targetPortal - portalProgressRef.current) * (1 - Math.exp(-morphRate * dt))
      if (Math.abs(targetPortal - portalProgressRef.current) < 0.0008) {
        portalProgressRef.current = targetPortal
      }
      const pT = portalProgressRef.current
      const easedT = pT * pT * (3 - 2 * pT)

      // Smooth time & orbital rotation (continues rotating in top-down portal mode!)
      const timeScale = 1 - easedT * 0.28
      elapsed += dt * timeScale

      if (!isDragging) {
        // Apply drag inertia decay (horizontal spin + vertical tilt)
        if (Math.abs(velocityRef.current) > 0.0001) {
          ringAngleRef.current += velocityRef.current * dt
          velocityRef.current *= Math.pow(0.06, dt)
        }
        if (Math.abs(tiltVelRef.current) > 0.0001 && !modalOpen) {
          const nextTilt = tiltXRef.current + tiltVelRef.current * dt
          if (nextTilt < MIN_TILT_X || nextTilt > MAX_TILT_X) {
            tiltXRef.current = Math.max(MIN_TILT_X, Math.min(MAX_TILT_X, nextTilt))
            tiltVelRef.current = 0
          } else {
            tiltXRef.current = nextTilt
            tiltVelRef.current *= Math.pow(0.04, dt)
          }
        }
        // Continuous orbital revolution on both home ring and top-down portal border (pauses smoothly when hovering a bubble so clicking never misses)
        if (!isPaused) {
          const homeSpeed = isHovering ? 0 : 0.075
          const portalSpeed = isHovering ? 0 : 0.045
          const baseSpeed = homeSpeed * (1 - easedT) + portalSpeed * easedT
          ringAngleRef.current += baseSpeed * dt
        }
      }

      // Morph pitch -> PI/2 (pure top-down circle) and roll -> 0
      const effectiveTiltX = tiltXRef.current * (1 - easedT) + (Math.PI / 2) * easedT
      const effectiveRollZ = ROLL_Z * (1 - easedT)
      const cosX = Math.cos(effectiveTiltX)
      const sinX = Math.sin(effectiveTiltX)
      const cosZ = Math.cos(effectiveRollZ)
      const sinZ = Math.sin(effectiveRollZ)

      const w = window.innerWidth
      const h = window.innerHeight
      const cx = w * 0.5
      const cy = h * 0.5
      // Dynamically fit both width and height in 3D home view, morph to true circle in portal view
      const homeMaxRxByHeight = (h * 0.38) / Math.max(0.32, Math.abs(Math.sin(tiltXRef.current)))
      const homeRx = Math.min(w * 0.355, homeMaxRxByHeight, 515)
      const homeRz = homeRx * 0.92
      const portalR = getPortalRadius(w, h)
      const ringRx = homeRx * (1 - easedT) + portalR * easedT
      const ringRz = homeRz * (1 - easedT) + portalR * easedT
      const homeOrbitFactor = w < 768 ? 0.96 : 1.02
      const bubbleOrbitFactor = homeOrbitFactor * (1 - easedT) + 1.052 * easedT
      const strandSpread = 1 - easedT * 0.54
      const ySpread = 1 - easedT * 0.84

      // 1. Background Atmosphere (transparent when flat Poster Wall is active so posters shine right behind the Sacred Timeline ring)
      ctx.globalCompositeOperation = "source-over"
      if (posterWallActiveRef.current) {
        ctx.clearRect(0, 0, w, h)
        if (isDark) {
          for (const star of starsRef.current) {
            const tw = 0.18 + 0.42 * (0.5 + 0.5 * Math.sin(elapsed * star.speed + star.phase))
            ctx.fillStyle = `rgba(255, 240, 210, ${tw})`
            ctx.beginPath()
            ctx.arc(star.x * w, star.y * h, star.size, 0, Math.PI * 2)
            ctx.fill()
          }
        }
      } else if (isDark) {
        const bgGrad = ctx.createRadialGradient(cx, cy, 40, cx, cy, Math.max(w, h) * 0.78)
        bgGrad.addColorStop(0, "#090c18")
        bgGrad.addColorStop(0.55, "#050710")
        bgGrad.addColorStop(1, "#020308")
        ctx.fillStyle = bgGrad
        ctx.fillRect(0, 0, w, h)

        // Subtle cosmic violet/indigo nebula clouds (top-left & bottom-right, matching reference)
        const neb1 = ctx.createRadialGradient(w * 0.1, h * 0.12, 10, w * 0.1, h * 0.12, w * 0.34)
        neb1.addColorStop(0, "rgba(116, 58, 213, 0.17)")
        neb1.addColorStop(0.5, "rgba(56, 38, 128, 0.07)")
        neb1.addColorStop(1, "rgba(0, 0, 0, 0)")
        ctx.fillStyle = neb1
        ctx.fillRect(0, 0, w, h)

        const neb2 = ctx.createRadialGradient(w * 0.88, h * 0.88, 10, w * 0.88, h * 0.88, w * 0.42)
        neb2.addColorStop(0, "rgba(98, 66, 232, 0.22)")
        neb2.addColorStop(0.45, "rgba(44, 62, 178, 0.10)")
        neb2.addColorStop(1, "rgba(0, 0, 0, 0)")
        ctx.fillStyle = neb2
        ctx.fillRect(0, 0, w, h)

        // Distant twinkling starfield
        for (const star of starsRef.current) {
          const tw = 0.25 + 0.55 * (0.5 + 0.5 * Math.sin(elapsed * star.speed + star.phase))
          ctx.fillStyle = `rgba(225, 232, 255, ${tw})`
          ctx.beginPath()
          ctx.arc(star.x * w, star.y * h, star.size, 0, Math.PI * 2)
          ctx.fill()
        }
      } else {
        const bgGrad = ctx.createRadialGradient(cx, cy, 40, cx, cy, Math.max(w, h) * 0.8)
        bgGrad.addColorStop(0, "#fdfcff")
        bgGrad.addColorStop(0.5, "#f3f5fb")
        bgGrad.addColorStop(1, "#e7ecf6")
        ctx.fillStyle = bgGrad
        ctx.fillRect(0, 0, w, h)

        // Soft sunlit champagne & lavender pearl mist
        const mist1 = ctx.createRadialGradient(w * 0.2, h * 0.22, 10, w * 0.2, h * 0.22, w * 0.42)
        mist1.addColorStop(0, "rgba(246, 206, 134, 0.18)")
        mist1.addColorStop(1, "rgba(255, 255, 255, 0)")
        ctx.fillStyle = mist1
        ctx.fillRect(0, 0, w, h)

        const mist2 = ctx.createRadialGradient(w * 0.82, h * 0.8, 10, w * 0.82, h * 0.8, w * 0.44)
        mist2.addColorStop(0, "rgba(147, 165, 245, 0.16)")
        mist2.addColorStop(1, "rgba(255, 255, 255, 0)")
        ctx.fillStyle = mist2
        ctx.fillRect(0, 0, w, h)
      }

      // Helper to evaluate a 3D braided strand point
      const evalStrand = (strand: Strand, theta: number) => {
        const t = theta + ringAngleRef.current
        const wave =
          (Math.sin(theta * strand.freq1 + elapsed * strand.speed + strand.phase) * strand.ampR +
            Math.cos(theta * strand.freq2 - elapsed * strand.speed * 0.6) * (strand.ampR * 0.42)) *
          strandSpread
        const rX = ringRx + wave
        const rZ = ringRz + wave * (0.9 + 0.1 * easedT)
        const yOff =
          Math.cos(theta * strand.freq1 + elapsed * strand.speed * 0.9 + strand.phase) *
          strand.ampY *
          ySpread
        return project3D(Math.cos(t) * rX, yOff, Math.sin(t) * rZ, cx, cy, cosX, sinX, cosZ, sinZ)
      }

      // Draw braided strands (pass: "back" for pz >= 0, "front" for pz < 0)
      const drawStrands = (pass: "back" | "front") => {
        ctx.save()
        ctx.globalCompositeOperation = isDark ? "lighter" : "source-over"
        ctx.lineCap = "round"

        const segments = 96
        const step = (Math.PI * 2) / segments
        const fullRingPortal = easedT > 0.65

        // Soft glowing core ribbon under the foreground/background strands
        if (!fullRingPortal || pass === "front") {
          ctx.beginPath()
          let started = false
          for (let s = 0; s <= segments; s++) {
            const theta = s * step
            const t = theta + ringAngleRef.current
            const p = project3D(Math.cos(t) * ringRx, 0, Math.sin(t) * ringRz, cx, cy, cosX, sinX, cosZ, sinZ)
            const inPass = fullRingPortal ? true : pass === "back" ? p.pz >= 0 : p.pz < 0
            if (inPass) {
              if (!started) {
                ctx.moveTo(p.sx, p.sy)
                started = true
              } else {
                ctx.lineTo(p.sx, p.sy)
              }
            } else {
              started = false
            }
          }
          ctx.strokeStyle = isDark
            ? pass === "front"
              ? "rgba(255, 194, 96, 0.24)"
              : "rgba(186, 165, 255, 0.08)"
            : pass === "front"
              ? "rgba(206, 152, 56, 0.22)"
              : "rgba(148, 163, 210, 0.12)"
          ctx.lineWidth = pass === "front" ? 26 - easedT * 6 : 14
          ctx.filter = "blur(10px)"
          ctx.stroke()
          ctx.filter = "none"
        }

        for (const strand of strandsRef.current) {
          if (fullRingPortal && pass === "back") continue
          ctx.beginPath()
          let penDown = false
          for (let s = 0; s <= segments; s++) {
            const theta = s * step
            const p = evalStrand(strand, theta)
            const inPass = fullRingPortal ? true : pass === "back" ? p.pz >= -12 : p.pz <= 12
            if (inPass) {
              if (!penDown) {
                ctx.moveTo(p.sx, p.sy)
                penDown = true
              } else {
                ctx.lineTo(p.sx, p.sy)
              }
            } else {
              penDown = false
            }
          }
          const depthBoost = fullRingPortal ? 1.12 : pass === "front" ? 1.18 : 0.48 + easedT * 0.52
          ctx.strokeStyle = strandColor(strand.hueType, isDark, strand.alpha * depthBoost)
          ctx.lineWidth = strand.width * (fullRingPortal ? 1.15 : pass === "front" ? 1.25 : 0.8)
          ctx.stroke()
        }
        ctx.restore()
      }

      // Draw subtle Loki-style organic time branch tendrils sprouting off the ring
      const drawTimeBranches = () => {
        ctx.save()
        ctx.globalCompositeOperation = isDark ? "lighter" : "source-over"
        const branchAngles = [0.4, 1.35, 2.45, 3.6, 4.9, 5.75]
        branchAngles.forEach((baseA, idx) => {
          const t = baseA + ringAngleRef.current
          const dir = idx % 2 === 0 ? 1 : -1
          const root = project3D(Math.cos(t) * ringRx, 0, Math.sin(t) * ringRz, cx, cy, cosX, sinX, cosZ, sinZ)
          const midA = t + 0.12 * dir
          const tipA = t + 0.28 * dir
          const branchReach = 1 - easedT * 0.32
          const mid = project3D(
            Math.cos(midA) * (ringRx * (1 + 0.14 * branchReach)),
            dir * 18 * ySpread,
            Math.sin(midA) * (ringRz * (1 + 0.14 * branchReach)),
            cx,
            cy,
            cosX,
            sinX,
            cosZ,
            sinZ
          )
          const tip = project3D(
            Math.cos(tipA) * (ringRx * (1 + 0.24 * branchReach)),
            dir * 38 * ySpread,
            Math.sin(tipA) * (ringRz * (1 + 0.24 * branchReach)),
            cx,
            cy,
            cosX,
            sinX,
            cosZ,
            sinZ
          )
          const grad = ctx.createLinearGradient(root.sx, root.sy, tip.sx, tip.sy)
          if (idx === 3) {
            // Warm amber prune branch
            grad.addColorStop(0, isDark ? "rgba(255, 178, 72, 0.55)" : "rgba(212, 134, 32, 0.5)")
            grad.addColorStop(1, "rgba(255, 178, 72, 0)")
          } else {
            grad.addColorStop(0, isDark ? "rgba(140, 212, 255, 0.42)" : "rgba(104, 138, 224, 0.36)")
            grad.addColorStop(1, "rgba(140, 212, 255, 0)")
          }
          ctx.beginPath()
          ctx.moveTo(root.sx, root.sy)
          ctx.quadraticCurveTo(mid.sx, mid.sy, tip.sx, tip.sy)
          ctx.strokeStyle = grad
          ctx.lineWidth = 1.25 * root.scale
          ctx.stroke()
        })
        ctx.restore()
      }

      // Draw orbiting luminous particles
      const drawParticles = (pass: "back" | "front") => {
        const fullRingPortal = easedT > 0.65
        if (fullRingPortal && pass === "back") return
        ctx.save()
        ctx.globalCompositeOperation = isDark ? "lighter" : "source-over"
        const strands = strandsRef.current
        for (const pt of particlesRef.current) {
          if (!isPaused && (pass === "back" || fullRingPortal)) {
            pt.angle += pt.speed * dt * timeScale
          }
          const strand = strands[pt.strandIdx]
          const theta = pt.angle
          const t = theta + ringAngleRef.current
          const wave =
            Math.sin(theta * strand.freq1 + elapsed * strand.speed + strand.phase) *
            strand.ampR *
            strandSpread
          const rX = ringRx + wave + pt.radialJitter * strandSpread
          const rZ = ringRz + (wave + pt.radialJitter * strandSpread) * (0.9 + 0.1 * easedT)
          const yOff =
            (Math.cos(theta * strand.freq1 + elapsed * strand.speed * 0.9 + strand.phase) *
              strand.ampY +
              pt.yJitter) *
            ySpread
          const p = project3D(Math.cos(t) * rX, yOff, Math.sin(t) * rZ, cx, cy, cosX, sinX, cosZ, sinZ)
          const inPass = fullRingPortal ? true : pass === "back" ? p.pz >= 0 : p.pz < 0
          if (!inPass) continue

          const depthNorm = fullRingPortal
            ? 0.85
            : Math.max(0.2, Math.min(1, (ringRz - p.pz) / (ringRz * 2)))
          const twinkle = 0.55 + 0.45 * Math.sin(elapsed * 2.8 + pt.twinklePhase)
          const radius = pt.size * p.scale * (0.65 + depthNorm * 0.85)
          const alpha = (0.3 + depthNorm * 0.7) * twinkle

          // Outer halo for larger foreground sparks
          if ((pass === "front" || fullRingPortal) && radius > 1.45) {
            ctx.fillStyle = strandColor(pt.hueType, isDark, alpha * 0.28)
            ctx.beginPath()
            ctx.arc(p.sx, p.sy, radius * 3.1, 0, Math.PI * 2)
            ctx.fill()
          }
          ctx.fillStyle = strandColor(pt.hueType, isDark, alpha)
          ctx.beginPath()
          ctx.arc(p.sx, p.sy, radius, 0, Math.PI * 2)
          ctx.fill()
        }
        ctx.restore()
      }

      // Compute 3D positions for all 10 orbiting bubbles
      const positions = bubblePosRef.current
      const count = TIMELINE_NODES.length
      for (let i = 0; i < count; i++) {
        const baseAngle = (i / count) * Math.PI * 2
        const t = baseAngle + ringAngleRef.current
        // Gentle vertical breathing bob (dampened in top-down portal mode so bubbles hug the circular ring cleanly)
        const bob = Math.sin(elapsed * 1.15 + i * 0.9) * 5.5 * (1 - easedT * 0.85)
        const p = project3D(
          Math.cos(t) * (ringRx * bubbleOrbitFactor),
          bob - 10 * (1 - easedT),
          Math.sin(t) * (ringRz * bubbleOrbitFactor),
          cx,
          cy,
          cosX,
          sinX,
          cosZ,
          sinZ
        )
        const anchor = project3D(Math.cos(t) * ringRx, 0, Math.sin(t) * ringRz, cx, cy, cosX, sinX, cosZ, sinZ)
        const depthNorm = Math.max(0, Math.min(1, (ringRz - p.pz) / (ringRz * 2)))
        positions[i] = {
          x: p.sx,
          y: p.sy,
          z: p.pz,
          scale: 0.78 + depthNorm * 0.28,
          depthNorm,
          anchorX: anchor.sx,
          anchorY: anchor.sy,
        }
      }

      // Render back half of Sacred Timeline
      drawStrands("back")
      drawParticles("back")
      drawTimeBranches()

      // Draw subtle tethers from ring to each bubble + hover upstream/downstream relationship arcs
      ctx.save()
      ctx.globalCompositeOperation = isDark ? "lighter" : "source-over"
      const hovered = hoveredRef.current
      for (let i = 0; i < count; i++) {
        const node = TIMELINE_NODES[i]
        const bp = positions[i]
        const isHi = hovered === node.id
        ctx.beginPath()
        ctx.moveTo(bp.anchorX, bp.anchorY)
        ctx.lineTo(bp.x, bp.y)
        ctx.strokeStyle = isDark
          ? `rgba(255, 214, 140, ${isHi ? 0.7 : 0.18 + bp.depthNorm * 0.16})`
          : `rgba(196, 138, 42, ${isHi ? 0.65 : 0.16 + bp.depthNorm * 0.15})`
        ctx.lineWidth = isHi ? 1.8 : 1
        ctx.stroke()
      }

      if (hovered) {
        const meta = NODE_BY_ID[hovered]
        const fromIdx = TIMELINE_NODES.findIndex((n) => n.id === hovered)
        const fromPos = positions[fromIdx]
        const drawRelArc = (targetId: PageId, kind: "up" | "down" | "rel") => {
          const toIdx = TIMELINE_NODES.findIndex((n) => n.id === targetId)
          if (toIdx < 0) return
          const toPos = positions[toIdx]
          const midX = (fromPos.x + toPos.x) * 0.5 + (cx - (fromPos.x + toPos.x) * 0.5) * 0.25
          const midY = (fromPos.y + toPos.y) * 0.5 + (cy - (fromPos.y + toPos.y) * 0.5) * 0.25
          ctx.beginPath()
          ctx.moveTo(fromPos.x, fromPos.y)
          ctx.quadraticCurveTo(midX, midY, toPos.x, toPos.y)
          ctx.setLineDash(kind === "rel" ? [4, 5] : [])
          ctx.strokeStyle =
            kind === "down"
              ? isDark
                ? "rgba(255, 206, 110, 0.72)"
                : "rgba(202, 134, 24, 0.72)"
              : kind === "up"
                ? isDark
                  ? "rgba(125, 211, 252, 0.68)"
                  : "rgba(38, 132, 204, 0.65)"
                : isDark
                  ? "rgba(182, 148, 255, 0.48)"
                  : "rgba(124, 96, 212, 0.45)"
          ctx.lineWidth = kind === "rel" ? 1.2 : 2
          ctx.stroke()
          ctx.setLineDash([])

          // Traveling directional energy bead along the relationship curve
          const u = (elapsed * 0.55) % 1
          const tBead = kind === "up" ? 1 - u : u
          const inv = 1 - tBead
          const bx = inv * inv * fromPos.x + 2 * inv * tBead * midX + tBead * tBead * toPos.x
          const by = inv * inv * fromPos.y + 2 * inv * tBead * midY + tBead * tBead * toPos.y
          ctx.fillStyle = isDark ? "rgba(255, 246, 218, 0.95)" : "rgba(196, 128, 20, 0.95)"
          ctx.beginPath()
          ctx.arc(bx, by, 3, 0, Math.PI * 2)
          ctx.fill()
        }
        meta.upstream.forEach((id) => drawRelArc(id, "up"))
        meta.downstream.forEach((id) => drawRelArc(id, "down"))
        meta.related.forEach((id) => drawRelArc(id, "rel"))
      }
      ctx.restore()

      // Render front half of Sacred Timeline (sweeping brightly across foreground)
      drawStrands("front")
      drawParticles("front")

      // Magnetic Bubble Time-Branch Effect: nearest magic bubble sprouts a wandering luminous time-branch that drifts through space to reach the cursor
      const mouse = mouseRef.current
      const ba = branchAnimRef.current
      let nearestIdx = -1
      let minD2 = Infinity
      if (mouse.active) {
        for (let i = 0; i < count; i++) {
          const bp = positions[i]
          const dx = bp.x - mouse.x
          const dy = bp.y - mouse.y
          const d2 = dx * dx + dy * dy
          if (d2 < minD2) {
            minD2 = d2
            nearestIdx = i
          }
        }
      }

      const distToBubble = Math.sqrt(minD2)
      const distFromCenter = mouse.active ? Math.hypot(mouse.x - cx, mouse.y - cy) : 0
      const shouldAttract =
        branchEnabledRef.current &&
        mouse.active &&
        !isHovering &&
        nearestIdx >= 0 &&
        distToBubble > 52 &&
        distToBubble < Math.min(w, h) * 0.65 &&
        (!modalOpen || distFromCenter > portalR * 0.90)

      // Compute anchor right on the perimeter of the chosen magic bubble facing the cursor
      const getBubbleEdgeAnchor = (idx: number, tx: number, ty: number) => {
        const bp = positions[idx]
        const dx = tx - bp.x
        const dy = ty - bp.y
        const d = Math.max(1, Math.hypot(dx, dy))
        const bubbleRad = (w < 640 ? 52 : 57) * (bp.scale * (1 - easedT) + 0.62 * easedT)
        return {
          x: bp.x + (dx / d) * bubbleRad,
          y: bp.y + (dy / d) * bubbleRad,
        }
      }

      if (shouldAttract) {
        const anchor = getBubbleEdgeAnchor(nearestIdx, mouse.x, mouse.y)
        // If starting fresh or switching to a closer bubble, sprout cleanly from that bubble's rim!
        if (!ba.initialized || ba.sourceIdx !== nearestIdx) {
          ba.initialized = true
          ba.sourceIdx = nearestIdx
          ba.rootX = anchor.x
          ba.rootY = anchor.y
          ba.tipX = mouse.x
          ba.tipY = mouse.y
          ba.growth = 0
        } else {
          // Track the orbiting bubble's edge smoothly while the branch grows
          ba.rootX = anchor.x
          ba.rootY = anchor.y
          ba.tipX += (mouse.x - ba.tipX) * (1 - Math.exp(-3.0 * dt))
          ba.tipY += (mouse.y - ba.tipY) * (1 - Math.exp(-3.0 * dt))
        }
      }

      if (ba.initialized) {
        const targetGrowth = shouldAttract ? 1 : 0
        const growthRate = shouldAttract ? 1.45 : 3.6
        ba.growth += (targetGrowth - ba.growth) * (1 - Math.exp(-growthRate * dt))
        // Keep root glued to the source bubble even while retracting
        if (!shouldAttract && ba.sourceIdx >= 0 && ba.sourceIdx < count) {
          const anchor = getBubbleEdgeAnchor(ba.sourceIdx, ba.tipX, ba.tipY)
          ba.rootX = anchor.x
          ba.rootY = anchor.y
        }
        if (!shouldAttract && ba.growth < 0.012) {
          ba.growth = 0
          ba.initialized = false
          ba.sourceIdx = -1
        }

        if (ba.growth > 0.015) {
          const g = ba.growth
          const fullVx = ba.tipX - ba.rootX
          const fullVy = ba.tipY - ba.rootY
          const fullLen = Math.max(1, Math.hypot(fullVx, fullVy))
          const nx = -fullVy / fullLen
          const ny = fullVx / fullLen

          // Graceful S-curve spatial wandering ("经过空间游曳") as the branch travels from the bubble to the cursor
          const amp = Math.min(72, Math.max(22, fullLen * 0.28))
          const wave1 = Math.sin(elapsed * 1.35 + ba.sourceIdx * 1.1) * amp
          const wave2 = Math.cos(elapsed * 1.15 + ba.sourceIdx * 0.7) * amp * 0.85
          const c1x = ba.rootX + fullVx * 0.32 + nx * wave1
          const c1y = ba.rootY + fullVy * 0.32 + ny * wave1
          const c2x = ba.rootX + fullVx * 0.68 - nx * wave2
          const c2y = ba.rootY + fullVy * 0.68 - ny * wave2

          const evalBranch = (t: number) => {
            const inv = 1 - t
            return {
              x:
                inv * inv * inv * ba.rootX +
                3 * inv * inv * t * c1x +
                3 * inv * t * t * c2x +
                t * t * t * ba.tipX,
              y:
                inv * inv * inv * ba.rootY +
                3 * inv * inv * t * c1y +
                3 * inv * t * t * c2y +
                t * t * t * ba.tipY,
            }
          }

          ctx.save()
          ctx.globalCompositeOperation = isDark ? "lighter" : "source-over"
          ctx.lineCap = "round"

          // Draw tapered luminous strand strictly from [0 .. g] so it visibly grows OUT from the nearest magic bubble
          const segs = 22
          let prev = evalBranch(0)
          for (let s = 1; s <= segs; s++) {
            const frac = s / segs
            const t = frac * g
            const cur = evalBranch(t)
            const taper = 1 - frac * 0.68
            const alphaFade = (1 - frac * 0.25) * Math.min(1, g * 1.5)

            // Soft golden outer halo
            ctx.beginPath()
            ctx.moveTo(prev.x, prev.y)
            ctx.lineTo(cur.x, cur.y)
            ctx.strokeStyle = isDark
              ? `rgba(255, 200, 102, ${0.22 * alphaFade})`
              : `rgba(206, 148, 42, ${0.18 * alphaFade})`
            ctx.lineWidth = 7.2 * taper
            ctx.stroke()

            // Core strand: radiant gold at bubble root -> starlight white -> celestial sky-blue tip
            ctx.beginPath()
            ctx.moveTo(prev.x, prev.y)
            ctx.lineTo(cur.x, cur.y)
            if (isDark) {
              const rCol = Math.round(255 - frac * 115)
              const gCol = Math.round(206 + frac * 16)
              const bCol = Math.round(108 + frac * 147)
              ctx.strokeStyle = `rgba(${rCol}, ${gCol}, ${bCol}, ${0.9 * alphaFade})`
            } else {
              const rCol = Math.round(198 - frac * 136)
              const gCol = Math.round(138 + frac * 10)
              const bCol = Math.round(32 + frac * 182)
              ctx.strokeStyle = `rgba(${rCol}, ${gCol}, ${bCol}, ${0.82 * alphaFade})`
            }
            ctx.lineWidth = 2.4 * taper
            ctx.stroke()

            prev = cur
          }

          // Luminous sprout flare right on the magic bubble's edge
          ctx.fillStyle = isDark
            ? `rgba(255, 224, 150, ${0.48 * g})`
            : `rgba(208, 150, 42, ${0.38 * g})`
          ctx.beginPath()
          ctx.arc(ba.rootX, ba.rootY, 6 * g, 0, Math.PI * 2)
          ctx.fill()

          // 3 starlight sparks gliding from the magic bubble toward the cursor along the wandering curve
          for (let k = 0; k < 3; k++) {
            const u = ((elapsed * 0.48 + k / 3) % 1) * g
            const sp = evalBranch(u)
            ctx.fillStyle = isDark
              ? `rgba(255, 248, 224, ${(0.92 - (u / Math.max(0.01, g)) * 0.35) * g})`
              : `rgba(204, 142, 32, ${(0.88 - (u / Math.max(0.01, g)) * 0.3) * g})`
            ctx.beginPath()
            ctx.arc(sp.x, sp.y, 2.2 - (u / Math.max(0.01, g)) * 0.65, 0, Math.PI * 2)
            ctx.fill()
          }

          // Glowing leading starlight bead at the growing tip
          const tipPt = evalBranch(g)
          ctx.fillStyle = isDark
            ? `rgba(148, 222, 255, ${0.28 * g})`
            : `rgba(56, 146, 214, ${0.22 * g})`
          ctx.beginPath()
          ctx.arc(tipPt.x, tipPt.y, 6.2 * g, 0, Math.PI * 2)
          ctx.fill()
          ctx.fillStyle = isDark
            ? `rgba(255, 252, 238, ${0.95 * g})`
            : `rgba(208, 148, 38, ${0.92 * g})`
          ctx.beginPath()
          ctx.arc(tipPt.x, tipPt.y, 2.0 * g, 0, Math.PI * 2)
          ctx.fill()
          ctx.restore()
        }
      }

      // Update DOM transforms of the 10 orbiting bubbles directly for zero-lag 60fps
      const currentActive = activePageRef.current
      for (let i = 0; i < count; i++) {
        const el = bubbleRefs.current[i]
        if (!el) continue
        const bp = positions[i]
        const node = TIMELINE_NODES[i]
        const isHov = hovered === node.id
        const isSelected = currentActive === node.id
        const homeScale = isHov ? bp.scale * 1.14 : bp.scale
        const portalScale = isSelected ? 0.80 : isHov ? 0.78 : 0.62
        const scale = homeScale * (1 - easedT) + portalScale * easedT
        el.style.transform = `translate3d(${bp.x}px, ${bp.y}px, 0) translate(-50%, -50%) scale(${scale.toFixed(3)})`
        el.style.zIndex = String(
          isSelected ? 46 : isHov ? 45 : easedT > 0.3 ? 42 : Math.round(10 + bp.depthNorm * 20)
        )
      }

      rafId = requestAnimationFrame(render)
    }

    rafId = requestAnimationFrame(render)
    return () => {
      cancelAnimationFrame(rafId)
      window.removeEventListener("resize", resize)
      window.removeEventListener("pointermove", onWindowPointerMove)
      window.removeEventListener("pointerleave", onWindowPointerLeave)
      window.removeEventListener("blur", onWindowPointerLeave)
    }
  }, [])

  // Pointer 2-axis 3D drag handlers (horizontal = spin ring, vertical = tilt pitch)
  const handlePointerDown = (e: React.PointerEvent<HTMLDivElement>) => {
    if (activePage) return
    // Allow dragging from anywhere except bottom-right micro-controls
    if ((e.target as HTMLElement).closest("[data-timeline-control]")) return
    dragStateRef.current = {
      active: true,
      pointerId: e.pointerId,
      startX: e.clientX,
      startY: e.clientY,
      lastX: e.clientX,
      lastY: e.clientY,
      moved: 0,
      lastTime: performance.now(),
    }
    velocityRef.current = 0
    tiltVelRef.current = 0
    setDragging(true)
  }

  const handlePointerMove = (e: React.PointerEvent<HTMLDivElement>) => {
    const ds = dragStateRef.current
    if (!ds.active || ds.pointerId !== e.pointerId) return
    const now = performance.now()
    const dx = e.clientX - ds.lastX
    const dy = e.clientY - ds.lastY
    const dt = Math.max(0.008, (now - ds.lastTime) / 1000)
    ds.moved += Math.hypot(dx, dy)
    ds.lastX = e.clientX
    ds.lastY = e.clientY
    ds.lastTime = now

    const dAngle = dx * 0.0048
    ringAngleRef.current += dAngle
    velocityRef.current = dAngle / dt

    const dTilt = dy * 0.0038
    tiltXRef.current = Math.max(MIN_TILT_X, Math.min(MAX_TILT_X, tiltXRef.current + dTilt))
    tiltVelRef.current = dTilt / dt
  }

  const handlePointerUp = (e: React.PointerEvent<HTMLDivElement>) => {
    const ds = dragStateRef.current
    if (!ds.active || ds.pointerId !== e.pointerId) return
    ds.active = false
    ds.moved = 0
    setDragging(false)
  }

  const handleWheel = (e: React.WheelEvent<HTMLDivElement>) => {
    if (activePage) return
    const delta = (Math.abs(e.deltaX) > Math.abs(e.deltaY) ? e.deltaX : e.deltaY) * 0.0012
    ringAngleRef.current += delta
  }

  const handleBubbleClick = (e: React.MouseEvent, id: PageId, idx: number) => {
    e.stopPropagation()
    const bp = bubblePosRef.current[idx]
    onSelectPage(id, {
      x: bp ? bp.x : window.innerWidth * 0.5,
      y: bp ? bp.y : window.innerHeight * 0.5,
    })
  }

  return (
    <>
      {/* Full-screen interactive drag plane (only active on 3D home view; sits at z-0 so it never traps bubbles) */}
      <div
        className={cn(
          "fixed inset-0 z-0 overflow-hidden select-none touch-none",
          activePage ? "pointer-events-none" : dragging ? "cursor-grabbing" : "cursor-grab"
        )}
        onPointerDown={handlePointerDown}
        onPointerMove={handlePointerMove}
        onPointerUp={handlePointerUp}
        onPointerCancel={handlePointerUp}
        onWheel={handleWheel}
      />

      {/* 3D Tilted -> Top-Down Circular Portal Sacred Timeline Canvas (stays razor-sharp as living ring border) */}
      <canvas
        ref={canvasRef}
        className="pointer-events-none fixed inset-0 z-10"
      />

      {/* 10 Orbiting Magical Optical-Glass Bubbles — top-level z-40 so they ALWAYS sit above the circular portal and stay clickable */}
      <div className={cn("pointer-events-none fixed inset-0", activePage ? "z-40" : "z-20")}>
        {TIMELINE_NODES.map((node, idx) => {
          const Icon = node.icon
          const status = getNodeStatus(node.id, state)
          const isHovered = hoveredId === node.id
          const isSelected = activePage === node.id
          const isDimmed = Boolean(!activePage && relatedSet && !relatedSet.has(node.id))
          const isRelated = Boolean(!activePage && relatedSet && relatedSet.has(node.id) && !isHovered)
          const isActive = status.tone === "active"
          const isWarn = status.tone === "warn"

          return (
            <button
              key={node.id}
              ref={(el) => {
                bubbleRefs.current[idx] = el
              }}
              type="button"
              onMouseEnter={() => setHoveredId(node.id)}
              onMouseLeave={() => setHoveredId((prev) => (prev === node.id ? null : prev))}
              onPointerDown={(e) => e.stopPropagation()}
              onClick={(e) => handleBubbleClick(e, node.id, idx)}
              className={cn(
                "pointer-events-auto absolute left-0 top-0 flex size-[104px] sm:size-[114px] flex-col items-center justify-center rounded-full text-center cursor-pointer",
                "transition-[opacity,box-shadow,border-color,background-color] duration-300 will-change-transform",
                // Luminous optical-glass bubble shell harmonized with Sacred Timeline palette
                "timeline-bubble",
                node.accent === "cyan" && "timeline-bubble-cyan",
                node.accent === "violet" && "timeline-bubble-violet",
                node.accent === "amber" && "timeline-bubble-amber",
                isActive && "timeline-bubble-active",
                isWarn && "timeline-bubble-warn",
                isHovered && "timeline-bubble-hover",
                isRelated && "timeline-bubble-related",
                isSelected && "timeline-bubble-selected",
                isDimmed && "opacity-35"
              )}
              aria-label={`${node.label} - ${status.text}`}
              aria-current={isSelected ? "page" : undefined}
            >
              {/* Subtle specular glass arc highlight */}
              <span className="pointer-events-none absolute inset-[2px] rounded-full timeline-bubble-rim" />

              <Icon
                className={cn(
                  "relative z-10 size-5 stroke-[1.65] transition-transform duration-300",
                  isActive
                    ? "text-amber-700 dark:text-amber-100"
                    : isWarn
                      ? "text-amber-700 dark:text-amber-200"
                      : node.accent === "cyan"
                        ? "text-sky-700 dark:text-sky-100"
                        : node.accent === "violet"
                          ? "text-violet-700 dark:text-violet-100"
                          : "text-amber-800 dark:text-amber-100",
                  isHovered && "scale-110"
                )}
              />
              <span className="relative z-10 mt-1.5 text-[13px] font-semibold tracking-tight text-slate-800 dark:text-[#fff9ec] drop-shadow-[0_1px_6px_rgba(0,0,0,0.45)] dark:drop-shadow-[0_1px_8px_rgba(0,0,0,0.65)] leading-none">
                {node.label}
              </span>
              <span
                className={cn(
                  "relative z-10 mt-1 max-w-[88px] truncate text-[10.5px] leading-none",
                  isActive
                    ? "text-amber-800 dark:text-amber-100 font-medium"
                    : isWarn
                      ? "text-amber-700 dark:text-amber-200"
                      : "text-slate-600 dark:text-amber-100/80"
                )}
              >
                {status.text}
              </span>
            </button>
          )
        })}
      </div>

      {/* Ultra-Minimal Floating Micro-Controls + Version Pill (Bottom-Right Corner Only) */}
      <div
        data-timeline-control
        className={cn(
          "fixed bottom-6 right-6 z-30 flex items-center gap-2 transition-all duration-300",
          activePage && "opacity-0 pointer-events-none translate-y-2"
        )}
      >
        {state?.version && (
          <div
            title={`YaMM ${state.version}`}
            className={cn(
              "inline-flex items-center gap-1.5 rounded-full px-3 py-2 text-[11px] font-mono tracking-tight backdrop-blur-xl select-text",
              "border border-slate-900/10 bg-white/75 text-slate-600 shadow-[0_8px_30px_rgba(15,23,42,0.08)]",
              "dark:border-white/12 dark:bg-[#0d1222]/75 dark:text-amber-100/80 dark:shadow-[0_10px_34px_rgba(0,0,0,0.48)]"
            )}
          >
            <span className="size-1.5 rounded-full bg-amber-500/85 dark:bg-amber-300/90" />
            <span>YaMM</span>
            <span className="opacity-45">·</span>
            <span className="max-w-[160px] truncate">{state.version}</span>
          </div>
        )}
        <div
          className={cn(
            "flex items-center gap-1 rounded-full p-1.5 backdrop-blur-xl",
            "border border-slate-900/10 bg-white/75 shadow-[0_8px_30px_rgba(15,23,42,0.08)]",
            "dark:border-white/12 dark:bg-[#0d1222]/75 dark:shadow-[0_10px_34px_rgba(0,0,0,0.48)]"
          )}
        >
        <button
          type="button"
          onClick={onOpenManualShare}
          title="手动添加光鸭分享"
          className="grid size-9 place-items-center rounded-full text-slate-700 hover:bg-slate-900/8 dark:text-slate-200 dark:hover:bg-white/10 transition-colors cursor-pointer"
        >
          <Plus className="size-4" />
        </button>
        <button
          type="button"
          onClick={() => setPaused((v) => !v)}
          title={paused ? "恢复时间线公转" : "暂停时间线公转"}
          className={cn(
            "grid size-9 place-items-center rounded-full transition-colors cursor-pointer",
            paused
              ? "bg-amber-500/15 text-amber-600 dark:bg-amber-400/20 dark:text-amber-200"
              : "text-slate-700 hover:bg-slate-900/8 dark:text-slate-200 dark:hover:bg-white/10"
          )}
        >
          {paused ? <Play className="size-4" /> : <Pause className="size-4" />}
        </button>
        <button
          type="button"
          onClick={() => setBranchEnabled((v) => !v)}
          title={branchEnabled ? "关闭鼠标时间分支特效" : "开启鼠标时间分支特效"}
          className={cn(
            "grid size-9 place-items-center rounded-full transition-colors cursor-pointer",
            branchEnabled
              ? "bg-amber-500/18 text-amber-700 dark:bg-amber-400/22 dark:text-amber-200"
              : "text-slate-700 hover:bg-slate-900/8 dark:text-slate-200 dark:hover:bg-white/10"
          )}
        >
          <Sparkles className="size-4" />
        </button>
        {onTogglePosterWall && (
          <button
            type="button"
            onClick={onTogglePosterWall}
            title="海报墙背景设置"
            className={cn(
              "grid size-9 place-items-center rounded-full transition-colors cursor-pointer",
              posterWallOpen
                ? "bg-amber-500/18 text-amber-700 dark:bg-amber-400/22 dark:text-amber-200"
                : "text-slate-700 hover:bg-slate-900/8 dark:text-slate-200 dark:hover:bg-white/10"
            )}
          >
            <ImageIcon className="size-4" />
          </button>
        )}
        <button
          type="button"
          onClick={onToggleTheme}
          title={dark ? "切换到浅色珍珠母贝主题" : "切换到深色神圣时间线主题"}
          className="grid size-9 place-items-center rounded-full text-slate-700 hover:bg-slate-900/8 dark:text-slate-200 dark:hover:bg-white/10 transition-colors cursor-pointer"
        >
          {dark ? <Sun className="size-4" /> : <Moon className="size-4" />}
        </button>
        </div>
      </div>
    </>
  )
}
