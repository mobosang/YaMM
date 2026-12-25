/** Canvas and DOM positions are both expressed in viewport CSS pixels. */
export function getPortalRadius(w: number, h: number): number {
  return Math.max(230, Math.min(w, h) * 0.46)
}

export function prepareTimelineFrame(
  ctx: CanvasRenderingContext2D,
  width: number,
  height: number,
  pixelRatio: number
): boolean {
  if (width <= 0 || height <= 0 || ctx.isContextLost?.()) return false

  const dpr = Math.min(pixelRatio || 1, 2)
  const pixelsX = Math.round(width * dpr)
  const pixelsY = Math.round(height * dpr)
  // Changing either bitmap dimension resets the context, even for an equal value.
  if (ctx.canvas.width !== pixelsX) ctx.canvas.width = pixelsX
  if (ctx.canvas.height !== pixelsY) ctx.canvas.height = pixelsY

  // Context restoration can reset the transform without a window resize.
  ctx.setTransform(pixelsX / width, 0, 0, pixelsY / height, 0, 0)
  return true
}
