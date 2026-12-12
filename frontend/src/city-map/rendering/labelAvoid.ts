export type LabelRect = { x: number; y: number; width: number; height: number }
export type PillSpot = { left: number; top: number }
const PIN = 16, HEIGHT = 20
const hit = (a: LabelRect, b: LabelRect) => a.x < b.x + b.width + 2 && a.x + a.width + 2 > b.x && a.y < b.y + b.height + 2 && a.y + a.height + 2 > b.y

export type BadgeSpot = { dx: number; dy: number }
export type BadgeInput = { id: string; x: number; y: number; width: number; height: number; spots: readonly BadgeSpot[]
  /** true: when no spot is free the badge is dropped (null = folded into its gNB badge) instead of overlapping something. */
  collapsible?: boolean }

const DIRECTIONS = [-45, -135, 0, 180, -90, 90, 45, 135, -20, -160, 20, 160].map(d => d * Math.PI / 180)
/** Candidate offsets ringed around the anchor, nearest first. `gap` is the distance from the anchor to the nearest point of the badge
 *  box, so every spot stays within `maxGap` of its node (the badge is always adjacent to the node it belongs to). */
export function nearSpots(width: number, height: number, minGap: number, maxGap: number, step = 6): BadgeSpot[] {
  const out: BadgeSpot[] = []
  for (let gap = minGap; gap <= maxGap; gap += step) for (const a of DIRECTIONS) {
    // The box corner (or edge midpoint on the axes) nearest the anchor sits exactly `gap` away along the direction.
    const ux = Math.cos(a), uy = Math.sin(a), sx = Math.abs(ux) < .2 ? 0 : Math.sign(ux), sy = Math.abs(uy) < .2 ? 0 : Math.sign(uy)
    out.push({ dx: Math.round(ux * gap + sx * width / 2 - width / 2), dy: Math.round(uy * gap + sy * height / 2 - height / 2) })
  }
  return out
}

/** Place the twin's number badges (rate / UE count) beside their node. Each badge tries its candidate offsets in order; the first that
 *  touches no obstacle (node name pills, node icons) or earlier badge wins. When none is free, a collapsible badge is dropped (null,
 *  its number lives in the gNB total) and any other badge takes the least-overlap spot, so a gNB / site number is never lost. */
export function placeBadges(badges: ReadonlyArray<BadgeInput>, obstacles: readonly LabelRect[]): Map<string, BadgeSpot | null> {
  const taken = [...obstacles], placed = new Map<string, BadgeSpot | null>()
  const overlap = (a: LabelRect, b: LabelRect) => Math.max(0, Math.min(a.x + a.width, b.x + b.width) - Math.max(a.x, b.x)) * Math.max(0, Math.min(a.y + a.height, b.y + b.height) - Math.max(a.y, b.y))
  for (const b of badges) {
    const rectOf = (s: BadgeSpot): LabelRect => ({ x: b.x + s.dx, y: b.y + s.dy, width: b.width, height: b.height })
    let best = b.spots[0], bestCost = Infinity
    for (const s of b.spots) {
      const r = rectOf(s)
      const cost = taken.reduce((sum, o) => sum + (hit(r, o) ? 1 + overlap(r, o) : 0), 0)
      if (cost < bestCost) { best = s; bestCost = cost }
      if (cost === 0) break
    }
    if (b.collapsible && bestCost > 0) { placed.set(b.id, null); continue }
    placed.set(b.id, best)
    taken.push(rectOf(best))
  }
  return placed
}

/** Try the four sides then nearby offsets within the viewport. If none fit, keep the dot and its tooltip. */
export function placePills(pins: ReadonlyArray<{ id: string; x: number; y: number; width: number }>, obstacles: readonly LabelRect[], width = Infinity, height = Infinity) {
  const taken: LabelRect[] = [...obstacles, ...pins.map(p => ({ x: p.x - 8, y: p.y - 8, width: PIN, height: PIN }))]
  const spots = new Map<string, PillSpot | null>()
  for (const pin of pins) {
    const candidates: PillSpot[] = [{ left: 17, top: -3 }, { left: -pin.width - 1, top: -3 }, { left: 8 - pin.width / 2, top: -27 }, { left: 8 - pin.width / 2, top: 14 }]
    const rectOf = (s: PillSpot): LabelRect => ({ x: pin.x - 8 + s.left, y: pin.y - 8 + s.top, width: pin.width, height: HEIGHT })
    // The pin's own dot is not an obstacle for its own label.
    const own = taken.findIndex(r => r.x === pin.x - 8 && r.y === pin.y - 8 && r.width === PIN)
    const others = taken.filter((_, i) => i !== own)
    const clear = (s: PillSpot) => {
      const r = rectOf(s)
      return r.x >= 0 && r.y >= 0 && r.x+r.width <= width && r.y+r.height <= height && !others.some(o => hit(r, o))
    }
    const spot = candidates.find(clear) ?? nearSpots(pin.width, HEIGHT, 10, 34, 4)
      .map(({dx,dy}) => ({left:dx+8, top:dy+8})).find(clear)
    spots.set(pin.id, spot ?? null)
    if (spot) { others.push(rectOf(spot)); taken.length = 0; taken.push(...others, { x: pin.x - 8, y: pin.y - 8, width: PIN, height: PIN }) }
  }
  return spots
}
