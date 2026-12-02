export type LabelRect = { x: number; y: number; width: number; height: number }
export type PillSpot = { left: number; top: number }
const PIN = 16, HEIGHT = 20
const hit = (a: LabelRect, b: LabelRect) => a.x < b.x + b.width + 2 && a.x + a.width + 2 > b.x && a.y < b.y + b.height + 2 && a.y + a.height + 2 > b.y

/** Place the DOM labels of draft UEs so they never sit on a gNB/edge label or on each other.
 *  Each pin tries right, left, above, below of its dot (offsets are CSS left/top inside the 16px pin box);
 *  if every spot collides, the label is hidden (null) and only the dot, with its tooltip, remains. Earlier pins win. */
export function placePills(pins: ReadonlyArray<{ id: string; x: number; y: number; width: number }>, obstacles: readonly LabelRect[]) {
  const taken: LabelRect[] = [...obstacles, ...pins.map(p => ({ x: p.x - 8, y: p.y - 8, width: PIN, height: PIN }))]
  const spots = new Map<string, PillSpot | null>()
  for (const pin of pins) {
    const candidates: PillSpot[] = [{ left: 17, top: -3 }, { left: -pin.width - 1, top: -3 }, { left: 8 - pin.width / 2, top: -27 }, { left: 8 - pin.width / 2, top: 14 }]
    const rectOf = (s: PillSpot): LabelRect => ({ x: pin.x - 8 + s.left, y: pin.y - 8 + s.top, width: pin.width, height: HEIGHT })
    // The pin's own dot is not an obstacle for its own label.
    const own = taken.findIndex(r => r.x === pin.x - 8 && r.y === pin.y - 8 && r.width === PIN)
    const others = taken.filter((_, i) => i !== own)
    const spot = candidates.find(s => !others.some(o => hit(rectOf(s), o)))
    spots.set(pin.id, spot ?? null)
    if (spot) { others.push(rectOf(spot)); taken.length = 0; taken.push(...others, { x: pin.x - 8, y: pin.y - 8, width: PIN, height: PIN }) }
  }
  return spots
}
