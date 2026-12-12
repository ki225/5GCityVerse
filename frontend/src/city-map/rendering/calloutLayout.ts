import { DataCenter, Gnb, type CityObject, type Point } from '../domain/model'
import { iconRect } from './infraGlyph'
import { nearSpots } from './labelAvoid'
import type { IsometricProjection } from './projection'

type Rect = Point & { width: number; height: number }
/** anchor: where the status lamp sits (the top-right corner of an infrastructure symbol, the UE dot itself for a UE); icon: the symbol's pixel box; label: the name pill. */
export type Pin = { anchor: Point; label: Rect | null; icon?: Rect | null; leader?: Point }

/** Status lamp box of an infrastructure node (DOM lamp, see .city-pin[data-tier]). */
export const LAMP = 22

export function layoutCallouts(nodes: readonly CityObject[], camera: IsometricProjection,
  ctx: CanvasRenderingContext2D, width: number, height: number, labels: boolean, draft: readonly Point[] = []) {
  const occupied: Rect[] = [], pins = new Map<string, Pin>(), ownRects = new Map<string, Rect[]>()
  for (const point of draft) {
    const p = camera.project(point)
    occupied.push({ x:p.x-8, y:p.y-8, width:16, height:16 })
  }
  const canvas = ctx.canvas
  if (labels && canvas?.parentElement) {
    const bounds = canvas.getBoundingClientRect()
    for (const control of canvas.parentElement.querySelectorAll('.map-layers,.map-legend summary')) {
      const r = control.getBoundingClientRect()
      occupied.push({ x:r.left-bounds.left, y:r.top-bounds.top, width:r.width, height:r.height })
    }
  }
  const fits = (r: Rect, obstacles: Rect[]) => r.x >= 2 && r.y >= 2 && r.x+r.width <= width-2 && r.y+r.height <= height-2 &&
    !obstacles.some(b => r.x < b.x+b.width+2 && r.x+r.width+2 > b.x && r.y < b.y+b.height+2 && r.y+r.height+2 > b.y)
  const priority = (node: CityObject) => node instanceof DataCenter && node.tier==='central' ? 0 : node instanceof Gnb ? 1 : node.layer==='ue' ? 3 : 2
  const ordered = nodes.filter(n => n.space==='city' && n.layer!=='landscape').sort((a,b)=>priority(a)-priority(b))
  for (const node of ordered) {
    const icon = iconRect(node, camera)
    if (icon) {
      pins.set(node.id, { anchor: { x: icon.x + icon.width - 4, y: icon.y + 6 }, label: null, icon })
      // The symbol and its lamp are solid obstacles for every name and badge.
      const lamp = { x: icon.x + icon.width - 4 - LAMP/2, y: icon.y + 6 - LAMP/2, width: LAMP, height: LAMP }
      occupied.push(icon, lamp); ownRects.set(node.id, [icon, lamp])
    } else {
      const p = camera.project(node.position, node.size.height)
      pins.set(node.id, { anchor: { x: p.x, y: p.y }, label: null })
      const dot = { x: p.x-8, y: p.y-8, width: 16, height: 16 }
      occupied.push(dot); ownRects.set(node.id, [dot])
    }
  }
  ctx.font = '700 12px system-ui, sans-serif'
  for (const node of labels ? ordered : []) {
    const pin = pins.get(node.id)!, { x, y } = pin.anchor, icon = pin.icon
    const w = Math.min(170, Math.ceil(ctx.measureText(node.label).width)+24)
    // Names go under the symbol first (readable, never on a neighbour), then beside the lamp.
    const candidates: Rect[] = (icon ? [
      { x: icon.x + icon.width/2 - w/2, y: icon.y + icon.height + 1, width: w, height: 22 },
      { x: x + LAMP/2 + 2, y: y - 10, width: w, height: 22 },
      { x: icon.x - w - 2, y: icon.y + icon.height/2 - 10, width: w, height: 22 },
      { x: icon.x + icon.width/2 - w/2, y: icon.y - 30, width: w, height: 22 },
    ] : [[9,-10],[-w-9,-10],[-w/2,-30],[-w/2,10],[9,-30],[-w-9,10]].map(([dx,dy]) => ({ x:x+dx,y:y+dy,width:w,height:22 })))
    // A node's own lamp is not an obstacle for its own name; its symbol is, except for the slot under it.
    const own = ownRects.get(node.id)!, others = occupied.filter(r => !own.includes(r)), mine = icon ? [icon] : []
    const clear = (r: Rect) => !mine.some(m => r.x < m.x+m.width && r.x+r.width > m.x && r.y < m.y+m.height && r.y+r.height > m.y)
    pin.label = candidates.find(r => fits(r, others) && clear(r)) ?? null
    if (pin.label) { occupied.push(pin.label); continue }
    // Draw a leader to the closest open space for a displaced infrastructure name.
    if (!icon || x < 0 || y < 0 || x > width || y > height) continue
    for (const {dx,dy} of nearSpots(w, 22, 14, 110, 4)) {
      const r = { x:Math.max(4, Math.min(x+dx, width-w-4)), y:Math.max(4, Math.min(y+dy, height-26)), width:w, height:22 }
      if (!fits(r, occupied)) continue
      pin.label = r
      pin.leader = { x:Math.max(r.x+10, Math.min(x, r.x+w-10)), y:r.y+11 }
      occupied.push(r)
      break
    }
  }
  return { pins, obstacles:occupied.slice(draft.length) }
}

/** True when a screen point lies within `margin` px of an infrastructure symbol or name pill (UE pins are ignored): a UE dropped there would hide the name. */
export function onInfraPixel(pins: ReadonlyMap<string, Pin>, isUe: (id: string) => boolean, p: Point, margin = 10) {
  for (const [id, pin] of pins) {
    if (isUe(id)) continue
    for (const r of [pin.icon, pin.label]) if (r && p.x >= r.x - margin && p.x <= r.x + r.width + margin && p.y >= r.y - margin && p.y <= r.y + r.height + margin) return true
  }
  return false
}
