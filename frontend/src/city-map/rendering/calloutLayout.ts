import { DataCenter, Gnb, type CityObject, type Point } from '../domain/model'
import type { IsometricProjection } from './projection'

type Rect = Point & { width: number; height: number }
export type Pin = { anchor: Point; label: Rect | null }

export function layoutCallouts(nodes: readonly CityObject[], camera: IsometricProjection,
  ctx: CanvasRenderingContext2D, width: number, height: number, labels: boolean) {
  const occupied: Rect[] = [], pins = new Map<string, Pin>()
  const fits = (r: Rect) => r.x >= 2 && r.y >= 2 && r.x+r.width <= width-2 && r.y+r.height <= height-2 &&
    !occupied.some(b => r.x < b.x+b.width+2 && r.x+r.width+2 > b.x && r.y < b.y+b.height+2 && r.y+r.height+2 > b.y)
  const priority = (node: CityObject) => node instanceof DataCenter && node.tier==='central' ? 0 : node instanceof Gnb ? 1 : node.layer==='ue' ? 3 : 2
  const ordered = nodes.filter(n => n.space==='city' && n.layer!=='landscape').sort((a,b)=>priority(a)-priority(b))
  for (const node of ordered) {
    const p = camera.project(node.position, node.size.height)
    const anchor = { x:p.x, y:p.y - (node.layer==='ue' ? 0 : 5) }
    pins.set(node.id, {anchor, label:null})
    occupied.push({x:anchor.x-5,y:anchor.y-5,width:10,height:10})
  }
  ctx.font = '600 11px system-ui, sans-serif'
  for (const node of labels ? ordered : []) {
    const pin = pins.get(node.id)!, { x, y } = pin.anchor
    const w = Math.min(160, Math.ceil(ctx.measureText(node.label).width)+16)
    const candidates = [[9,-10],[-w-9,-10],[-w/2,-30],[-w/2,10],[9,-30],[-w-9,10]]
      .map(([dx,dy]) => ({ x:x+dx,y:y+dy,width:w,height:20 }))
    pin.label = candidates.find(fits) ?? null
    if (pin.label) occupied.push(pin.label)
  }
  return pins
}
