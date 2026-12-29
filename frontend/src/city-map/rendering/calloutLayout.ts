import { DataCenter, Gnb, type CityObject, type Point } from '../domain/model'
import type { IsometricProjection } from './projection'
import { siteGlyph } from './painters/infrastructure-painters'

type Rect = Point & { width: number; height: number }
export type DraftPin = { position: Point; label: string }
export type Pin = { anchor: Point; label: Rect | null; box: Rect }

export function layoutCallouts(nodes: readonly CityObject[], camera: IsometricProjection,
  ctx: CanvasRenderingContext2D, width: number, height: number, labels: boolean, drafts: readonly DraftPin[] = []) {
  const occupied: Rect[] = [], pins = new Map<string, Pin>()
  const fits = (r: Rect) => r.x >= 2 && r.y >= 2 && r.x+r.width <= width-2 && r.y+r.height <= height-2 &&
    !occupied.some(b => r.x < b.x+b.width+3 && r.x+r.width+3 > b.x && r.y < b.y+b.height+3 && r.y+r.height+3 > b.y)
  const priority = (node: CityObject) => node instanceof DataCenter && node.tier==='central' ? 0 : node instanceof Gnb ? 1 : node.layer==='ue' ? 3 : 2
  const ordered = nodes.filter(n => n.space==='city' && n.layer!=='landscape').sort((a,b)=>priority(a)-priority(b))
  for (const node of ordered) {
    const site = node instanceof Gnb || node instanceof DataCenter ? siteGlyph(node,camera,ordered) : null
    const anchor = site?.anchor ?? camera.project(node.position)
    const box = site?.box ?? {x:anchor.x-12,y:anchor.y-31,width:24,height:32}
    pins.set(node.id, {anchor, box, label:null})
    occupied.push(box)
  }
  if (!labels) return pins
  if (height < 360) occupied.push({x:0,y:0,width:212,height:54}, {x:0,y:height-63,width,height:63})
  ctx.font = '600 11px system-ui, sans-serif'
  for (const draft of drafts) {
    const {x,y} = camera.project(draft.position)
    occupied.push({x:x-12,y:y-31,width:24,height:32},
      {x:x+14,y:y-22,width:Math.ceil(ctx.measureText(draft.label).width)+16,height:20})
  }
  for (const node of ordered) {
    const pin = pins.get(node.id)!, {box,anchor} = pin
    const w = Math.min(160, Math.ceil(ctx.measureText(node.label).width)+16)
    const center = anchor.x-w/2, left = box.x-w-6, right = box.x+box.width+6
    const above = box.y-26, below = box.y+box.height+6, mid = anchor.y-10
    const sides = [[right,mid],[left,mid]]
    const candidates = node.layer==='ue' ? [...sides,[center,above],[center,below]] :
      [[center,above],...sides,[center,below],[left,above],[right,above],[left,below],[right,below]]
    pin.label = candidates.map(([x,y]) => ({x,y,width:w,height:20})).find(fits) ?? null
    if (pin.label) occupied.push(pin.label)
  }
  return pins
}
