import { Building, DataCenter, Gnb, type CityObject, type Point } from '../domain/model'
import { districtNames } from '../../i18n/terms'
import { skyline } from '../data/scenery'
import { buildingVisualHeight } from './painters/building-painters'
import type { IsometricProjection } from './projection'

type Rect = Point & { width: number; height: number }
export type Pin = { anchor: Point; label: Rect | null }

// Try nearby ground first, then the gaps between blocks toward the district boundary.
const districtOffsets = Array.from({length:23*23}, (_,i) => [(i%23-11)/2,(Math.floor(i/23)-11)/2])
  .sort(([ax,ay],[bx,by]) => ax*ax+ay*ay-bx*bx-by*by)

export function layoutCallouts(nodes: readonly CityObject[], camera: IsometricProjection, art: IsometricProjection,
  ctx: CanvasRenderingContext2D, width: number, height: number, labels: boolean) {
  const occupied: Rect[] = [], pins = new Map<string, Pin>()
  const buildings = skyline.filter((o): o is Building => o instanceof Building).map(o => {
    const p = art.project(o.position), half = (o.size.width + o.size.depth) * art.scale / 2
    const roof = art.scale * buildingVisualHeight(o)
    return { x: p.x-half, y: p.y-half/2-roof, width: half*2, height: half+roof }
  })
  const fits = (r: Rect, obstacles: Rect[]) => r.x >= 2 && r.y >= 2 && r.x+r.width <= width-2 && r.y+r.height <= height-2 &&
    !obstacles.some(b => r.x < b.x+b.width+2 && r.x+r.width+2 > b.x && r.y < b.y+b.height+2 && r.y+r.height+2 > b.y)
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
    const free = candidates.filter(r=>fits(r,occupied))
    pin.label = free.find(r=>fits(r,buildings)) ?? free[0] ?? null
    if (pin.label) occupied.push(pin.label)
  }
  const districts: {label:string; point:Point; rect:Rect}[] = []
  for (const [i,label] of districtNames.entries()) {
    const cx = i%2 ? 18 : 6, cy = i>=2 ? 18 : 6
    const w = ctx.measureText(label).width+8
    for (const [dx,dy] of districtOffsets) {
      const p = art.project({x:cx+dx,y:cy+dy})
      const rect = {x:p.x-w/2,y:p.y-8,width:w,height:16}
      if (!fits(rect,occupied) || !fits(rect,buildings)) continue
      districts.push({label,point:p,rect}); occupied.push(rect); break
    }
  }
  return {pins,districts}
}
