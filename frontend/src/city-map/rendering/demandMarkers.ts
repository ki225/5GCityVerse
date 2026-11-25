import { Building, CityObject, type CityMap, type Point } from '../domain/model'
import type { ObjectPainter, PaintContext } from './painters/painters'
import type { CityDemand } from '../domain/demand'
import { buildingVisualHeight } from './painters/building-painters'

export class DemandMarker extends CityObject {
  constructor(public demand: CityDemand) {
    super('demand-marker', 'network', { id: `demand-marker:${demand.groupId}`, label: demand.label,
      ...demand.sourceLocation.position, width: .3, depth: .3, height: .45 })
  }
}
/** User demand supplies map positions; the fixed identity roster is not a placement. */
export function syncDemandMarkers(map: CityMap, rows: readonly CityDemand[]) {
  map.batch(() => {
    for (const object of map.objects) {
      if (object.kind === 'resident-marker' || object instanceof DemandMarker && !rows.some(row => row.groupId === object.demand.groupId)) map.remove(object.id)
    }
    for (const row of rows) {
      const marker = map.get(`demand-marker:${row.groupId}`)
      if (marker instanceof DemandMarker) {
        marker.demand = row
        marker.setPosition(row.sourceLocation.position.x, row.sourceLocation.position.y)
        map.changed('network')
      } else map.add(new DemandMarker(row))
    }
  })
}
/** Shared screen-space geometry keeps roof anchoring, painting and picking aligned. */
export function demandMarkerLayout(object: CityObject, { ctx, projection, map }: PaintContext) {
  const row = (object as DemandMarker).demand
  const host = row.sourceLocation.buildingId ? map?.get(row.sourceLocation.buildingId) : undefined
  const height = host instanceof Building ? buildingVisualHeight(host) + (host.size.width + host.size.depth) / 4 : .1
  const anchor = projection.project(host instanceof Building ? host.position : object.position, height)
  const text = `${row.temporary ? '◆ ' : ''}${row.ueCount} UE`
  ctx.save(); ctx.font = 'bold 11px system-ui'
  const width = ctx.measureText(text).width + 16
  ctx.restore()
  return { text, x: anchor.x - width / 2, y: anchor.y - 36, width, height: 23, tip: { x: anchor.x, y: anchor.y - 6 } }
}

export function hitDemandMarker(object: CityObject, point: Point, context: PaintContext) {
  const b = demandMarkerLayout(object, context)
  return point.x >= b.x && point.x <= b.x + b.width && point.y >= b.y && point.y <= b.tip.y
}

export const paintDemandMarker: ObjectPainter = (object, context) => {
  const { ctx } = context, row = (object as DemandMarker).demand, b = demandMarkerLayout(object, context)
  ctx.save(); ctx.font = 'bold 11px system-ui'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle'
  ctx.fillStyle = row.temporary ? '#b2693c' : '#426a50'; ctx.beginPath(); ctx.roundRect(b.x, b.y, b.width, b.height, 7); ctx.fill()
  ctx.beginPath(); ctx.moveTo(b.tip.x - 4, b.y + b.height - 1); ctx.lineTo(b.tip.x, b.tip.y); ctx.lineTo(b.tip.x + 4, b.y + b.height - 1); ctx.fill()
  ctx.fillStyle = '#fff'; ctx.fillText(b.text, b.tip.x, b.y + b.height / 2); ctx.restore()
}
