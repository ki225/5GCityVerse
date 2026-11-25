import { CityObject, type CityMap, type Point } from '../domain/model'
import type { ObjectPainter } from './painters/painters'

/** A population marker describes residents at a position, never an inferred connection. */
export interface ResidentMapEntry {
  deviceId: string
  position: Point | null
  allocated: boolean
}
export class ResidentMarker extends CityObject {
  constructor(public residents: ResidentMapEntry[], position: Point) {
    super('resident-marker', 'network', {
      id: `resident-marker:${position.x}:${position.y}`, label: `${residents.length} 位市民`,
      ...position, width: .35, depth: .35, height: .1,
    })
  }
}

/** This layer is independent of scenario drafts and survives scenario cancellation. */
export function syncResidentMarkers(map: CityMap, residents: readonly ResidentMapEntry[]) {
  const groups = new Map<string, { position: Point; residents: ResidentMapEntry[] }>()
  for (const resident of residents) {
    const position = resident.position
    if (!position) continue
    const key = `${position.x}:${position.y}`
    const group = groups.get(key) ?? { position, residents: [] }
    group.residents.push(resident); groups.set(key, group)
  }
  map.batch(() => {
    for (const object of map.objects) {
      if (object instanceof ResidentMarker && !groups.has(`${object.position.x}:${object.position.y}`)) map.remove(object.id)
    }
    for (const { position, residents: entries } of groups.values()) {
      const marker = map.get(`resident-marker:${position.x}:${position.y}`)
      if (marker instanceof ResidentMarker) { marker.residents = entries; map.changed('network') }
      else map.add(new ResidentMarker(entries, position))
    }
  })
}

export const paintResidentMarker: ObjectPainter = (object, { ctx, projection }) => {
  const residents = (object as ResidentMarker).residents
  const point = projection.project(object.position, .05)
  const allocated = residents.filter(row => row.allocated).length
  const text = `${residents.length} 市民${allocated ? ` · ${allocated} 使用中` : ''}`
  ctx.save(); ctx.font = '10px system-ui'; ctx.textAlign = 'center'; ctx.textBaseline = 'middle'
  const width = ctx.measureText(text).width + 12
  ctx.fillStyle = '#f6f4e9'; ctx.strokeStyle = '#647b66'; ctx.lineWidth = 1
  ctx.beginPath(); ctx.roundRect(point.x - width / 2, point.y + 3, width, 19, 5); ctx.fill(); ctx.stroke()
  ctx.fillStyle = '#365742'; ctx.fillText(text, point.x, point.y + 12); ctx.restore()
}
