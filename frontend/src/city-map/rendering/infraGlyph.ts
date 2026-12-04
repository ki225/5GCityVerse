import { DataCenter, Gnb, type CityObject } from '../domain/model'
import type { IsometricProjection } from './projection'

export type Rect = { x: number; y: number; width: number; height: number }

/** Mast height of a gNB in screen pixels: follows the zoom, but stays readable when zoomed out and never grows past a tower's reach. */
export const gnbPixels = (object: CityObject, scale: number) => Math.max(34, Math.min(84, object.size.height * scale))
/** Cloud width on top of a central site, in screen pixels. */
export const cloudPixels = (object: CityObject, scale: number) => Math.max(34, object.size.width * scale * .95)
/** Extra height above the building body: central carries a cloud, distributed a second slab, edge a dish. */
const BODY = { central: 1, distributed: 1.45, edge: 1.12 } as const

const PAD = 1.3
/** The pixel box an infrastructure symbol occupies (pad, body and roof art): used for label and badge avoidance. null for a UE or other nodes. */
export function iconRect(object: CityObject, projection: IsometricProjection): Rect | null {
  const s = projection.scale, base = projection.project(object.position)
  if (object instanceof Gnb) {
    const h = gnbPixels(object, s)
    return { x: base.x - h * .72, y: base.y - h * 1.18, width: h * 1.44, height: h * 1.18 + h * .24 }
  }
  if (object instanceof DataCenter) {
    const half = (object.size.width + object.size.depth) * PAD * s / 2, body = object.size.height * s * BODY[object.tier]
    const roof = object.tier === 'central' ? cloudPixels(object, s) * .9 + 8 : object.tier === 'edge' ? 10 : 0
    return { x: base.x - half, y: base.y - body - roof - 2, width: half * 2, height: body + roof + half / 2 + 4 }
  }
  return null
}
