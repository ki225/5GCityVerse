import type { IsometricProjection } from './projection'
import type { Point } from '../domain/model'

/** Schematic links bend below the node labels. Opposing flows share endpoints. */
export function routeArc(a: Point, b: Point, lane = 0) {
  const dx = b.x - a.x, dy = b.y - a.y
  const distance = Math.hypot(dx, dy)
  if (!Number.isFinite(distance) || distance < 1) return ''
  const bend = Math.min(36, distance * .52) + lane * Math.min(7, distance * .12)
  const side = dx < 0 ? -1 : 1
  const cx = (a.x + b.x) / 2 - side * dy / distance * bend
  const cy = (a.y + b.y) / 2 + side * dx / distance * bend
  return `M${a.x},${a.y} Q${cx},${cy} ${b.x},${b.y}`
}

export function accessRibbon(from: Point, to: Point, camera: IsometricProjection) {
  return routeArc(camera.project(from), camera.project(to))
}
