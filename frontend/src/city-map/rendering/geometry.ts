import type { Bounds, CityMap, CityObject, Point } from '../domain/model'
import { IsometricProjection } from './projection'
import { colors } from '../../theme/colors'

export interface PaintContext { ctx: CanvasRenderingContext2D; projection: IsometricProjection; showLabels?: boolean; map?: CityMap }
export type ObjectPainter = (object: CityObject, context: PaintContext) => void
export type Material = readonly [top: string, left: string, right: string]
export const ivory: Material = [colors.map.ivory.top, colors.map.ivory.left, colors.map.ivory.right]
export function polygon(ctx: CanvasRenderingContext2D, points: readonly Point[], fill: string, stroke?: string) {
  ctx.beginPath(); ctx.moveTo(points[0].x, points[0].y)
  for (let i = 1; i < points.length; i++) ctx.lineTo(points[i].x, points[i].y)
  ctx.closePath(); ctx.fillStyle = fill; ctx.fill()
  if (stroke) { ctx.strokeStyle = stroke; ctx.lineWidth = .6; ctx.stroke() }
}
export function tile(context: PaintContext, x: number, y: number, width: number, depth: number, fill: string, elevation = 0, stroke?: string) {
  const p = context.projection
  polygon(context.ctx, [p.project({ x, y }, elevation), p.project({ x: x + width, y }, elevation), p.project({ x: x + width, y: y + depth }, elevation), p.project({ x, y: y + depth }, elevation)], fill, stroke)
}
export function prism(context: PaintContext, bounds: Bounds, height: number, material: Material = ivory, base = 0) {
  const { x, y, width: w, height: d } = bounds, p = context.projection, ctx = context.ctx
  const a = p.project({ x, y: y + d }, base), b = p.project({ x: x + w, y: y + d }, base), c = p.project({ x: x + w, y }, base)
  const ah = p.project({ x, y: y + d }, height + base), bh = p.project({ x: x + w, y: y + d }, height + base), ch = p.project({ x: x + w, y }, height + base)
  polygon(ctx, [a, b, bh, ah], material[1]); polygon(ctx, [b, c, ch, bh], material[2])
  tile(context, x, y, w, d, material[0], height + base, '#ffffff45')
}
export function box(context: PaintContext, object: CityObject, top: string, left: string, right: string, height = object.size.height) {
  prism(context, object.bounds, height, [top, left, right])
}
export function line(context: PaintContext, a: Point, b: Point, color: string, width = 1, ah = 0, bh = ah) {
  const start = context.projection.project(a, ah), end = context.projection.project(b, bh), ctx = context.ctx
  ctx.strokeStyle = color; ctx.lineWidth = width; ctx.beginPath(); ctx.moveTo(start.x, start.y); ctx.lineTo(end.x, end.y); ctx.stroke()
}
