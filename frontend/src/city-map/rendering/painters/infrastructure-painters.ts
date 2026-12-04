import { DataCenter } from '../../domain/model'
import type { Bounds, CityObject } from '../../domain/model'
import { IsometricProjection } from '../projection'
import { facade, line, polygon, prism } from '../geometry'
import type { Material, ObjectPainter, PaintContext } from '../geometry'
import { cloudPixels, gnbPixels } from '../infraGlyph'

const INK = '#0f3d44'
// Darker and more saturated than the street grid so the network reads first; central > distributed > edge also by tone.
const BODY: Record<DataCenter['tier'], Material> = {
  central: ['#3b8f98', '#124a52', '#1c636c'],
  distributed: ['#55a2a8', '#1f6069', '#2f7b84'],
  edge: ['#86c0c2', '#3d808a', '#5a9aa0'],
}
const PAD_COLOR: Record<DataCenter['tier'], string> = { central: '#1c636c', distributed: '#2f7b84', edge: '#5a9aa0' }

/** Server sites: a lit pad, a dark rack building and tier art on the roof (central: cloud; distributed: stacked halls; edge: dish). */
export const dataCenterPainter: ObjectPainter = (object, context) => {
  const site = object as DataCenter, { x, y, width: w, height: d } = object.bounds, h = object.size.height, p = context.projection, ctx = context.ctx
  const pad = { x: x - w * .15, y: y - d * .15, width: w * 1.3, height: d * 1.3 }
  polygon(ctx, [p.project({ x: pad.x + .0, y: pad.y }, .004), p.project({ x: pad.x + pad.width, y: pad.y }, .004), p.project({ x: pad.x + pad.width, y: pad.y + pad.height }, .004), p.project({ x: pad.x, y: pad.y + pad.height }, .004)], '#f6faf3')
  ctx.strokeStyle = PAD_COLOR[site.tier]; ctx.lineWidth = 2; ctx.lineJoin = 'round'; ctx.stroke()
  if (site.tier === 'distributed') {
    hall(context, object.bounds, h * .62, BODY.distributed, 4)
    const upper = { x: x + w * .16, y: y + d * .16, width: w * .68, height: d * .68 }
    hall(context, upper, h * .5, BODY.distributed, 3, h * .62 + .1)
  } else {
    hall(context, object.bounds, h, BODY[site.tier], site.tier === 'central' ? 5 : 3)
  }
  const roof = p.project({ x: x + w / 2, y: y + d / 2 }, site.tier === 'distributed' ? h * 1.12 : h)
  if (site.tier === 'central') paintCloud(context, roof.x, roof.y - cloudPixels(object, p.scale) * .42 - 4, cloudPixels(object, p.scale))
  if (site.tier === 'edge') paintDish(ctx, roof.x, roof.y, Math.max(5, w * p.scale * .16))
}

function hall(context: PaintContext, b: Bounds, height: number, material: Material, bays: number, base = 0) {
  prism(context, b, height, material, base + .1)
  serverFace(context, b, height, bays, base + .1)
  const p = context.projection, ctx = context.ctx, z0 = base + .1, z1 = z0 + height
  const hex = [p.project({ x: b.x, y: b.y + b.height }, z0), p.project({ x: b.x + b.width, y: b.y + b.height }, z0), p.project({ x: b.x + b.width, y: b.y }, z0),
    p.project({ x: b.x + b.width, y: b.y }, z1), p.project({ x: b.x, y: b.y }, z1), p.project({ x: b.x, y: b.y + b.height }, z1)]
  ctx.beginPath(); hex.forEach((pt, i) => i ? ctx.lineTo(pt.x, pt.y) : ctx.moveTo(pt.x, pt.y)); ctx.closePath()
  ctx.strokeStyle = INK; ctx.lineWidth = 1.3; ctx.lineJoin = 'round'; ctx.stroke()
}

function serverFace(context: PaintContext, b: Bounds, height: number, bays: number, base: number) {
  const { projection: p, ctx } = context
  for (let i = 0; i < bays; i++) {
    const left = b.x + b.width * (.07 + i * .88 / bays), right = left + b.width * .6 / bays
    facade(context, { x: left, y: b.y, width: right - left, height: b.height }, height, 4, 1, '#bfe3e3', base)
    for (let row = 0; row < 4; row++) line(context, { x: left, y: b.y + b.height }, { x: right, y: b.y + b.height }, '#d9f0ee', .9, base + height * (.13 + row * .2))
    const led = p.project({ x: right, y: b.y + b.height }, base + height * .82)
    ctx.fillStyle = '#bff0a8'; ctx.beginPath(); ctx.arc(led.x, led.y, 1.1, 0, Math.PI * 2); ctx.fill()
  }
}

function paintDish(ctx: CanvasRenderingContext2D, x: number, y: number, r: number) {
  ctx.strokeStyle = INK; ctx.lineWidth = 1.6; ctx.beginPath(); ctx.moveTo(x, y); ctx.lineTo(x, y - r * 1.2); ctx.stroke()
  ctx.fillStyle = '#eef8f6'; ctx.beginPath(); ctx.ellipse(x, y - r * 1.5, r, r * .7, -.5, 0, Math.PI * 2); ctx.fill(); ctx.stroke()
}

function paintCloud({ ctx }: PaintContext, x: number, y: number, width: number) {
  const w = width, h = width * .45
  ctx.save(); ctx.translate(x - w / 2, y - h / 2)
  ctx.beginPath(); ctx.moveTo(w * .18, h * .88)
  ctx.bezierCurveTo(-w * .02, h * .88, -w * .03, h * .36, w * .2, h * .34)
  ctx.bezierCurveTo(w * .22, -h * .05, w * .57, -h * .12, w * .68, h * .25)
  ctx.bezierCurveTo(w * .94, h * .14, w * 1.06, h * .82, w * .81, h * .88)
  ctx.closePath(); ctx.fillStyle = '#ffffff'; ctx.fill(); ctx.strokeStyle = INK; ctx.lineWidth = 1.8; ctx.stroke()
  ctx.lineWidth = 1.5
  ctx.beginPath(); ctx.moveTo(w * .5, h * .9); ctx.lineTo(w * .5, h * 1.24); ctx.moveTo(w * .29, h * 1.24); ctx.lineTo(w * .71, h * 1.24); ctx.stroke()
  for (const u of [.29, .5, .71]) { ctx.fillStyle = INK; ctx.fillRect(w * u - 1.5, h * 1.24, 3, 3) }
  ctx.restore()
}

/** Base-station tower: pad, lattice mast, three sector panels and radio arcs. Sized in screen pixels (see gnbPixels) so it stays legible. */
export const gnbPainter: ObjectPainter = (object, context) => {
  const { projection: p, ctx } = context, base = p.project(object.position), H = gnbPixels(object, p.scale)
  ctx.save(); ctx.lineJoin = 'round'; ctx.lineCap = 'round'
  ctx.beginPath(); ctx.ellipse(base.x, base.y, H * .5, H * .25, 0, 0, Math.PI * 2)
  ctx.fillStyle = '#f6faf3'; ctx.fill(); ctx.strokeStyle = '#0e7490'; ctx.lineWidth = 2; ctx.stroke()
  const top = { x: base.x, y: base.y - H }
  // Lattice mast: two tapered legs with cross braces.
  ctx.strokeStyle = INK; ctx.lineWidth = Math.max(2, H * .06)
  ctx.beginPath(); ctx.moveTo(base.x - H * .17, base.y); ctx.lineTo(top.x - H * .03, top.y + H * .08); ctx.moveTo(base.x + H * .17, base.y); ctx.lineTo(top.x + H * .03, top.y + H * .08); ctx.stroke()
  ctx.lineWidth = 1.2; ctx.beginPath()
  for (const t of [.2, .42, .64]) { const y = base.y - H * t, half = H * (.17 - .14 * t); ctx.moveTo(base.x - half, y); ctx.lineTo(base.x + half, y + H * .1) ; ctx.moveTo(base.x + half, y); ctx.lineTo(base.x - half, y + H * .1) }
  ctx.stroke()
  // Three sector panels.
  const pw = Math.max(5, H * .15), ph = Math.max(12, H * .34)
  for (const [dx, lift] of [[-1, 0], [0, 3], [1, 0]] as const) {
    const px = top.x + dx * pw * 1.35 - pw / 2, py = top.y - ph * .2 + lift
    ctx.beginPath(); ctx.roundRect(px, py, pw, ph, 2); ctx.fillStyle = '#ffffff'; ctx.fill(); ctx.strokeStyle = INK; ctx.lineWidth = 1.5; ctx.stroke()
    ctx.fillStyle = '#0e7490'; ctx.fillRect(px + pw * .2, py + 3, pw * .6, ph - 6)
  }
  // Radio arcs on both sides of the panels.
  ctx.strokeStyle = '#0e7490'; ctx.lineWidth = 2.2; ctx.beginPath()
  const cy = top.y + ph * .3
  for (const radius of [H * .5, H * .72]) for (const side of [0, Math.PI]) {
    ctx.moveTo(top.x + radius * Math.cos(side - .55), cy + radius * Math.sin(side - .55))
    ctx.arc(top.x, cy, radius, side - .55, side + .55)
  }
  ctx.stroke()
  ctx.restore()
}

export function paintExternalSite(object: CityObject, context: PaintContext, x: number, y: number) {
  const projection = new IsometricProjection(); projection.scale = 22
  projection.origin = { x: x - (object.position.x - object.position.y) * projection.scale, y: y - (object.position.x + object.position.y) * projection.scale * .5 }
  dataCenterPainter(object, { ...context, projection })
}
