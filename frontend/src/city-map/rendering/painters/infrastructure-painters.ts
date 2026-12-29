import { DataCenter, Gnb, type CityObject } from '../../domain/model'
import type { IsometricProjection } from '../projection'
import type { ObjectPainter, PaintContext } from '../geometry'

// Dimensions are in the same local coordinates as the artwork below.
export function siteGlyph(node: CityObject, camera: IsometricProjection, nodes: readonly CityObject[]) {
  const foot = camera.project(node.position)
  const radio = node instanceof Gnb
  const hub = node instanceof DataCenter && node.tier === 'central'
  const unit = (radio ? node.size.height : node.size.width) * camera.scale
  // Preserve a readable silhouette when zoomed out and cap size at street level.
  const scale = Math.max(.4, Math.min(1.6, unit / 18 + .12)) * (hub ? 1.16 : 1)
  const half = (radio ? 19 : 22) * scale
  let x = foot.x
  // Keep a nearby mast and a distributed site distinct. Only the drawing
  // moves; the short leader points back to the actual catalog position.
  if (node instanceof DataCenter && node.tier === 'distributed') {
    for (const other of nodes) {
      if (!(other instanceof Gnb)) continue
      const mast = camera.project(other.position)
      const dx = foot.x - mast.x
      if (Math.abs(dx) < 44 * scale && Math.abs(foot.y - mast.y) < 39 * scale) {
        x = mast.x + (dx < 0 ? -1 : 1) * 44 * scale
        break
      }
    }
  }
  const anchor = {x, y:foot.y - (radio ? 30 : 22) * scale}
  const top = foot.y - (radio ? 43 : 33) * scale
  const bottom = foot.y + (radio ? 6 : 10) * scale
  return { foot, x, scale, anchor, box:{x:x-half, y:top, width:half*2, height:bottom-top} }
}

function drawSite(node: CityObject, {ctx, projection, map}: PaintContext) {
  const {foot, x, scale} = siteGlyph(node, projection, map?.objects ?? [])
  ctx.save()
  ctx.translate(x, foot.y)
  ctx.scale(scale, scale)
  ctx.lineJoin = 'round'
  ctx.lineCap = 'round'
  if (x !== foot.x) {
    const dx = (foot.x - x) / scale
    ctx.strokeStyle = '#556f66'
    ctx.lineWidth = 1.5
    ctx.beginPath(); ctx.moveTo(0, 0); ctx.lineTo(dx, 0); ctx.stroke()
    ctx.fillStyle = '#556f66'
    ctx.beginPath(); ctx.arc(dx, 0, 2, 0, Math.PI * 2); ctx.fill()
  }
  if (node instanceof Gnb) drawMast(ctx)
  else drawRack(ctx, (node as DataCenter).tier)
  ctx.restore()
}

export const dataCenterPainter: ObjectPainter = drawSite
export const gnbPainter: ObjectPainter = drawSite

function drawMast(ctx: CanvasRenderingContext2D) {
  const tower = new Path2D('M-10 1L0 -30L10 1M-7 -7L4 -16H-4L7 -7ZM-10 1H10')
  const arcs = new Path2D('M-13 -41A17 17 0 0 0 -13 -19M-8 -37A10.5 10.5 0 0 0 -8 -23M13 -41A17 17 0 0 1 13 -19M8 -37A10.5 10.5 0 0 1 8 -23')
  ctx.fillStyle = '#23484030'
  ctx.beginPath(); ctx.ellipse(0, 2, 14, 4, 0, 0, 2*Math.PI); ctx.fill()
  ctx.strokeStyle = '#fafdf7'
  ctx.lineWidth = 5
  ctx.stroke(tower); ctx.stroke(arcs)
  ctx.lineWidth = 2.35
  ctx.strokeStyle = '#294954'; ctx.stroke(tower)
  ctx.strokeStyle = '#157d72'; ctx.stroke(arcs)
  ctx.fillStyle = '#276956'
  ctx.beginPath(); ctx.arc(0, -30, 5, 0, Math.PI*2); ctx.fill()
}

function drawRack(ctx: CanvasRenderingContext2D, tier: DataCenter['tier']) {
  const shell = new Path2D('M-20 -22L0 -32L20 -22V-2L0 8L-20 -2Z')
  ctx.shadowColor = '#1a403d4d'; ctx.shadowBlur = 5; ctx.shadowOffsetY = 3
  ctx.fillStyle = tier === 'central' ? '#305783' : tier === 'distributed' ? '#2d6474' : '#2c756f'
  ctx.fill(shell)
  ctx.shadowColor = 'transparent'
  ctx.fillStyle = '#102f4266'
  ctx.fill(new Path2D('M0 -12L20 -22V-2L0 8Z'))
  ctx.fillStyle = tier === 'central' ? '#bcd7f7' : tier === 'distributed' ? '#a7d6e4' : '#b6e3d5'
  ctx.fill(new Path2D('M-20 -22L0 -32L20 -22L0 -12Z'))
  ctx.lineWidth = 1.7; ctx.strokeStyle = '#f7fcf9'; ctx.stroke(shell)
  ctx.strokeStyle = '#e2f4f2'
  ctx.stroke(new Path2D('M-20 -22L0 -12L20 -22'))
  for (const y of [-16,-11,-6]) {
    ctx.beginPath(); ctx.moveTo(-15, y); ctx.lineTo(-8, y+3.5); ctx.stroke()
    ctx.fillStyle = '#b1f7ab'
    ctx.beginPath(); ctx.arc(-4,y+5.5,1.15,0,Math.PI*2); ctx.fill()
  }
  ctx.strokeStyle = '#a7d5d4'
  for (const x of [6,10,14]) {
    ctx.beginPath(); ctx.moveTo(x,-7-x/2); ctx.lineTo(x,2-x/2); ctx.stroke()
  }
}
