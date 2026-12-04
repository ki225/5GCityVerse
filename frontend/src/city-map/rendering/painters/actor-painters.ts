import type { CityObject, Ue } from '../../domain/model'
import type { ObjectPainter, PaintContext } from '../geometry'
import { colors } from '../../../theme/colors'

export const ueColors: Record<Ue['demand'], string> = colors.map.ue
type ActorBatchPainter = (objects: readonly CityObject[], context: PaintContext) => void
const batchPainters = new WeakMap<ObjectPainter, ActorBatchPainter>()
export function getActorBatchPainter(painter: ObjectPainter | undefined) { return painter ? batchPainters.get(painter) : undefined }

function actorSize(object: CityObject, scale: number) {
  const height = Math.round(Math.max(9, Math.min(32, scale * Math.max(object.size.height * 3, object.size.width * 2.6))))
  return { height, width: Math.round(height * .62) }
}

/** Tiny reusable actor sprites keep thousands of recognizable people off the DOM. */
export function createActorPainters(): Map<string, ObjectPainter> {
  const cache = new Map<string, HTMLCanvasElement>()
  const painters = new Map<string, ObjectPainter>()
  for (const demand of Object.keys(ueColors) as Ue['demand'][]) {
    const painter: ObjectPainter = (object, { ctx, projection }) => {
    const point = projection.project(object.position, .015)
    const { width, height } = actorSize(object, projection.scale)
    const key = `${demand}:${width}:${height}`
    let sprite = cache.get(key)
    if (!sprite) {
      sprite = document.createElement('canvas'); sprite.width = (width + 4) * 2; sprite.height = (height + 4) * 2
      const c = sprite.getContext('2d')!; c.scale(2, 2); c.translate(2, 2)
      drawActor(c, demand, width, height)
      if (cache.size >= 64) cache.delete(cache.keys().next().value!)
      cache.set(key, sprite)
    }
    ctx.drawImage(sprite, point.x - width / 2 - 2, point.y - height - 2, width + 4, height + 4)
    }
    painters.set(`ue:${demand}`, painter)
    batchPainters.set(painter, (objects, context) => paintPeopleBatch(objects, context, demand))
  }
  return painters
}

/** Batch consecutive people between occluders. Shape remains a person at high density. */
function paintPeopleBatch(objects: readonly CityObject[], { ctx, projection }: PaintContext, demand: Ue['demand']) {
  const legs = new Path2D(), bodies = new Path2D(), heads = new Path2D(), hair = new Path2D()
  for (const object of objects) {
    const point = projection.project(object.position, .015), { width: w, height: h } = actorSize(object, projection.scale)
    const x = point.x - w / 2, y = point.y - h
    legs.rect(x + w * .24, y + h * .68, w * .18, h * .28); legs.rect(x + w * .58, y + h * .68, w * .18, h * .28)
    bodies.roundRect(x + w * .15, y + h * .3, w * .7, h * .43, 1)
    for (const side of [-1, 1]) {
      const root = x + w * (side === -1 ? .18 : .82), tip = x + w * (side === -1 ? .04 : .96), armY = y + h * .65, thickness = w * .12
      bodies.moveTo(root - thickness, y + h * .4); bodies.lineTo(tip - thickness, armY); bodies.lineTo(tip + thickness, armY); bodies.lineTo(root + thickness, y + h * .43); bodies.closePath()
    }
    heads.moveTo(x + w / 2 + h * .16, y + h * .19); heads.arc(x + w / 2, y + h * .19, h * .16, 0, Math.PI * 2)
    hair.moveTo(x + w / 2 - h * .15, y + h * .1); hair.ellipse(x + w / 2, y + h * .1, h * .155, h * .07, 0, Math.PI, Math.PI * 2)
  }
  ctx.fillStyle = '#355257'; ctx.fill(legs)
  ctx.fillStyle = ueColors[demand]; ctx.fill(bodies)
  ctx.fillStyle = '#e4c8a3'; ctx.fill(heads)
  ctx.fillStyle = '#51635c'; ctx.fill(hair)
}

function drawActor(ctx: CanvasRenderingContext2D, demand: Ue['demand'], width: number, height: number) {
  const body = ueColors[demand]
  ctx.fillStyle = '#475d4833'; ctx.beginPath(); ctx.ellipse(width / 2, height - .5, width * .46, 1.4, 0, 0, Math.PI * 2); ctx.fill()
  ctx.fillStyle = '#355257'; ctx.fillRect(width * .24, height * .68, width * .18, height * .28); ctx.fillRect(width * .58, height * .68, width * .18, height * .28)
  ctx.fillStyle = body; ctx.beginPath(); ctx.roundRect(width * .15, height * .3, width * .7, height * .43, [1.5, 1.5, 1, 1]); ctx.fill()
  ctx.fillStyle = '#e4c8a3'; ctx.beginPath(); ctx.arc(width / 2, height * .19, height * .16, 0, Math.PI * 2); ctx.fill()
  ctx.fillStyle = '#51635c'; ctx.beginPath(); ctx.ellipse(width / 2, height * .1, height * .155, height * .07, -.1, Math.PI, Math.PI * 2); ctx.fill()
  ctx.strokeStyle = body; ctx.lineWidth = Math.max(1, width * .16); ctx.lineCap = 'round'; ctx.beginPath()
  ctx.moveTo(width * .18, height * .4); ctx.lineTo(width * .08, height * .66); ctx.moveTo(width * .82, height * .4); ctx.lineTo(width * .92, height * .66)
  ctx.stroke()
}
