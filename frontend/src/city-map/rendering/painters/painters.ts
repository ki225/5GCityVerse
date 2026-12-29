import { NetworkFunction } from '../../domain/model'
import { createActorPainters } from './actor-painters'
import { line, prism } from '../geometry'
import type { ObjectPainter } from '../geometry'
import { dataCenterPainter, gnbPainter } from './infrastructure-painters'

export * from '../geometry'
export { ueColors } from './actor-painters'

export function builtinPainters(): Map<string, ObjectPainter> {
  const result = createActorPainters()
  result.set('gnb', gnbPainter)
  result.set('datacenter', dataCenterPainter)
  result.set('nf', (object, context) => {
    const nf = object as NetworkFunction, b = object.bounds
    prism(context, b, Math.max(.22, object.size.height), nf.functionName === 'UPF' ? ['#79a6ab', '#366d7b', '#598e98'] : ['#aebd9b', '#6d8066', '#8d9f7f'])
    for (const h of [.08, .16]) line(context, { x: b.x + b.width * .15, y: b.y + b.height }, { x: b.x + b.width * .85, y: b.y + b.height }, '#d2dfcd', .7, h)
  })
  return result
}
