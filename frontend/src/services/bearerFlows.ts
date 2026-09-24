import type { PacketFlow } from '../types'

const PATH_HOP_SUFFIX = /-(?:ran|n3|n6)$/i

function bearerIdentity(flow: PacketFlow): string {
  const pathId = flow.id.replace(PATH_HOP_SUFFIX, '')
  return pathId === flow.id ? flow.id : pathId
}

/**
 * A bearer measurement is repeated on the RAN, N3, and N6 topology edges.
 * Keep one representative edge so an end-to-end rate is not counted once per hop.
 */
export function uniqueBearerFlows(flows: PacketFlow[]): PacketFlow[] {
  const unique = new Map<string, PacketFlow>()
  for (const flow of flows) {
    const key = bearerIdentity(flow)
    const current = unique.get(key)
    if (!current || flow.id.toLowerCase().endsWith('-ran')) unique.set(key, flow)
  }
  return [...unique.values()]
}
