import type { ScenarioRequest } from '../onpremScenarios'
import type { SpatialDemand } from './spatialDemand'

export type ConnectionMode = 'connect' | 'reconnect' | 'reuse' | 'needs_verification'
export interface PopulationPreview {
  populationRevision: number
  allocationRevision: number
  allocations: Array<{ groupId: string; deviceId: string; citizenId: string; sourceLocation: SpatialDemand['sourceLocation']; connectionMode: ConnectionMode }>
}
const id = (value: unknown): value is string => typeof value === 'string' && /^[A-Za-z0-9_.:-]{1,160}$/.test(value)
export const connectionModeLabel: Record<ConnectionMode, string> = {
  connect: '預計建立連線', reconnect: '預計重新連線', reuse: '預計重用連線', needs_verification: '需驗證連線',
}

/** Validate exact requested membership and return only safe public candidate fields. */
export function parsePopulationPreview(raw: unknown, request: ScenarioRequest): PopulationPreview {
  const value = raw as PopulationPreview
  if (!value || !Number.isSafeInteger(value.populationRevision) || value.populationRevision < 0
    || !Number.isSafeInteger(value.allocationRevision) || value.allocationRevision < 0
    || (request.populationRevision !== undefined && value.populationRevision !== request.populationRevision)
    || (request.allocationRevision !== undefined && value.allocationRevision !== request.allocationRevision)
    || !Array.isArray(value.allocations) || value.allocations.length > 100) throw Error('population_preview_invalid')
  const groups = request.demandGroups ?? []
  const devices = new Set<string>(), citizens = new Set<string>(), counts = new Map<string, number>()
  const allocations = value.allocations.map(row => {
    const group = groups.find(group => group.groupId === row?.groupId)
    const source = row?.sourceLocation, point = source?.position, expected = group?.sourceLocation
    if (!group || !id(row.deviceId) || !id(row.citizenId) || devices.has(row.deviceId) || citizens.has(row.citizenId)
      || !Object.prototype.hasOwnProperty.call(connectionModeLabel, row.connectionMode)
      || !source || source.type !== 'point' || !point || !expected
      || ![point.x, point.y].every(n => typeof n === 'number' && Number.isFinite(n))
      || point.x !== expected.position.x || point.y !== expected.position.y || source.buildingId !== expected.buildingId
      || (group.deviceIds !== undefined && !group.deviceIds.includes(row.deviceId))) throw Error('population_preview_invalid')
    devices.add(row.deviceId); citizens.add(row.citizenId); counts.set(row.groupId, (counts.get(row.groupId) ?? 0) + 1)
    return { groupId: row.groupId, deviceId: row.deviceId, citizenId: row.citizenId, connectionMode: row.connectionMode,
      sourceLocation: { type: 'point' as const, ...(source.buildingId === undefined ? {} : { buildingId: source.buildingId }), position: { x: point.x, y: point.y } } }
  })
  if (!groups.length || groups.some(group => counts.get(group.groupId) !== group.ueCount)) throw Error('population_preview_invalid')
  return { populationRevision: value.populationRevision, allocationRevision: value.allocationRevision, allocations }
}
