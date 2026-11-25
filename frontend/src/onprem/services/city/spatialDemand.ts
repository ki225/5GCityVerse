import { SCENARIO_EVENTS, type ScenarioGroup } from '../../../domain/scenarios'
import { pointWithinBounds, type MetreBounds } from './cityCatalog'
export type DemandEvent = ScenarioGroup
export type SpatialDemand = {
  groupId: string; profileId: DemandEvent; ueCount: number; serviceId?: string; deviceIds?: string[]
  sourceLocation: { type: 'point'; buildingId?: string; position: { x: number; y: number } }
}
const groups: DemandEvent[] = ['web_browsing', ...SCENARIO_EVENTS]
const id = (value: unknown) => typeof value === 'string' && /^[A-Za-z0-9_.:-]{1,100}$/.test(value)
const exact = (value: object, keys: string[]) => Object.keys(value).every(key => keys.includes(key))

/** Local declaration geometry only; this does not authorize scenario execution. */
export function validSpatialDemand(request: {
  demandGroups?: SpatialDemand[]; baselineUes: number; events: Record<string, number>
}, bounds?: MetreBounds): boolean {
  if (!Array.isArray(request.demandGroups) || !request.demandGroups.length || request.demandGroups.length > 100) return false
  const seen = new Set<string>(), counts = Object.fromEntries(groups.map(group => [group, 0]))
  for (const row of request.demandGroups) {
    if (!row || !exact(row, ['groupId', 'profileId', 'ueCount', 'serviceId', 'sourceLocation', 'deviceIds'])
      || !id(row.groupId) || seen.has(row.groupId) || !groups.includes(row.profileId)
      || !Number.isSafeInteger(row.ueCount) || row.ueCount < 1 || row.serviceId !== undefined && !id(row.serviceId)
      || row.deviceIds !== undefined && (!Array.isArray(row.deviceIds) || row.deviceIds.length !== row.ueCount
        || row.deviceIds.some(device => !id(device)) || new Set(row.deviceIds).size !== row.deviceIds.length)) return false
    const location = row.sourceLocation, point = location?.position
    if (!location || !exact(location, ['type', 'position', 'buildingId']) || location.type !== 'point'
      || location.buildingId !== undefined && !id(location.buildingId) || !point || !exact(point, ['x', 'y'])
      || ![point.x, point.y].every(value => typeof value === 'number' && Number.isFinite(value))
      || bounds && !pointWithinBounds(point, bounds)) return false
    seen.add(row.groupId); counts[row.profileId] += row.ueCount
  }
  const selected = request.demandGroups.flatMap(row => row.deviceIds ?? [])
  return new Set(selected).size === selected.length && groups.every(group => counts[group] === (group === 'web_browsing' ? request.baselineUes : request.events[group]))
}
