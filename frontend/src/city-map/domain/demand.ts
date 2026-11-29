import type { ScenarioRequest } from '../../onprem/services/onpremScenarios'
import { SCENARIO_EVENTS, MAX_SCENARIO_UES, type ScenarioGroup } from '../../domain/scenarios'
import { declaredAdapterService } from '../services/serviceAdapter'
import { validSpatialDemand, type SpatialDemand } from '../../onprem/services/city/spatialDemand'
import { validServiceRequirements, type ServiceRequirement } from '../../onprem/services/city/serviceRequirements'
import type { Building, Point } from './model'
import { pointWithinBounds, parseCityCatalog, type CityAccessCatalog, type MetreBounds } from '../../onprem/services/city/cityCatalog'

export type CityDemand = SpatialDemand & { label: string; temporary: boolean }
export type ServiceSettings = Partial<Record<ScenarioGroup, ServiceRequirement>>
export { demandNames } from '../../domain/scenarios'
export function buildingEvent(building: Building): ScenarioGroup {
  return building.buildingType === 'arena' ? 'video_streaming' : building.buildingType === 'station' ? 'connected_traffic'
    : building.buildingType === 'warehouse' ? 'realtime_control'
    : building.buildingType === 'factory' ? 'factory_iot' : 'web_browsing'
}
export function pointInCity(point: Point, bounds: MetreBounds) {
  return pointWithinBounds(point, bounds)
}
/** Legacy constant-UDP adapter compile (no production caller). The demand-count limit of the formal flow is enforced by CityDemandWorkspaceModel from the backend catalog, not here. */
export function compileCityDemand(rows: CityDemand[], services: ServiceSettings, catalog: CityAccessCatalog): Omit<ScenarioRequest, 'requestId' | 'strategy'> & { strategy: 'none' } {
  parseCityCatalog(catalog)
  const events = Object.fromEntries(SCENARIO_EVENTS.map(key => [key, 0])) as Record<typeof SCENARIO_EVENTS[number], number>
  let baselineUes = 0
  for (const row of rows) {
    declaredAdapterService(catalog,row.profileId,row.serviceId)
    if (row.profileId === 'web_browsing') baselineUes += row.ueCount; else events[row.profileId] += row.ueCount
  }
  const request = { strategy: 'none' as const, trafficMode: 'qos' as const, baselineUes, events,
    demandGroups: rows.map(({ label: _label, temporary: _temporary, ...wire }) => structuredClone(wire)),
    serviceRequirements: { schemaVersion: 'cityverse.service-requirements/v2' as const,
      services: Object.fromEntries([...new Set(rows.map(row => row.profileId))].map(key => [key, services[key]])) } }
  const total = baselineUes + Object.values(events).reduce((sum, value) => sum + value, 0)
  if (total < 1 || total > MAX_SCENARIO_UES || !validSpatialDemand(request, catalog.coordinates.bounds) || !validServiceRequirements(request.serviceRequirements, request)) {
    throw new Error('目前 constant-UDP adapter 僅支援 1–100 個 UE 與有效服務需求；這不是城市人口上限 / Invalid adapter demand')
  }
  return request
}
