import { api } from '../../../services/apiPaths'
import { apiBaseUrl } from '../../../services/runtimeConfig'
import { sessionHeaders } from '../../../services/browserSession'
import type { ScenarioGroup } from '../onpremScenarios'
import type { CityAccessCatalog } from './cityCatalog'

export type { CityAccessCatalog } from './cityCatalog'
export type ServiceCapabilities = { trafficSemanticsSchema?: string; cityAccessCatalog?: CityAccessCatalog; schemaVersion: 'cityverse.service-requirements/v2'; protocols: string[];
  rtt: { statistic: string; sameTrafficWindowAvailable: boolean; reason: string };
  trafficDefaults: Record<ScenarioGroup, { slice: string; protocol: 'udp'; offeredUplinkMbpsPerUe: number; offeredDownlinkMbpsPerUe: number }> }

const object = (v: unknown): v is Record<string, any> => Boolean(v && typeof v === 'object' && !Array.isArray(v))

export async function readServiceCapabilities(signal?: AbortSignal): Promise<ServiceCapabilities> {
  const response = await fetch(apiBaseUrl() + api.serviceProfiles, { signal, cache:'no-store', headers: sessionHeaders() })
  if (!response.ok) throw new Error(`Service requirement capabilities unavailable (HTTP ${response.status})`)
  const value = await response.json()
  if (value.schemaVersion !== 'cityverse.service-requirements/v2' || !object(value.trafficDefaults)) throw new Error('Invalid service requirement capabilities')
  return value
}
