import { api } from '../../../services/apiPaths'
import { apiBaseUrl } from '../../../services/runtimeConfig'
import { sessionHeaders } from '../../../services/browserSession'
import type { CityAccessCatalog } from './cityCatalog'

export type { CityAccessCatalog } from './cityCatalog'
export type ServiceCapabilities = { trafficSemanticsSchema?: string; cityAccessCatalog?: CityAccessCatalog; schemaVersion: 'cityverse.service-requirements/v2'; protocols: string[];
  rtt: { statistic: string; sameTrafficWindowAvailable: boolean; reason: string } }

export async function readServiceCapabilities(signal?: AbortSignal): Promise<ServiceCapabilities> {
  const response = await fetch(apiBaseUrl() + api.serviceProfiles, { signal, cache:'no-store', headers: sessionHeaders() })
  if (!response.ok) throw new Error(`Service requirement capabilities unavailable (HTTP ${response.status})`)
  const value = await response.json()
  if (value.schemaVersion !== 'cityverse.service-requirements/v2') throw new Error('Invalid service requirement capabilities')
  return value
}
