import { api } from '../../../services/apiPaths'
import { apiBaseUrl } from '../../../services/runtimeConfig'
import { sessionHeaders } from '../../../services/browserSession'
import type { CityAccessCatalog } from './cityCatalog'

export type { CityAccessCatalog } from './cityCatalog'
export type ServiceCapabilities = {
  cityAccessCatalog: CityAccessCatalog
  schemaVersion: 'cityverse.service-requirements/v2'
  protocols: string[]
  rtt: { statistic: string; sameTrafficWindowAvailable: boolean; reason: string }
}

const object = (v: unknown): v is Record<string, any> => Boolean(v && typeof v === 'object' && !Array.isArray(v))

export async function readServiceCapabilities(signal?: AbortSignal): Promise<ServiceCapabilities> {
  const response = await fetch(apiBaseUrl() + api.serviceProfiles, { signal, cache:'no-store', headers: sessionHeaders() })
  if (!response.ok) throw new Error(`Service requirement capabilities unavailable (HTTP ${response.status})`)
  const value = await response.json()
  if (value?.schemaVersion !== 'cityverse.service-requirements/v2' || !object(value.cityAccessCatalog)
    || !Array.isArray(value.protocols) || !value.protocols.every((protocol: unknown) => typeof protocol === 'string')
    || !object(value.rtt) || typeof value.rtt.statistic !== 'string'
    || typeof value.rtt.sameTrafficWindowAvailable !== 'boolean' || typeof value.rtt.reason !== 'string') {
    throw new Error('Invalid service requirement capabilities')
  }
  return value
}
