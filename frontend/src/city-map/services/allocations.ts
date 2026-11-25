import { sessionHeaders } from '../../services/browserSession'
import { apiBaseUrl } from '../../services/runtimeConfig'
import { parseAllocationContext, parseAllocationSummary } from './allocationPresentation'

const path = (allocationId: string) => `${apiBaseUrl()}/api/onprem/city-allocations/${encodeURIComponent(allocationId)}`

async function read(url: string, signal?: AbortSignal): Promise<unknown> {
  const response = await fetch(url, {method: 'GET', headers: sessionHeaders(), cache: 'no-store', signal})
  if (!response.ok) throw Error(response.status === 503 ? 'allocation_not_configured' : `allocation_http_${response.status}`)
  return response.json()
}

export async function readCityAllocation(allocationId: string, signal?: AbortSignal) {
  const value = parseAllocationSummary(await read(path(allocationId), signal))
  if (value.allocationId !== allocationId) throw Error('allocation_identity_changed')
  return value
}

export async function readCityAllocationContext(allocationId: string, signal?: AbortSignal) {
  const value = parseAllocationContext(await read(path(allocationId) + '/context', signal))
  if (value.allocationId !== allocationId) throw Error('allocation_identity_changed')
  return value
}
