import { apiBaseUrl } from '../../services/runtimeConfig'
import { sessionHeaders } from '../../services/browserSession'
import { notifyAuthorizationRequired } from '../../services/auth'

export const UE_SLICES = ['embb', 'urllc', 'mmtc', 'v2x'] as const
export const MAX_ONPREM_UES = 100
export type UeSlice = typeof UE_SLICES[number]
export type UeCounts = Record<UeSlice, number>
export const EMPTY_UE_COUNTS: UeCounts = { embb: 0, urllc: 0, mmtc: 0, v2x: 0 }
export interface UeCounters {
  status: string
  requested: number
  allocated: number
  registered: number
  pduEstablished: number
  trafficVerified: number
  failed: number
}
export interface OnpremUeStatus extends UeCounters {
  generation: number
  slices: Record<UeSlice, UeCounters>
  perUe?: Array<{ supi: string; podUid: string; sessionId: string }>
  observedAt: string | null
  evidenceSources: string[]
  errors: string[]
}

const statusListeners = new Set<(status: OnpremUeStatus) => void>()
export function publishUeStatus(status: OnpremUeStatus): void {
  for (const listener of statusListeners) listener(status)
}
export function subscribeUeStatus(listener: (status: OnpremUeStatus) => void): () => void {
  statusListeners.add(listener)
  return () => { statusListeners.delete(listener) }
}

export function parseUeCounts(draft: Record<UeSlice, string>): UeCounts | null {
  const counts = { ...EMPTY_UE_COUNTS }
  for (const slice of UE_SLICES) {
    if (!/^\d+$/.test(draft[slice])) return null
    const count = Number(draft[slice])
    if (!Number.isSafeInteger(count) || count > MAX_ONPREM_UES) return null
    counts[slice] = count
  }
  return Object.values(counts).reduce((sum, count) => sum + count, 0) <= MAX_ONPREM_UES ? counts : null
}

export function acceptUeStatus(current: OnpremUeStatus | null, incoming: OnpremUeStatus): OnpremUeStatus {
  if (!current || incoming.generation > current.generation) return incoming
  if (incoming.generation < current.generation) return current
  if (current.observedAt && (!incoming.observedAt || Date.parse(incoming.observedAt) < Date.parse(current.observedAt))) return current
  return incoming
}

export async function requestUeStatus(counts?: UeCounts, signal?: AbortSignal): Promise<OnpremUeStatus> {
  if (counts && (Object.keys(counts).sort().join(',') !== [...UE_SLICES].sort().join(',')
    || Object.values(counts).some((n) => typeof n !== 'number' || !Number.isSafeInteger(n) || n < 0)
    || Object.values(counts).reduce((sum, n) => sum + n, 0) > MAX_ONPREM_UES)) throw new Error('UE total must be 0–100')
  const response = await fetch(`${apiBaseUrl()}/api/onprem/ue`, {
    method: counts ? 'POST' : 'GET',
    headers: { ...sessionHeaders(), ...(counts ? { 'Content-Type': 'application/json' } : {}) },
    ...(counts ? { body: JSON.stringify(counts) } : {}),
    signal,
  })
  if (response.status === 401 || response.status === 403) notifyAuthorizationRequired()
  if (!response.ok) throw new Error(`UE API: HTTP ${response.status}`)
  return response.json() as Promise<OnpremUeStatus>
}
