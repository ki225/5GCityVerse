import { api, withQuery } from './apiPaths'
import type { Free5gcStatus } from '../types'
import { sessionHeaders } from './browserSession'
import { apiBaseUrl, type RuntimeStatus } from './runtimeConfig'

export async function getMetrics() {
  const res = await fetch(apiBaseUrl() + api.metrics, { headers: sessionHeaders() })
  if (!res.ok) throw new Error(await errorMessage(res))
  return res.json()
}

export async function getFree5gcStatus(options?: { includeDaily?: boolean }): Promise<Free5gcStatus> {
  const res = await fetch(apiBaseUrl() + withQuery(api.coreStatus, {includeDaily: options?.includeDaily}), { headers: sessionHeaders() })
  if (!res.ok) throw new Error(await errorMessage(res))
  return res.json() as Promise<Free5gcStatus>
}

export interface DailyNativeObservation {
  schemaVersion: 'cityverse.daily-native-observation/v1'
  snapshotId: string
  available: boolean
  reason: string | null
  observedAt: string | null
  source: string
  evidenceTrust: string
  criticalOperationEligible: false
  strongBinding: false
  ueCount?: number
  ues: unknown[]
  slices: Record<string, { ueCount?: number }>
}

export interface DailyTrend {
  snapshotId: string
  observedAt: string
  source: string
  availability: 'available'
  evidenceTrust: string
  criticalOperationEligible: false
  strongBinding: false
  trend: string
  ai: { provider: 'openai'; model: string; status: 'success'; generatedAt: string }
}

export async function getDailyNativeObservation(): Promise<DailyNativeObservation> {
  const res = await fetch(apiBaseUrl() + api.dailyObservation, { headers: sessionHeaders() })
  if (!res.ok) throw new Error(await errorMessage(res))
  return res.json() as Promise<DailyNativeObservation>
}

export async function requestDailyTrend(): Promise<DailyTrend> {
  const res = await fetch(apiBaseUrl() + api.analyzeDailyTrend, { method: 'POST', body: '{}', headers: {...sessionHeaders(), 'Content-Type':'application/json'} })
  if (!res.ok) throw new Error(await errorMessage(res))
  return res.json() as Promise<DailyTrend>
}

export async function getRuntimeStatus(): Promise<RuntimeStatus> {
  const response = await fetch(apiBaseUrl() + api.health, { headers: sessionHeaders() })
  if (!response.ok) throw new Error(await errorMessage(response))
  return response.json() as Promise<RuntimeStatus>
}

async function errorMessage(res: Response): Promise<string> {
  try {
    const body = await res.json() as { error?: string; detail?: string | Record<string, unknown> }
    const detail = humanDetail(body.detail)
    return [body.error, detail].filter(Boolean).join(': ') || `HTTP ${res.status}`
  } catch {
    return `HTTP ${res.status}`
  }
}

function humanDetail(detail: string | Record<string, unknown> | undefined): string | undefined {
  if (typeof detail === 'string') return detail
  if (detail && typeof detail === 'object') {
    const humanField = detail.detail ?? detail.error ?? detail.reason
    if (typeof humanField === 'string') return humanField
    return JSON.stringify(detail)
  }
  return undefined
}

