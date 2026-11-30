/** Demand-count limit. The backend catalog is the authority; the constant is only a
 * fallback for a server that does not publish `limits`.
 * TODO(temporary): unknown-capacity behaviour is still being decided; replace this
 * placeholder (and drop the fallback) once that decision is made. */
export const TEMP_FALLBACK_DEMAND_LIMIT = 100
export interface DemandLimits {
  /** Null when the backend cannot read the commissioned slots. */
  applicationSlotsByProfile: Record<string, number> | null
  maxDemands: number | null
  /** Null when AI managed mode is off; equals maxDemands when it is on. */
  aiManagedMaxDemands: number | null
}
export interface DemandLimit { max: number; source: 'backend' | 'fallback' }
/** AI managed scenarios use aiManagedMaxDemands; otherwise the plain slot total applies. */
export function resolveDemandLimit(limits?: DemandLimits | null): DemandLimit {
  const value = limits ? limits.aiManagedMaxDemands ?? limits.maxDemands : undefined
  return typeof value === 'number' && Number.isSafeInteger(value) && value >= 0
    ? { max: value, source: 'backend' } : { max: TEMP_FALLBACK_DEMAND_LIMIT, source: 'fallback' }
}
export function demandLimitMessage(count: number, limit: DemandLimit): string | null {
  if (count <= limit.max) return null
  return `需求數 ${count} 超過${limit.source === 'backend' ? '後端提供的' : '後備'}上限 ${limit.max}`
    + `（每項需求佔用一個接收端 slot）；請移除 ${count - limit.max} 項後再保存或送出。`
}
