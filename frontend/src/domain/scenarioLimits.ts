export interface DemandLimits {
  /** Null when the backend cannot determine the slots. */
  applicationSlotsByProfile: Record<string, number> | null
  maxDemands: number | null
  /** Null when AI managed mode is off; equals maxDemands when it is on. */
  aiManagedMaxDemands: number | null
  /** Where the slot count came from; absent on older backends. */
  slotSource?: 'commissioned' | 'city-definition' | null
  /** Why the limit is unknown (or why the commissioned slots were not used); absent on older backends. */
  slotReasonCode?: string | null
  /** Whether dynamic PCC is commissioned (local policy gate for TS 29.514 §4.2 N5); absent means unknown. */
  dynamicPcc?: boolean
  automaticOperations?: 'off' | 'scaling' | 'scaling-with-reconnect'
  automaticPccKbps?: number
}
/** `max` is null when the capacity is unknown: nothing is invented and adding is not blocked
 * (the backend answers 422 on submit if the real capacity is exceeded). */
export interface DemandLimit { max: number | null; source: 'backend' | 'unknown'; reason?: string }
/** AI managed scenarios use aiManagedMaxDemands; otherwise the plain slot total applies. */
export function resolveDemandLimit(limits?: DemandLimits | null): DemandLimit {
  const value = limits ? limits.aiManagedMaxDemands ?? limits.maxDemands : undefined
  if (typeof value === 'number' && Number.isSafeInteger(value) && value >= 0) return { max: value, source: 'backend' }
  const reason = limits?.slotReasonCode
  return reason ? { max: null, source: 'unknown', reason } : { max: null, source: 'unknown' }
}
export const demandLimitReached = (count: number, limit: DemandLimit) => limit.max !== null && count >= limit.max
export function demandLimitMessage(count: number, limit: DemandLimit): string | null {
  if (limit.max === null || count <= limit.max) return null
  return `需求數 ${count} 超過後端提供的上限 ${limit.max}`
    + `（每項需求佔用一個接收端 slot）；請移除 ${count - limit.max} 項後再保存或送出。`
}
