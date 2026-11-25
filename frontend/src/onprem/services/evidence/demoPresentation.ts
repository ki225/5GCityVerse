/** Bounded public facts only: never display arbitrary planner/provider text. */
export const factRecord = (v: unknown): Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v) ? v as Record<string, unknown> : {}
const finite = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v) && v >= 0
export const truthLabel = (v: unknown, yes = '已確認', no = '未通過') => v === true ? yes : v === false ? no : '未確認'
export const rateLabel = (v: unknown) => finite(v) ? `${(v / 1_000_000).toLocaleString('zh-TW', { maximumFractionDigits: 6 })} Mbps` : '未確認'
export function perUeLimitMbps(caps: unknown): number | undefined {
  const c = factRecord(caps), g = factRecord(c.generatorLimits)
  const limits = [g.perUePerDirectionBps, g.senderPerUePerDirectionBps].filter(finite)
  if (limits.length) return Math.min(...limits) / 1_000_000
  return finite(c.maxOfferedKbpsPerUePerDirection) ? c.maxOfferedKbpsPerUePerDirection / 1000 : undefined
}
const scopes: Record<string, string> = { 'per-ue': '每 UE', 'scenario-total': '情境合計', 'slice-total': '切片合計', 'system-total': '系統合計', sender: '發送器每 UE' }
export function scopedLimitMessages(value: unknown): string[] {
  const limits = factRecord(value)
  if (!Array.isArray(limits.scopedViolations)) return []
  return limits.scopedViolations.slice(0, 32).flatMap(v => {
    const r = factRecord(v)
    if (!finite(r.requested) || !finite(r.limit) || !['bps', 'UE'].includes(String(r.unit)) || !['min', 'max'].includes(String(r.comparison))) return []
    const direction = /uplink|(?:^|_)ul(?:_|$)/.test(String(r.resource)) ? '上行' : /downlink|(?:^|_)dl(?:_|$)/.test(String(r.resource)) ? '下行' : /combined/.test(String(r.resource)) ? 'UL + DL' : r.unit === 'UE' ? 'UE 人數' : '速率'
    const scope = scopes[String(r.scope)] ?? '範圍未確認'
    const format = (v: number) => r.unit === 'bps' ? rateLabel(v) : `${v} UE`
    return [`${scope} ${direction} ${format(r.requested)}，${r.comparison === 'min' ? '低於下限' : '超過上限'} ${format(r.limit)}`]
  })
}
export function generatorLimitFacts(value: unknown): Array<[string, string]> {
  const g = factRecord(value)
  return [ ['每 UE 每方向', rateLabel(g.perUePerDirectionBps)], ['發送器每 UE 每方向', rateLabel(g.senderPerUePerDirectionBps)],
    ['情境每方向合計', rateLabel(g.perScenarioPerDirectionBps)], ['系統每方向合計', rateLabel(g.systemPerDirectionBps)], ['系統 UL + DL 合計', rateLabel(g.systemCombinedBps)] ]
}
export type RejectionRow = { scope: string; direction: string; current: string; proposed: string; allowed: string; actual: string; required: string; ttl: string }
export function rejectionFacts(value: unknown, nowSeconds: number): { reason: string; retry: string; rows: RejectionRow[] }[] {
  if (!Array.isArray(value)) return []
  const reasons: Record<string, string> = { qos_effective_post_load_exceeds_measured_capacity: '提案有效負載超過已量測容量', qos_effective_rate_below_explicit_objective: '提案速率低於明確服務目標', parameter_outside_authorized_range: '提案超出核准調整範圍' }
  return value.slice(-8).flatMap(item => {
    const f = factRecord(item)
    if (f.schema !== 'cityverse.validator-planner-feedback/v1') return []
    const constraints = [...(Array.isArray(f.constraints) ? f.constraints : []), ...(Array.isArray(f.aggregate_constraints) ? f.aggregate_constraints : [])]
    const rows = constraints.slice(0, 32).map(item => {
      const r = factRecord(item), expiry = r.evidence_expires_at
      return { scope: r.scope === 'resource' ? '資源合計' : r.scope === 'per_session' ? '每連線' : '範圍未確認', direction: r.direction === 'ul' ? '上行 UL' : r.direction === 'dl' ? '下行 DL' : '方向未確認',
        current: rateLabel(r.current_qer_bps), proposed: rateLabel(r.proposed_bps ?? r.proposed_post_load_bps), allowed: rateLabel(r.allowed_bps), actual: rateLabel(r.actual_bps), required: rateLabel(r.required_bps),
        ttl: finite(expiry) ? expiry > nowSeconds ? `剩餘 ${Math.floor(expiry - nowSeconds)} 秒` : '證據已過期' : '期限未確認' }
    })
    return [{ reason: reasons[String(f.code)] ?? '證據或政策檢查未通過', retry: f.retryability === 'revise_proposal' ? '允許在有界次數內修改提案；仍需重新驗證' : '需要新的觀測證據', rows }]
  })
}
