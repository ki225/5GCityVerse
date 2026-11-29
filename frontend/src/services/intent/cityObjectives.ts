import type { ServiceRequirement } from '../../onprem/services/city/serviceRequirements'
const targetMetrics = [
  ['minUplinkMbps', 'ul_throughput', '最低上行吞吐量'],
  ['minDownlinkMbps', 'dl_throughput', '最低下行吞吐量'],
  ['maxMeanRttMs', 'rtt', '最高平均 RTT'],
  ['maxLossPercent', 'loss', '最高封包遺失率'],
] as const
export type ObjectiveIssue = { code: 'CITY_OBJECTIVES_REQUIRED' | 'CITY_OBJECTIVE_METRIC_UNAUTHORIZED' | 'CITY_OBJECTIVES_CONFLICT' | 'CITY_OBJECTIVES_SCOPE_UNSUPPORTED' | 'CITY_OBJECTIVES_EVALUATION_UNSUPPORTED' | 'objective_target_invalid' | 'objective_catalog_unavailable'; profile?: string; message: string }
export function cityObjectiveIssues(services: Partial<Record<string, ServiceRequirement>>, profiles: string[], allowedMetrics: unknown, locations: Array<{ sourceLocation?: { buildingId?: string } }> = []): ObjectiveIssue[] {
  if (!Array.isArray(allowedMetrics) || !allowedMetrics.every(metric => typeof metric === 'string' && /^[a-z][a-z0-9_]{0,95}$/.test(metric)))
    return [{ code: 'objective_catalog_unavailable', message: '尚未取得可核准的 SLA 指標，請重新確認 AI 能力。' }]
  const issues: ObjectiveIssue[] = []
  if (locations.some(row => !row.sourceLocation?.buildingId)) issues.push({ code: 'CITY_OBJECTIVES_SCOPE_UNSUPPORTED', message: '正式城市意圖目前需使用已綁定建築物的需求；未綁定位置仍可進行接入試算。' })
  let targets = 0
  const vectors: string[] = []
  let missingProfiles = 0
  for (const profile of new Set(profiles)) {
    const sla = services[profile]?.sla
    if (!sla || !targetMetrics.some(([field]) => sla[field] !== null && sla[field] !== undefined)) { missingProfiles++; continue }
    if (sla.scope !== 'per-ue') issues.push({ code: 'CITY_OBJECTIVES_SCOPE_UNSUPPORTED', profile, message: '本輪正式目標僅支援所有服務共用的每 UE SLA，請回地圖調整目標範圍。' })
    const evaluation = services[profile]?.evaluation
    if (!evaluation || evaluation.windowSeconds !== 5 || evaluation.sampleIntervalSeconds !== 5 || evaluation.minTimeCompliance !== 1 || evaluation.minUeCompliance !== 1) issues.push({ code: 'CITY_OBJECTIVES_EVALUATION_UNSUPPORTED', profile, message: '目前正式目標僅支援每個 UE、每 5 秒接收窗口的平均值均達標；請明確套用共同評估設定。' })
    vectors.push(JSON.stringify([sla.scope, ...targetMetrics.map(([field]) => sla[field] ?? null), evaluation?.windowSeconds, evaluation?.sampleIntervalSeconds, evaluation?.minTimeCompliance, evaluation?.minUeCompliance]))
    for (const [field, metric, label] of targetMetrics) {
      const value = sla[field]
      if (value === null || value === undefined) continue
      targets++
      if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) issues.push({ code: 'objective_target_invalid', profile, message: label + '必須是有效的非負數值。' })
      const offered = field === 'minDownlinkMbps' ? services[profile]?.traffic.offeredDownlinkMbpsPerUe : field === 'minUplinkMbps' ? services[profile]?.traffic.offeredUplinkMbpsPerUe : null
      if (typeof offered === 'number' && sla.scope === 'per-ue' && value > offered) issues.push({ code: 'objective_target_invalid', profile, message: label + '不能高於明確設定的提供流量；請調整目標或提供流量。' })
      if (!allowedMetrics.includes(metric)) issues.push({ code: 'CITY_OBJECTIVE_METRIC_UNAUTHORIZED', profile, message: label + '尚未獲准作為本次正式目標；請移除或改用核准指標。' })
    }
  }
  if (!targets) issues.push({ code: 'CITY_OBJECTIVES_REQUIRED', message: '請至少設定一項明確的服務 SLA 目標，例如每 UE 最低下行吞吐量；提供流量不是 SLA 目標。' })
  if (targets && (missingProfiles || new Set(vectors).size > 1)) issues.push({ code: 'CITY_OBJECTIVES_CONFLICT', message: '本輪所有服務必須明確使用相同的完整 SLA 與評估設定；目前有服務尚未設定或彼此不同，未自動合併。' })
  return issues
}
/** Called only after an explicit apply action; preserves all other configured targets. */
export function serviceWithCommonMinimumDownlink(service: ServiceRequirement, value: string): ServiceRequirement {
  const target = Number(value)
  if (!value.trim() || !Number.isFinite(target) || target < 0) throw new Error('objective_target_invalid')
  const next = structuredClone(service)
  next.sla = { ...(next.sla ?? {}), scope: 'per-ue', minDownlinkMbps: target }
  next.evaluation = { windowSeconds: 5, sampleIntervalSeconds: 5, minTimeCompliance: 1, minUeCompliance: 1 }
  return next
}
