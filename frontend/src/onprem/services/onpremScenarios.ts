import { apiBaseUrl } from '../../services/runtimeConfig'
import { sessionHeaders } from '../../services/browserSession'
import { notifyAuthorizationRequired } from '../../services/auth'

export const SCENARIO_EVENTS = ['concert', 'typhoon', 'accident', 'medical', 'iot_surge'] as const
export const MAX_SCENARIO_UES = 100
// Historical journals remain displayable; this is never an admission limit.
const MAX_HISTORICAL_UES = 500
export type ScenarioEvent = typeof SCENARIO_EVENTS[number]
export type ScenarioGroup = 'baseline' | ScenarioEvent
export type ScenarioStrategy = 'none' | 'static' | 'ai'
// Fixed diagnostic fields from the full/summary receipt; never render raw errors or tokens.
const DIAGNOSTIC_CODES = new Set([
  'ue.registration_rejected', 'runtime.guard_rejected', 'runtime.unexpected_failure', 'policy.blocked',
  ...['native_upf_epoch_invalid', 'aggregate_budget_invalid', 'per_ue_budget_invalid', 'binding_malformed',
    'native_identity_mismatch', 'native_binding_unavailable', 'intent_not_reserved', 'receiver_readiness_failed',
    'receiver_readiness_timeout', 'worker_output_invalid', 'worker_record_invalid', 'worker_result_incomplete',
    'native_binding_changed', 'cleanup_unverified', 'windows_not_jointly_fresh', 'window_stale_or_incomplete',
    'receiver_socket_identity_mismatch', 'client_socket_identity_mismatch', 'iperf_cookie_mismatch', 'worker_failed',
    'worker_result_invalid', 'worker_timestamp_invalid', 'receiver_timestamp_invalid', 'window_unverified',
    'offered_load_mismatch', 'failure_persistence_failed'].map((code) => `batch.${code}`),
])
const DIAGNOSTIC_STAGES = new Set(['preflight', 'allocating', 'registering', 'establishing_pdu',
  'verifying_connectivity', 'measuring_baseline', 'measuring_result', 'results_ready', 'unknown',
  'native_preflight', 'receiver_prepare', 'client_measurement', 'native_postflight', 'evidence_reduce', 'cleanup', 'final_freshness'])
export type ScenarioAction = { id: string; kind?: string; workload?: RoundWorkload; requested: boolean;
  accepted: boolean; installed: boolean; effectVerified: boolean; code?: string; stage?: string; phase?: string;
  observedAt?: string; requestedAt?: string }
export function diagnosticFields(action: ScenarioAction) {
  const stage = action.kind === 'traffic_failure' ? action.phase : action.stage
  const at = action.observedAt ?? action.requestedAt
  return { code: typeof action.code === 'string' && DIAGNOSTIC_CODES.has(action.code) ? action.code : 'unknown',
    stage: typeof stage === 'string' && DIAGNOSTIC_STAGES.has(stage) ? stage : 'unknown',
    observedAt: typeof at === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/.test(at) && Number.isFinite(Date.parse(at)) ? at : null }
}
export type EventCounts = Record<ScenarioEvent, number>
export type ScenarioAllocation = { baselineUes: number; events: EventCounts; total: number }
export type ScenarioRequest = Omit<ScenarioAllocation, 'total'> & { requestId: string; strategy: ScenarioStrategy }
export type UeBinding = { scenario: ScenarioGroup; supi: string; sessionId: string; podUid: string; ueIp: string; tun: string; upf: string }
export type ReceiverMeasurement = UeBinding & {
  roundId: string; generation: number; policyRevision: number; source: string; observedAt: string | null
  receivedUplinkMbps: number | null; receivedDownlinkMbps: number | null; rttMs: number | null
}
export type CommissioningCapabilities = { applicationMaxUes?: number; verifiedMaxUes?: number; verifiedMaxUesScope?: 'scenario-offered-load-v1'; candidateMaxUes?: number | null; admissionMaxUes?: number; commissioningEnabled?: boolean; commissioningProfile?: string | null; capacityStatus?: string }
export type CapacityPerformance = {
  status: 'passed' | 'failed' | 'unavailable'; criteriaId: 'capacity-delivery-v1'
  scope: 'historical-bounded-offered-load-delivery'; reason: string
  flowCount: number; failedFlowCount: number
  failedFlows: Array<{ stage: string; supi: string; direction: 'ul' | 'dl'; appliedKbps: number;
    offeredAppliedRatio: number; receivedAppliedRatio: number; conservativeUniqueAppliedRatio: number; receiverLossPercent: number }>
  provenance: { roundId: string | null; generation: number | null; sequence: number; observedAt: string | null;
    source: 'raw-native-iperf3-reports'; historical: true; currentNetworkStateClaimed: false }
  promotionEligible: false; qosEffectClaimed: false
}
export type RoundWorkload = { schemaVersion: string; profileId: string; budgetKbpsPerDirection: number;
  perUe: Array<{ supi: string; scenario: ScenarioGroup; slice: string; requestedKbps: number; appliedKbps: number }>;
  requestedUplinkKbps: number; requestedDownlinkKbps: number; requestedCombinedKbps: number;
  appliedUplinkKbps: number; appliedDownlinkKbps: number; appliedCombinedKbps: number;
  capReason: string | null; comparisonFingerprint: string; qosEffectClaimed: false }
export type ScenarioSnapshot = {
  agentRuntime?: { roundId: string; generation: number; phase: string; status: string; updatedAt: number;
    role?: string; tool?: string; model?: string; response_id?: string; cycle?: number; code?: string }
  viewSchema?: 'cityverse.round-summary/v1'
  roundId: string | null; requestId?: string | null; generation: number | null; policyRevision: number; sequence: number; observedAt: string | null
  stage: string; executionOutcome: 'passed' | 'failed' | 'cancelled' | null; cleanupStatus: string
  allocation: ScenarioAllocation
  requestedSliceUes?: Record<'embb' | 'urllc' | 'v2x' | 'mmtc', number>
  trafficCounts?: { scope: 'selected-round-ues'; requested: number; selected: number;
    registered: number | null; pduEstablished: number | null; connectivityVerified: number | null;
    observedTransmitting: number | null; measurementScope: 'last-receiver-window' | 'unavailable'; observedAt: string | null }
  counts: { allocated: number | null; registered: number | null; pduEstablished: number | null; trafficVerified: number | null }
  capabilities: CommissioningCapabilities & { start?: boolean; staticPolicy?: boolean; aiPolicy?: boolean; reason?: string }
  actions: ScenarioAction[]
  performance?: CapacityPerformance
  perUe: UeBinding[]; measurements: ReceiverMeasurement[]; errors: string[]
}

export function validCapacityPerformance(s: ScenarioSnapshot): boolean {
  const p = s.performance
  if (!p || !['passed', 'failed', 'unavailable'].includes(p.status)
    || p.criteriaId !== 'capacity-delivery-v1' || p.scope !== 'historical-bounded-offered-load-delivery'
    || !['round_not_completed', 'measurements_not_ready', 'strategy_not_supported', 'evidence_invalid_or_incomplete', 'delivery_criteria_met', 'delivery_criteria_not_met'].includes(p.reason)
    || p.promotionEligible !== false || p.qosEffectClaimed !== false
    || ![p.flowCount, p.failedFlowCount].every((v) => Number.isSafeInteger(v) && v >= 0 && v <= 400)
    || !Array.isArray(p.failedFlows) || p.failedFlows.length !== p.failedFlowCount || p.failedFlowCount > p.flowCount
    || !p.provenance || p.provenance.source !== 'raw-native-iperf3-reports' || p.provenance.historical !== true
    || p.provenance.currentNetworkStateClaimed !== false
    || p.provenance.roundId !== s.roundId || p.provenance.generation !== s.generation
    || p.provenance.sequence !== s.sequence || p.provenance.observedAt !== s.observedAt) return false
  if (p.status !== 'unavailable' && (!['results_ready', 'cleaning', 'completed'].includes(s.stage) || p.flowCount !== s.allocation.total * 4 || !p.flowCount)) return false
  if (p.status === 'passed' && (p.failedFlowCount !== 0 || p.reason !== 'delivery_criteria_met')) return false
  if (p.status === 'failed' && (!p.failedFlowCount || p.reason !== 'delivery_criteria_not_met')) return false
  if (p.status === 'unavailable' && (p.flowCount !== 0 || p.failedFlowCount !== 0
    || !['round_not_completed', 'measurements_not_ready', 'strategy_not_supported', 'evidence_invalid_or_incomplete'].includes(p.reason))) return false
  const identities = new Set(p.failedFlows.map((r) => `${r?.stage}:${r?.supi}:${r?.direction}`))
  if (identities.size !== p.failedFlows.length) return false
  return p.failedFlows.every((r) => r && ['measuring_baseline', 'measuring_result'].includes(r.stage)
    && /^imsi-[0-9]{15}$/.test(r.supi) && ['ul', 'dl'].includes(r.direction)
    && s.perUe.some((owner) => owner.supi === r.supi)
    && Number.isSafeInteger(r.appliedKbps) && r.appliedKbps > 0
    && [r.offeredAppliedRatio, r.receivedAppliedRatio, r.conservativeUniqueAppliedRatio, r.receiverLossPercent]
      .every((v) => typeof v === 'number' && Number.isFinite(v) && v >= 0)
    && r.receiverLossPercent <= 100)
}

export function admissionLimit(c: ScenarioSnapshot['capabilities'] | undefined): number | null {
  if (!c || (c.applicationMaxUes !== undefined && c.applicationMaxUes !== MAX_SCENARIO_UES)
    || (c.verifiedMaxUesScope !== undefined && c.verifiedMaxUesScope !== 'scenario-offered-load-v1')
    || typeof c.commissioningEnabled !== 'boolean') return null
  if (!c.commissioningEnabled) return c.commissioningProfile === null
    && c.admissionMaxUes === 100 && c.staticPolicy === false && c.aiPolicy === true
    && ((c.verifiedMaxUes === 100 && c.candidateMaxUes === null
         && (c.capacityStatus == null || c.capacityStatus === 'receipt_verified'))
      || (c.verifiedMaxUes === 0 && c.candidateMaxUes === 100 && c.capacityStatus === 'unverified_ai_trial')) ? 100 : null
  return c.verifiedMaxUes === 0
    && typeof c.candidateMaxUes === 'number' && [5, 10, 25, 50, 100, 250, 500].includes(c.candidateMaxUes)
    && c.admissionMaxUes === c.candidateMaxUes && c.commissioningProfile === 'scenario-offered-load-v1'
    && c.staticPolicy === false && c.aiPolicy === false ? c.candidateMaxUes : null
}

export function allocationAdmitted(c: ScenarioSnapshot['capabilities'] | undefined, allocation: ScenarioAllocation | null): boolean {
  const limit = admissionLimit(c)
  if (!allocation || limit === null) return false
  const parsed = parseScenarioAllocation(String(allocation.baselineUes),
    Object.fromEntries(SCENARIO_EVENTS.map((key) => [key, String(allocation.events[key])])) as Record<ScenarioEvent, string>)
  return Boolean(parsed && parsed.total === allocation.total && parsed.total >= 1 && parsed.total <= Math.min(limit, MAX_SCENARIO_UES))
}

export function selectedActiveScenario(current: ScenarioGroup, allocation?: ScenarioAllocation): ScenarioGroup {
  if (!allocation) return current
  const count = (group: ScenarioGroup) => group === 'baseline' ? allocation.baselineUes : allocation.events[group]
  return count(current) > 0 ? current : (['baseline', ...SCENARIO_EVENTS] as ScenarioGroup[]).find((group) => count(group) > 0) ?? current
}

export function validWorkload(value: unknown): value is RoundWorkload {
  const w = value as RoundWorkload
  const integer = (n: unknown): n is number => typeof n === 'number' && Number.isSafeInteger(n) && n >= 0
  const profiles: Record<ScenarioGroup, readonly [string, number]> = { baseline: ['embb', 1000], concert: ['embb', 4000],
    typhoon: ['urllc', 2000], accident: ['v2x', 2000], medical: ['urllc', 2000], iot_surge: ['mmtc', 1000] }
  if (!w || w.schemaVersion !== 'cityverse.round-workload/v1' || w.profileId !== 'scenario-offered-load-v1'
    || w.budgetKbpsPerDirection !== 10000 || w.qosEffectClaimed !== false
    || !/^[a-f0-9]{64}$/.test(w.comparisonFingerprint) || !(w.capReason === null || typeof w.capReason === 'string')
    || !Array.isArray(w.perUe) || w.perUe.length > MAX_HISTORICAL_UES || new Set(w.perUe.map((r) => r?.supi)).size !== w.perUe.length
    || w.perUe.some((r) => !r || typeof r.supi !== 'string' || !/^imsi-[0-9]{15}$/.test(r.supi) || !['baseline', ...SCENARIO_EVENTS].includes(r.scenario)
      || r.slice !== profiles[r.scenario][0] || r.requestedKbps !== profiles[r.scenario][1] || !integer(r.requestedKbps) || !integer(r.appliedKbps)
      || r.appliedKbps > r.requestedKbps || r.appliedKbps < 1)) return false
  const requested = w.perUe.reduce((sum, r) => sum + r.requestedKbps, 0)
  const applied = w.perUe.reduce((sum, r) => sum + r.appliedKbps, 0)
  const ordered = [...w.perUe].sort((a, b) => a.supi.localeCompare(b.supi))
  const shares = ordered.map((r) => requested <= 10000 ? r.requestedKbps : Math.floor(r.requestedKbps * 10000 / requested))
  if (requested > 10000) {
    const remainder = 10000 - shares.reduce((sum, n) => sum + n, 0)
    const priority = ordered.map((r, i) => ({ i, fraction: r.requestedKbps * 10000 % requested }))
      .sort((a, b) => b.fraction - a.fraction || a.i - b.i)
    priority.slice(0, remainder).forEach(({ i }) => { shares[i] += 1 })
  }
  if (ordered.some((r, i) => r.appliedKbps !== shares[i])) return false
  return w.requestedUplinkKbps === requested && w.requestedDownlinkKbps === requested && w.requestedCombinedKbps === requested * 2
    && w.appliedUplinkKbps === applied && w.appliedDownlinkKbps === applied && w.appliedCombinedKbps === applied * 2
    && applied <= 10000 && ((applied < requested && w.capReason === 'requested_per_direction_load_exceeds_budget') || (applied === requested && w.capReason === null))
}

function workloadCanonical(w: RoundWorkload): string {
  return JSON.stringify([w.schemaVersion, w.profileId, w.budgetKbpsPerDirection,
    [...w.perUe].sort((a, b) => a.supi.localeCompare(b.supi)).map((r) => [r.supi, r.scenario, r.slice, r.requestedKbps, r.appliedKbps]),
    w.requestedUplinkKbps, w.requestedDownlinkKbps, w.requestedCombinedKbps,
    w.appliedUplinkKbps, w.appliedDownlinkKbps, w.appliedCombinedKbps, w.capReason, w.comparisonFingerprint, w.qosEffectClaimed])
}

export function parseScenarioAllocation(baseline: string, events: Record<ScenarioEvent, string>): ScenarioAllocation | null {
  const values = [baseline, ...SCENARIO_EVENTS.map((key) => events[key])]
  if (values.some((value) => !/^\d+$/.test(value))) return null
  const counts = values.map(Number)
  if (counts.some((value) => !Number.isSafeInteger(value) || value > MAX_SCENARIO_UES)) return null
  const total = counts.reduce((sum, value) => sum + value, 0)
  if (total > MAX_SCENARIO_UES) return null
  return { baselineUes: counts[0], events: Object.fromEntries(SCENARIO_EVENTS.map((key, index) => [key, counts[index + 1]])) as EventCounts, total }
}

export function freshTimestamp(value: string | null | undefined, now = Date.now()): boolean {
  if (!value) return false
  const age = now - Date.parse(value)
  return Number.isFinite(age) && age >= -1000 && age <= 15000
}

export function acceptScenarioSnapshot(current: ScenarioSnapshot | null, incoming: ScenarioSnapshot): ScenarioSnapshot {
  // Sequence is monotonic across rounds; an older poll cannot replace a POST result.
  if (current && incoming.sequence === current.sequence && current.roundId === incoming.roundId
    && current.generation === incoming.generation && current.policyRevision === incoming.policyRevision
    && incoming.agentRuntime && incoming.agentRuntime.updatedAt > (current.agentRuntime?.updatedAt ?? 0)) {
    // Agent progress has its own clock; it cannot renew native evidence or its sequence.
    return { ...current, agentRuntime: incoming.agentRuntime }
  }
  if (current && incoming.sequence <= current.sequence) return current
  if (current?.roundId === incoming.roundId && current.generation !== null && (incoming.generation === null || incoming.generation < current.generation)) return current
  if (current?.roundId === incoming.roundId && incoming.policyRevision < current.policyRevision) return current
  return incoming
}

export function roundIsReleased(snapshot: ScenarioSnapshot | null): boolean {
  return snapshot?.stage === 'idle' || (snapshot?.stage === 'completed' && snapshot.cleanupStatus === 'verified')
}

export function strategyAvailable(snapshot: ScenarioSnapshot | null, strategy: ScenarioStrategy): boolean {
  if (snapshot?.capabilities.start !== true) return false
  return strategy === 'ai' && snapshot.capabilities.aiPolicy === true
}

const BINDING_KEYS = ['scenario', 'supi', 'sessionId', 'podUid', 'ueIp', 'tun', 'upf'] as const
function bindingKey(binding: UeBinding): string | null {
  return ['baseline', ...SCENARIO_EVENTS].includes(binding.scenario) && BINDING_KEYS.every((key) => typeof binding[key] === 'string' && binding[key].length > 0)
    ? JSON.stringify(BINDING_KEYS.map((key) => binding[key])) : null
}

export function verifiedReceiverMeasurements(snapshot: ScenarioSnapshot | null, now = Date.now()): ReceiverMeasurement[] {
  if (!snapshot?.roundId || !freshTimestamp(snapshot.observedAt, now)
    || !['measuring_baseline', 'applying_policy', 'verifying_policy', 'measuring_result', 'results_ready'].includes(snapshot.stage)) return []
  const owners = new Map<string, UeBinding>()
  for (const binding of snapshot.perUe) {
    const key = bindingKey(binding)
    if (!key || owners.has(binding.supi)) return [] // ambiguous ownership is not evidence
    owners.set(binding.supi, binding)
  }
  const seen = new Set<string>()
  const result: ReceiverMeasurement[] = []
  for (const row of snapshot.measurements) {
    const owner = owners.get(row.supi)
    if (!owner || bindingKey(owner) !== bindingKey(row) || seen.has(row.supi)) return []
    seen.add(row.supi)
    if (row.roundId !== snapshot.roundId || row.generation !== snapshot.generation || row.policyRevision !== snapshot.policyRevision
      || row.source !== 'receiver' || !freshTimestamp(row.observedAt, now)) continue
    const rates = [row.receivedUplinkMbps, row.receivedDownlinkMbps]
    if (rates.some((value) => value !== null && (typeof value !== 'number' || !Number.isFinite(value) || value < 0))) continue
    if (!rates.some((value) => value !== null && value > 0)) continue
    result.push(row)
  }
  return result
}

export function parseScenarioSnapshot(value: unknown): ScenarioSnapshot {
  let s = value as ScenarioSnapshot
  if (s && typeof s === 'object' && Array.isArray(s.actions)) {
    // Older derived traffic aggregates omitted non-actuator classification
    // flags. Keep historical evidence immutable and never infer an ACK/effect.
    s = { ...s, actions: s.actions.map((action) => action?.kind === 'traffic_aggregate'
      ? { ...action, ...(action.requested === undefined ? { requested: false } : {}),
          ...(action.installed === undefined ? { installed: false } : {}) }
      : action) }
  }
  if (!s || typeof s !== 'object' || !(s.roundId === null || typeof s.roundId === 'string')
    || (s.viewSchema !== undefined && s.viewSchema !== 'cityverse.round-summary/v1')
    || ![s.sequence, s.policyRevision].every((n) => Number.isSafeInteger(n) && n >= 0)
    || !(s.generation === null ? ['idle', 'preflight', 'allocating', 'cleaning', 'completed', 'verification_unavailable'].includes(s.stage) : Number.isSafeInteger(s.generation) && s.generation >= 0)
    || typeof s.stage !== 'string' || typeof s.cleanupStatus !== 'string'
    || !(s.observedAt === null || (typeof s.observedAt === 'string' && Number.isFinite(Date.parse(s.observedAt))))
    || !s.allocation || !s.allocation.events || !s.counts || !s.capabilities
    || ![null, 'passed', 'failed', 'cancelled'].includes(s.executionOutcome)
    || !Array.isArray(s.perUe) || !Array.isArray(s.measurements) || !Array.isArray(s.actions)
    || s.actions.some((action) => !action || typeof action.id !== 'string' || (action.kind !== undefined && typeof action.kind !== 'string') || ['requested', 'accepted', 'installed', 'effectVerified'].some((key) => typeof action[key as keyof typeof action] !== 'boolean'))
    || !Array.isArray(s.errors) || s.errors.some((error) => typeof error !== 'string')) throw new Error('Invalid scenario snapshot')
  const rawCounts = [s.allocation.baselineUes, ...SCENARIO_EVENTS.map((key) => s.allocation.events[key])]
  if (!rawCounts.every((n) => Number.isSafeInteger(n) && n >= 0 && n <= MAX_HISTORICAL_UES)
    || rawCounts.reduce((sum, n) => sum + n, 0) !== s.allocation.total || s.allocation.total > MAX_HISTORICAL_UES
    || ['allocated', 'registered', 'pduEstablished', 'trafficVerified'].some((key) => {
      const n = s.counts[key as keyof typeof s.counts]
      return n !== null && (!Number.isSafeInteger(n) || n < 0 || n > MAX_HISTORICAL_UES)
    }) || (s.generation === null && (s.perUe.length > 0 || s.measurements.length > 0))
    || s.perUe.some((row) => !row || !bindingKey(row)) || s.measurements.some((row) => !row || !bindingKey(row))) throw new Error('Invalid scenario identities or counts')
  if (Object.keys(s.capabilities).some((k) => ['applicationMaxUes', 'verifiedMaxUes', 'verifiedMaxUesScope', 'candidateMaxUes', 'admissionMaxUes', 'commissioningEnabled', 'commissioningProfile'].includes(k))
    && admissionLimit(s.capabilities) === null) throw new Error('Invalid commissioning admission capability')
  if (s.requestedSliceUes !== undefined) {
    const expected = { embb: s.allocation.baselineUes + s.allocation.events.concert,
      urllc: s.allocation.events.typhoon + s.allocation.events.medical, v2x: s.allocation.events.accident, mmtc: s.allocation.events.iot_surge }
    if (Object.keys(s.requestedSliceUes).sort().join(',') !== Object.keys(expected).sort().join(',')
      || Object.entries(expected).some(([key, n]) => s.requestedSliceUes![key as keyof typeof expected] !== n)) throw new Error('Invalid requested slice counts')
  }
  if (s.trafficCounts !== undefined) {
    const t = s.trafficCounts
    if (!t || t.scope !== 'selected-round-ues' || t.requested !== s.allocation.total || t.selected !== s.perUe.length
      || !['last-receiver-window', 'unavailable'].includes(t.measurementScope)
      || [t.registered, t.pduEstablished, t.connectivityVerified, t.observedTransmitting].some((n) => n !== null && (!Number.isSafeInteger(n) || n < 0 || n > t.requested))
      || (t.measurementScope === 'unavailable' && (t.observedTransmitting !== null || t.observedAt !== null))
      || (t.measurementScope === 'last-receiver-window' && (t.observedTransmitting === null || !t.observedAt || !Number.isFinite(Date.parse(t.observedAt))))) throw new Error('Invalid traffic participation counts')
  }
  if (s.actions.some((a) => a.workload !== undefined && (a.kind !== 'traffic_window' || !validWorkload(a.workload)))) throw new Error('Invalid fixed workload metadata')
  if (s.agentRuntime !== undefined) {
    const p = s.agentRuntime
    if (!p || p.roundId !== s.roundId || p.generation !== s.generation
      || !['plan', 'precheck', 'apply', 'postcheck', 'restore', 'restoration', 'observe', 'learn', 'cleanup', 'completed', 'failed'].includes(p.phase)
      || !['started', 'completed', 'failed'].includes(p.status)
      || !Number.isFinite(p.updatedAt) || p.updatedAt <= 0
      || (p.role !== undefined && !['planner', 'executor', 'validator'].includes(p.role))
      || (p.cycle !== undefined && (!Number.isSafeInteger(p.cycle) || p.cycle < 0 || p.cycle > 10000))
      || [p.tool, p.model, p.response_id, p.code].some((v) => v !== undefined && (typeof v !== 'string' || !/^[A-Za-z0-9_.:-]{1,160}$/.test(v)))
      || Object.keys(p).some((k) => !['roundId', 'generation', 'phase', 'status', 'updatedAt', 'role', 'tool', 'model', 'response_id', 'cycle', 'code'].includes(k))) throw new Error('Invalid AI progress')
  }
  if (s.performance !== undefined && !validCapacityPerformance(s)) throw new Error('Invalid capacity performance verdict')
  const plans = s.actions.flatMap((a) => a.workload ? [a.workload] : [])
  if (plans.some((plan) => plan.perUe.length !== s.perUe.length || plan.perUe.some((row) =>
    !s.perUe.some((owner) => owner.supi === row.supi && owner.scenario === row.scenario && owner.upf === `upf-${row.slice}`)))
    || plans.some((plan) => workloadCanonical(plan) !== workloadCanonical(plans[0]))) throw new Error('Workload ownership or frozen plan differs')
  return s
}

export class ScenarioHttpError extends Error {
  readonly definitive: boolean
  readonly code: 'ROUND_CONFLICT' | null
  readonly baselineUnavailable: boolean
  constructor(readonly status: number, body?: unknown) {
    super(`Scenario API unavailable: HTTP ${status}`)
    const data = body && typeof body === 'object' ? body as Record<string, unknown> : null
    this.code = status === 409 && data?.error === 'ROUND_CONFLICT' ? 'ROUND_CONFLICT' : null
    this.baselineUnavailable = this.code === 'ROUND_CONFLICT' && data?.detail === 'Fresh known-scope resource baseline is unavailable'
    this.definitive = [400, 401, 403, 404, 409, 422, 503].includes(status)
  }
}

export function scenarioErrorText(cause: unknown, locale: string): string {
  if (cause == null) return ''
  if (!(cause instanceof ScenarioHttpError)) return String(cause)
  if (cause.baselineUnavailable) return locale === 'zh-TW'
    ? '目前無法取得新的已知範圍資源基準，請求未被接受（HTTP 409）。'
    : 'Fresh known-scope resource baseline is unavailable; request was not accepted (HTTP 409).'
  if (cause.code === 'ROUND_CONFLICT') return locale === 'zh-TW'
    ? '輪次狀態衝突，請求未被接受（HTTP 409）。' : 'Round state conflict; request was not accepted (HTTP 409).'
  return locale === 'zh-TW' ? `情境 API 無法完成請求：HTTP ${cause.status}` : cause.message
}

export type PendingScenarioRequest = { id: string; kind: 'start' | 'cancel'; roundId: string | null }
export const PENDING_SCENARIO_KEY = 'cityverse:onprem:pending-scenario-request'
export function readPendingScenario(storage: Pick<Storage, 'getItem'>): PendingScenarioRequest | null {
  const raw = storage.getItem(PENDING_SCENARIO_KEY)
  if (!raw) return null
  const pending = JSON.parse(raw) as PendingScenarioRequest
  if (typeof pending.id !== 'string' || !pending.id || !['start', 'cancel'].includes(pending.kind)
    || !(pending.roundId === null || typeof pending.roundId === 'string')) throw new Error('Invalid persisted scenario request; reconciliation required')
  return pending
}
export function pendingScenarioResolved(pending: PendingScenarioRequest | null, snapshot: ScenarioSnapshot): boolean {
  if (!pending) return false
  return pending.kind === 'start' ? snapshot.requestId === pending.id && Boolean(snapshot.roundId)
    : snapshot.roundId === pending.roundId && ['cleaning', 'completed'].includes(snapshot.stage)
}
export function canCancelScenario(pending: PendingScenarioRequest | null, snapshot: ScenarioSnapshot | null): boolean {
  return Boolean(snapshot?.roundId && (!pending || pending.roundId === snapshot.roundId || pendingScenarioResolved(pending, snapshot)))
}

async function scenarioFetch(path: string, body?: unknown, signal?: AbortSignal): Promise<ScenarioSnapshot> {
  const response = await fetch(`${apiBaseUrl()}/api/onprem/scenario-rounds${path}`, {
    method: body ? 'POST' : 'GET', headers: { ...sessionHeaders(), ...(body ? { 'Content-Type': 'application/json' } : {}) },
    ...(body ? { body: JSON.stringify(body) } : {}), signal,
  })
  if (response.status === 401 || response.status === 403) notifyAuthorizationRequired()
  if (!response.ok) {
    // Store only allowlisted classifications, never arbitrary server detail.
    let body: unknown
    try { const raw = await response.text(); if (raw.length <= 4096) body = JSON.parse(raw) } catch { /* HTTP classification still definitive */ }
    throw new ScenarioHttpError(response.status, body)
  }
  return parseScenarioSnapshot(await response.json())
}
export const getScenarioRound = (signal?: AbortSignal) => scenarioFetch('/current?view=summary', undefined, signal)
export function startScenarioRound(request: ScenarioRequest): Promise<ScenarioSnapshot> {
  if (!request || Object.keys(request).sort().join(',') !== 'baselineUes,events,requestId,strategy'
    || typeof request.requestId !== 'string' || !request.requestId.trim() || request.requestId.length > 128
    || request.strategy !== 'ai' || !request.events
    || Object.keys(request.events).sort().join(',') !== [...SCENARIO_EVENTS].sort().join(',')) throw new Error('Invalid scenario request; only AI is enabled')
  const counts = [request.baselineUes, ...SCENARIO_EVENTS.map((key) => request.events[key])]
  if (counts.some((n) => typeof n !== 'number' || !Number.isSafeInteger(n) || n < 0 || n > MAX_SCENARIO_UES)
    || counts.reduce((sum, n) => sum + n, 0) < 1 || counts.reduce((sum, n) => sum + n, 0) > MAX_SCENARIO_UES) throw new Error('Traffic UE total must be 1–100')
  return scenarioFetch('', request)
}
export const cancelScenarioRound = (roundId: string, requestId: string) => scenarioFetch(`/${encodeURIComponent(roundId)}/cancel`, { requestId })
