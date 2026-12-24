import { api, withQuery } from '../../../services/apiPaths'
import { SCENARIO_SLICES, type ServiceProfileId } from '../../../domain/scenarios'
import { scenarioRead, freshTimestamp } from '../onpremScenarios'
import { parseActionSummary, type ActionSummary } from './actionEvidence'
import {parseDiscussion,type DiscussionView,type DomainRole} from '../../../services/intent/discussion'

export type QosSample = {
  id: string; sequence: number; roundId: string; generation: number; scenario: ServiceProfileId; slice: string; stage: string | null
  startedAt: string | null; finishedAt: string | null; observedAt: string | null
  receivedUplinkMbps: number | null; receivedDownlinkMbps: number | null; rttMs: number | null; rttP95Ms: number | null
  lossPercent: number | null; packets: number | null; lostPackets: number | null; sampleCount: number
  source: string; quality: 'observed' | 'missing'; comparisonFingerprint: string | null; policyRevision: number | null
  targets?: QosTargets | null; assessment?: QosAssessment
  rtt?: { status: 'observed' | 'missing' | 'timeout' | 'unsupported'; source: string; statistic: 'mean'; sampleCount: number
    transmitted: number; received: number; startedAt: string | null; finishedAt: string | null; reason: string | null
    validUeCount?: number; expectedUeCount?: number; relation?: 'adjacent-probe-window'; sameTrafficWindow?: boolean } | null
}
export type QosMetric = 'receivedUplinkMbps' | 'receivedDownlinkMbps' | 'rttMs' | 'lossPercent'
export type AgentRole = DomainRole
export type TargetRef = { mapNodeId: 'gnb' | 'amf' | 'smf' | 'pcf' | 'nssf' | 'udm-ausf' | 'nrf' | 'upf' | 'dn'
  scenario: string | null; slice: string | null; workloadRef: string | null; podUid: string | null; shared: boolean }
export function validTargetRefs(value: unknown): value is TargetRef[] {
  return Array.isArray(value) && value.length <= 100 && value.every((v) => v &&
    ['gnb', 'amf', 'smf', 'pcf', 'nssf', 'udm-ausf', 'nrf', 'upf', 'dn'].includes(v.mapNodeId) && typeof v.shared === 'boolean'
    && [v.scenario, v.slice, v.workloadRef, v.podUid].every((s) => s === null || (typeof s === 'string' && s.length <= 512)))
}
export type MetricVerdict = 'met' | 'not_met' | 'unknown'
export type QosTargets = { revision: string; source: string; scenario: string; slice: string; scope: 'scenario-total'
  throughputStatistic: 'sum'; rttStatistic: 'mean'; lossStatistic: 'packet-ratio'
  minUplinkMbps: number | null; minDownlinkMbps: number | null; maxRttMs: number | null; maxLossPercent: number | null }
export type QosAssessment = { status: MetricVerdict; reason: string; metrics: Record<QosMetric, MetricVerdict> }
export type AgentEvent = {
  sequence: number; callId: string | null; cycle: number | null; role: string | null; phase: string | null
  tool: string | null; status?: string | null; at: string | number | null; startedAt: string | number | null
  endedAt: string | number | null; durationMs?: number | null; inputSummary: unknown; outputSummary: unknown
  actionId?: string | null; relation?: string; evidenceRef?: string | null; targetRefs?: TargetRef[]
}
type CityDemand = {
  demandId: string; ueId: string; state: string; position?: {x:number; y:number} | null
  useCase?: keyof typeof import('../../../services/intent/cityDemandWorkspace').useCases
  priority?: string; qualityLevel?: string; continuityRequirement?: string
  direction?: string; offeredBps?: number; actualGnbId?: string; expectedGnbId?: string
  upfId?: string; applicationSite?: string; pduEstablished?: boolean
}
type CitySnapshot = {
  policy: import('../../../services/intent/cityDemandWorkspace').DecisionPolicy
  demands: CityDemand[]; decisionId?: string
  sites?: Record<string, {tier:string; applications:number; maxApplications:number; requestedMillicores:number | null
    budgetMillicores:number; requestedMemoryBytes:number | null; budgetMemoryBytes:number; unknown?:string}>
  nfs?: Array<{nf:string; pods:number; cpuUtil:number | null; throttleRatio:number | null; verdict:string}>
  scale?: {component:string; before:{readyReplicas:number}; after:{readyReplicas:number}}
}
export type AgentStep = {
  agent:string; phase:string; running:boolean; error?:string; seconds?:number; requests?:number; model?:string; summary:string
  issues?:Array<{ueId:string; metric:string; severity:string}>
  proposals?:Array<{candidateId:string; rationale?:string; expectedEffect?:string}>
  reviews?:Array<{candidateId:string; verdict:string; reason?:string; reasonCode?:string}>
  toolCount?:number; tools?:Array<{name:string; ms:number|null; failed:boolean; blocked:boolean}>
}
type ImpactSummary = {weighted:number; weightedFulfilment:number; jain:number|null; worstUe:string; worst:number}
export type RoundDecision = {
  winnerChanges?:string[]
  decisionPolicy?:CitySnapshot['policy']
  source?:{models:Array<{requested:string|null;reported:string|null}>; protocol:string|null}
  assessment?:{
    route:string; originalCandidateId?:string
    feasibility:{status:string; gapBps:number|null; hotspots?:Record<string,{predictedUtilization:number}>
      restrictions?:{ueId:string;capKbps:number;decisionsSinceRestriction:number;escalationRequired:boolean;recoveryCandidateId?:string|null}[]}
    ranking?:{candidateId:string;kind:string;gain:number;harm:number;cost:number;score:number}[]
  }
  impact?:{
    compared:number; total:number; before:ImpactSummary|null; after:ImpactSummary|null
    status?:'complete'|'insufficient'; utilityDelta?:number|null; affectedUeCount?:number; priorCpuPressurePercent?:number|null
    collateralUes?:string[]; newViolations?:string[]; violationUeSeconds:number|null
    perUe?:{ueId:string;before:number|null;after:number|null;priorSignals?:{indications:string[]}[]}[]
  }
  phase?:string; measurementState?:string
  trace?:{pending?:string; steps?:AgentStep[]; timedOut?:boolean
    receipt?:{ueId?:string; actualGnbId?:string; applicationSite?:string; slotId?:string; site?:string; state?:string
      beforeAmbrKbps?:{ul:number;dl:number}; afterAmbrKbps?:{ul:number;dl:number}}
    comparisons?:Array<{
    ue:string; metric:string; before:number|null; after:number|null; target:number; metAfter:boolean|null
  }>} | null
  applied?: boolean | null
  gnbLoad?: Record<string,{capacityMbps:number | null; utilization:number | null; bottleneck?:string}>
  accessOptions?: Record<string,{currentGnbId:string; siteOptions:Array<{site:string; current:boolean; modelRttMs:number | null}>
    upfOptions?:Array<{upfId:string; site:string; accepting:boolean; deployed:boolean; modelRttMsWithApp:number | null; utilization:number | null}>}>
  evidence?: {candidates?:Array<{id:string; kind:string; ueId?:string}>; validationError?:string; negotiationOutcome?:string; negotiation?:{
    totals?:{modelCalls:number; toolCalls:number; inputTokens:number; outputTokens:number; attemptsWithoutUsage:number; seconds:number}
    arbitration?:{candidateId:string; reason:string}
  }}

  id: string; cycle: number; action: string | null; reason: string | null; outcome: string | null; improvementPercent: number | null
  beforeRef: string | null; afterRef: string | null; actionRef: string | null
  at?: string | null; beforeSampleIds?: string[]; afterSampleIds?: string[]; scenario?: string | null
  /** 'insufficient_samples': the AI held without calling the model because a UE had too few samples; insufficientSamples gives each demand's counts. */
  skipReason?: string | null; insufficientSamples?: Record<string, { rate: number; probes: number }>
}
export type RoundChange = {
  id: string; kind: string; requested: boolean | null; accepted: boolean | null; installed: boolean | null; effectVerified: boolean | null
  profileId: string | null; policyRevision: number | null; podChange: 'unknown'; scenario?: string | null
  before?: QerEvidenceSummary | null; after?: QerEvidenceSummary | null
  decisionId?: string | null; cycle?: number | null; at?: string | null
  beforeSampleIds?: string[]; afterSampleIds?: string[]
  state?: 'installed' | 'restored' | 'unknown'; restorationVerified?: boolean | null; restoredAt?: string | null
}
export type QerEvidenceSummary = {
  profileId: string | null; uplinkKbps: { min: number; max: number } | null; downlinkKbps: { min: number; max: number } | null
  ueCount: number | null; source: 'native-qer-before' | 'installed-policy-receipt'; state: 'observed' | 'installed'
}
export type VerdictState = 'met' | 'not_met' | 'undecided'
/** The backend's own judgement (echo-probe p95 and loss ratio, receiver rate): the only source of any met / not-met count. */
export type RoundVerdict = {
  schemaVersion: 'cityverse.round-verdict/v1'; overall: VerdictState; counts: Record<VerdictState, number>
  perUe: Array<{ demandId: string; ueId: string; verdict: VerdictState; reason: string | null; observedAt: string | null
    failedMetrics?: Array<'rate' | 'rtt_p95' | 'loss'>
    /** The newest window disagrees with `verdict`, but the change is not confirmed yet (two consecutive evaluations are needed). */
    pending?: 'met' | 'not_met' | null
    latest?:VerdictState; confirmation?:{required:number;remaining:number}|null
    /** value is the aggregate over the last sampleCount samples (RTT p95 median, loss total lost / total sent, rate median). */
    metrics?: Array<{ metric: string; key?: string | null; target: number; value: number | null; met: boolean | null
      sampleCount?: number; windowFrom?: string | null; windowTo?: string | null }> }>
}
export const failedMetricLabels = { rtt_p95: 'RTT 超標', loss: '遺失率超標', rate: '速率不足' } as const
export type RoundObservability = {
  iterationControl?:{paused:boolean;revision:number;changedAt?:string;reviewedOperationId?:string}
  humanHandoff?:{operationId:string;action:string;reasonCode:string;reason:string;at:string}|null
  intentLifecycleState?:string
  intentReport?:{
    fulfilmentStatus:string;measurementState:VerdictState;contractIntentId?:string;reasonCodes?:string[]
    recovery?:{status:string;reasonCode?:string;demandId:string;targetIds:string[];decisionId?:string;fulfilledAt:string;degradedAt:string}
    children?:Record<string,{intentId:string;expectationId:string;measurementState:VerdictState;reasonCodes:string[]
      targets:{targetId:string;metric:string;comparator:'lte'|'gte';threshold:number;unit:string;measurementState:VerdictState;reasonCode?:string
        evidence:{value:number|null;sampleCount:number;minimumSamples:number;windowFrom:string|null;windowTo:string|null}}[]}>
  }
  orchestration?:DiscussionView
  verdict?: RoundVerdict
  city?: CitySnapshot
  schemaVersion: 'cityverse.round-observability/v1'; roundId: string; generation: number; observedAt: string | null
  agent: { role?: string | null; phase?: string | null; tool?: string | null; status?: string | null; cycle?: number | null
    callId?: string | null; startedAt?: string | number | null; updatedAt?: string | number | null; targetRefs?: TargetRef[] } | null
  decisions: RoundDecision[]; changes: RoundChange[]; latestQos: QosSample[]
  actions?: ActionSummary[]
  nodeStates?: unknown[]
  capabilities: { podScaling: boolean; qerPolicy: boolean }
}
export type CursorPage<T> = { nextCursor: number; hasMore: boolean; gap: boolean } & T
export type RoundObservationView = {
  orchestration?:DiscussionView
  schemaVersion: 'cityverse.round-observation-view/v1'; roundId: string; generation: number; sequence: number
  observability: RoundObservability; measurements: CursorPage<{ samples: QosSample[] }>
}

const integer = (v: unknown): v is number => Number.isSafeInteger(v) && Number(v) >= 0
const numberOrNull = (v: unknown) => v === null || (typeof v === 'number' && Number.isFinite(v) && v >= 0)
const timestamp = (v: unknown) => v === null || (typeof v === 'string' && Number.isFinite(Date.parse(v)))
const validSampleRefs = (refs: unknown) => refs === undefined || (Array.isArray(refs) && refs.length <= 6 && refs.every((ref) => typeof ref === 'string' && ref.length <= 512))
const qosMetrics: QosMetric[] = ['receivedUplinkMbps', 'receivedDownlinkMbps', 'rttMs', 'lossPercent']
const verdicts = ['met', 'not_met', 'unknown']
function validQosTargets(t: QosTargets | null | undefined, sample: QosSample): boolean {
  return t == null || Boolean(t && typeof t.revision === 'string' && typeof t.source === 'string'
    && t.scenario === sample.scenario && t.slice === sample.slice && t.scope === 'scenario-total'
    && t.throughputStatistic === 'sum' && t.rttStatistic === 'mean' && t.lossStatistic === 'packet-ratio'
    && [t.minUplinkMbps, t.minDownlinkMbps, t.maxRttMs, t.maxLossPercent].every(numberOrNull)
    && (t.maxLossPercent === null || t.maxLossPercent <= 100))
}

function validQerSummary(summary: QerEvidenceSummary | null | undefined): boolean {
  return summary == null || Boolean(summary && (summary.profileId === null || (typeof summary.profileId === 'string' && summary.profileId.length <= 160))
    && [summary.uplinkKbps, summary.downlinkKbps].every((range) => range === null || (range && numberOrNull(range.min) && numberOrNull(range.max)
      && range.min !== null && range.max !== null && range.min <= range.max && range.max <= 1e12))
    && (summary.ueCount === null || (integer(summary.ueCount) && summary.ueCount <= 500))
    && ['native-qer-before', 'installed-policy-receipt'].includes(summary.source) && ['observed', 'installed'].includes(summary.state))
}

export function parseQosSample(value: unknown, roundId: string, generation: number): QosSample {
  const s = value as QosSample
  if (!s || typeof s.id !== 'string' || !s.id || !integer(s.sequence) || s.roundId !== roundId || s.generation !== generation
    || !(s.scenario in SCENARIO_SLICES) || typeof s.slice !== 'string'
    || (s.stage !== null && typeof s.stage !== 'string') || typeof s.source !== 'string' || !['observed', 'missing'].includes(s.quality)
    || ![s.startedAt, s.finishedAt, s.observedAt].every(timestamp)
    || ![s.receivedUplinkMbps, s.receivedDownlinkMbps, s.rttMs, s.rttP95Ms, s.lossPercent, s.packets, s.lostPackets].every(numberOrNull)
    || !integer(s.sampleCount) || (s.policyRevision !== null && !integer(s.policyRevision))
    || (s.lossPercent !== null && s.lossPercent > 100)
    || (s.rttP95Ms !== null && s.sampleCount < 20)
    || (s.comparisonFingerprint !== null && typeof s.comparisonFingerprint !== 'string')
    || !validQosTargets(s.targets, s)
    || (s.assessment !== undefined && (!s.assessment || !verdicts.includes(s.assessment.status)
      || typeof s.assessment.reason !== 'string' || !s.assessment.metrics || qosMetrics.some((k) => !verdicts.includes(s.assessment!.metrics[k]))))
    || (s.rtt != null && (!['observed', 'missing', 'timeout', 'unsupported'].includes(s.rtt.status) || s.rtt.statistic !== 'mean'
      || typeof s.rtt.source !== 'string' || ![s.rtt.sampleCount, s.rtt.transmitted, s.rtt.received].every(integer)
      || s.rtt.received > s.rtt.transmitted || s.rtt.sampleCount > s.rtt.received || ![s.rtt.startedAt, s.rtt.finishedAt].every(timestamp)
      || [s.rtt.validUeCount, s.rtt.expectedUeCount].some((n) => n !== undefined && (!integer(n) || n > 500))
      || (s.rtt.sameTrafficWindow !== undefined && typeof s.rtt.sameTrafficWindow !== 'boolean')
      || (s.rtt.relation !== undefined && s.rtt.relation !== 'adjacent-probe-window')))) throw new Error('Invalid QoS observation')
  return s
}

/** One malformed decision is dropped on its own; it must not fail the whole view. */
function validDecision(d: RoundDecision): boolean {
  return Boolean(d && typeof d.id === 'string' && (d.reason === null || typeof d.reason === 'string') && integer(d.cycle)
    && (d.action === null || typeof d.action === 'string') && validSampleRefs(d.beforeSampleIds) && validSampleRefs(d.afterSampleIds))
}

export function parseObservation(value: unknown, roundId: string, generation: number): RoundObservability {
  const v = value as RoundObservability
  if (!v || v.schemaVersion !== 'cityverse.round-observability/v1' || v.roundId !== roundId || v.generation !== generation
    || !Array.isArray(v.latestQos) || !Array.isArray(v.decisions) || !Array.isArray(v.changes)
    || !v.capabilities || typeof v.capabilities.podScaling !== 'boolean' || typeof v.capabilities.qerPolicy !== 'boolean'
    || !timestamp(v.observedAt) || v.decisions.length > 1000 || v.changes.length > 2000
    || (v.actions !== undefined && (!Array.isArray(v.actions) || v.actions.length > 400))
    || (v.agent !== null && (!v.agent || (v.agent.phase != null && typeof v.agent.phase !== 'string') || (v.agent.status != null && typeof v.agent.status !== 'string')))
    || (v.agent?.targetRefs !== undefined && !validTargetRefs(v.agent.targetRefs))
    || (v.nodeStates !== undefined && (!Array.isArray(v.nodeStates) || v.nodeStates.length > 256))
    || (v.verdict !== undefined && (!v.verdict || v.verdict.schemaVersion !== 'cityverse.round-verdict/v1' || !Array.isArray(v.verdict.perUe)
      || !['met', 'not_met', 'undecided'].includes(v.verdict.overall)))
    || v.changes.some((c) => !c || typeof c.id !== 'string' || typeof c.kind !== 'string'
      || ![c.requested, c.accepted, c.installed, c.effectVerified].every((n) => n === null || typeof n === 'boolean')
      || !validQerSummary(c.before) || !validQerSummary(c.after) || !validSampleRefs(c.beforeSampleIds) || !validSampleRefs(c.afterSampleIds)
      || (c.after != null && (c.installed !== true || c.after.state !== 'installed' || c.after.source !== 'installed-policy-receipt'))
      || (c.state !== undefined && !['installed', 'restored', 'unknown'].includes(c.state))
      || (c.restorationVerified != null && typeof c.restorationVerified !== 'boolean')
      || (c.restoredAt !== undefined && !timestamp(c.restoredAt)))) throw new Error('Invalid round observability')
  v.decisions = v.decisions.filter(validDecision)
  v.latestQos.forEach((s) => parseQosSample(s, roundId, generation))
  v.actions?.forEach(parseActionSummary)
  return v
}

function checkPage(page: CursorPage<unknown>, rows: { sequence: number }[], after: number) {
  if (!page || !Array.isArray(rows) || rows.length > 100 || !integer(page.nextCursor)
    || typeof page.hasMore !== 'boolean' || typeof page.gap !== 'boolean' || (page.hasMore && !rows.length))
    throw new Error('Invalid observation page')
  // Filtered pages can skip sequence numbers. The cursor still belongs to the last row returned.
  let cursor = after
  for (const row of rows) {
    if (!row || !integer(row.sequence) || row.sequence <= cursor) throw new Error('Invalid observation sequence')
    cursor = row.sequence
  }
  if (page.nextCursor !== cursor) throw new Error('Invalid observation cursor')
}
export async function readAgentEvents(roundId: string, after: number, signal: AbortSignal, filter: { cycle?: number | null; actionId?: string | null; callId?: string | null; role?: AgentRole | null } = {}) {
  const params = new URLSearchParams({ roundId, after: String(after), limit: '100' })
  if (filter.cycle != null) params.set('cycle', String(filter.cycle))
  if (filter.actionId) params.set('actionId', filter.actionId)
  if (filter.callId) params.set('callId', filter.callId)
  if (filter.role) params.set('role', filter.role)
  const page = await scenarioRead<CursorPage<{ schemaVersion: string; roundId: string; events: AgentEvent[]; orchestration?: DiscussionView }>>(withQuery(api.events,params), signal)
  if (page?.schemaVersion !== 'cityverse.discussion-events/v1' || page.roundId !== roundId) throw new Error('Invalid discussion events')
  checkPage(page, page.events, after)
  if(page.orchestration!==undefined)page.orchestration=parseDiscussion(page.orchestration)
  if (page.events.some((e) => (e.status != null && typeof e.status !== 'string') || (e.durationMs !== undefined && !numberOrNull(e.durationMs))
    || (e.targetRefs !== undefined && !validTargetRefs(e.targetRefs)))) throw new Error('Invalid agent events')
  if (page.events.some((e) => (filter.cycle != null && e.cycle !== filter.cycle) || (filter.callId && e.callId !== filter.callId)
    || (filter.actionId && e.actionId !== filter.actionId) || (filter.role && e.role !== filter.role))) throw new Error('Foreign action log')
  return page
}
function parseMeasurements(page: CursorPage<{ samples: QosSample[] }>, roundId: string, generation: number, after: number) {
  checkPage(page, page?.samples, after)
  page.samples.forEach((s) => parseQosSample(s, roundId, generation))
  return page
}

export async function readObservationView(roundId: string, generation: number|null, after: number, signal: AbortSignal): Promise<RoundObservationView> {
  const value = await scenarioRead<RoundObservationView>(withQuery(api.observationView,{roundId,after,limit:generation===null?1:100,view:'current'}), signal)
  // This sequence is the persisted source, not a global clock for live Agent
  // or topology overlays. Their original timestamps remain in the subviews.
  if (!value || value.schemaVersion !== 'cityverse.round-observation-view/v1' || value.roundId !== roundId
    || !integer(value.generation) || (generation!==null&&value.generation!==generation) || !integer(value.sequence)) throw new Error('Invalid observation view')
  // The history selector has only a round ID. Validate all nested records against the returned generation.
  generation=value.generation
  parseObservation(value.observability, roundId, generation)
  parseMeasurements(value.measurements, roundId, generation, after)
  if(value.orchestration!==undefined){
    value.orchestration=parseDiscussion(value.orchestration)
    value.observability={...value.observability,orchestration:value.orchestration}
  }
  return value
}

export function mergeObservationRows<T extends { sequence: number }>(current: T[], incoming: T[], limit: number): T[] {
  return [...new Map([...current, ...incoming].map((row) => [row.sequence, row])).values()]
    .sort((a, b) => a.sequence - b.sequence).slice(-limit)
}
export const qosSampleFresh = (sample: QosSample | null, now: number) => Boolean(sample?.quality === 'observed' && freshTimestamp(sample.observedAt, now))

export function qosMetricTarget(sample: QosSample | null, key: QosMetric): number | null {
  if (!sample?.targets || !validQosTargets(sample.targets, sample)) return null
  return sample.targets[{ receivedUplinkMbps: 'minUplinkMbps', receivedDownlinkMbps: 'minDownlinkMbps', rttMs: 'maxRttMs', lossPercent: 'maxLossPercent' }[key] as 'minUplinkMbps']
}
export function qosMetricVerdict(sample: QosSample | null, key: QosMetric, now: number, historical = false): MetricVerdict {
  const target = qosMetricTarget(sample, key), measured = sample?.[key]
  if (!sample || sample.quality !== 'observed' || (!historical && !qosSampleFresh(sample, now)) || target === null || measured == null
    || (key === 'lossPercent' && (!sample.packets || sample.lostPackets === null))
    || (key === 'rttMs' && (sample.rtt?.status !== 'observed' || sample.rtt.statistic !== 'mean' || !sample.rtt.sampleCount
      || sample.rtt.sameTrafficWindow === false || (!historical && !freshTimestamp(sample.rtt.finishedAt, now))
      || (sample.rtt.expectedUeCount !== undefined && sample.rtt.validUeCount !== sample.rtt.expectedUeCount)))) return 'unknown'
  const recorded = sample.assessment?.metrics[key] ?? 'unknown'
  const meets = key === 'receivedUplinkMbps' || key === 'receivedDownlinkMbps' ? measured >= target : measured <= target
  return (recorded === 'met' && meets) || (recorded === 'not_met' && !meets) ? recorded : 'unknown'
}

export type ObservationState = { data: RoundObservability | null; events: AgentEvent[]; samples: QosSample[]; error: string; gap: boolean; truncated: boolean }
