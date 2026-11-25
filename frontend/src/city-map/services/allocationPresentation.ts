/** Public continuous-city views. Native identities and success are never inferred here. */
export type CapabilityStatus = 'configured' | 'not_configured' | 'unavailable'
export interface AllocationCapability { action: string; status: CapabilityStatus; reasonCode: string | null }
export interface AllocationSummary {
  schemaVersion: 'cityverse.city-allocation/v1'; allocationId: string; revision: number
  mode: 'continuous'; status: 'active' | 'releasing' | 'released'
  activeDemandId: string | null; recoveryRequired: boolean; capabilities: AllocationCapability[]
}
export interface DemandSummary {
  demandId: string; roundId: string; revision: number; status: string
  continuityPolicy: {allowSessionRebuild: boolean; maximumInterruptionSeconds: number | null}
  executionOutcome: 'unknown' | 'succeeded' | 'failed' | 'cancelled'; reasonCode: string | null
}
export interface NativeRef { uid: string; epoch: string; configurationDigest: string }
export interface ResourceSummary {
  resourceId: string; kind: 'node' | 'site' | 'gnb' | 'upf' | 'application'
  status: string; phase: string; existence: 'present' | 'absent' | 'unknown'
  readiness: 'ready' | 'not_ready' | 'unknown'; nativeRef: NativeRef | null
  observedAt: string | null; evidenceRef: string | null; reasonCode: string | null
}
export type SessionVerdict = 'unknown' | 'passed' | 'failed'
export interface SessionPath { gnbId: string | null; upfId: string | null; endpointId: string | null }
export interface SessionAccess {
  bindingId: string; deviceId: string
  status: 'pending' | 'admitting' | 'serving' | 'retiring' | 'retired' | 'recovery_required'
  phase: string; expectedPath: {gnbId: string; upfId: string; endpointId: string}; actualPath: SessionPath
  interruption: {startedAt: string | null; deadlineAt: string | null; elapsedSeconds: number}
  verdicts: {registration: SessionVerdict; pdu: SessionVerdict; routing: SessionVerdict; receiver: SessionVerdict}
  observedAt: string | null; reasonCode: string | null
}
export interface AllocationContext {
  schemaVersion: 'cityverse.allocation-context/v1'; allocationId: string; revision: number
  demand: DemandSummary | null; declarations: Array<{id: string}>; resources: ResourceSummary[]; sessions: SessionAccess[]
  capabilities: AllocationCapability[]; evidenceGaps: Array<{resourceId: string; reasonCode: string}>
  capturedAt: string; complete: boolean
}
export interface AllocationReceipt {
  schemaVersion: 'cityverse.allocation-receipt/v1'; allocationId: string; demandId: string | null
  roundId: string | null; operationId: string; status: string; phase: string; reasonCode: string | null
  recoveryRequired: boolean
}

const record = (value: unknown): Record<string, unknown> => {
  if (!value || typeof value !== 'object' || Array.isArray(value)) throw Error('allocation_response_invalid')
  return value as Record<string, unknown>
}
const id = (value: unknown): string => {
  if (typeof value !== 'string' || !value.trim() || value !== value.trim() || value.length > 128) throw Error('allocation_identity_invalid')
  return value
}
const revision = (value: unknown): number => {
  if (!Number.isSafeInteger(value) || (value as number) < 1) throw Error('allocation_revision_invalid')
  return value as number
}
const nullableId = (value: unknown): string | null => value === null ? null : id(value)
const reason = (value: unknown): string | null => value === null ? null : id(value)
const oneOf = <T extends string>(value: unknown, choices: readonly T[]): T => {
  if (typeof value !== 'string' || !choices.includes(value as T)) throw Error('allocation_enum_invalid')
  return value as T
}
const time = (value: unknown): string => {
  if (typeof value !== 'string' || !Number.isFinite(Date.parse(value))) throw Error('allocation_time_invalid')
  return value
}
const digest = (value: unknown): string => {
  if (typeof value !== 'string' || !/^sha256:[0-9a-f]{64}$/.test(value)) throw Error('allocation_digest_invalid')
  return value
}
const nativeRef = (value: unknown): NativeRef | null => {
  if (value === null || value === undefined) return null
  try {
    const item = record(value)
    return {uid: id(item.uid), epoch: id(item.epoch), configurationDigest: digest(item.configurationDigest)}
  } catch {
    // An opaque or malformed reference is not evidence of native readiness.
    return null
  }
}
const nonnegativeCount = (value: unknown): number => {
  if (!Number.isSafeInteger(value) || (value as number) < 0) throw Error('allocation_count_invalid')
  return value as number
}
const sessionPath = (value: unknown, actual: boolean): SessionPath => {
  const item = record(value)
  return {gnbId: actual ? nullableId(item.gnbId) : id(item.gnbId),
    upfId: actual ? nullableId(item.upfId) : id(item.upfId),
    endpointId: actual ? nullableId(item.endpointId) : id(item.endpointId)}
}
const sessionAccess = (value: unknown): SessionAccess => {
  const item = record(value)
  if (item.schemaVersion !== 'cityverse.session-access/v1') throw Error('allocation_session_invalid')
  const interruption = record(item.interruption)
  const verdicts = record(item.verdicts)
  const startedAt = interruption.startedAt === null ? null : time(interruption.startedAt)
  const deadlineAt = interruption.deadlineAt === null ? null : time(interruption.deadlineAt)
  const elapsedSeconds = nonnegativeCount(interruption.elapsedSeconds)
  if ((startedAt === null) !== (deadlineAt === null) || (startedAt === null && elapsedSeconds !== 0)) throw Error('allocation_interruption_invalid')
  return {bindingId: id(item.bindingId), deviceId: id(item.deviceId),
    status: oneOf(item.status, ['pending', 'admitting', 'serving', 'retiring', 'retired', 'recovery_required'] as const),
    phase: oneOf(item.phase, ['waiting_infrastructure', 'admission_reserved', 'admission_installed', 'ran_connecting',
      'registered', 'pdu_established', 'binding_verified', 'receiver_verified', 'verify_destination',
      'stop_owned_flows', 'close_old_admission', 'retire_owned_session_and_context', 'confirm_absence', 'retired'] as const),
    expectedPath: sessionPath(item.expectedPath, false) as SessionAccess['expectedPath'],
    actualPath: sessionPath(item.actualPath, true),
    interruption: {startedAt, deadlineAt, elapsedSeconds},
    verdicts: {registration: oneOf(verdicts.registration, ['unknown', 'passed', 'failed'] as const),
      pdu: oneOf(verdicts.pdu, ['unknown', 'passed', 'failed'] as const),
      routing: oneOf(verdicts.routing, ['unknown', 'passed', 'failed'] as const),
      receiver: oneOf(verdicts.receiver, ['unknown', 'passed', 'failed'] as const)},
    observedAt: item.observedAt === null ? null : time(item.observedAt), reasonCode: reason(item.reasonCode)}
}
const capabilities = (value: unknown): AllocationCapability[] => {
  if (!Array.isArray(value)) throw Error('allocation_capabilities_invalid')
  return value.map(raw => {
    const item = record(raw)
    return {action: id(item.action), status: oneOf(item.status, ['configured', 'not_configured', 'unavailable'] as const), reasonCode: reason(item.reasonCode)}
  })
}

export function parseAllocationSummary(value: unknown): AllocationSummary {
  const row = record(value)
  if (row.schemaVersion !== 'cityverse.city-allocation/v1' || row.mode !== 'continuous' || typeof row.recoveryRequired !== 'boolean') throw Error('allocation_response_invalid')
  return {schemaVersion: row.schemaVersion, allocationId: id(row.allocationId), revision: revision(row.revision),
    mode: row.mode, status: oneOf(row.status, ['active', 'releasing', 'released'] as const),
    activeDemandId: nullableId(row.activeDemandId), recoveryRequired: row.recoveryRequired,
    capabilities: capabilities(row.capabilities)}
}

export function parseAllocationContext(value: unknown): AllocationContext {
  const row = record(value)
  if (row.schemaVersion !== 'cityverse.allocation-context/v1' || typeof row.complete !== 'boolean'
      || !Array.isArray(row.declarations) || !Array.isArray(row.resources)
      || !Array.isArray(row.sessions) || !Array.isArray(row.evidenceGaps)) throw Error('allocation_context_invalid')
  const demand = row.demand === null ? null : (() => {
    const item = record(row.demand)
    if (item.schemaVersion !== 'cityverse.city-demand/v1') throw Error('allocation_demand_invalid')
    const continuity = record(item.continuityPolicy)
    const maximumInterruptionSeconds = continuity.maximumInterruptionSeconds
    const retainOnly = continuity.allowSessionRebuild === false && maximumInterruptionSeconds === null
    const historical = continuity.allowSessionRebuild === true && typeof maximumInterruptionSeconds === 'number'
      && Number.isFinite(maximumInterruptionSeconds) && maximumInterruptionSeconds > 0 && maximumInterruptionSeconds <= 300
    if (!retainOnly && !historical) throw Error('allocation_continuity_invalid')
    return {demandId: id(item.demandId), roundId: id(item.roundId), revision: revision(item.revision),
      status: oneOf(item.status, ['accepted', 'planning_infrastructure', 'preparing_infrastructure', 'admitting_sessions', 'measuring', 'operating', 'blocked', 'recovery_required', 'draining_demand', 'released'] as const),
      continuityPolicy: {allowSessionRebuild: continuity.allowSessionRebuild as boolean,
        maximumInterruptionSeconds: maximumInterruptionSeconds as number | null},
      executionOutcome: oneOf(item.executionOutcome, ['unknown', 'succeeded', 'failed', 'cancelled'] as const), reasonCode: reason(item.reasonCode)}
  })()
  const resources = row.resources.map(raw => {
    const item = record(raw)
    if (item.schemaVersion !== 'cityverse.city-resource/v1') throw Error('allocation_resource_invalid')
    return {resourceId: id(item.resourceId), kind: oneOf(item.kind, ['node', 'site', 'gnb', 'upf', 'application'] as const),
      status: oneOf(item.status, ['inactive', 'provisioning', 'ready', 'draining', 'removing', 'unknown', 'failed'] as const),
      phase: id(item.phase), existence: oneOf(item.existence, ['present', 'absent', 'unknown'] as const),
      readiness: oneOf(item.readiness, ['ready', 'not_ready', 'unknown'] as const), nativeRef: nativeRef(item.nativeRef),
      observedAt: item.observedAt === null ? null : time(item.observedAt),
      evidenceRef: item.evidenceRef === null ? null : id(item.evidenceRef), reasonCode: reason(item.reasonCode)}
  })
  return {schemaVersion: row.schemaVersion, allocationId: id(row.allocationId), revision: revision(row.revision),
    demand, declarations: row.declarations.map(raw => ({id: id(record(raw).id)})), resources,
    sessions: row.sessions.map(sessionAccess),
    capabilities: capabilities(row.capabilities), evidenceGaps: row.evidenceGaps.map(raw => {
      const item = record(raw); return {resourceId: id(item.resourceId), reasonCode: id(item.reasonCode)}
    }), capturedAt: time(row.capturedAt), complete: row.complete}
}

export type RuntimeState = 'planned' | 'activating' | 'ready' | 'inactive' | 'draining' | 'failed' | 'unknown'
export function resourceState(resource: ResourceSummary, contextComplete: boolean): RuntimeState {
  if (resource.status === 'failed') return 'failed'
  if (resource.status === 'draining' || resource.status === 'removing') return 'draining'
  if (resource.status === 'provisioning') return 'activating'
  if (!contextComplete) return 'unknown'
  if (resource.status === 'inactive' && resource.existence === 'absent') return 'inactive'
  if (resource.existence === 'unknown' || resource.readiness === 'unknown') return 'unknown'
  if (resource.status === 'ready' && resource.existence === 'present' && resource.readiness === 'ready'
      && nativeRef(resource.nativeRef) !== null && resource.observedAt && resource.evidenceRef) return 'ready'
  return 'unknown'
}
export function interruptionLabel(session: SessionAccess, maximumSeconds: number | null): string {
  const state = session.interruption
  const budget = maximumSeconds === null ? '預算待確認' : `預算 ${maximumSeconds} 秒`
  if (state.startedAt === null || state.deadlineAt === null) return `未記錄中斷；${budget}`
  return `中斷 ${state.elapsedSeconds} 秒／${budget}，期限 ${new Date(state.deadlineAt).toLocaleString('zh-TW')}`
}
export const runtimeLabels: Record<RuntimeState, string> = {
  planned: '已規劃，尚無 runtime', activating: '啟用中', ready: '原生就緒（SLA 未確認）',
  inactive: '已確認未啟用', draining: '排空中', failed: '失敗', unknown: '待確認',
}
export function receiptMessage(receipt: AllocationReceipt): string {
  if (receipt.recoveryRequired || receipt.status === 'recovery_required') return '操作待恢復；須先核對原生寫入結果。'
  if (receipt.status === 'blocked') return '操作受阻；請查看原因與進度。'
  if (receipt.status === 'failed' || receipt.status === 'cancelled') return '操作未完成。'
  if (receipt.status === 'completed') return '操作回條顯示完成；部署、路徑與 SLA 仍須各自核對。'
  return '需求已受理，正在等待後續規劃、執行或讀回。'
}
