import type { ServiceIntentView } from '../../../services/intent/intents'
import type { ScenarioBinding } from '../scenarioFlow'
import { factRecord } from './demoPresentation'
import { parseOperationProgress, resolveOperationProgress, type OperationProgress } from '../progress/progressState'

export type OperationPresentation = { schema: 'cityverse.intent-operation-summary/v1'; intent_id: string; operation_id: string; intent_revision: number;
  traffic_request_id: string | null; scenario_binding: ScenarioBinding | null; planned: boolean | null; installation_verified: boolean | null;
  installation_historical: boolean | null; effect_verified: boolean | null; observed_at: number | null; maximum_age_seconds: number | null }
const flag = (v: unknown) => v === true || v === false || v === null
const clock = (v: unknown) => v === null || typeof v === 'number' && Number.isFinite(v) && v >= 0
const id = (v: unknown): v is string => typeof v === 'string' && /^[A-Za-z0-9_.:-]{1,128}$/.test(v)
export function sameScenario(a: unknown, b: unknown): boolean {
  const x=factRecord(a), y=factRecord(b)
  return id(x.requestId) && id(x.roundId) && x.scenarioId === x.roundId && Number.isSafeInteger(x.generation) && Number(x.generation) > 0
    && ['roundId','scenarioId','requestId','generation'].every(key=>x[key] === y[key])
}
/** Correlate server facts against the enclosing GET identity and independent attachment. */
export function operationPresentation(intent: ServiceIntentView | null | undefined): OperationPresentation | null {
  const op=intent?.latest_operation, s=factRecord(op?.presentation_summary)
  if (!intent || !op || s.schema !== 'cityverse.intent-operation-summary/v1' || s.intent_id !== intent.intent_id || op.intent_id !== intent.intent_id
    || s.operation_id !== op.operation_id || s.intent_revision !== intent.revision || op.revision !== intent.revision
    || !['planned','installation_verified','installation_historical','effect_verified'].every(key=>flag(s[key]))
    || !clock(s.observed_at) || !clock(s.maximum_age_seconds) || !(s.traffic_request_id === null || id(s.traffic_request_id))) return null
  if (s.scenario_binding !== null || intent.scenario_binding != null) {
    if (!sameScenario(s.scenario_binding,intent.scenario_binding) || factRecord(s.scenario_binding).requestId !== s.traffic_request_id) return null
  }
  return s as OperationPresentation
}
/** Durable result for this exact operation's evaluated window, never a claim
 * that old receiver measurements still describe current network conditions. */
export function verifiedOperationWindow(intent: ServiceIntentView | null | undefined): boolean {
 const op=intent?.latest_operation, summary=operationPresentation(intent), effect=factRecord(op?.effect)
 return Boolean(op?.status === 'completed' && summary?.effect_verified === true
  && effect.evaluation_protocol_verified === true && effect.service_effect_verified === true && effect.objectives_met === true)
}
/** Operation state machine is correlated to this intent/revision. Terminal
 * outcomes survive transient telemetry; waiting/retrying never imply installation
 * or SLA success, and needs_input requires an explicit user decision.
 */
export function intentOperationProgress(intent: ServiceIntentView | null | undefined): OperationProgress | null {
 const op = intent?.latest_operation
 if (!intent || !op || op.intent_id !== intent.intent_id || (op.revision !== undefined && op.revision !== intent.revision)) return null
 const row = factRecord(op), execution = factRecord(op.execution), summary = factRecord(op.presentation_summary)
 const knownStatuses = ['accepted','queued','running','compiling','not_started','waiting_evidence','retrying','needs_input','needs_definition','succeeded','completed','ready','stopped','failed','cancelled','recovery_required','traffic_admission_failed']
 const measurementWait = op.stage === 'needs_measurement' && ['needs_definition','blocked'].includes(op.status)
  && parseOperationProgress(row.operationProgress)?.status === 'waiting_evidence'
 const legacyStatus = measurementWait ? 'waiting_evidence' : op.status === 'blocked' ? 'blocked' : knownStatuses.includes(op.status) ? op.status : op.stage ?? op.status
 return resolveOperationProgress(row.operationProgress ?? summary.operationProgress ?? execution.operationProgress,
  legacyStatus, op.stage ?? 'intent_operation')
}
