import { operationStatus, statusMeta } from '../../../theme/status'
export const progressStatuses = ['accepted', 'running', 'waiting_evidence', 'retrying', 'needs_input', 'succeeded', 'failed'] as const
export type ProgressStatus = typeof progressStatuses[number]
export interface OperationProgress { status: ProgressStatus; phase: string; waitingFor: string | null; retryAfterSeconds: number | null; reasonCode?: string | null }
const object = (v: unknown): Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v) ? v as Record<string, unknown> : {}
const machineCode = (v: unknown): v is string => typeof v === 'string' && /^[A-Za-z][A-Za-z0-9_.:-]{0,127}$/.test(v) && !/token|secret|password|authorization|supi|imsi/i.test(v)
/** Additive public DTO only. Unknown or malformed values never grant readiness. */
export function parseOperationProgress(value: unknown): OperationProgress | null {
 const row = object(value), status = row.status === 'completed' ? 'succeeded' : row.status
 if (!progressStatuses.includes(status as ProgressStatus) || !machineCode(row.phase)
  || !(row.waitingFor === null || machineCode(row.waitingFor))
  || !(row.retryAfterSeconds === null || typeof row.retryAfterSeconds === 'number' && Number.isFinite(row.retryAfterSeconds) && row.retryAfterSeconds >= 0 && row.retryAfterSeconds <= 86400)
  || !(row.reasonCode === undefined || row.reasonCode === null || machineCode(row.reasonCode))) return null
 return {status: status as ProgressStatus, phase: row.phase, waitingFor: row.waitingFor as string | null,
  retryAfterSeconds: row.retryAfterSeconds as number | null, ...(row.reasonCode === undefined ? {} : {reasonCode: row.reasonCode as string | null})}
}
/** State machine: accepted → running ↔ waiting_evidence/retrying → succeeded/failed.
 * needs_input pauses for a user decision. Missing observations never imply failure;
 * explicit legacy terminal outcomes take precedence over newer waiting telemetry.
 * These are presentation states, never permission to unlock Part 2 or write resources.
 */
export function resolveOperationProgress(value: unknown, legacyStatus: string, phase = 'unknown'): OperationProgress {
 const fallback = (status: ProgressStatus): OperationProgress => ({status, phase, waitingFor: null, retryAfterSeconds: null})
 const parsed = parseOperationProgress(value)
 if (['blocked', 'failed', 'cancelled', 'recovery_required', 'traffic_admission_failed'].includes(legacyStatus)) return fallback('failed')
 if (parsed?.status === 'failed') return parsed
 if (['needs_definition', 'needs_input'].includes(legacyStatus)) return fallback('needs_input')
 if (parsed?.status === 'needs_input') return parsed
 if (['completed', 'succeeded', 'ready', 'stopped'].includes(legacyStatus)) return fallback('succeeded')
 if (parsed) return parsed
 return fallback(legacyStatus === 'retrying' ? 'retrying' : ['accepted', 'queued', 'not_started'].includes(legacyStatus) ? 'accepted'
  : ['running', 'preparing', 'compiling', 'started'].includes(legacyStatus) ? 'running' : 'waiting_evidence')
}
export const progressStatusLabel = (status: ProgressStatus) => statusMeta[operationStatus(status)].label
const waitingLabels: Record<string, string> = {native_observation:'實際連線狀態', native_evidence:'連線檢查結果', fresh_evidence:'最新量測', ue_registration:'UE 註冊', pdu_session:'資料連線', approved_gnb:'核准基地台接入', traffic_jobs:'流量工作', receiver_window:'接收端量測窗口', receiver_windows:'接收端量測窗口', cleanup_evidence:'資源釋放結果', resource_readback:'實際設定確認', model_response:'模型回應', policy_restoration:'政策還原',
 native_connection_evidence:'連線檢查結果', native_stability_window:'連線穩定觀測窗口', fresh_receiver_window:'新鮮接收端量測窗口', attachment_ownership:'確認使用中的資源', intent_restoration:'還原需求設定', owned_native_absence:'停止結果', owned_release_proof:'資源釋放結果', operator_reconciliation:'資源狀態核對'}
export function progressWaitingLabel(progress: OperationProgress): string {
 return progress.waitingFor ? waitingLabels[progress.waitingFor] ?? '檢查結果' : '檢查結果'
}
export function progressRetryLabel(progress: OperationProgress): string | null {
 return progress.retryAfterSeconds === null ? null : `後端建議約 ${Math.ceil(progress.retryAfterSeconds)} 秒後再次查詢；不會重新送出操作。`
}
export function progressReasonLabel(progress: OperationProgress): string | null {
 const labels: Record<string,string> = {'operation.timeout':'本次處理已超過原定期限。', 'cleanup.timeout':'資源回收已超過原定期限；尚未確認釋放。', 'traffic.original_deadline_exhausted':'讀取量測已超過原定期限。', 'native.registration_rejected':'網路已明確拒絕 UE 註冊。', 'execution.ownership_conflict':'其他情境正在使用資源。', 'execution.rejected':'後端已拒絕本次執行。'}
 return progress.reasonCode ? labels[progress.reasonCode] ?? null : null
}
