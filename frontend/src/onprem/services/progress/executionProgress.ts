import { resolveOperationProgress, type OperationProgress } from './progressState'
export type ExecutionEvent = {
  sequence: number; kind: 'agent' | 'model' | 'tool'; role: 'planner' | 'executor' | 'validator' | null;
  phase: string | null; status: string; at: number; tool: string | null; purpose: string | null;
  durationMs: number | null; summary: { type: string; fieldCount?: number; itemCount?: number } | null;
}
export type ExecutionProgress = { operationProgress: OperationProgress; operationId: string; status: string; availability: 'available' | 'no_events' | 'unavailable'; events: ExecutionEvent[]; gap: boolean; hasMore: boolean; decision: { actionCount: number; actionKinds: string[] } | null }
export const actionLabel: Record<string, string> = { update_qos: '調整流量政策', resize_nf: '調整網元容量', add_upf: '增加 UPF', place_nf: '配置網元位置',
  place_application: '部署應用', assign_sessions: '分配連線', establish_sessions: '建立連線', reestablish_sessions: '重建連線',
  bind_application_endpoint: '切換應用路徑', drain_application_endpoint: '排空應用路徑', drain_and_remove: '排空並回收', start_service_flows: '啟動服務流量', provision_node: '配置節點' }
const object = (v: unknown): Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v) ? v as Record<string, unknown> : {}
const code = (v: unknown): string | null => typeof v === 'string' && /^[a-z][a-z0-9_]{0,95}$/.test(v) && !/token|secret|password|authorization|supi|imsi/.test(v) ? v : null
const publicPurposes = ['檢查模型回傳的候選方案格式', '提出資源配置候選方案', '指出仍缺少的網路量測', '執行已核准的資源方案', '還原本次操作持有的資源']
/** Safe, bounded public execution facts; never render arbitrary model/tool payloads. */
export function executionProgress(value: unknown, operationId: string): ExecutionProgress | null {
  const row = object(value)
  if (row.schema !== 'cityverse.execution.v1' || row.operationId !== operationId
    || !['not_started', 'accepted', 'running', 'waiting_evidence', 'retrying', 'needs_input', 'succeeded', 'completed', 'failed', 'cancelled'].includes(String(row.status))
    || !['available', 'no_events', 'unavailable'].includes(String(row.availability))
    || !Array.isArray(row.events) || row.events.length > 200 || typeof row.gap !== 'boolean' || typeof row.hasMore !== 'boolean') return null
  const events: ExecutionEvent[] = []
  let sequence = -1
  for (const item of row.events) {
    const e = object(item), summary = object(e.summary)
    if (!Number.isSafeInteger(e.sequence) || (e.sequence as number) <= sequence
      || !['agent', 'model', 'tool'].includes(String(e.kind)) || !['accepted', 'running', 'waiting_evidence', 'retrying', 'needs_input', 'succeeded', 'started', 'completed', 'failed', 'cancelled'].includes(String(e.status))
      || typeof e.at !== 'number' || !Number.isFinite(e.at) || e.at < 0
      || (e.role !== null && !['planner', 'executor', 'validator'].includes(String(e.role)))) return null
    sequence = e.sequence as number
    events.push({ sequence, kind: e.kind as ExecutionEvent['kind'], role: e.role as ExecutionEvent['role'],
      phase: code(e.phase), status: code(e.status)!, at: e.at, tool: code(e.tool), purpose: typeof e.purpose === 'string' && publicPurposes.includes(e.purpose) ? e.purpose : null,
      durationMs: typeof e.durationMs === 'number' && Number.isFinite(e.durationMs) && e.durationMs >= 0 ? e.durationMs : null,
      summary: code(summary.type) ? { type: code(summary.type)!,
        ...(Number.isSafeInteger(summary.fieldCount) && (summary.fieldCount as number) >= 0 ? { fieldCount: summary.fieldCount as number } : {}),
        ...(Number.isSafeInteger(summary.itemCount) && (summary.itemCount as number) >= 0 ? { itemCount: summary.itemCount as number } : {}) } : null })
  }
  const decision = object(row.decision)
  return { operationProgress: resolveOperationProgress(row.operationProgress, String(row.status), 'execution'), operationId, status: String(row.status), availability: row.availability as ExecutionProgress['availability'], events, gap: row.gap, hasMore: row.hasMore,
    decision: Number.isSafeInteger(decision.actionCount) && (decision.actionCount as number) >= 0 && (decision.actionCount as number) <= 1000
      && Array.isArray(decision.actionKinds) && decision.actionKinds.length <= 30 && decision.actionKinds.every(kind => typeof kind === 'string' && Object.prototype.hasOwnProperty.call(actionLabel, kind))
      ? { actionCount: decision.actionCount as number, actionKinds: decision.actionKinds as string[] } : null }
}
export const executionStateLabel = (status: string) => ({ accepted: '已受理', waiting_evidence: '等待證據更新', retrying: '正在重試', needs_input: '需要補充設定', not_started: '尚未開始', started: '已開始', running: '執行中',
  completed: '已完成', succeeded: '已完成', failed: '失敗', cancelled: '已取消', waiting: '等待中', finished: '已結束' }[status] ?? '已記錄')
export const roleLabel = (role: ExecutionEvent['role']) => role === 'planner' ? 'Planner · 觀察與規劃'
  : role === 'executor' ? 'Executor · 執行配置' : role === 'validator' ? 'Validator · 檢查與學習' : '協調流程'
export const phaseLabel = (phase: string | null) => ({ plan: '規劃', planning: '規劃', precheck: '執行前檢查', apply: '套用配置',
  postcheck: '驗證執行結果', restore: '還原配置', restore_check: '確認還原', learn: '記錄經驗', observe: '觀察需求與網路', validate: '檢查計畫', check: '核對執行', effect: '檢查服務效果' }[phase ?? ''] ?? '執行紀錄')
