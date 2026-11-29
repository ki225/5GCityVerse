import { terms } from '../../i18n/terms'
import type { IntentSubmission, ServiceIntentView } from '../../services/intent/intents'
import { intentOperationProgress, verifiedOperationWindow } from '../../onprem/services/evidence/operationPresentation'
import { progressStatusLabel, progressWaitingLabel, progressRetryLabel, progressReasonLabel } from '../../onprem/services/progress/progressState'

const terminal = new Set(['needs_definition', 'blocked', 'failed', 'completed', 'cancelled', 'recovery_required', 'traffic_admission_failed'])
const missingFields: Record<string, string> = {
  objectives_missing: '請設定服務目標的數值。',
  CITY_OBJECTIVES_REQUIRED: '請設定本輪所有服務共用的服務目標。',
  CITY_OBJECTIVES_CONFLICT: '請確認本輪所有服務使用相同的服務目標與評估設定。',
  CITY_OBJECTIVES_SCOPE_UNSUPPORTED: '本輪正式目標僅支援所有服務共用的每個 UE 的服務目標。',
  CITY_OBJECTIVES_EVALUATION_UNSUPPORTED: '目前正式目標僅支援每個 UE、每 5 秒接收窗口的平均值均達標；請明確套用共同設定。',
  CITY_OBJECTIVE_METRIC_UNAUTHORIZED: '已設定的目標指標未獲本輪能力目錄核准，請移除或調整。',
  'missing explicit priority_policy_id selection': '請明確選擇優先順序政策。',
  'missing explicit degradation_policy_id selection': '請明確選擇降級政策。',
  'missing explicit resource_budget_id selection': '請明確選擇資源預算。',
  'missing explicit SLA objectives/targets': '請設定服務目標，例如最低下載速率。',
}
export function formalIntentErrorMessage(code: unknown): string {
  if (typeof code === 'string' && Object.prototype.hasOwnProperty.call(missingFields, code)) return missingFields[code]
  return code === 'intent_observation_unavailable' ? '目前無法更新已接受需求的狀態，請稍後查看；請勿重複送出。'
    : code === 'intent_submission_outcome_unknown' ? '提交結果尚待確認，請使用原始提交核對，勿另送新請求。'
    : code === 'city_intent_cannot_be_saved' ? '需求尚未成功保存，請檢查設定與瀏覽器儲存空間。'
    : code === 'saved_intent_requires_review' ? '已保存的需求需要人工確認，請查看原始提交。'
    : '需求處理遇到問題，請查看操作狀態與核准條件。'
}
export function definitionRequirements(intent: ServiceIntentView): string[] {
  const error = intent.latest_operation?.error
  const code = typeof error === 'string' ? error : error && typeof error === 'object' && 'code' in error ? error.code : null
  const values = [code, ...(Array.isArray(intent.definition_issues) ? intent.definition_issues.slice(0, 16) : [])]
  const found = new Set<string>()
  for (const value of values) {
    if (typeof value !== 'string' || value.length > 2048) continue
    const normalized = value.startsWith('needs_definition:') ? value.slice('needs_definition:'.length) : value
    for (const part of normalized.split(',').map(item => item.trim())) if (Object.prototype.hasOwnProperty.call(missingFields, part)) found.add(missingFields[part])
  }
  return [...found]
}

export function definitionOnlyWithoutExecution(intent: ServiceIntentView): boolean {
  const operation = intent.latest_operation
  if ((operation?.status ?? intent.status ?? intent.state) !== 'needs_definition') return false
  return !operation?.receipts?.length && !operation?.compensation?.length && !operation?.released?.length
    && !(Array.isArray(operation?.plan?.actions) && operation.plan.actions.length)
}
export function DefinitionRequirements({ intent, onEdit }: { intent: ServiceIntentView; onEdit?: () => void }) {
  const requirements = definitionRequirements(intent)
  return <section data-testid="intent-definition-summary" className="space-y-3 rounded-xl border border-amber-400 bg-amber-50 p-4 text-amber-950">
    <h3 className="font-bold">需求尚未定義完成</h3>
    {requirements.length ? <ul className="list-disc space-y-2 pl-4 text-sm">{requirements.map(item => <li key={item}>{item}</li>)}</ul> : <p className="text-sm">{terms.checkDefinition}</p>}
    {onEdit && <button type="button" onClick={onEdit} className="min-h-11 rounded border border-amber-600 bg-white px-3 text-sm">回城市設定服務目標</button>}
  </section>
}
export function FormalIntentProgress({ submission, intent, observedAt, now, error }: {
  submission: IntentSubmission | null; intent: ServiceIntentView | null; observedAt: number; now: number; error: string;
}) {
  if (!submission) return null
  const active = intent?.intent_id === submission.intent_id ? intent : null
  const operation = active?.latest_operation?.intent_id === submission.intent_id ? active.latest_operation : null
  const knownStatuses = new Set([...terminal, 'running', 'queued', 'accepted', 'compiling', 'waiting_evidence', 'retrying', 'needs_input', 'succeeded'])
  const progress = intentOperationProgress(active)
  const measurementWait = operation?.stage === 'needs_measurement' && progress?.status === 'waiting_evidence'
  const status = measurementWait ? 'waiting_evidence' : [operation?.status, operation?.stage, active?.status, active?.state, submission.status].find(value => typeof value === 'string' && knownStatuses.has(value)) ?? 'unknown'
  const stopped = terminal.has(status) || ['failed', 'succeeded', 'needs_input'].includes(progress?.status ?? '')
  const needsDefinition = status === 'needs_definition' || progress?.status === 'needs_input'
  const stale = Boolean(error) || Boolean(operation && (!Number.isFinite(observedAt) || observedAt <= 0 || now - observedAt > 15000 || now < observedAt - 1000))
  const label = needsDefinition ? '需要補充需求，本次處理已停止'
    : status === 'blocked' ? '本次操作受阻，請查看詳情並重新確認後再執行'
    : status === 'failed' ? '本次操作失敗' : status === 'recovery_required' ? '需要恢復處理'
    : status === 'traffic_admission_failed' ? '流量準備失敗' : status === 'cancelled' ? '本次操作已取消'
    : status === 'completed' ? verifiedOperationWindow(active) ? '本次操作完成，指定觀測窗口已達標' : '本次操作已完成，服務效果需另行驗證'
    : progress?.status === 'failed' ? '本次操作失敗'
    : progress?.status === 'succeeded' ? '本次操作已完成，服務效果需另行驗證'
    : progress && ['waiting_evidence','retrying'].includes(progress.status) ? progressStatusLabel(progress.status)
    : operation?.stage === 'compiling' && !stopped ? '正在編譯服務需求'
    : status === 'running' ? '正在處理已接受需求' : ['queued', 'accepted', 'compiling'].includes(status) ? '已接受需求，等候處理' : '已接受需求，操作狀態待確認'
  const start = operation?.created_at, finish = stopped ? operation?.updated_at : now / 1000
  const elapsed = typeof start === 'number' && typeof finish === 'number' && Number.isFinite(start) && Number.isFinite(finish) && start > 0 && finish >= start && finish - start <= 86400 ? finish - start : null
  const requirements = needsDefinition && active ? definitionRequirements(active) : []
  return <section data-testid="formal-intent-progress" aria-live="polite" className="mb-3 space-y-2 rounded-xl border border-amber-200 bg-white p-3 text-sm">
    <h2 className="font-bold">已接受需求的操作進度</h2>
    <p role={needsDefinition || progress?.status === 'failed' || ['failed','recovery_required','traffic_admission_failed'].includes(status) ? 'alert' : 'status'} className="font-semibold">{label}</p>
    {progress && stopped && progressReasonLabel(progress) && <p className="text-xs">{progressReasonLabel(progress)}</p>}
    {progress?.status === 'waiting_evidence' && !stopped && !stale && <p role="status" className="text-xs">正在等待：{progressWaitingLabel(progress)}。</p>}
    {progress && !stopped && !stale && progressRetryLabel(progress) && <p className="text-xs">{progressRetryLabel(progress)}</p>}
    {elapsed !== null && <p className="text-xs text-slate-600">{stopped ? '操作記錄耗時' : '操作開始後經過'}：{elapsed.toFixed(1)} 秒</p>}
    {needsDefinition && requirements.length > 0 &&
      <ul className="list-disc space-y-1 pl-4 text-xs">{requirements.map(item => <li key={item}>{item}</li>)}</ul>}
    {stale && <p role="status" className="text-xs text-amber-900">{terms.staleRecord}</p>}
    {error && <p className="text-xs text-amber-900">{formalIntentErrorMessage(error)}</p>}
  </section>
}
