import type { ServiceIntentView } from '../../../../services/intent/intents'
import { actionLabel, executionProgress, executionStateLabel, phaseLabel, roleLabel, type ExecutionEvent } from '../../../services/progress/executionProgress'
import { intentOperationProgress } from '../../../services/evidence/operationPresentation'
import { progressStatusLabel, progressWaitingLabel, progressRetryLabel } from '../../../services/progress/progressState'
import {CityDiscussionView} from '../../../../city-map/components/demand/CityDemandWorkspace'

const purposes: Record<string, string> = {
  observe_network: '觀察網路與可用資源', observe_traffic: '觀察居民流量', get_round_context: '讀取本次需求',
  search_lessons: '查詢過往經驗', propose_resource_plans: '提出資源配置候選', propose_policy: '提出策略',
  get_policy_capabilities: '確認允許的調整範圍', check_proposal: '檢查計畫與限制', execute_decision: '執行核准的決策',
  check_execution: '讀回實際配置', check_effect: '驗證服務效果', record_lesson: '保存本次經驗',
  restore_owned_policy: '還原本次持有的配置', check_restoration: '確認還原結果', validate_proposal: '檢查候選方案格式',
  request_measurement: '確認缺少的量測', restore_owned_resources: '還原本次持有的資源',
}
const toolPurpose = (tool: string | null) => tool && Object.prototype.hasOwnProperty.call(purposes, tool) ? purposes[tool] : null
const eventName = (event: ExecutionEvent) => event.kind === 'model' ? '模型推論'
  : event.kind === 'agent' ? phaseLabel(event.phase) : purposes[event.tool ?? ''] ?? '工具呼叫'

export function ExecutionTimeline({ intent, observedAt, now, disconnected = false }: {
  intent: ServiceIntentView | null; observedAt: number; now: number; disconnected?: boolean;
}) {
  const operation = intent?.latest_operation
  if(operation?.orchestration)return <CityDiscussionView view={operation.orchestration}/>
  const progress = operation && operation.intent_id === intent?.intent_id ? executionProgress(operation.execution, operation.operation_id) : null
  const operationProgress = intentOperationProgress(intent) ?? progress?.operationProgress
  const stale = disconnected || !Number.isFinite(observedAt) || observedAt <= 0 || now - observedAt > 15000 || now - observedAt < -1000
  const operationStatus = operation?.stage === 'needs_measurement' && operationProgress?.status === 'waiting_evidence' ? 'waiting_evidence'
    : ['running', 'queued', 'compiling', 'needs_definition', 'failed', 'completed', 'cancelled', 'recovery_required', 'traffic_admission_failed'].includes(operation?.status ?? '') ? operation?.status : operation?.stage
  const admissionFailed = operationStatus === 'traffic_admission_failed'
  const operationStopped = ['needs_definition', 'failed', 'completed', 'cancelled', 'recovery_required', 'traffic_admission_failed'].includes(operationStatus ?? '') || ['failed','succeeded','needs_input'].includes(operationProgress?.status ?? '')
  return <section className="rounded-xl border border-slate-200 bg-white p-4" aria-label="AI 執行紀錄" data-testid="execution-timeline">
    <div className="flex items-center justify-between gap-3"><h2 className="text-sm font-bold">AI 執行紀錄</h2><span className="text-xs text-slate-600">{admissionFailed ? '流量準備失敗' : operationStatus === 'needs_definition' ? '需要補充需求，處理已停止' : operationStatus === 'completed' ? '本次操作已完成' : operationStopped ? '本次操作已停止' : stale ? '連線待更新' : operationProgress && ['accepted','waiting_evidence','retrying'].includes(operationProgress.status) ? progressStatusLabel(operationProgress.status) : !progress || progress.availability !== 'available' ? '未取得執行紀錄' : executionStateLabel(progress.status)}</span></div>
    <p className="mt-1 text-xs text-slate-500">實際階段與工具事件；配置完成和服務達標分別驗證。</p>
    {operationProgress?.status === 'waiting_evidence' && !operationStopped && !stale && <p role="status" className="mt-2 text-xs text-slate-600">目前階段：{phaseLabel(operationProgress.phase)}；等待{progressWaitingLabel(operationProgress)}。</p>}
    {operationProgress && !operationStopped && !stale && progressRetryLabel(operationProgress) && <p className="text-xs text-slate-600">{progressRetryLabel(operationProgress)}</p>}
    <p className="my-2 text-xs text-slate-500">歷史操作／還原紀錄；不是目前多領域 agent 的定義或執行授權。</p>
    {stale && <p role="status" className="mb-3 text-xs text-amber-800">狀態連線中斷或資料已過期；下方若有紀錄，僅供回顧，不代表仍在執行。</p>}
    {!progress?.events.length ? <p className="rounded-lg bg-slate-50 p-3 text-sm text-slate-600">尚未取得本次 AI 的階段或工具事件；不據此推定是否已執行。</p>
      : <ol className="max-h-[28rem] space-y-2 overflow-y-auto border-l border-slate-200 pl-3">{progress.events.slice(-20).map(event => <li key={event.sequence} className="rounded-lg border border-slate-100 bg-slate-50/60 p-3">
        <div className="flex flex-wrap items-center justify-between gap-2"><b className="text-xs">{eventName(event)}</b><span className="text-xs text-slate-600">{executionStateLabel(event.status)}{event.durationMs !== null ? ` · ${(event.durationMs / 1000).toFixed(1)} 秒` : ''}</span></div>
        <p className="mt-1 text-[11px] text-slate-500">{roleLabel(event.role)} · {new Date(event.at * 1000).toLocaleTimeString('zh-TW')}</p>
        {event.kind === 'tool' && <details className="mt-2 text-xs"><summary className="cursor-pointer rounded py-1 text-primary-700">查看工具摘要</summary>
          <dl className="mt-2 space-y-1 text-slate-600"><div><dt className="inline">工具：</dt><dd className="inline break-words">{toolPurpose(event.tool) ? event.tool : '未提供可顯示名稱'}</dd></div>
          <div><dt className="inline">用途：</dt><dd className="inline">{event.purpose ?? purposes[event.tool ?? ''] ?? '後端未提供可顯示的用途摘要'}</dd></div>
          <div><dt className="inline">結果摘要：</dt><dd className="inline">{event.summary ? [event.summary.fieldCount !== undefined && `${event.summary.fieldCount} 個欄位`, event.summary.itemCount !== undefined && `${event.summary.itemCount} 筆資料`].filter(Boolean).join('、') || '已保存結構化結果' : '尚未提供結果摘要'}</dd></div></dl>
        </details>}
      </li>)}</ol>}
    {(progress?.gap || progress?.hasMore || (progress?.events.length ?? 0) > 20) && <p role="status" className="mt-3 text-xs text-amber-800">顯示最近的有限執行紀錄；較早或缺少的事件未包含在摘要。</p>}
    {progress?.decision && <p className="mt-3 rounded-lg bg-primary-50 p-3 text-xs text-primary-900">本次決策：{progress.decision.actionCount === 0 ? '維持現有配置' : progress.decision.actionKinds.map(kind => actionLabel[kind]).join('、') || '提出資源調整'}。實際生效與服務效果仍以驗證結果為準。</p>}
    {progress?.status === 'failed' && <p role="alert" className="mt-3 text-xs text-red-700">本次 AI 操作失敗，尚未證實服務改善；可查看下方診斷並確認資源回收。</p>}
    {progress?.status === 'cancelled' && <p role="status" className="mt-3 text-xs text-amber-800">本次操作已取消，資源是否回收以實際回收結果為準。</p>}
  </section>
}
