import { terms } from '../../../i18n/terms'
import type { IntentOperation } from '../../../services/intent/intents'
import { verdictMeta } from '../../../theme/status'
const verdicts: Record<string, string> = {
  passed: verdictMeta.met.label, failed: verdictMeta.notMet.label, unknown: verdictMeta.undecided.label, unverified: verdictMeta.undecided.label,
  pending: '等待確認', not_required: '不需執行', not_applicable: '不適用', restored: '回報已恢復',
  not_comparable: verdictMeta.undecided.label,
}
const roles: Record<string, string> = { planner: '規劃', executor: '執行', validator: '驗證' }
/** Backend verdicts describe this operation; they do not extend receiver proof freshness. */
export function OperationControlSummary({ operation }: { operation: IntentOperation }) {
  const hasVerdicts = ['installation_verdict', 'routing_verdict', 'sla_verdict', 'restore_status']
    .some(key => typeof operation[key as keyof IntentOperation] === 'string')
  if (!hasVerdicts && !operation.control) return null
  const fields = [
    ['資源安裝', operation.installation_verdict], ['實際資料路徑', operation.routing_verdict],
    ['接收端服務目標', operation.sla_verdict], ['恢復狀態', operation.restore_status],
  ]
  return <section data-testid="operation-control-summary" className="rounded border border-slate-600 p-3 text-sm">
    <h4 className="font-semibold">本次正式控制操作回報</h4>
    {operation.control?.role && <p className="mt-2 text-slate-300">目前階段：{roles[operation.control.role] ?? '尚未確認'}</p>}
    <dl className="mt-2 grid gap-2 sm:grid-cols-2">{fields.map(([label, value]) => <div key={label}>
      <dt className="text-slate-400">{label}</dt><dd>{verdicts[String(value)] ?? '尚未確認'}</dd>
    </div>)}</dl>
    {operation.pending === true && <p className="mt-2 text-amber-200">{terms.operationPending}</p>}
    {operation.recovery_required === true && <p className="mt-2 text-amber-200">{terms.recoveryRequired}</p>}
  </section>
}
