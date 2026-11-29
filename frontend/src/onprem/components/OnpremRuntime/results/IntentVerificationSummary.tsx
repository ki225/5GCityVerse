import { terms } from '../../../../i18n/terms'
import type { ServiceIntentView } from '../../../../services/intent/intents'
import { factRecord, rejectionFacts, truthLabel } from '../../../services/evidence/demoPresentation'
import { operationPresentation } from '../../../services/evidence/operationPresentation'


export function IntentVerificationSummary({ intent, now }: { intent: ServiceIntentView | null; now: number }) {
  const op = intent?.latest_operation
  const effect = factRecord(op?.effect), control = factRecord(op?.control_result)
  const summarized = op?.presentation_summary !== undefined, summary = operationPresentation(intent)
  const trustedOperation = !summarized || summary !== null
  const feedback = rejectionFacts(op?.validator_feedback, now / 1000)
  const basis = effect.comparison_basis === 'same_native_job' || effect.comparison_basis === 'authorized_scenario_transition' ? effect.comparison_basis : 'unknown'
  const gap = typeof effect.evaluation_gap_seconds === 'number' && Number.isFinite(effect.evaluation_gap_seconds) && effect.evaluation_gap_seconds >= 0 ? effect.evaluation_gap_seconds : null
  const flag = (key: string) => !trustedOperation ? undefined
    : key === 'improved' && effect.improved === true && (basis === 'unknown' || effect.comparison_eligible !== true) ? undefined
    : key in effect ? effect[key] : key in control ? control[key] : factRecord(op)[key]
  const facts: Array<[string, unknown]> = [
    ['實際安裝', summarized ? summary?.installation_verified : op?.installation_verdict === 'passed' ? true : op?.installation_verdict === 'failed' ? false : undefined],
    ['評估協定完整', flag('evaluation_protocol_verified')], ['指定窗口服務效果已驗證', flag('service_effect_verified')],
    ['指定窗口目標達成', flag('objectives_met')], ['前後可比較', flag('comparison_eligible')],
    ['觀測窗口穩定', flag('observed_stable')], ['長期穩態', flag('steady_state_verified')], ['吞吐改善', flag('improved')],
    ['還原已驗證', summarized && !summary ? undefined : op?.control?.restoration_verified ?? control.restoration_verified],
  ]
  return <section className="rounded-xl border border-slate-200 bg-white p-3 text-xs" data-testid="intent-verification-summary">
    <h2 className="text-sm font-bold">驗證結果與規劃回饋</h2>
    <dl className="mt-2 grid grid-cols-2 gap-2">{facts.map(([label, v]) => <div key={label}><dt className="text-slate-500">{label}</dt><dd>{truthLabel(v)}</dd></div>)}</dl>
    <div className="mt-3 rounded-lg bg-slate-50 p-2 text-slate-600" data-testid="comparison-window-summary">
      <p>{basis === 'authorized_scenario_transition' ? `前後各自獨立量測；評估窗口間隔${gap === null ? '未確認' : `${gap.toLocaleString('zh-TW', { maximumFractionDigits: 3 })}秒`}`
        : basis === 'same_native_job' ? '比較來源：同一流量工作各自量測的前後窗口' : '比較來源：未確認'}</p>
      {basis === 'authorized_scenario_transition' && effect.disrupted_flow === true && <p>流量工作曾重建。</p>}
    </div>
    {feedback.map((f, index) => <section key={index} role="status" className="mt-3 rounded-lg border border-amber-200 bg-amber-50 p-3" data-testid="validator-feedback">
      <b>提案被拒絕：{f.reason}</b><p>{f.retry}</p>
      {f.rows.map((r, i) => <p key={i} className="mt-1">{r.scope} · {r.direction} · 目前 QER {r.current} · 提案 {r.proposed} · 允許 {r.allowed} · 實測 {r.actual} · 目標 {r.required} · {r.ttl}</p>)}
      {!f.rows.length && <p>{terms.noRejectionValues}</p>}
    </section>)}
  </section>
}
