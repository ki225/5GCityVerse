import type { IntentCapabilities, ServiceIntentView } from '../../../../services/intent/intents'
import { factRecord, rejectionFacts, truthLabel } from '../../../services/evidence/demoPresentation'
import { operationPresentation } from '../../../services/evidence/operationPresentation'

export function DemoPresetAvailability({ capabilities }: { capabilities: IntentCapabilities | null | undefined }) {
  const readiness = factRecord(capabilities?.resource_readiness)
  const actions = Array.isArray(readiness.actions) ? readiness.actions.map(factRecord) : []
  const groups = [{ name: 'QER 政策瓶頸', kinds: ['update_qos'] }, { name: '既有 NF／路徑瓶頸', kinds: ['resize_nf', 'place_nf', 'add_upf', 'assign_sessions', 'bind_application_endpoint'] }]
  return <details className="rounded-xl border border-slate-200 bg-white p-3 text-xs" data-testid="demo-presets"><summary className="cursor-pointer font-semibold">展示預設與能力</summary>
    <p className="mt-2">需求範例：1 UE，提供 UL 1／DL 4 Mbps；第二階段可設定 DL 目標 3 Mbps。此範例不保證形成瓶頸，仍須完成三階段的就緒與證據檢查。</p>
    {groups.map(group => <section key={group.name} className="mt-2"><b>{group.name}</b>{group.kinds.map(kind => {
      const row = actions.find(row => row.action === kind)
      return <p key={kind}>{kind}：provider {truthLabel(row?.provider_configured, '已配置', '未配置')}；容量校準 {truthLabel(row?.capacity_commissioned, '已完成', '未完成')}；配置與授權前提 {truthLabel(row?.configured_authorized, '已具備，執行仍須核准', '尚未具備')}；實際執行 {truthLabel(row?.native_execution_verified, '已驗證', '尚未驗證')}</p>
    })}</section>)}
    <p className="mt-2">容量與 fixture 由操作員正式配置；能力缺少不等於模型故障。已達標時，維持配置是合理決策。</p>
  </details>
}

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
    <p className="mt-1 text-slate-500">以下為本次操作已保存的觀測窗口結果；缺少欄位即未確認。此結果不代表目前或長期網路狀態。</p>
    <dl className="mt-2 grid grid-cols-2 gap-2">{facts.map(([label, v]) => <div key={label}><dt className="text-slate-500">{label}</dt><dd>{truthLabel(v)}</dd></div>)}</dl>
    <div className="mt-3 rounded-lg bg-slate-50 p-2 text-slate-600" data-testid="comparison-window-summary">
      <p>{basis === 'authorized_scenario_transition' ? `前後各自獨立量測；評估窗口間隔${gap === null ? '未確認' : `${gap.toLocaleString('zh-TW', { maximumFractionDigits: 3 })}秒`}（不代表斷流）`
        : basis === 'same_native_job' ? '比較來源：同一流量工作各自量測的前後窗口' : '比較來源：未確認'}</p>
      {basis === 'authorized_scenario_transition' && <p>間隔不計入評估覆蓋；前後兩段不代表跨間隔連續 SLA 達標。</p>}
      {basis === 'authorized_scenario_transition' && effect.disrupted_flow === true && <p>流量工作曾重建。</p>}
      <p>斷流時間：未量測；評估窗口間隔不能換算為斷流時間。</p>
    </div>
    {feedback.map((f, index) => <section key={index} role="status" className="mt-3 rounded-lg border border-amber-200 bg-amber-50 p-3" data-testid="validator-feedback">
      <b>提案被拒絕：{f.reason}</b><p>{f.retry}</p>
      {f.rows.map((r, i) => <p key={i} className="mt-1">{r.scope} · {r.direction} · 目前 QER {r.current} · 提案 {r.proposed} · 允許 {r.allowed} · 實測 {r.actual} · 目標 {r.required} · {r.ttl}</p>)}
      {!f.rows.length && <p>拒絕數值尚未提供；不據此推定容量或重規劃已成功。</p>}
    </section>)}
  </section>
}
