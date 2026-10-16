import { useState } from 'react'
import { useLocale } from '../../../i18n'
import { admissionLimit, allocationAdmitted, diagnosticFields, MAX_SCENARIO_UES, parseScenarioAllocation, roundIsReleased, SCENARIO_EVENTS, strategyAvailable, validWorkload, validCapacityPerformance, verifiedReceiverMeasurements, type ScenarioEvent, type ScenarioStrategy, type ScenarioSnapshot } from '../../services/onpremScenarios'
import { useOnpremScenario, type ScenarioAdapter } from './ScenarioContext'

type EventDefinition = { type: ScenarioEvent; label: string; icon: string; slice: string; whyZh: string; whyEn: string }
const inputStyle = 'mt-2 min-h-11 w-full rounded-lg border border-slate-300 bg-white px-3 text-slate-900 disabled:bg-slate-100'
const eventTitles: Record<ScenarioEvent, string> = { concert: 'AR 演唱會', typhoon: '颱風災防', accident: '交通事故', medical: '急診壅塞', iot_surge: '大量 IoT 上線' }

type ConsoleDraft = { baseline: string; draft: Record<ScenarioEvent, string>; included: Record<ScenarioEvent, boolean>; strategy: ScenarioStrategy }
export function scenarioConsoleView(snapshot: ScenarioSnapshot | null, local: ConsoleDraft) {
  const active = snapshot?.roundId && !roundIsReleased(snapshot) ? snapshot : null
  if (!active) return { ...local, active: false }
  const value = 'strategy' in active ? active.strategy : null
  const strategy = value === 'none' || value === 'static' || value === 'ai' ? value : null
  // Projection only: never hydrate or overwrite the next-round draft on polls.
  return { active: true, baseline: String(active.allocation.baselineUes), strategy,
    draft: Object.fromEntries(SCENARIO_EVENTS.map((key) => [key, String(active.allocation.events[key])])) as Record<ScenarioEvent, string>,
    included: Object.fromEntries(SCENARIO_EVENTS.map((key) => [key, active.allocation.events[key] > 0])) as Record<ScenarioEvent, boolean> }
}

export function OnpremScenarioConsole({ events }: { events: EventDefinition[] }) {
  const adapter = useOnpremScenario()!
  const { text, locale } = useLocale()
  const [baseline, setBaseline] = useState('0')
  const [draft, setDraft] = useState(() => Object.fromEntries(SCENARIO_EVENTS.map((key) => [key, '0'])) as Record<ScenarioEvent, string>)
  const [included, setIncluded] = useState(() => Object.fromEntries(SCENARIO_EVENTS.map((key) => [key, false])) as Record<ScenarioEvent, boolean>)
  const [strategy, setStrategy] = useState<ScenarioStrategy>('ai')
  const allocation = parseScenarioAllocation(baseline, Object.fromEntries(SCENARIO_EVENTS.map((key) => [key, included[key] ? draft[key] : '0'])) as Record<ScenarioEvent, string>)
  const view = scenarioConsoleView(adapter.snapshot, { baseline, draft, included, strategy })
  const displayedAllocation = view.active ? adapter.snapshot!.allocation : allocation
  const locked = adapter.pending || adapter.uncertain || Boolean(adapter.snapshot && !roundIsReleased(adapter.snapshot))
  const available = strategyAvailable(adapter.snapshot, strategy)
  const admitted = admissionLimit(adapter.snapshot?.capabilities)
  // An idle runtime has no UE observation yet; fresh measurement is a flow gate,
  // not a prerequisite for the first capability-authorized allocation.
  const canSubmit = Boolean(allocationAdmitted(adapter.snapshot?.capabilities, allocation) && available && !(adapter.blockingError ?? Boolean(adapter.error)) && !locked)
  const labels = { none: text('不新增策略', 'No additional policy'), static: text('固定策略', 'Static policy'), ai: text('AI 動態策略', 'AI dynamic policy') }
  return <div className="space-y-4" data-testid="onprem-scenario-console">
    <form onSubmit={(event) => { event.preventDefault(); if (!view.active && canSubmit && allocation) void adapter.submit({ baselineUes: allocation.baselineUes, events: allocation.events, strategy }) }} className="space-y-4">
      <section className="rounded-xl border border-blue-200 bg-blue-50 p-4">
        <p data-testid="onprem-allocation-source" data-source={view.active ? 'active-round' : 'next-draft'} className="mb-2 text-sm font-bold text-blue-950">{view.active ? text('目前輪次配置（唯讀；非下一輪草稿）', 'Current round allocation (read-only; not the next draft)') : text('下一輪草稿（非目前／上一輪配置）', 'Next-round draft (not the current/previous round allocation)')}{adapter.uncertain ? text(' · 提交結果待確認', ' · Submission outcome uncertain') : adapter.pending ? text(' · 提交處理中', ' · Submission pending') : ''}</p>
        <h3 className="font-bold text-blue-950">{text('本次流量模擬：最多 100 UE', 'Traffic simulation: up to 100 UEs')}</h3>
        <p className="mt-1 text-xs text-blue-900">{text('一般市民與事件 UE 不重複計算。每人對應一個真實軟體 UE；不是人口倍率。', 'Citizens and event UEs are disjoint. One person is one actual software UE, not a population multiplier.')}</p>
        <label className="mt-3 block text-sm font-bold" htmlFor="scenario-baseline-ues">{text('一般市民流量 UE', 'Baseline traffic UEs')}</label>
        <input id="scenario-baseline-ues" type="number" min="0" max={MAX_SCENARIO_UES} step="1" required value={view.baseline} disabled={locked} onChange={(e) => setBaseline(e.target.value)} className={inputStyle} aria-describedby="scenario-budget" />
        <p id="scenario-budget" role="status" className={`mt-3 text-sm font-bold ${displayedAllocation ? 'text-blue-900' : 'text-red-700'}`}>{displayedAllocation ? text(`本輪要求參與者 ${displayedAllocation.total} / ${MAX_SCENARIO_UES}`, `Requested round participants ${displayedAllocation.total} / ${MAX_SCENARIO_UES}`) : text('請輸入 0–100 的整數，市民與事件總和不得超過 100。', 'Use integers 0–100; citizens plus events must total at most 100.')}</p>
        <p className="mt-1 text-xs text-amber-900">{text('目前僅開放 AI 策略選擇；執行仍受後端能力與驗證範圍限制。', 'Only AI strategy selection is open for now; execution still depends on backend capability and verified scope.')}</p>
        <p className="text-xs text-amber-900">{text('本次准入上限', 'Current admission limit')}: {admitted ?? '—'} UE · {text('流量合計須為 1–100 UE，不必補滿；已註冊但未選用的 UE 保持閒置。', 'Request 1–100 traffic UEs; no filling to 100. Unselected registered UEs remain idle.')}</p>
      </section>
      <fieldset disabled={locked} className="space-y-3">
        <legend className="mb-2 text-sm font-bold">{text('選擇模擬事件', 'Choose simulation events')}</legend>
        {events.map((event) => <section key={event.type} className={`rounded-xl border bg-white p-3 ${view.included[event.type] ? 'border-blue-300' : 'border-slate-200'}`}>
          <label className="flex items-center gap-3 font-bold text-slate-800"><span className="text-2xl" aria-hidden="true">{event.icon}</span><span className="flex-1">{locale === 'zh-TW' ? eventTitles[event.type] : event.label}<small className="block text-xs text-blue-700">{event.slice}</small></span><input data-testid={`scenario-include-${event.type}`} type="checkbox" checked={view.included[event.type]} onChange={(e) => setIncluded((current) => ({ ...current, [event.type]: e.target.checked }))} aria-label={`Include ${event.label}`} /></label>
          <p className="mt-2 text-xs leading-relaxed text-slate-600">{text(event.whyZh, event.whyEn)}</p>
          <label htmlFor={`scenario-ues-${event.type}`} className="mt-2 block text-xs font-semibold">{text('此事件實際 UE 數', 'Actual UEs for this event')}</label>
          <input id={`scenario-ues-${event.type}`} type="number" min="0" max={MAX_SCENARIO_UES} step="1" required disabled={!view.included[event.type]} value={view.draft[event.type]} onChange={(e) => setDraft((current) => ({ ...current, [event.type]: e.target.value }))} className={inputStyle} />
        </section>)}
      </fieldset>
      <fieldset disabled={locked} className="rounded-xl border border-slate-200 bg-white p-3">
        <legend className="px-1 text-sm font-bold">{text('選擇切片策略', 'Choose slicing strategy')}</legend>
        <div className="grid gap-2 sm:grid-cols-3">{(['none', 'static', 'ai'] as const).map((key) => <label key={key} className={`rounded-lg border p-3 text-xs ${key !== 'ai' ? 'bg-slate-100 text-slate-500' : view.strategy === key ? 'border-violet-500 bg-violet-50' : 'border-slate-200'}`}><input type="radio" name="onprem-strategy" value={key} checked={view.strategy === key} disabled={key !== 'ai'} onChange={() => setStrategy(key)} /> <b>{labels[key]}</b>{key !== 'ai' ? <span className="mt-1 block">{text('暫時關閉', 'Temporarily disabled')}</span> : !strategyAvailable(adapter.snapshot, key) && <span className="mt-1 block text-amber-800">{text('目前不可執行', 'Currently unavailable')}</span>}</label>)}</div>
        {view.active && view.strategy === null && <p className="text-xs text-amber-900">{text('目前輪次策略未提供；不推定為不新增策略。', 'Current round strategy unavailable; no policy choice inferred.')}</p>}
        <p className="mt-2 text-xs text-slate-600">{text('AI 策略只允許通過真實驗證的 PCF／SMF 操作。', 'AI strategy uses only verified PCF/SMF operations.')}</p>
        {!available && <p role="status" className="mt-2 text-xs text-amber-900">{adapter.snapshot?.capabilities.reason || text('等待後端能力驗證；不會降級為模擬 QoS。', 'Awaiting backend capability proof; simulated QoS is not a fallback.')}</p>}
      </fieldset>
      <button data-testid="scenario-submit" type="submit" disabled={!canSubmit} className="min-h-11 w-full rounded-xl bg-blue-700 px-4 py-3 font-bold text-white enabled:hover:bg-blue-800 disabled:opacity-50">{adapter.pending ? text('提交中…', 'Submitting…') : text('送出真實 UE 情境', 'Submit actual UE scenarios')}</button>
    </form>
    <OnpremRoundEvidence adapter={adapter} />
  </div>
}

export function onpremJourneyStep(stage?: string): 1 | 2 | 3 | 4 | 5 {
  if (['results_ready', 'cleaning', 'completed'].includes(stage || '')) return 5
  if (['applying_policy', 'verifying_policy', 'measuring_result'].includes(stage || '')) return 4
  if (['preflight', 'allocating', 'registering', 'establishing_pdu', 'verifying_connectivity', 'measuring_baseline'].includes(stage || '')) return 3
  return 1
}

export function OnpremRoundOutcome({ snapshot: s }: { snapshot: ScenarioSnapshot | null }) {
  const { text } = useLocale()
  const performance = s && validCapacityPerformance(s) ? s.performance : undefined
  const aborted = s?.executionOutcome === 'failed' || s?.executionOutcome === 'cancelled'
  const outcome = s?.executionOutcome === 'failed' ? text('失敗', 'Failed')
    : s?.executionOutcome === 'cancelled' ? text('已取消', 'Cancelled')
    : s?.executionOutcome === 'passed' ? text('通過', 'Passed') : text('尚無結果', 'Not yet determined')
  const cleanup = s?.cleanupStatus === 'verified' ? text('已驗證釋放', 'Verified release')
    : s?.cleanupStatus === 'blocked' ? text('受阻', 'Blocked')
    : s?.cleanupStatus === 'pending' ? text('待確認', 'Pending') : text('尚未驗證', 'Not verified')
  return <div role="status" data-testid="onprem-round-outcome" data-execution-outcome={s?.executionOutcome ?? ''}
    data-cleanup-status={s?.cleanupStatus ?? ''} className={`rounded-lg border px-3 py-2 text-sm font-bold ${aborted ? 'border-amber-300 bg-amber-50 text-amber-950' : 'border-slate-300 bg-slate-50 text-slate-900'}`}>
    <span>{text('執行結果', 'Execution outcome')}: {outcome}</span><span> · {text('清理', 'Cleanup')}: {cleanup}</span>
    <p data-testid="onprem-capacity-verdict" data-performance-status={performance?.status ?? 'unavailable'}
      className={`mt-1 text-xs ${performance?.status === 'failed' ? 'text-red-800' : 'text-slate-700'}`}>
      {text('流量品質（本輪歷史量測）', 'Traffic quality (historical round measurements)')}: {performance?.status === 'passed'
        ? text('達標', 'Criteria met') : performance?.status === 'failed' ? text('未達標', 'Criteria not met')
          : performance?.status === 'unavailable' && ['measurements_not_ready', 'round_not_completed'].includes(performance.reason)
            ? text('等待完整量測', 'Waiting for complete measurements') : text('量測證據不可用', 'Measurement evidence unavailable')}
      {performance?.status === 'failed' && ` · ${performance.failedFlowCount} / ${performance.flowCount} ${text('資料流未達標', 'flows below criteria')}`}
    </p>
    <p className="mt-1 text-xs">{text('流程通過不代表流量品質達標；此判定不代表目前網路狀態、容量認證或 QoS 政策效果。', 'Execution passing does not imply traffic quality passed; this is not current network state, capacity certification or a QoS policy effect.')}</p>
    {aborted && <p className="mt-1 text-xs">{text('清理完成不代表執行成功。', 'Cleanup completion does not mean execution succeeded.')}</p>}
  </div>
}

export function OnpremRoundEvidence({ adapter }: { adapter: ScenarioAdapter }) {
  const { text } = useLocale()
  const s = adapter.snapshot
  const cap = s?.capabilities
  const limit = admissionLimit(cap)
  const visibleMeasurements = adapter.fresh ? verifiedReceiverMeasurements(s, adapter.now) : []
  const trafficVisible = visibleMeasurements.some((row) => (row.receivedUplinkMbps ?? 0) > 0 || (row.receivedDownlinkMbps ?? 0) > 0)
  const running = s && !roundIsReleased(s) && !['failed', 'verification_unavailable', 'blocked', 'results_ready'].includes(s.stage)
  const progressLabels: Record<string, string> = { plan: text('規劃調整', 'Planning'), precheck: text('檢查方案', 'Checking plan'),
    apply: text('套用政策', 'Applying policy'), postcheck: text('驗證網路效果', 'Verifying effect'),
    restore: text('還原政策', 'Restoring policy'), restoration: text('確認還原', 'Checking restoration'),
    completed: text('迴圈已結束', 'Loop finished'), failed: text('執行失敗', 'Execution failed') }
  return <section className="space-y-3 rounded-xl border border-slate-200 bg-white p-4" aria-label="Actual on-prem round evidence"
    data-testid="onprem-round-evidence" data-round-id={s?.roundId ?? ''} data-sequence={s?.sequence ?? ''}
    data-generation={s?.generation ?? ''} data-policy-revision={s?.policyRevision ?? ''} data-stage={s?.stage ?? ''}
    data-fresh={String(adapter.fresh)} data-observed-at={s?.observedAt ?? ''}
    data-allocated={s?.counts.allocated ?? ''} data-registered={s?.counts.registered ?? ''}
    data-pdu-established={s?.counts.pduEstablished ?? ''} data-traffic-verified={s?.counts.trafficVerified ?? ''}
    data-visible-measurements={visibleMeasurements.length} data-traffic-visible={String(trafficVisible)}>
    <div role="status" className="flex items-center gap-2"><span aria-hidden="true" className={`h-2.5 w-2.5 rounded-full ${running && adapter.fresh ? 'motion-safe:animate-pulse bg-amber-500' : 'bg-slate-400'}`} /><h3 className="font-bold">{s?.stage ?? 'verification_unavailable'}</h3></div>
    <OnpremRoundOutcome snapshot={s} />
    {s?.agentRuntime && <p data-testid="onprem-agent-progress" className="text-sm text-violet-900">
      {text('AI 進度', 'AI progress')}: {progressLabels[s.agentRuntime.phase] ?? text('觀測網路', 'Observing network')}
      {s.agentRuntime.cycle !== undefined && ` · ${text('第', 'Cycle')} ${s.agentRuntime.cycle + 1} ${text('輪', '')}`}
    </p>}
    <p className="break-all text-xs text-slate-600">{s?.roundId ?? '—'} · generation {s?.generation ?? '—'} · policy {s?.policyRevision ?? '—'} · snapshot {s?.sequence ?? '—'}</p>
    <div data-testid="onprem-calibration-admission" data-verified-max-ues={cap?.verifiedMaxUes ?? ''}
      data-candidate-max-ues={cap?.candidateMaxUes ?? ''} data-admission-max-ues={limit ?? ''}
      data-commissioning-enabled={String(cap?.commissioningEnabled === true)} data-profile-id={cap?.commissioningProfile ?? ''}
      className="rounded bg-amber-50 p-2 text-xs">
      <b>{cap?.capacityStatus === 'unverified_ai_trial' ? text('100 UE AI 實驗：容量未驗證', '100 UE AI trial: capacity unverified') : cap?.commissioningEnabled === true ? text('未驗證校準', 'Unverified commissioning') : text('校準未啟用', 'Commissioning disabled')}</b>
      <p>{text('已驗證情境流量上限', 'Verified scenario traffic maximum')}: {cap?.verifiedMaxUes ?? '—'} · {text('候選上限', 'Candidate maximum')}: {cap?.candidateMaxUes ?? '—'} · {text('准入上限', 'Admission maximum')}: {limit ?? '—'}</p>
    </div>
    {!adapter.fresh && <p className="text-sm text-amber-900">{text('沒有新鮮量測：不顯示流量動畫。', 'No fresh observations: traffic animation is off.')}</p>}
    {adapter.error && <p role="alert" className="break-words text-sm text-red-800">{adapter.error}</p>}
    {adapter.uncertain && <p role="alert" className="text-sm text-amber-900">{text('提交結果未知，禁止重複送出；需後端核對原請求。', 'Submission outcome unknown; do not resubmit. Backend reconciliation is required.')}</p>}
    <dl className="grid grid-cols-2 gap-2 text-sm">{(['allocated', 'registered', 'pduEstablished', 'trafficVerified'] as const).map((key) => <div key={key} className="rounded-lg bg-slate-50 p-2"><dt className="text-xs text-slate-600">{key === 'trafficVerified' ? text('連線探測成功（非流量人數）', 'Connectivity probes passed (not traffic UEs)') : key}</dt><dd data-testid={`onprem-count-${key}`} className="font-mono font-bold">{adapter.fresh ? s?.counts[key] ?? '—' : '—'}</dd></div>)}</dl>
    {s?.trafficCounts && <p data-testid="onprem-traffic-participation" className="text-xs">
      {text('本輪要求／選定／最近接收端量測有流量 UE', 'Round requested / selected / transmitting UEs in the last receiver window')}: {s.trafficCounts.requested} / {s.trafficCounts.selected} / {s.trafficCounts.observedTransmitting ?? '—'}
      {s.trafficCounts.observedAt ? ` · ${s.trafficCounts.observedAt}` : text('（尚無接收端量測）', ' (receiver measurements unavailable)')}
    </p>}
    <p className="text-xs">{text('執行結果', 'Execution outcome')}: {s?.executionOutcome ?? '—'} · {text('清理', 'Cleanup')}: {s?.cleanupStatus ?? 'unknown'}</p>
    <p className="text-xs text-slate-600">{text('結果可用不代表清理完成。此輪已知資源釋放不等於 SMF 全域零 session。', 'Results ready does not mean cleanup complete. Known-round release is not proof of global SMF zero.')}</p>
    {s && s.errors.length > 0 && <section aria-label="Round diagnostic history" className="space-y-1">
      <h4 className="text-xs font-semibold text-slate-600">{text('本輪診斷紀錄（非即時狀態）', 'Round diagnostic history (not live status)')}</h4>
      {s.errors.map((error, index) => <p key={index} className="break-words text-xs text-amber-900">{error}</p>)}
    </section>}
    {s?.roundId && !roundIsReleased(s) && <button data-testid="scenario-cleanup" type="button" onClick={() => void adapter.cancel()} disabled={adapter.pending || (adapter.uncertain && !adapter.canCancel) || (s.stage === 'cleaning' && s.cleanupStatus !== 'blocked')} className="min-h-11 rounded-lg border border-amber-400 px-4 text-sm font-bold text-amber-950 disabled:opacity-50">{s.stage === 'cleaning' ? (s.cleanupStatus === 'blocked' ? text('重試此輪清理', 'Retry cleanup') : text('正常清理中…', 'Normal cleanup in progress…')) : text('停止並清理此輪', 'Stop and clean this round')}</button>}
  </section>
}

export function OnpremPolicyPanel() {
  const adapter = useOnpremScenario()!
  const { text } = useLocale()
  const actions = adapter.snapshot?.actions ?? []
  const policies = actions.filter((action) => action.kind === 'application_policy')
  const audits = actions.filter((action) => action.kind !== 'application_policy')
  const workload = audits.find((action) => action.kind === 'traffic_window' && validWorkload(action.workload))?.workload
  const names: Record<string, string> = {
    ue_allocation: text('UE 配置', 'UE allocation'),
    ue_stop: text('UE 停止／清理', 'UE stop / cleanup'),
    traffic_window: text('接收端量測視窗', 'Receiver measurement window'),
    no_additional_policy: text('不新增策略（未送出 N5 政策）', 'No additional policy (no N5 policy submitted)'),
    zero_workload: text('零 UE 工作負載', 'Zero-UE workload'),
  }
  const fields = ['requested', 'accepted', 'installed', 'effectVerified'] as const
  const labels = {
    requested: text('已請求', 'Requested'), accepted: text('已接受', 'Accepted'),
    installed: text('已安裝', 'Installed'), effectVerified: text('效果已驗證', 'Effect verified'),
  }
  const evidence = (action: typeof actions[number], policy: boolean) => <dl className="mt-2 grid grid-cols-2 gap-2 text-xs">{fields.map((key) => <div key={key}><dt>{policy ? labels[key] : `${text('稽核欄位', 'Audit field')}: ${key}`}</dt><dd>{action[key] === true ? text('已記錄為是', 'Recorded: yes') : text('未證實', 'Not confirmed')}</dd></div>)}</dl>
  const audit = (action: typeof actions[number]) => {
    const diagnostic = action.kind === 'execution_failure' || action.kind === 'traffic_failure'
    const detail = diagnosticFields(action)
    return <article key={action.id} data-testid="resource-action-audit" className={`mt-2 rounded-lg border p-3 ${diagnostic ? 'border-amber-300 bg-amber-50' : 'border-slate-200 bg-white'}`}>
      <b className="text-xs">{diagnostic ? (action.kind === 'execution_failure' ? text('執行未完成診斷（非政策）', 'Execution stopped diagnostic (not policy)') : text('流量量測失敗診斷（非政策）', 'Traffic measurement failure diagnostic (not policy)')) : names[action.kind ?? ''] ?? text('未分類操作（不視為政策）', 'Unclassified action (not treated as policy)')}</b>
      <p className="break-all text-xs text-slate-500">{action.id} · {action.kind ?? text('類型未知', 'unknown kind')}</p>
      {diagnostic ? <dl data-testid="round-failure-diagnostic" className="mt-2 space-y-1 text-xs">
        <div><dt>{text('診斷代碼', 'Diagnostic code')}</dt><dd>{detail.code}</dd></div>
        <div><dt>{text('發生階段', 'Stage')}</dt><dd>{detail.stage}</dd></div>
        <div><dt>{text('原始紀錄時間', 'Original recorded time')}</dt><dd>{detail.observedAt ?? '—'}</dd></div>
      </dl> : evidence(action, false)}
    </article>
  }
  return <section className="space-y-3" aria-label="Round action evidence">
    <h3 className="font-bold text-violet-950">{text('本輪操作與量測紀錄', 'Round actions and measurement records')}</h3>
    <OnpremRoundOutcome snapshot={adapter.snapshot} />
    <p className="text-sm text-amber-900">{adapter.snapshot?.capabilities.reason || text('只顯示後端已證實的能力；OpenAI 可用不代表 QoS 操作可用。', 'Only backend-proven capabilities are available. OpenAI availability is not QoS capability.')}</p>
    <p className="text-xs text-slate-600">{text('以下為此輪歷史稽核，不表示資源目前仍運作或政策仍安裝。即時狀態請見下方觀測。', 'These are historical round audit records, not proof that resources are still running or policies remain installed. Current observations appear below.')}</p>
    {workload && <section data-testid="onprem-round-workload" data-profile-id={workload.profileId}
      data-comparison-fingerprint={workload.comparisonFingerprint} data-budget-kbps-per-direction={workload.budgetKbpsPerDirection}
      data-requested-uplink-kbps={workload.requestedUplinkKbps} data-requested-downlink-kbps={workload.requestedDownlinkKbps} data-requested-combined-kbps={workload.requestedCombinedKbps}
      data-applied-uplink-kbps={workload.appliedUplinkKbps} data-applied-downlink-kbps={workload.appliedDownlinkKbps} data-applied-combined-kbps={workload.appliedCombinedKbps}
      data-cap-reason={workload.capReason ?? ''} data-qos-effect-claimed="false" className="rounded border border-amber-200 p-3 text-xs">
      <h4 className="font-bold">{text('固定送出負載（非 QoS 效果）', 'Fixed offered load (not a QoS effect)')}</h4>
      <p>{workload.profileId}</p>
      <p>{text('請求 UL / DL / 合計', 'Requested UL / DL / combined')}: {workload.requestedUplinkKbps} / {workload.requestedDownlinkKbps} / {workload.requestedCombinedKbps} kbps</p>
      <p>{text('套用 UL / DL / 合計', 'Applied UL / DL / combined')}: {workload.appliedUplinkKbps} / {workload.appliedDownlinkKbps} / {workload.appliedCombinedKbps} kbps</p>
      <p>{text('每方向校準預算', 'Calibration budget per direction')}: {workload.budgetKbpsPerDirection} kbps · {workload.capReason ?? text('未封頂', 'Not capped')}</p>
      <p>{text('送出負載不是實測吞吐；不是 PCF／UPF 限速證明。', 'Offered load is not measured throughput or proof of PCF/UPF policing.')}</p>
      <table><thead><tr><th>SUPI</th><th>{text('情境', 'Scenario')}</th><th>{text('請求 / 套用 kbps', 'Requested / applied kbps')}</th></tr></thead><tbody>{workload.perUe.map((row) => <tr key={row.supi}><td>{row.supi}</td><td>{row.scenario}</td><td>{row.requestedKbps} / {row.appliedKbps}</td></tr>)}</tbody></table>
    </section>}
    {policies.length > 0 ? <section aria-label="Official policy evidence"><h4 className="font-bold text-violet-950">{text('官方 PCF → SMF → PFCP → UPF', 'Official PCF → SMF → PFCP → UPF')}</h4>{policies.map((action) => <article key={action.id} data-testid="application-policy-audit" className="mt-2 rounded-lg border border-violet-200 bg-white p-3"><b className="text-xs">{text('應用政策', 'Application policy')} · {action.id}</b>{evidence(action, true)}</article>)}</section> : <p className="text-sm text-slate-600">{text('此輪尚無應用政策操作紀錄；資源操作不代表 N5 政策已套用。', 'No application-policy action recorded for this round; resource actions do not imply an N5 policy was applied.')}</p>}
    {audits.length > 0 && <section aria-label="Resource and measurement audit"><h4 className="text-sm font-bold">{text('資源與量測稽核（非政策確認）', 'Resource and measurement audit (not policy confirmation)')}</h4>{audits.map(audit)}</section>}
    <OnpremRoundEvidence adapter={adapter} />
  </section>
}
