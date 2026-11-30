import { terms } from '../../../i18n/terms'
import { diagnosticFields, receiverEvidenceCoverage, roundIsReleased, verifiedReceiverMeasurements, type ScenarioSnapshot } from '../../services/onpremScenarios';
import { type ScenarioAdapter } from './ScenarioContext';
import { hasV2SessionPublication } from '../../services/onpremScenarios';
export function onpremJourneyStep(stage?: string): 1 | 2 | 3 | 4 {
    if (['results_ready', 'cleaning', 'completed'].includes(stage || ''))
        return 4;
    if (['applying_policy', 'verifying_policy', 'measuring_result'].includes(stage || ''))
        return 3;
    if (['preflight', 'allocating', 'registering', 'establishing_pdu', 'verifying_connectivity', 'measuring_baseline'].includes(stage || ''))
        return 3;
    return 1;
}
export function OnpremRoundOutcome({ snapshot: s }: {
    snapshot: ScenarioSnapshot | null;
}) {
    const aborted = s?.executionOutcome === 'failed' || s?.executionOutcome === 'cancelled';
    const outcome = s?.executionOutcome === 'failed' ? '失敗'
        : s?.executionOutcome === 'cancelled' ? '已取消'
            : s?.executionOutcome === 'passed' ? '通過' : '尚無結果';
    const cleanup = s?.cleanupStatus === 'verified' ? '已驗證釋放'
        : s?.cleanupStatus === 'blocked' ? '異常'
            : s?.cleanupStatus === 'pending' ? '待確認' : '尚未驗證';
    return <div role="status" data-testid="onprem-round-outcome" data-execution-outcome={s?.executionOutcome ?? ''} data-cleanup-status={s?.cleanupStatus ?? ''} className={`rounded-lg border px-3 py-2 text-sm font-bold ${aborted ? 'border-amber-300 bg-amber-50 text-amber-950' : 'border-slate-300 bg-slate-50 text-slate-900'}`}>
    <span>{'執行結果'}: {outcome}</span><span> · {'清理'}: {cleanup}</span>
    {s?.stage==='completed' && s.releaseProof?.networkContinuity==='unproven' && <p>網路連續性未證明</p>}
    {s?.stage==='completed' && s.releaseProof?.networkContinuity==='proven' && <p>網路連續性已驗證</p>}
    {s && !hasV2SessionPublication(s) && <p data-testid="legacy-session-read-only" className="mt-1 text-xs">{terms.legacySession}</p>}
  </div>;
}
export function OnpremRoundEvidence({ adapter }: {
    adapter: ScenarioAdapter;
}) {
    const s = adapter.snapshot;
    const visibleMeasurements = adapter.fresh ? verifiedReceiverMeasurements(s, adapter.now) : [];
    const coverage = receiverEvidenceCoverage(s, adapter.fresh ? adapter.now : Number.POSITIVE_INFINITY);
    const trafficVisible = visibleMeasurements.some((row) => (row.receivedUplinkMbps ?? 0) > 0 || (row.receivedDownlinkMbps ?? 0) > 0);
    const running = s && !roundIsReleased(s) && !['failed', 'verification_unavailable', 'blocked', 'results_ready'].includes(s.stage);
    const progressLabels: Record<string, string> = { plan: '規劃調整', precheck: '檢查方案',
        apply: '套用政策', postcheck: '驗證網路效果',
        restore: '還原政策', restoration: '確認還原',
        completed: '迴圈已結束', failed: '執行失敗' };
    return <section className="space-y-3 rounded-xl border border-slate-200 bg-white p-4" aria-label="Actual on-prem round evidence" data-testid="onprem-round-evidence" data-round-id={s?.roundId ?? ''} data-sequence={s?.sequence ?? ''} data-generation={s?.generation ?? ''} data-policy-revision={s?.policyRevision ?? ''} data-stage={s?.stage ?? ''} data-fresh={String(adapter.fresh)} data-observed-at={s?.observedAt ?? ''} data-allocated={s?.counts.allocated ?? ''} data-registered={s?.counts.registered ?? ''} data-pdu-established={s?.counts.pduEstablished ?? ''} data-traffic-verified={s?.counts.trafficVerified ?? ''} data-visible-measurements={visibleMeasurements.length} data-traffic-visible={String(trafficVisible)}>
    <div role="status" className="flex items-center gap-2"><span aria-hidden="true" className={`h-2.5 w-2.5 rounded-full ${running && adapter.fresh ? 'motion-safe:animate-pulse bg-amber-500' : 'bg-slate-400'}`}/><h3 className="font-bold">{s?.stage ?? 'verification_unavailable'}</h3></div>
    <OnpremRoundOutcome snapshot={s}/>
    {s?.agentRuntime && <p data-testid="onprem-agent-progress" className="text-sm text-primary-900">
      {'AI 進度'}: {progressLabels[s.agentRuntime.phase] ?? '觀測網路'}
      {s.agentRuntime.cycle !== undefined && ` · ${'第'} ${s.agentRuntime.cycle + 1} ${'輪'}`}
    </p>}
    <p className="break-all text-xs text-slate-600">{s?.roundId ?? '—'} · generation {s?.generation ?? '—'} · policy {s?.policyRevision ?? '—'} · snapshot {s?.sequence ?? '—'}</p>
    {!adapter.fresh && <p className="text-sm text-amber-900">{terms.noFresh}</p>}
    {adapter.error && <p role="alert" className="break-words text-sm text-red-800">{adapter.error}</p>}
    {adapter.uncertain && <p role="alert" className="text-sm text-amber-900">{'提交結果未知，禁止重複送出；需後端核對原請求。'}</p>}
    <dl className="grid grid-cols-2 gap-2 text-sm">{(['allocated', 'registered', 'pduEstablished', 'trafficVerified'] as const).map((key) => <div key={key} className="rounded-lg bg-slate-50 p-2"><dt className="text-xs text-slate-600">{key === 'trafficVerified' ? '連線探測成功（非流量人數）' : key}</dt><dd data-testid={`onprem-count-${key}`} className="font-mono font-bold">{adapter.fresh ? s?.counts[key] ?? '—' : '—'}</dd></div>)}</dl>
    {s?.trafficCounts && <p data-testid="onprem-traffic-participation" className="text-xs">
      {'本輪要求／選定／最近接收端量測有流量 UE'}: {s.trafficCounts.requested} / {s.trafficCounts.selected} / {coverage.status === 'complete' ? s.trafficCounts.observedTransmitting ?? '—' : '—'}
      {coverage.status !== 'complete' ? '（接收端證據不完整／未知）' : s.trafficCounts.observedAt ? ` · ${s.trafficCounts.observedAt}` : '（尚無接收端量測）'}
    </p>}
    {coverage.expected > 0 && <div data-testid="onprem-receiver-coverage" data-status={coverage.status}
      data-expected={coverage.expected} data-session-bindings={coverage.sessionBindings} data-uplink={coverage.uplink}
      data-downlink={coverage.downlink} data-duplex={coverage.duplex} className="text-xs">
      <p>新鮮接收端證據：UL {coverage.uplink} / {coverage.expected} UE · DL {coverage.downlink} / {coverage.expected} UE · 雙向 {coverage.duplex} / {coverage.expected} UE</p>
      {coverage.status === 'unknown' && <p>證據不完整／未知：缺少 session 綁定 {coverage.missingSessionBindings}；UL {coverage.missingUplink}；DL {coverage.missingDownlink}。</p>}
    </div>}
    <p className="text-xs">{'執行結果'}: {s?.executionOutcome ?? '—'} · {'清理'}: {s?.cleanupStatus ?? 'unknown'}</p>
    {s && s.errors.length > 0 && <section aria-label="Round diagnostic history" className="space-y-1">
      <h4 className="text-xs font-semibold text-slate-600">{'本輪診斷紀錄（非即時狀態）'}</h4>
      {s.errors.map((error, index) => <p key={index} className="break-words text-xs text-amber-900">{error}</p>)}
    </section>}
  </section>;
}
export function OnpremPolicyPanel({adapter}: {adapter:ScenarioAdapter}) {
    const actions = adapter.snapshot?.actions ?? [];
    const policies = actions.filter((action) => action.kind === 'application_policy');
    const audits = actions.filter((action) => action.kind !== 'application_policy');
    const names: Record<string, string> = {
        ue_allocation: 'UE 配置',
        ue_stop: 'UE 停止／清理',
        traffic_window: '接收端量測視窗',
        no_additional_policy: '不新增策略（未送出 N5 政策）',
        zero_workload: '零 UE 工作負載',
    };
    const fields = ['requested', 'accepted', 'installed', 'effectVerified'] as const;
    const labels = {
        requested: '已請求', accepted: '已接受',
        installed: '已安裝', effectVerified: '效果已驗證',
    };
    const evidence = (action: typeof actions[number], policy: boolean) => <dl className="mt-2 grid grid-cols-2 gap-2 text-xs">{fields.map((key) => <div key={key}><dt>{policy ? labels[key] : `${'稽核欄位'}: ${key}`}</dt><dd>{action[key] === true ? '已記錄為是' : '未證實'}</dd></div>)}</dl>;
    const audit = (action: typeof actions[number]) => {
        const diagnostic = action.kind === 'execution_failure' || action.kind === 'traffic_failure';
        const detail = diagnosticFields(action);
        return <article key={action.id} data-testid="resource-action-audit" className={`mt-2 rounded-lg border p-3 ${diagnostic ? 'border-amber-300 bg-amber-50' : 'border-slate-200 bg-white'}`}>
      <b className="text-xs">{diagnostic ? (action.kind === 'execution_failure' ? '執行未完成診斷（非政策）' : '流量量測失敗診斷（非政策）') : names[action.kind ?? ''] ?? '未分類操作（不視為政策）'}</b>
      <p className="break-all text-xs text-slate-500">{action.id} · {action.kind ?? '類型未知'}</p>
      {diagnostic ? <dl data-testid="round-failure-diagnostic" className="mt-2 space-y-1 text-xs">
        <div><dt>{'診斷代碼'}</dt><dd>{detail.code}</dd></div>
        <div><dt>{'發生階段'}</dt><dd>{detail.stage}</dd></div>
        <div><dt>{'原始紀錄時間'}</dt><dd>{detail.observedAt ?? '—'}</dd></div>
      </dl> : evidence(action, false)}
    </article>;
    };
    return <section className="space-y-3" aria-label="Round action evidence">
    <h3 className="font-bold text-primary-950">{'本輪操作與量測紀錄'}</h3>
    <OnpremRoundOutcome snapshot={adapter.snapshot}/>
    {adapter.snapshot?.capabilities.reason && <p className="text-sm text-amber-900">{adapter.snapshot.capabilities.reason}</p>}
    {policies.length > 0 ? <section aria-label="Official policy evidence"><h4 className="font-bold text-primary-950">{'官方 PCF → SMF → PFCP → UPF'}</h4>{policies.map((action) => <article key={action.id} data-testid="application-policy-audit" className="mt-2 rounded-lg border border-primary-200 bg-white p-3"><b className="text-xs">{'應用政策'} · {action.id}</b>{evidence(action, true)}</article>)}</section> : <p className="text-sm text-slate-600">{terms.noPolicy}</p>}
    {audits.length > 0 && <section aria-label="Resource and measurement audit"><h4 className="text-sm font-bold">{'資源與量測稽核（非政策確認）'}</h4>{audits.map(audit)}</section>}
    <OnpremRoundEvidence adapter={adapter}/>
  </section>;
}
