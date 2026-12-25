import { useEffect, useState } from 'react'
import { AgentEvidence, ResourceEvidence } from '../../city-map/components/demand/AgentAssurance'
import { formatRate } from '../../city-map/domain/rateFormat'
import { formatGoal, metricLabels, metricUnits, type GoalMetric, type ManagementGoalsValue } from '../../city-map/domain/managementGoals'
import { serviceName } from '../../i18n/terms'
import { AssistantLog } from '../../city-map/components/demand/ManagementGoals'
import { readAssurance, type Assurance } from '../../services/intent/assurance'
import { useExperimentAssistant } from '../../services/intent/experimentAssistant'
import type { DemandDraft } from '../../services/intent/cityDemandWorkspace'
import type { AssuranceDemand, ManagementDecision, ManagementReport, TaskPlan } from '../../services/intent/managementReport'

const goalMetrics: Record<string, GoalMetric> = { app_rtt_ms: 'rtt', app_probe_loss_ratio: 'loss', app_received_bps: 'throughput' }
const labels: Record<string, string> = {
  app_received_bps: '平均接收速率', app_rtt_ms: '往返時間 P95', app_probe_loss_ratio: '探測遺失率',
  met: '達標', violated: '未達標', unknown: '無法判定', pending: '等待中', unverified: '未驗證',
  feasible: '可行', infeasible: '不可行',
  qos: '品質代理', resource: '資源代理', ran: '無線接取代理', core: '核心網代理',
  observation: '觀測', review: '審查', planner: '規劃', action: '執行', verification: '驗證',
  completed: '完成', running: '執行中', in_progress: '進行中', blocked: '受阻', failed: '失敗', canceled: '已取消', cancelled: '已取消', skipped: '略過',
  deciding: '決策中', discussed: '已討論', awaiting_approval: '等待核准', applying: '套用中', applied: '已套用', measured: '已量測',
  hold: '維持現況（不擴充）', scale_nf: '調整 NF 副本', update_qos: '調整 QoS',
  improved: '有改善', 'no-improvement': '無改善', incomparable: '無法比較', rolled_back: '已回復', rollback_failed: '回復失敗', success: '成功',
  rtt: '延遲未達標', loss: '遺失率未達標', throughput: '吞吐量未達標', cost: '可能節省成本',
  agent_disabled: '代理已停用', agent_missing: '缺少代理', review_missing: '缺少審查', prerequisite_blocked: '前置條件受阻',
  not_authorized: '未授權', no_measurement: '沒有量測', effect_rejected: '效果未通過驗證',
  no_targets: '沒有品質目標', evidence_missing: '缺少量測證據', evidence_stale: '量測證據過期', evidence_partial: '量測區間不完整',
  round_not_running: '回合未在執行', service_not_active: '服務未啟用', measurement_error: '量測錯誤', metric_unavailable: '指標無法取得',
  target_missed: '未達品質目標', awaiting_service: '等待服務啟動',
  offeredBps: '設定送出速率', senderBps: '傳送端速率', receiverBps: '接收端速率', thresholdBps: '目標速率', threshold: '目標值',
  value: '量測值', packets: '封包數', lostPackets: '遺失封包', sent: '探測送出', received: '探測回應', observedAt: '觀測時間',
  UL: '上行', DL: '下行', direction: '方向', unit: '單位', reasons: '原因',
  input: '讀取輸入', discussion: '協商', decision: '決策', authorization: '授權', execution: '執行', measure: '量測',
  qos_improved: '達標需求比例提升', qos_regression: '品質退步', cost_reduced: '成本指標下降', no_benefit: '沒有量測到效益',
  interrupted: '驗證遭中斷', measurement_timeout: '驗證量測逾時',
}
const label = (code: string) => labels[code] ?? code
const stopLabels: Record<string, string> = {
  goals_met: '目標均達標，回合完成', observation_only: '未授權擴充，僅觀察後結束', no_action: '兩次確認未達標但均選擇不調整',
  budget_exhausted: '已達決策次數上限', baseline_timeout: '逾時仍沒有可用的基準量測', runner_unavailable: '決策代理無法使用',
  evidence_timeout: '未取得下一次有效量測，已停止決策', recovery_unconfirmed: '量測尚未證實服務已穩定恢復', verification_failed: '未能確認調整效果或回復結果',
  apply_ambiguous: '調整結果不明，已停止後續操作', decision_failed: '連續兩次決策失敗', rollback_failed: 'NF 副本回復失敗', internal_error: '系統內部錯誤',
}
const stopText = (report: ManagementReport) => report.stopReason
  ? `回合停止原因：${stopLabels[report.stopReason] ?? report.stopReason}` : '沒有記錄自動停止原因。'
const compensationLabels: Record<string, string> = { success: '已回復原副本數', failure: '回復失敗', skipped: '未執行回復', unknown: '回復結果不明' }
const percent = (value: number) => `${Number((value * 100).toFixed(1))}%`
const index = (value: number) => Number(value.toFixed(3))

function details(row: ManagementDecision, name: Name): string[] {
  const { change, impact } = row
  return [
    row.demandIds && `調整涵蓋需求：${row.demandIds.map(name).join('、')}`,
    change && `讀回確認：${change.siteId ? `${change.siteId} 站點 ` : ''}${change.nfType ?? ''}（${change.deployment}）副本 ${change.previousReplicas} → ${change.replicas}`,
    change && change.estimatedCostDelta !== null && `預估成本指標變化：${change.estimatedCostDelta > 0 ? '+' : ''}${index(change.estimatedCostDelta)}（非金額）`,
    change && change.costBefore !== null && change.costAfter !== null && `套用時讀回成本指標：${index(change.costBefore)} → ${index(change.costAfter)}（NF 佔用比例，非金額）`,
    impact && impact.beforeMetRatio !== null && impact.afterMetRatio !== null && `涵蓋需求達標比例：${percent(impact.beforeMetRatio)} → ${percent(impact.afterMetRatio)}`,
    impact?.reason && `效果驗證：${label(impact.reason)}`,
    row.errorCode && `${row.failedPhase ? `${label(row.failedPhase)}階段` : ''}未完成（代碼 ${row.errorCode}）`,
    row.compensation && `失敗後處置：${compensationLabels[row.compensation] ?? row.compensation}`,
    row.rollback && `驗證後回復原副本：${label(row.rollback)}`,
  ].filter((line): line is string => Boolean(line))
}
const amount = (value: number | null, unit: string) => value === null ? '無資料'
  : unit === 'bps' ? formatRate(value) : unit === 'ratio' ? `${Number((value * 100).toFixed(2))}%` : `${Number(value.toFixed(2))} ${unit}`
const evidenceText = (key: string, value: string | number) => typeof value === 'string' ? value.split(',').map(label).join('、')
  : key === 'observedAt' ? new Date(value * 1000).toLocaleTimeString('zh-TW') : key.endsWith('Bps') ? formatRate(value) : String(value)
const card = 'min-w-0 space-y-2 break-words rounded border p-3 text-xs'
const button = 'min-h-9 rounded border px-3 disabled:opacity-40'
type Name = (demandId: string) => string

function Diagnoses({ row }: { row: AssuranceDemand }) {
  return <>
    {row.targets.filter(t => t.incident === 'open' || t.incident === 'recovering').map(t =>
      <p key={t.id} className="text-amber-800">
        {label(t.metric)}{t.direction && t.direction !== 'round-trip' && ` · ${label(t.direction.toUpperCase())}`}
        {t.incident === 'recovering' ? `正在恢復，已連續達標 ${t.passes} 次`
          : t.breaches ? `已連續未達標 ${t.breaches} 次` : '仍待確認是否恢復'}
      </p>)}
    {row.diagnosis.length > 0 && <ul className="list-disc pl-4">{row.diagnosis.map((item, i) => <li key={i}>
      {item.summary}
      {item.evidence.length > 0 && <span className="text-slate-600">（{item.evidence.map(e => `${label(e.key)} ${evidenceText(e.key, e.value)}`).join('；')}）</span>}
    </li>)}</ul>}
  </>
}

function Plan({ plan, name }: { plan: TaskPlan; name: Name }) {
  const title = (id: string) => {
    const task = plan.tasks.find(row => row.id === id)
    return task ? `${task.demandId ? name(task.demandId) + ' ' : ''}${label(task.kind)}${task.kind === 'review' ? `（${label(id.split('/').pop()!)}）` : ''}` : '未知工作'
  }
  return <details>
    <summary>任務拆解 · {label(plan.status)} · {plan.subintents.length} 項需求</summary>
    {plan.summary && <p>{plan.summary}</p>}
    {plan.blockedBy.length > 0 && <p className="text-amber-700">阻擋原因：{plan.blockedBy.map(row => row.split(':').map(label).join('：')).join('、')}</p>}
    <ul className="list-disc pl-4">{plan.subintents.map(row => <li key={row.id}>
      {name(row.demandId)}{row.priority !== null && ` · 優先級 ${row.priority}`} · {label(row.evidenceStatus)}{row.violations.length > 0 && ` · ${row.violations.map(label).join('、')}`}
    </li>)}</ul>
    <ol aria-label="工作與相依關係" className="max-h-60 list-decimal overflow-auto pl-4">{plan.tasks.map(task => <li key={task.id}>
      {title(task.id)} · {label(task.status)}{task.assessment && ` · 審查${label(task.assessment)}`}{task.reason && ` · ${label(task.reason)}`}{task.reused && ' · 沿用'}
      <span className="block text-slate-600">代理 {task.agentId ?? '未指派'}{task.dependsOn.length > 0 && `；需先完成：${task.dependsOn.map(title).join('、')}`}</span>
    </li>)}</ol>
  </details>
}

function Decisions({ rows, name }: { rows: ManagementDecision[]; name: Name }) {
  if (!rows.length) return <p>尚無決策紀錄。</p>
  return <>
    {rows.length > 20 && <p>僅顯示最近 20 筆決策。</p>}
    <ol aria-label="決策與回復紀錄" className="max-h-96 space-y-2 overflow-auto">{rows.slice(-20).reverse().map(row => <li key={row.id} className="rounded border p-2">
      <p className="font-semibold">{row.action ? label(row.action) : '尚未選定動作'} · {label(row.phase)}{row.outcome && row.outcome !== row.phase && row.outcome !== row.action && ` · ${label(row.outcome)}`}</p>
      {row.reason && <p>理由：{label(row.reason)}</p>}
      {details(row, name).map(line => <p key={line} className={row.rollback === 'failed' || row.compensation === 'failure' ? 'text-red-700' : ''}>{line}</p>)}
      {row.taskPlan && <Plan plan={row.taskPlan} name={name} />}
    </li>)}</ol>
  </>
}

export function LiveManagement(props: { roundId: string; decisions: boolean }) {
  return <Live key={props.roundId} {...props} />
}

function Live({ roundId, decisions }: { roundId: string; decisions: boolean }) {
  const [data, setData] = useState<Assurance>()
  const [failed, setFailed] = useState(false)

  useEffect(() => {
    const abort = new AbortController()
    let loading = false
    async function load() {
      if (loading || document.visibilityState !== 'visible') return
      loading = true
      try {
        const value = await readAssurance(roundId, abort.signal)
        if (!abort.signal.aborted) { setData(value); setFailed(false) }
      } catch {
        if (!abort.signal.aborted) setFailed(true)
      } finally { loading = false }
    }
    const refresh = () => void load()
    refresh()
    const timer = setInterval(refresh, 5000)
    document.addEventListener('visibilitychange', refresh)
    return () => { abort.abort(); clearInterval(timer); document.removeEventListener('visibilitychange', refresh) }
  }, [roundId])

  const report = data?.managementReport
  return <section data-testid="live-management" aria-label={decisions ? '代理決策' : '即時品質'} className={card}>
    <h4 className="font-bold">{decisions ? '代理決策' : '即時品質與診斷'}{data && ` · ${label(data.status)}`}</h4>
    {failed && <p role="alert" className="text-red-700">資料讀取失敗，顯示內容可能不是最新。</p>}
    {!data && !failed && <p>讀取中。</p>}
    {data?.needsRenegotiation && <p className="text-amber-700">有需求持續未達標，回合結束後可查看報告並重新協商。</p>}
    {data && !decisions && <>
      {data.demands.length === 0 && <p>尚無需求量測。</p>}
      {data.demands.map(row => <div key={row.id} className="rounded border p-2">
        <p className="font-semibold">{row.id} · {label(row.status)} · {row.ageSeconds === null ? '尚無量測' : `${Math.round(row.ageSeconds)} 秒前量測`}</p>
        {row.reasons.length > 0 && <p>{row.reasons.map(label).join('、')}</p>}
        {row.values.map(m => <p key={m.id} className={m.met === false ? 'text-amber-800' : ''}>
          {label(m.metric)}{m.direction && m.direction !== 'round-trip' && ` ${label(m.direction.toUpperCase())}`} {amount(m.value, m.unit)} · 目標 {m.comparator === 'gte' ? '≥' : '≤'} {amount(m.threshold, m.unit)}
        </p>)}
        <Diagnoses row={row} />
      </div>)}
      <details className="space-y-2"><summary>資源狀態與節點配置</summary><ResourceEvidence data={data} /></details>
    </>}
    {data && decisions && <>
      <details className="space-y-2"><summary>各代理的審查依據與歷史成效</summary><AgentEvidence data={data} /></details>
      {data.managementReportInvalid && <p role="alert" className="text-red-700">決策紀錄格式無法辨識。</p>}
      {!data.managementReportInvalid && <Decisions rows={report?.decisions ?? []} name={id => id} />}
    </>}
  </section>
}

type Props = { draft: DemandDraft; onNext?: (goals?: ManagementGoalsValue) => void }

function demandName(draft: DemandDraft): Name {
  return id => {
    const at = draft.serviceDemands.findIndex(row => row.demandId === id)
    return at < 0 ? id : `${draft.serviceDemands[at].ueId}・${serviceName(draft.serviceDemands[at].serviceId, at)}`
  }
}

function compare(report: ManagementReport, goals: ManagementGoalsValue | undefined) {
  const ids = new Set([...(report.final?.demands ?? []), ...(report.baseline?.demands ?? [])].map(row => row.id)
    .concat(goals?.targets.map(row => row.demandId) ?? []))
  return [...ids].map(id => {
    const before = report.baseline?.demands.find(row => row.id === id)
    const after = report.final?.demands.find(row => row.id === id)
    const targetIds = new Set([...(after?.values ?? []), ...(before?.values ?? [])].map(row => row.id))
    const rows = [...targetIds].map(targetId => {
      const old = before?.values.find(row => row.id === targetId), now = after?.values.find(row => row.id === targetId)
      const spec = (now ?? old)!
      const goal = goals?.targets.find(row => row.demandId === id && row.metric === goalMetrics[spec.metric])
      return { targetId, spec, before: old?.value ?? null, after: now?.value ?? null, met: now?.met ?? null, goal }
    })
    const unmeasured = goals?.targets.filter(goal => goal.demandId === id && !rows.some(row => row.goal === goal)) ?? []
    return { id, after, rows, unmeasured }
  })
}

function gap({ spec, after }: { spec: AssuranceDemand['values'][number]; after: number | null }) {
  if (after === null) return '最後沒有可用量測'
  const short = spec.comparator === 'gte' ? spec.threshold - after : after - spec.threshold
  return short > 0 ? `與目標相差 ${amount(short, spec.unit)}` : '符合目標值'
}

function recommendations(report: ManagementReport, name: Name) {
  if (!report.final) return ['沒有最後量測，下一輪請先確認服務啟動與量測正常，再判斷是否調整資源。']
  const of = (status: string) => report.final!.demands.filter(row => row.status === status).map(row => name(row.id)).join('、')
  const violated = of('violated'), unclear = [of('unknown'), of('pending')].filter(Boolean).join('、')
  const kept = report.decisions.some(row => row.change && !row.rollback)
  const tried = report.decisions.some(row => row.action === 'scale_nf')
  return [
    violated && (kept ? `${violated} 調整資源後仍未達標；建議先核對各項診斷，或重新協商目標值。`
      : tried ? `${violated} 未達標，且嘗試的資源調整未確認保留；請先核對決策紀錄中的失敗或回復原因。`
      : `${violated} 未達標且本輪沒有調整資源；可核對診斷後，自行決定是否授權擴充。擴充不保證改善。`),
    unclear && `${unclear} 無法判定；下一輪請先確保量測完整。`,
    !violated && !unclear && '最後量測均達標；可沿用目前流量與目標再驗證一次。',
    report.decisions.some(row => row.rollback === 'failed' || row.compensation === 'failure' || row.compensation === 'unknown')
      && '本輪有回復失敗或結果不明的紀錄，開始下一輪前請先核對網路資源狀態。',
  ].filter((row): row is string => Boolean(row))
}

export function ExperimentReview({ draft, onNext }: Props) {
  const report = draft.managementReport
  if (!report) return <section data-testid="experiment-review" className={card}><p>尚無實驗量測報告，無法回顧本輪結果。</p></section>
  return onNext ? <Questions key={`${report.roundId}/${report.revision}`} draft={draft} report={report} onNext={onNext} />
    : <Report draft={draft} report={report} />
}

function Stale({ draft, report }: { draft: DemandDraft; report: ManagementReport }) {
  return report.revision === draft.revision ? null
    : <p role="alert" className="text-amber-700">此報告屬於另一版需求，內容可能與目前草稿不一致。</p>
}

function Report({ draft, report }: { draft: DemandDraft; report: ManagementReport }) {
  const name = demandName(draft)
  return <section data-testid="experiment-review" aria-label="實驗量測報告" className={card}>
    <h4 className="font-bold">實驗量測報告 · {label(report.status)}</h4>
    <Stale draft={draft} report={report} />
    <p>{stopText(report)}</p>
    {report.needsRenegotiation && <p className="text-amber-700">有需求持續未達標，需要重新協商。</p>}
    {!report.baseline && <p>沒有調整前量測，無法比較前後差異。</p>}
    {!report.final && <p>沒有最後量測，無法判定最終結果。</p>}
    <div className="max-h-96 space-y-2 overflow-auto">{compare(report, draft.managementGoals).map(demand => <div key={demand.id} className="rounded border p-2">
      <p className="font-semibold">{name(demand.id)} · {label(demand.after?.status ?? 'unknown')}</p>
      {demand.after && demand.after.reasons.length > 0 && <p>{demand.after.reasons.map(label).join('、')}</p>}
      {demand.rows.map(row => <div key={row.targetId} className={row.met === false ? 'text-amber-800' : ''}>
        <p>{label(row.spec.metric)}{row.spec.direction && row.spec.direction !== 'round-trip' && ` ${label(row.spec.direction.toUpperCase())}`}：{amount(row.before, row.spec.unit)} → {amount(row.after, row.spec.unit)}</p>
        <p>目標 {row.spec.comparator === 'gte' ? '≥' : '≤'} {amount(row.spec.threshold, row.spec.unit)} · {label(row.met === null ? 'unknown' : row.met ? 'met' : 'violated')} · {gap(row)}
          {row.goal?.limit !== undefined && ` · 最差可接受 ${formatGoal(row.goal.metric, row.goal.limit)}`}</p>
      </div>)}
      {demand.unmeasured.map(goal => <p key={goal.metric}>{metricLabels[goal.metric]}：目標 {metricUnits[goal.metric].comparator} {formatGoal(goal.metric, goal.threshold)}，沒有量測結果。</p>)}
      {demand.after && <Diagnoses row={demand.after} />}
    </div>)}</div>
    <h5 className="font-bold">決策與回復</h5>
    <Decisions rows={report.decisions} name={name} />
    <h5 className="font-bold">下一輪建議</h5>
    <ul className="list-disc pl-4">{recommendations(report, name).map(row => <li key={row}>{row}</li>)}</ul>
  </section>
}

type Topic = 'scale' | 'affected' | 'cost' | 'gap' | 'next'
const questions: Array<[Topic, string, RegExp]> = [
  ['cost', '成本如何？不擴充呢？', /成本|費用|花費|省|不擴|沒(有)?擴|維持/],
  ['next', '下一輪建議？', /下一輪|下次|建議|怎麼做/],
  ['affected', '影響哪些需求？', /影響|哪些(需求|服務|UE)/i],
  ['scale', '為什麼擴充？', /擴充|擴容|副本|為(什麼|何)調整/],
  ['gap', '哪些沒達標？', /達標|差距|原因|結果|品質|停止|結束|失敗|回復/],
]

function answer(topic: Topic | undefined, report: ManagementReport, name: Name): string[] {
  const scales = report.decisions.filter(row => row.action === 'scale_nf')
  const holds = report.decisions.filter(row => row.action === 'hold')
  const planned = (rows: ManagementDecision[]) => [...new Set(rows.flatMap(row => row.taskPlan?.subintents
    .filter(item => item.violations.length > 0).map(item => `${name(item.demandId)}（${item.violations.map(label).join('、')}）`) ?? []))]
  const reasons = (rows: ManagementDecision[]) => rows.slice(-5).map(row =>
    `${label(row.action!)}：${row.reason ? label(row.reason) : '沒有記錄理由'}；${label(row.outcome ?? row.phase)}${row.rollback ? `；回復${label(row.rollback)}` : ''}`)
  const evidence = scales.slice(-5).flatMap(row => details(row, name))
  if (topic === 'scale') {
    if (!scales.length) return ['本輪紀錄沒有擴充決策。', ...reasons(holds), stopText(report)]
    const rows = planned(scales)
    return [...reasons(scales), ...evidence, rows.length ? `規劃時列出的待處理需求：${rows.join('、')}` : '紀錄沒有任務拆解，無法指出觸發的需求。']
  }
  if (topic === 'affected') {
    const rows = planned(scales)
    const changed = (report.final?.demands ?? []).flatMap(after => {
      const before = report.baseline?.demands.find(row => row.id === after.id)
      return before && before.status !== after.status ? [`${name(after.id)}：${label(before.status)} → ${label(after.status)}`] : []
    })
    const covered = [...new Set(scales.flatMap(row => row.demandIds ?? []))].map(name)
    return [covered.length ? `資源調整涵蓋需求：${covered.join('、')}` : '沒有已送出調整的需求範圍紀錄。',
      rows.length ? `擴充決策規劃時涉及：${rows.join('、')}` : '紀錄無法指出擴充決策涉及的需求。',
      changed.length ? `前後狀態改變：${changed.join('、')}` : '前後量測沒有可辨識的達標狀態變化。',
      '狀態變化不代表一定由某項決策造成。']
  }
  if (topic === 'cost') {
    return ['本報告沒有成本金額，無法比較花費。',
      ...evidence,
      ...(holds.length ? reasons(holds) : ['紀錄中沒有「維持現況」決策。']),
      scales.length ? '若當時不擴充，結果會如何並沒有量測，無法推定。' : '本輪沒有擴充紀錄；擴充後的效果同樣沒有量測依據。']
  }
  if (topic === 'gap') {
    if (!report.final) return ['沒有最後量測，無法判定哪些需求未達標。', stopText(report)]
    const rows = report.final.demands.filter(row => row.status !== 'met')
    return [...(rows.length ? rows.map(row => `${name(row.id)}：${label(row.status)}；${row.diagnosis.map(item => item.summary).join('、')
      || row.reasons.map(label).join('、') || '沒有診斷紀錄'}`) : ['最後量測的需求均達標。']), stopText(report)]
  }
  if (topic === 'next') return recommendations(report, name)
  return ['我只能依本輪報告回答擴充原因、受影響需求、成本與不擴充、未達標原因及下一輪建議，請換個問法。']
}

function relaxations(draft: DemandDraft, report: ManagementReport) {
  if (report.revision !== draft.revision) return []
  return (draft.managementGoals?.targets ?? []).flatMap(goal => {
    const rows = report.final?.demands.find(row => row.id === goal.demandId)?.values.filter(row => goalMetrics[row.metric] === goal.metric) ?? []
    const values = rows.flatMap(row => row.value === null ? [] : [row.value])
    if (goal.limit === undefined || !rows.some(row => row.met === false) || values.length !== rows.length) return []
    const higher = goal.metric === 'throughput'
    const threshold = higher ? Math.floor(Math.min(...values)) : Math.max(...values)
    return (higher ? threshold >= goal.limit : threshold <= goal.limit) ? [{ goal, threshold, key: `${goal.demandId}/${goal.metric}` }] : []
  }).sort((a, b) => b.goal.priority - a.goal.priority)
}

function Questions({ draft, report, onNext }: { draft: DemandDraft; report: ManagementReport; onNext: NonNullable<Props['onNext']> }) {
  const [input, setInput] = useState('')
  const [history, setHistory] = useState<Array<{ question: string; topic?: Topic }>>([])
  const name = demandName(draft)
  const ask = (question: string, topic = questions.find(([, , pattern]) => pattern.test(question))?.[0]) =>
    setHistory(rows => [...rows.slice(-5), { question, topic }])
  const goals = draft.managementGoals
  const [chosen, setChosen] = useState<string[]>([])
  const ready = draft.nativeExecution.submission?.status === 'completed' && report.roundId === draft.scenarioRunId && report.revision === draft.revision && !!report.final
  const assistant = useExperimentAssistant({ cityId: draft.cityDefinitionRef.cityId, runId: draft.scenarioRunId,
    revision: draft.revision, phase: 'review' }, ready, draft.serviceDemands)
  async function askAssistant() {
    const text = input
    if (await assistant.send(text)) setInput(current => current === text ? '' : current)
  }
  const options = relaxations(draft, report)
  const selected = options.filter(row => chosen.includes(row.key))
  const next = (relaxed: typeof options) => onNext(goals && { ...goals, allowScaling: false, allowReconnect: false,
    targets: goals.targets.map(row => ({ ...row, ...(relaxed.some(item => item.goal === row) && { threshold: relaxed.find(item => item.goal === row)!.threshold }) })) })

  return <section data-testid="experiment-questions" aria-label="實驗後問答" className={card}>
    <h4 className="font-bold">實驗後問答</h4>
    <p className="text-slate-600">快速問答僅依本輪報告在瀏覽器內整理，不呼叫 AI 模型。</p>
    <Stale draft={draft} report={report} />
    <div className="flex flex-wrap gap-2">{questions.map(([topic, text]) =>
      <button key={topic} type="button" className={button} onClick={() => ask(text, topic)}>{text}</button>)}</div>
    <div role="log" aria-label="問答紀錄" className="max-h-72 space-y-2 overflow-auto">{history.map((row, i) => <div key={i} className="rounded border p-2">
      <p className="font-semibold">問：{row.question}</p>
      {answer(row.topic, report, name).map((line, j) => <p key={j}>{line}</p>)}
    </div>)}</div>
    <form className="flex min-w-0 gap-2" onSubmit={event => { event.preventDefault(); if (input.trim()) { ask(input.trim()); setInput('') } }}>
      <input aria-label="詢問本輪實驗" className="min-h-9 w-full min-w-0 rounded border px-2" maxLength={200} value={input} onChange={event => setInput(event.target.value)} />
      <button type="submit" disabled={!input.trim()} className={`${button} shrink-0`}>查報告</button>
      <button type="button" disabled={!ready || assistant.busy || !input.trim()} onClick={() => void askAssistant()} className={`${button} shrink-0`}>詢問 AI</button>
    </form>
    {!ready && <p className="text-slate-600">回合完成且報告與目前需求版本一致時，才能詢問 AI。</p>}
    <AssistantLog assistant={assistant} />
    <p>下一輪草稿沿用原有流量與管理目標；擴充與重新連線授權會清除，須由您重新同意。</p>
    <button type="button" className="min-h-9 rounded bg-emerald-700 px-4 font-semibold text-white"
      onClick={() => next([])}>建立下一輪草稿</button>
    {options.length > 0 && <fieldset className="space-y-2 rounded border p-2">
      <legend className="font-semibold">可選：放寬未達標的目標（依優先級排列）</legend>
      <p>僅列出最後量測仍在您設定的最差可接受值內者；依單次最後量測，不代表下一輪一定達標。</p>
      {options.map(({ goal, threshold, key }) => <label key={key} className="flex items-start gap-2">
        <input type="checkbox" checked={chosen.includes(key)} onChange={event => setChosen(rows => event.target.checked ? [...rows, key] : rows.filter(row => row !== key))} />
        <span>優先級 {goal.priority}・{name(goal.demandId)}・{metricLabels[goal.metric]}：目標 {formatGoal(goal.metric, goal.threshold)} → {formatGoal(goal.metric, threshold)}（最差可接受 {formatGoal(goal.metric, goal.limit!)}）</span>
      </label>)}
      <button type="button" className={button} disabled={!selected.length} onClick={() => next(selected)}>確認放寬勾選項目並建立草稿</button>
    </fieldset>}
  </section>
}
