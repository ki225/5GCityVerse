import { DecisionTimeline } from '../../city-map/components/scenario/DecisionTimeline'
import { TrafficQuery } from '../../city-map/components/scenario/TrafficQuery'
import { useState } from 'react'
import { AiDecisionCard, ToolRecord, type DecisionView, type Stage, type Tone } from './AiDecisionCard'
import { AgentBadges, AgentConversation, type AgentMessage } from './AgentConversation'
import { AgentEvidence, ResourceEvidence, assuranceName, useRoundAssurance } from '../../city-map/components/demand/AgentAssurance'
import { formatRate } from '../../city-map/domain/rateFormat'
import { formatGoal, metricLabels, metricUnits, hasKey, qosControllers, qosProfiles, qosTriggers,qosRateText as pairText, type GoalMetric, type ManagementGoalsValue } from '../../city-map/domain/managementGoals'
import { serviceName, trafficName } from '../../i18n/terms'
import { displayTime, observationTime } from '../../onprem/components/OnpremRuntime/results/QosTimeline'
import { echoSplitText, lossText } from '../../onprem/services/evidence/roundObservability'
import type { QosSample } from '../../onprem/services/evidence/roundObservability'
import { AssistantLog } from '../../city-map/components/demand/ManagementGoals'
import { useExperimentAssistant } from '../../services/intent/experimentAssistant'
import type { DemandDraft } from '../../services/intent/cityDemandWorkspace'
import type { AssuranceDemand, ManagementDecision, ManagementReport, QosReadback, TaskPlan } from '../../services/intent/managementReport'

const goalMetrics: Record<string, GoalMetric> = { app_rtt_ms: 'rtt', app_probe_loss_ratio: 'loss', app_received_bps: 'throughput' }
const labels: Record<string, string> = {
  app_received_bps: '平均接收速率', app_rtt_ms: '往返時間 P95', app_probe_loss_ratio: 'UDP Echo 探測遺失率',
  met: '達標', violated: '未達標', unknown: '無法判定', pending: '等待中', unverified: '未驗證',
  feasible: '可行', infeasible: '不可行',
  qos: '品質代理', resource: '資源代理', ran: '無線接取代理', core: '核心網代理',
  observation: '觀測', review: '審查', planner: '規劃', action: '執行', verification: '驗證',
  completed: '完成', running: '執行中', in_progress: '進行中', blocked: '受阻', failed: '失敗', canceled: '已取消', cancelled: '已取消', skipped: '略過',
  deciding: '決策中', discussed: '已討論', awaiting_approval: '等待核准', applying: '套用中', applied: '已套用', measured: '已量測',
  hold: '維持現況（不擴充）', scale_nf: '調整 NF 副本', update_qos: '調整 QoS',
  improved: '比較結果通過', 'no-improvement': '比較結果未通過', incomparable: '無法比較', rolled_back: '已回復', rollback_failed: '回復失敗', success: '成功',
  rtt: '延遲未達標', loss: 'UDP Echo 探測遺失率未達標', throughput: '吞吐量未達標', cost: '可能節省成本',
  agent_disabled: '代理已停用', agent_missing: '缺少代理', review_missing: '缺少審查', prerequisite_blocked: '前置條件受阻',
  not_authorized: '未授權', no_measurement: '沒有量測', effect_rejected: '效果未通過驗證',
  no_targets: '沒有品質目標', evidence_missing: '缺少量測證據', evidence_stale: '量測證據過期', evidence_partial: '量測區間不完整',
  round_not_running: '回合未在執行', service_not_active: '服務未啟用', measurement_error: '量測錯誤', metric_unavailable: '指標無法取得',
  target_missed: '未達品質目標', awaiting_service: '等待服務啟動',
  evidence_malformed: '量測資料格式異常', wrong_job: '量測不屬於目前流量工作', session_changed: 'PDU 工作階段已變更',
  job_changed: '流量工作已更換', window_overlap: '量測區間重疊', observation_gap: '量測區間不連續',
  offeredBps: '設定送出速率', senderBps: '傳送端速率', receiverBps: '接收端速率', thresholdBps: '目標速率', threshold: '目標值',
  value: '量測值', packets: '應用資料封包數', lostPackets: '遺失的應用資料封包', sent: '探測送出', received: '探測回應', late: '逾時後才回覆', unseen: '截止前無回覆',observedAt: '觀測時間',
  UL: '上行', DL: '下行', direction: '方向', unit: '單位', reasons: '原因',
  input: '讀取輸入', discussion: '協商', decision: '決策', authorization: '授權', execution: '執行', measure: '量測',
  qos_improved: '套用後樣本的達標需求比例較高',qos_regression: '品質退步', cost_reduced: '成本指標下降', no_benefit: '沒有量測到效益',
  interrupted: '驗證遭中斷', measurement_timeout: '驗證量測逾時',
}
const label = (code: string) => labels[code] ?? code
// 本機顯示策略（非 3GPP）：管理目標的 loss 是以 UDP Echo 探測量測。
const goalLabel = (metric: GoalMetric) => metric === 'loss' ? labels.app_probe_loss_ratio : metricLabels[metric]
const stopLabels: Record<string, string> = {
  manual_stop: '使用者手動停止實驗',
  demand_startup_failed: '有需求啟動失敗，無法取得基準量測，已停止決策',
  session_ambr_unchanged: 'Session-AMBR 已符合設定，未向 PCF 送出請求',
  goals_met: '目標均達標，回合完成', observation_only: '未授權擴充，僅觀察後結束', no_action: '連續兩次檢查均未調整網路，請查看決策來源與原因',
  budget_exhausted: '已達決策次數上限', baseline_timeout: '逾時仍沒有可用的基準量測', runner_unavailable: '決策代理無法使用',
  evidence_timeout: '未取得下一次有效量測，已停止決策', recovery_unconfirmed: '量測尚未證實服務已穩定恢復', verification_failed: '未能確認調整效果或回復結果',
  apply_ambiguous: '調整結果不明，已停止後續操作', decision_failed: '連續兩次決策失敗', rollback_failed: 'NF 副本回復失敗', internal_error: '系統內部錯誤',
  qos_not_triggered: '基準已達標，未向 PCF 請求政策', qos_interrupted: '先前的政策嘗試中斷，未重送', qos_failed: 'PCF 政策套用未能驗證',
  qos_observed: '政策讀回後已取得一次量測', pdu_session_terminated: 'PDU Session 已終止',  // 本機顯示策略（非 3GPP）：不列入 cleanStops，不視為目標成功。
  measurement_image_mismatch: '流量工具版本與應用服務不一致，RTT 量測窗可能無法對齊，已停止後續決策',
  combined_not_authorized: '授權內容不符合「啟動前分配＋競爭保護」組合，未執行競爭保護',
  startup_plan_unproven: '啟動前 UPF 分配紀錄缺漏或增開結果未證實，未執行競爭保護',
}
export function stopText(report: ManagementReport) {
  if (!report.stopReason) return '沒有記錄自動停止原因。'
  if (report.stopReason === 'observation_only' && report.initialUpf)
    return '回合停止原因：新連線分配與後續量測已結束。'
  if (report.stopReason === 'observation_only' && report.sessionAmbr)
    return '回合停止原因：限速實驗觀測結束，未授權自動擴充。'
  if (report.stopReason === 'qos_not_triggered' && report.qosPolicy?.profileChoice?.action === 'hold')
    return '回合停止原因：設定檔選擇結果為維持不變，未向 PCF 請求政策'
  if (report.stopReason === 'qos_not_triggered' && report.qosPolicy?.requested.protectedDemandId)
    return `回合停止原因：${report.initialUpf ? '啟動前 UPF 分配已執行；競爭保護' : ''}未向 PCF 請求限速（維持不變或條件不符），詳見政策紀錄`
  return `回合停止原因：${stopLabels[report.stopReason] ?? contentionReason(report.stopReason)}`
}
const cleanStops = new Set(['goals_met', 'manual_stop', 'observation_only', 'session_ambr_unchanged', 'qos_not_triggered', 'qos_observed'])
// 本機顯示策略（非 3GPP）：目標判定與流量 executionOutcome 分開；缺基準、防護停止或動作失敗時，量測達標不顯示為目標成功。
export function goalWithheld(report: ManagementReport | undefined) {
  if (!report?.baseline) return '缺少基準量測'
  if (report.stopReason && !cleanStops.has(report.stopReason)) return '回合由防護規則停止'
  if (report.decisions.some(row => row.failedPhase === 'execution' || row.rollback === 'failed'
    || row.compensation === 'failure' || row.compensation === 'unknown')) return '有動作失敗或結果不明'
  return null
}
// 本機顯示策略（非 3GPP）：驗證被中斷或逾時的調整沒有量測結果，回復原副本不代表效果已驗證。
const cutOffLabels: Record<string, string> = { interrupted: '已取消（驗證未完成）', measurement_timeout: '未完成（驗證逾時）' }
const cutOff = (row: ManagementDecision) => cutOffLabels[row.impact?.reason ?? '']
function statusText(row: ManagementDecision) {
  if (row.rollbackPending) return '等待回復結果'
  if (cutOff(row)) return `${cutOff(row)}${row.rollback === 'success' ? ' · 已回復原副本' : row.rollback === 'failed' ? ' · 回復原副本失敗' : ''}`
  return `${label(row.phase)}${row.outcome && row.outcome !== row.phase && row.outcome !== row.action ? ` · ${label(row.outcome)}` : ''}`
}
// 本機顯示策略（非 3GPP）：服務目標量測與 AI 調整成效分開；取消或未完成的決策不因最終量測達標而視為成功。
export function unfinishedNote(report: ManagementReport | undefined) {
  return report?.final && report.decisions.some(row => cutOff(row) || row.rollbackPending
    || ['cancelled', 'deciding', 'discussed', 'awaiting_approval', 'applying'].includes(row.phase))
    ? '本輪有 AI 決策遭取消或未完成驗證。最終量測只表示服務目標狀態，不代表 AI 調整成功或帶來改善。' : null
}
const compensationLabels: Record<string, string> = { success: '已回復原副本數', failure: '回復失敗', skipped: '未執行回復', unknown: '回復結果不明' }
const percent = (value: number) => `${Number((value * 100).toFixed(1))}%`
const index = (value: number) => Number(value.toFixed(3))

const sourceLabels = { model: 'AI 模型提出', guard: '確定性防護規則（非模型決策）',
  unflagged: '經 AI 模型流程後維持現狀；紀錄未標示是否由防護規則覆寫' }

// 本機顯示策略（非 3GPP）：只顯示固定分類；未知代碼不原樣呈現。
const stepLabels: Record<string, string> = { precheck: '改接前檢查', 'stop-traffic': '停止流量', 'ue-reconnect': 'UE 重新連線',
  'select-upf': '指定 UPF', 'pdu-session': '建立 PDU Session', latency: '套用延遲', 'traffic-start': '啟動流量' }
const failureLabels: Record<string, string> = { timeout: '逾時', connection: '連線中斷', rejected: '遭拒絕', invalid: '請求無效',
  conflict: '資源衝突', not_found: '資源不存在', command_failed: '指令執行失敗' }
function rollbackFailureText({ step, category, routesRestored, retried }: NonNullable<ManagementDecision['rollbackFailure']>) {
  return `回復失敗位置：${stepLabels[step] ?? '其他步驟'}（${failureLabels[category] ?? '其他錯誤'}）；`
    + `${routesRestored ? '已移動的 UE 已接回回復前路徑' : '無法證實 UE 路徑狀態'}${retried ? '；已重試一次' : ''}`
}

// stepped：時間線步驟已呈現來源、讀回副本與效果驗證時，明細不重複。
function details(row: ManagementDecision, name: Name, stepped = false): string[] {
  const { impact } = row
  const change = stepped && row.command ? undefined : row.change
  return [
    row.source && (!stepped || row.manualApproval) && `決策來源：${sourceLabels[row.source]}${row.manualApproval ? '；另經人工核准流程' : ''}`,
    row.demandIds && `調整涵蓋需求：${row.demandIds.map(name).join('、')}`,
    change && `讀回確認：${change.siteId ? `${change.siteId} 站點 ` : ''}${change.nfType ?? ''}（${change.deployment}）副本 ${change.previousReplicas} → ${change.replicas}`,
    change && change.estimatedCostDelta !== null && `預估成本指標變化：${change.estimatedCostDelta > 0 ? '+' : ''}${index(change.estimatedCostDelta)}（非金額）`,
    change && change.costBefore !== null && change.costAfter !== null && `套用時讀回成本指標：${index(change.costBefore)} → ${index(change.costAfter)}（NF 佔用比例，非金額）`,
    impact && impact.beforeMetRatio !== null && impact.afterMetRatio !== null && `涵蓋需求達標比例（派送前樣本 → 套用後樣本，僅為前後比較，不代表因果）：${percent(impact.beforeMetRatio)} → ${percent(impact.afterMetRatio)}`,
    !stepped && impact?.reason && `效果驗證：${label(impact.reason)}`,
    (impact?.reason === 'interrupted' || impact?.reason === 'measurement_timeout') && '驗證未完成，前後量測不予比較。',
    row.rollbackPending && '回復原副本尚無結果，期間的量測不採計。',
    // 本機顯示策略（非 3GPP）：防護規則維持現狀的代碼只表示不計入決策結論，不是模型動作失敗。
    row.errorCode && !(row.source === 'guard' && row.phase === 'completed') && `${row.failedPhase ? `${label(row.failedPhase)}階段` : ''}未完成（代碼 ${row.errorCode}）`,
    row.compensation && `失敗後處置：${compensationLabels[row.compensation] ?? row.compensation}`,
    row.movedUes && `套用當時改接 UPF 路徑的 UE（歷史紀錄，非目前路徑）：${row.movedUes.join('、')}`,
    ...(row.measured ?? []).flatMap(demand => demand.metrics.map(m => {
      const unit = m.metric.endsWith('_ms') ? 'ms' : m.metric.endsWith('_ratio') ? 'ratio' : 'bps'
      const state = (met: boolean | null) => label(met === null ? 'unknown' : met ? 'met' : 'violated')
      return `派送前樣本 → 套用後樣本 ${name(demand.demandId)}・${label(m.metric)}${m.direction && m.direction !== 'round-trip' ? ` ${label(m.direction.toUpperCase())}` : ''}：${amount(m.before, unit)}（${state(m.metBefore)}）→ ${amount(m.after, unit)}（${state(m.metAfter)}），目標 ${amount(m.target, unit)}${demand.comparable ? '' : '；前後不可直接比較'}`
    })),
    row.rollback && `${cutOff(row) ? '' : '驗證後'}回復原副本：${label(row.rollback)}${row.rollbackReplicas !== undefined ? `（讀回副本 ${row.rollbackReplicas}）` : ''}`,
    // 本機顯示策略（非 3GPP）：與一次就成功的回復區分。
    row.rollbackRetried && '首次回復遇到暫時性錯誤，重試一次後已回復',
    row.rollbackFailure && rollbackFailureText(row.rollbackFailure),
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

// 本機顯示策略：僅替換完全相符的已知需求 ID，或只對應一個已知 ID 的「前 8 碼以上＋刪節號」；保存的決策文字不變。
function readable(text: string, ids: string[], name: Name) {
  if (!ids.length) return text
  const known = [...ids].sort((a, b) => b.length - a.length).map(id => id.replace(/[.*+?^${}()|[\]\\]/g, '\\$&'))
  return text.replace(new RegExp(`(?<![\\w-])(${known.join('|')})(?![\\w-])`, 'g'), name)
    .replace(/(?<![\w-])([0-9a-f]{8}[0-9a-f-]*)(?:…|\.{3})/gi, (raw: string, prefix: string) => {
      const found = [...new Set(ids.filter(id => id.toLowerCase().startsWith(prefix.toLowerCase())))]
      return found.length === 1 ? name(found[0]) : raw
    })
}

// 本機顯示策略（非 3GPP）：清理還原與回合內量測分開呈現；沒有紀錄不視為已還原。
export function NfRestore({ report }: { report: ManagementReport }) {
  if (report.nfRestoreInvalid) return <p role="alert" className="text-red-700">NF 副本清理還原紀錄格式無法辨識。</p>
  if (report.nfRestore?.length === 0) return null // 清理確認無須還原：不顯示標題或成功訊息。
  if (!report.nfRestore) {
    const owed = report.decisions.some(row => row.change && row.rollback !== 'success'
      || row.compensation === 'failure' || row.compensation === 'unknown')
    if (!owed || !report.cleanup) return null
    return <p data-testid="nf-restore" className="text-amber-700">{report.cleanup === 'pending'
      ? '清理尚未完成，NF 副本還原結果待定（依最近一次讀取）。'
      : report.cleanup === 'blocked' ? '清理受阻，尚無 NF 副本還原結果；請處理後重試清理。'
        : '本回合已結束，但沒有留下清理還原紀錄（歷史資料不足），無法確認 NF 副本是否已還原。'}</p>
  }
  return <div data-testid="nf-restore" className="rounded border p-2 text-xs">
    <p className="font-semibold">實驗清理：NF 副本還原（清理程序執行，非模型決策；不改變回合內量測結果）</p>
    {report.cleanup === 'pending' && <p className="text-amber-700">清理重試中；以下是上次嘗試的結果，可能已過時。</p>}
    {report.decisions.some(row => row.rollback === 'failed')
      && <p className="text-amber-700">回合內的回復仍記為失敗；清理時釋放連線並還原副本，不代表回復成功。</p>}
    {report.nfRestore.map(row => <p key={row.deployment} className={row.status === 'blocked' ? 'text-red-700' : ''}>
      {row.deployment}：{row.status === 'restored' ? `已驗證還原為 ${row.replicas} 副本`
        : `還原受阻，目標 ${row.replicas} 副本尚未驗證${row.reason ? `。原因：${row.reason}` : ''}`}
    </p>)}
  </div>
}

const healthLabels = { associated: 'PFCP 關聯中', suspect: 'PFCP 關聯可疑', association_lost: 'PFCP 關聯中斷',
  recovering: 'PFCP 關聯恢復中', unknown: '狀態未知' }

// TS 29.244 §6.2.2、§6.2.6。醒目條件與文字是本機顯示策略；關聯狀態不代表流量或服務已恢復。
function UpfHealth({ report }: { report: ManagementReport }) {
  const rows = report.upfHealth ?? []
  if (!rows.length && !report.upfHealthInvalid) return null
  const flagged = (row: (typeof rows)[number]) => row.lossObserved || ['suspect', 'association_lost', 'recovering'].includes(row.status)
  const warnings = rows.filter(flagged).length
  return <details data-testid="upf-health" className="rounded border p-2 text-xs">
    <summary className={warnings || report.upfHealthInvalid ? 'font-semibold text-amber-700' : 'font-semibold'}>
      UPF 狀態（SMF 回報）· {rows.length} 個{warnings > 0 && ` · ${warnings} 個需注意`}{report.upfHealthInvalid && ' · 部分紀錄無法辨識'}</summary>
    {rows.map((row, i) => <p key={i} className={row.status === 'association_lost' ? 'text-red-700' : flagged(row) ? 'text-amber-700' : ''}>
      {row.upf}：量測時{healthLabels[row.status]}{row.lossObserved && '；本輪曾確認失聯'}
      ；量測時間 {row.observedAt === null ? '沒有紀錄' : `${displayTime(row.observedAt)} UTC+8`}（取樣 {row.samples} 次）
      ；SMF 工作階段總數（含實驗外）{row.sessionCount ?? '沒有紀錄'}
      ；新工作階段：{row.accepting === null ? '是否接受沒有紀錄' : row.accepting ? '接受' : '不接受'}
    </p>)}
    <p className="text-slate-600">僅代表量測當下的 PFCP 關聯，不證明流量或服務已恢復。</p>
  </details>
}

const sampleTime = (at: number | null) => at === null ? '時間未記錄' : `${displayTime(at)} UTC+8`
const missingText = (reason: string, at: number | null) => `無法取得（${label(reason)}）· ${sampleTime(at)}`

// 本機顯示策略（非 3GPP）：只呈現回合結束時仍有效的快取樣本；缺值不補零，不由介面合計推算各 QoS Flow 的下行或吞吐量。
function PlaneObservation({ report, name }: { report: ManagementReport; name: Name }) {
  if (report.planeObservationInvalid) return <p data-testid="plane-observation" role="alert" className="text-red-700">5GC 資料面紀錄格式無法辨識。</p>
  const seen = report.planeObservation
  if (!seen) return null
  return <details data-testid="plane-observation" className="rounded border p-2 text-xs">
    <summary className="font-semibold">回合結束 5GC 資料面明細 · {sampleTime(seen.capturedAt)}</summary>
    <p className="text-slate-600">各項是非同步快取樣本（擷取當時仍在有效期內），不一定取自政策生效期間；與接收端達標判定是不同量測，也不能證明個別 QoS Flow 有流量。</p>
    {seen.upfs.length === 0 && <p>沒有 UPF 樣本。</p>}
    {seen.upfs.map((row, i) => <div key={i} className="mt-1">
      <p className="font-semibold">{row.upf}（Pod 合計）</p>
      {row.reason ? <p className="text-amber-700">介面：{missingText(row.reason, row.observedAt)}</p> : <>
        <p>介面取樣 {sampleTime(row.observedAt)}，區間 {amount(row.seconds, '秒')}</p>
        {row.interfaces.length === 0 && <p>沒有介面讀值。</p>}
        {row.interfaces.map(port => <p key={port.name}>{port.name.toUpperCase()}：RX {formatRate(port.rxBps)}／TX {formatRate(port.txBps)}
          ；丟棄 {port.drops}；錯誤 {port.errors}；限速器丟棄 {port.policeDrops ?? '無資料'}；限速上限 {amount(port.ceilingBps, 'bps')}</p>)}
      </>}
      {row.resourceReason ? <p className="text-amber-700">CPU／記憶體：{missingText(row.resourceReason, row.resourceAt)}</p>
        : <p>CPU {amount(row.cpuM, 'mCPU')}；記憶體 {amount(row.memoryBytes === null ? null : row.memoryBytes / 1048576, 'MiB')} · {sampleTime(row.resourceAt)}</p>}
    </div>)}
    {seen.demands.map((row, i) => <div key={i} className="mt-1">
      <p className="font-semibold">{name(row.demandId)} · {row.upf} · PDU Session {row.sessionId ?? '無資料'}</p>
      {row.flowReason ? <p className="text-amber-700">UE QoS Flow：{missingText(row.flowReason, row.flowAt)}</p>
        : <p>UE 累計上行封包：{row.flows.map(f => `QFI ${f.qfi}（5QI ${f.fiveQi ?? '—'}）${f.uplinkPackets ?? '無資料'}`).join('、') || '沒有紀錄'} · {sampleTime(row.flowAt)}</p>}
      {row.rulesReason ? <p className="text-amber-700">UPF 已安裝 QFI：{missingText(row.rulesReason, row.rulesAt)}</p>
        : <p>UPF 已安裝 QFI：{row.installedQfis.join('、') || '無'}（已安裝不代表有封包匹配） · {sampleTime(row.rulesAt)}</p>}
    </div>)}
  </details>
}

type WindowCounts =Omit<NonNullable<ManagementReport['windowOutcomes']>[number], 'demandId'>
const windowText = ({ met, violated, unknown, unprobed }: WindowCounts) =>
  `達標 ${met}、未達標 ${violated}、無法判定 ${unknown}、未探測 ${unprobed}`

// 本機顯示策略（非 3GPP）：只列保留樣本的次數，不換算比例；未探測不列入達標判定。
function WindowOutcomes({ report, name }: { report: ManagementReport; name: Name }) {
  if (report.windowOutcomesInvalid) return <p role="alert" className="text-red-700">量測窗口次數紀錄格式無法辨識。</p>
  const rows = report.windowOutcomes
  if (!rows) return null
  const total = rows.reduce<WindowCounts>((sum, row) => ({ met: sum.met + row.met, violated: sum.violated + row.violated,
    unknown: sum.unknown + row.unknown, unprobed: sum.unprobed + row.unprobed }), { met: 0, violated: 0, unknown: 0, unprobed: 0 })
  return <details data-testid="window-outcomes" className="rounded border p-2">
    <summary className="font-semibold">保留樣本的量測窗口次數</summary>
    {rows.length ? <>
      <p>合計（各需求分別計數）：{windowText(total)}</p>
      {rows.map(row => <p key={row.demandId}>{name(row.demandId)}：{windowText(row)}</p>)}
    </> : <p>沒有保留的量測窗口。</p>}
    <p className="text-slate-600">僅統計回合結束時仍保留的樣本。速率未達標時，即使缺少探測也算未達標。其餘缺少必要量測的窗口歸入無法判定或未探測。</p>
  </details>
}

const roleLabels: Record<string, string> = { capacity_deployment: '容量部署代理', qos_policy: 'QoS 政策代理', session_continuity: '連線連續性代理' }
const delegationLabels = { sent: '已送出', accepted: '已接受', completed: '執行完成', rejected: '遭拒絕（未執行）', escalated: '執行失敗並上報', cancelled: '已取消' }

// 本機顯示策略（非 3GPP）：只列有紀錄的線索；同時超標不代表因果，可考慮的動作仍須通過授權與量測驗證。
function delayText(d: NonNullable<ManagementDecision['delayAttribution']>[number]) {
  const ms = (value: number) => `${Number(value.toFixed(1))} ms`
  const model = d.modeledRttMs === null || d.excessOverModelMs === null ? '無路徑模型估值'
    : `模型路徑 ${ms(d.modeledRttMs)}，${d.excessOverModelMs < 0 ? `實測低於模型 ${ms(-d.excessOverModelMs)}` : `超出模型 ${ms(d.excessOverModelMs)}（成因未證實）`}`
  const missed = [d.peers.same && `同 UPF ${d.peers.same}`, d.peers.other && `其他 UPF ${d.peers.other}`,
    d.peers.unknown && `UPF 未知 ${d.peers.unknown}`].filter(Boolean).join('、')
  const shared = [missed && `同時超標的其他 UE：${missed}`,
    d.scope === 'unknown' ? '同儕量測不足，超標範圍無法判定'
      : !missed && (d.peers.met ? '可比較的其他 UE 未超標' : '沒有其他 UE 可比較')].filter(Boolean).join(' · ')
  const evidence = [
    d.dropDirections && (d.dropDirections.length ? `UPF 共用計數器有丟包（${d.dropDirections.map(v => label(v.toUpperCase())).join('、')}）`
      : 'UPF 共用計數器未見丟包（不排除排隊）'),
    d.gnbDrops !== null && `gNB N3 ${d.gnbDrops ? '有' : '未見'}丟包`,
    d.host === 'contended' && '節點 CPU 有爭用跡象',
  ].filter(Boolean)
  const action = d.modeledHeadroomMs !== null && d.modeledHeadroomMs < 0
    ? d.modeledBestPathGainMs !== null && d.modeledBestPathGainMs > 0 ? '模型顯示目前路徑不足以達標，可評估較短路徑' : '模型顯示目前路徑不足以達標，可重新協商目標'
    : d.scope === 'shared_across_upfs' || d.host === 'contended' ? '不宜僅歸咎單一 UPF'
      : d.scope === 'shared_same_upf' ? '可評估單一 UE 改接試驗' : null
  return [`實測 P95 ${ms(d.observedP95Ms)}／目標 ≤ ${ms(d.thresholdMs)}`, model, shared, ...evidence, action && `可考慮：${action}`]
    .filter(Boolean).join(' · ')
}

// 本機顯示策略（非 3GPP）：只有通過比較且沒有回復或失敗紀錄的決策才顯示驗證通過。
const passedReasons = new Set(['improved', 'qos_improved', 'cost_reduced'])
const rejectedReasons = new Set(['effect_rejected', 'no_benefit', 'qos_regression', 'no-improvement', 'incomparable'])

function verdict(row: ManagementDecision): { headline: string; pill: string; tone: Tone } {
  const by = row.source === 'model' ? 'AI ' : ''
  const reason = row.impact?.reason ?? ''
  if (row.rollbackPending) return { headline: '等待回復結果', pill: '待回復', tone: 'warn' }
  if (row.rollback === 'failed' || row.compensation === 'failure') return { headline: `${by}調整回復失敗`, pill: '回復失敗', tone: 'bad' }
  if (row.compensation === 'unknown') return { headline: `${by}調整回復結果不明`, pill: '結果不明', tone: 'bad' }
  if (cutOff(row)) return { headline: `${by}調整未完成驗證`, pill: '未驗證', tone: 'warn' }
  if (row.rollback === 'success' || row.compensation === 'success') return { headline: `${by}調整已回復原副本`, pill: '已回復', tone: 'warn' }
  if (row.failedPhase && !(row.source === 'guard' && row.phase === 'completed')) return { headline: `${by}決策未完成`, pill: '未完成', tone: 'bad' }
  if (row.source === 'guard') return { headline: row.action === 'hold' ? '防護規則維持現況' : '防護規則判定', pill: '防護規則', tone: 'idle' }
  if (row.action === 'hold') return { headline: `${by ? 'AI 決定' : ''}維持現況`, pill: label(row.phase), tone: 'idle' }
  if (row.phase === 'measured' && row.outcome === 'improved' && !row.errorCode && !row.rollback && !row.compensation
      && passedReasons.has(reason) && (!row.command || row.command.readyReplicas === row.command.replicas)
      && (!row.delegation || row.delegation.state === 'completed')) {
    const what = row.movedUes?.length && row.change?.nfType === 'UPF' ? '分流' : row.action === 'update_qos' ? ' QoS 調整' : '資源調整'
    return { headline: `${by}完成${what}驗證`.trim(), pill: '驗證通過', tone: 'ok' }
  }
  if (rejectedReasons.has(reason)) return { headline: `${by}調整未通過驗證`, pill: '未通過', tone: 'warn' }
  return { headline: `${row.action ? label(row.action) : '尚未選定動作'} · ${statusText(row)}`, pill: label(row.phase), tone: 'idle' }
}

// 只比較同一組需求的回合基準與最終下載量測，與單次決策的派送前後樣本分開呈現。
function downloadChange(report?: ManagementReport) {
  const before = report?.baseline?.demands, after = report?.final?.demands
  if (!before?.length || before.length !== after?.length) return
  const rate = (d?: AssuranceDemand) => {
    const dl = d?.values.filter(v => v.metric === 'app_received_bps' && v.direction === 'DL' && v.unit === 'bps')
    return dl?.length === 1 ? dl[0].value : null
  }
  let from = 0, to = 0
  for (const demand of before) {
    const start = rate(demand), end = rate(after.find(d => d.id === demand.id))
    if (start === null || end === null) return
    from += start
    to += end
  }
  if (!from) return
  const delta = Math.round(100 * (to - from) / from)
  if (delta) return `回合合計下載較基準${delta > 0 ? '提高' : '降低'} ${Math.abs(delta)}%`
}

function decisionView(row: ManagementDecision, tab: string, adjustments: number, ids: string[], name: Name, download?: string): DecisionView {
  const { phaseSeconds: seconds = {}, roles, delegation, command, impact, change, taskPlan, delayAttribution: delays } = row
  const outcome = verdict(row)
  const reason = row.reason && readable(label(row.reason), ids, name)
  const lines = details(row, name, true)
  const missed = row.measured?.filter(d => d.metrics.some(m => m.metBefore === false)).length ?? 0
  const violating = taskPlan?.subintents.filter(s => s.violations.length > 0) ?? []
  const measured = delays?.length || row.measured?.length || violating.length
  const downlink = row.measured?.filter(d => d.metrics.some(m => m.metric === 'app_received_bps' && m.direction === 'DL' && m.metBefore === false))
  const messages: AgentMessage[] = roles?.map((r, i) => ({ key: i, role: r.role, name: roleLabels[r.role] ?? r.role,
    assessment: r.assessment, text: r.reason && readable(r.reason, ids, name),
    summary: r.role === 'qos_policy' && r.assessment === 'infeasible' && missed
      ? `調整前有 ${missed} 項需求${downlink?.length === missed ? '下載速率' : ''}未達標。` : undefined,
  })) ?? []
  const move = change?.nfType === 'UPF' && row.movedUes?.length
    ? `${change.previousReplicas === 0 && change.replicas > 0 ? '新增 UPF，' : ''}將 ${row.movedUes.length > 2 ? row.movedUes.length + ' 台 UE' : row.movedUes.join('、')} 改接至 ${change.deployment}`
    : undefined
  const planSummary = move ?? (command?.kind === 'scale_nf'
    ? `將 ${command.deployment} 的目標副本數設為 ${command.replicas}`
    : row.action ? `決定${label(row.action)}` : '尚未選定動作')
  const executed = Boolean(change || command?.readyReplicas != null || delegation?.state === 'completed' || seconds.execution !== undefined)
  const source = row.source && (row.source === 'model' ? '模型決策' : row.source === 'guard' ? '防護規則' : '來源未標示')

  const monitor: Stage = { key: 'monitor', title: '品質監測', seconds: seconds.input ?? seconds.observation, tone: delays?.length || missed || violating.length ? undefined : 'idle',
    summary: delays?.length ? `${delays.length} 項需求 RTT P95 超過目標` : missed ? `調整前有 ${missed} 項需求${downlink?.length === missed ? '下載速率' : ''}未達標`
      : violating.length ? `${violating.length} 項需求有待處理項目` : measured ? '已保存派送前量測' : '這筆決策沒有監測明細',
    detail: measured ? <>
      {delays?.length ? <p className="font-semibold">延遲線索（非因果證明）</p> : null}
      {delays?.map((d, i) => <p key={d.demandId}>{name(d.demandId) === d.demandId ? `需求 ${i + 1}` : name(d.demandId)}：{delayText(d)}</p>)}
      {row.measured?.flatMap(d => d.metrics.map(m => <p key={`${d.demandId}/${m.metric}/${m.direction}`}>
        {name(d.demandId)}・{label(m.metric)}{m.direction && m.direction !== 'round-trip' && ` ${label(m.direction.toUpperCase())}`}：派送前{label(m.metBefore === null ? 'unknown' : m.metBefore ? 'met' : 'violated')}</p>))}
      {violating.map(s => <p key={s.id}>{name(s.demandId)}：{s.violations.map(label).join('、')}</p>)}
    </> : undefined }

  const discuss: Stage = { key: 'discuss', title: '代理討論', seconds: seconds.discussion, tone: roles?.length ? undefined : 'idle',
    summary: messages.length ? <AgentBadges messages={messages} /> : '沒有代理討論紀錄',
    detail: messages.length ? <AgentConversation messages={messages} planner={move || row.action || command
      ? { name: row.source === 'guard' ? '防護規則' : row.source === 'model' ? '規劃代理' : '決策紀錄', text: reason, summary: planSummary, status: row.rollback || row.rollbackPending || row.compensation ? outcome.pill : undefined } : undefined} /> : undefined }

  const plan: Stage = { key: 'plan', title: row.source === 'guard' ? '防護規則' : '規劃代理', seconds: seconds.decision,
    summary: planSummary,
    detail: reason || source || taskPlan ? <>
      {reason && <p>{reason}</p>}
      {source && <p>決策來源：{row.source ? sourceLabels[row.source] : source}{row.manualApproval ? '；另經人工核准流程' : ''}</p>}
      {taskPlan && <Plan plan={taskPlan} name={name} />}
    </> : undefined }

  const ready = command?.readyReplicas
  const resource: Stage & { summary: string } = { key: 'resource', title: !executed && command ? '建議操作' : '資源代理', seconds: seconds.execution,
    chip: command ? `${command.kind} · ${command.deployment} × ${command.replicas}` : undefined,
    tone: row.failedPhase === 'execution' || (ready != null && ready !== command!.replicas) ? 'bad' : command || delegation || change ? undefined : 'idle',
    summary: row.failedPhase === 'execution' ? '執行未完成'
      : delegation?.state === 'rejected' || delegation?.state === 'escalated' || delegation?.state === 'cancelled' ? delegationLabels[delegation.state]
        : ready != null ? ready === command!.replicas ? `已確認 ${ready} 個副本就緒` : `就緒副本 ${ready}，與命令 ${command!.replicas} 不符`
          : command ? executed ? '尚無副本就緒讀回' : '僅有建議，沒有執行紀錄'
            : delegation ? delegationLabels[delegation.state] : change ? `讀回副本 ${change.previousReplicas} → ${change.replicas}`
              : row.action === 'hold' ? '維持現況，沒有資源指令' : '沒有執行紀錄',
  }
  const state = delegation && delegationLabels[delegation.state]
  if (command || delegation) resource.detail = <ToolRecord row={row} state={state} result={resource.summary} />

  const ratio = impact && impact.beforeMetRatio !== null && impact.afterMetRatio !== null
    && `達標率 ${percent(impact.beforeMetRatio)} → ${percent(impact.afterMetRatio)}`
  const verify: Stage = { key: 'verify', title: '成效驗證', seconds: seconds.measure ?? seconds.measurement,
    tone: outcome.tone === 'idle' && !impact?.reason ? 'idle' : outcome.tone,
    summary: row.rollbackPending || cutOff(row) ? statusText(row)
      : row.rollback ? `回復原副本${label(row.rollback)}` : row.compensation ? compensationLabels[row.compensation] ?? row.compensation
        : outcome.tone === 'ok' && ratio ? [ratio, download].filter(Boolean).join('，')
          : row.action === 'hold' ? '本次沒有調整' : impact?.reason && !passedReasons.has(impact.reason) ? label(impact.reason) : '尚無完整驗證結果',
    detail: lines.length || impact?.reason ? <>
      {impact?.reason && <p>效果驗證：{label(impact.reason)}</p>}
      {lines.map(line => <p key={line} className={row.rollback === 'failed' || row.compensation === 'failure' ? 'text-red-700' : ''}>{line}</p>)}
    </> : undefined }

  const times = Object.entries(seconds).filter((entry): entry is [string, number] => entry[1] !== undefined)
  return { id: row.id, tab, ...outcome, stages: [monitor, discuss, plan, resource, verify],
    sub: [roles?.length && `${roles.length} 個代理參與評估`, adjustments && `${adjustments} 次資源調整`, row.source !== 'model' && source].filter(Boolean).join(' · '),
    tools: command || delegation || times.length ? <ToolRecord row={row} state={state} result={resource.summary}
      times={times.map(([phase, value]) => [label(phase), value])} /> : undefined }
}

function qualityStage(demands: AssuranceDemand[], name: Name, window: string): Stage {
  const met = demands.filter(d => d.status === 'met').length
  const missed = demands.filter(d => d.status === 'violated').length
  const unknown = demands.length - met - missed
  return { key: 'monitor', title: '品質監測', tone: missed ? 'warn' : unknown || !demands.length ? 'idle' : 'ok',
    summary: demands.length ? [window, `${met} / ${demands.length} 項需求達標`, missed && `${missed} 項未達標`, unknown && `${unknown} 項待確認`].filter(Boolean).join(' · ') : '尚無量測資料',
    detail: demands.length ? <>{demands.map(row => <div key={row.id}>
      <p className="font-semibold">{name(row.id)} · {label(row.status)}</p>
      {row.values.map(v => <p key={v.id}>{label(v.metric)}{v.direction && v.direction !== 'round-trip' && ` ${label(v.direction.toUpperCase())}`} {amount(v.value, v.unit)} · 目標 {v.comparator === 'gte' ? '≥' : '≤'} {amount(v.threshold, v.unit)}</p>)}
    </div>)}</> : undefined }
}

function policyView(qos: QosPolicy, report: ManagementReport, name: Name): DecisionView {
  const { requested: ask, selection, profileChoice, replan } = qos
  const choice = selection ?? profileChoice
  const seen = (cost?: Observation | null, guarded?: Observation | null) => [
    guarded && `受保護需求${label(guarded.status)}`, cost && `${guarded ? '背景' : ''}需求${label(cost.status)}`].filter(Boolean).join('；')
  const first = seen(qos.observation, qos.protectedObservation), second = seen(replan?.observation, replan?.protectedObservation)
  const status = qos.status === 'restored' && !proven(qos.restored) ? '待確認撤銷'
    : qos.status === 'applied' && !proven(qos.applied) ? '待確認套用' : qosStatusLabels[qos.status]
  const tone: Tone = qos.status === 'failed' || qos.status === 'restore_failed' ? 'bad'
    : (qos.status === 'applied' && proven(qos.applied)) || (qos.status === 'restored' && proven(qos.restored)) ? 'ok' : 'warn'
  const baseline = report.baseline?.demands ?? []
  const why = choice && `${choice.action === 'apply' ? '套用' : '維持'} · ${profileChoice ? choiceReasons[profileChoice.reason] : contentionReason(selection!.reason)}`
  const cap = `${profileName(profileChoice?.profile ?? ask.profile)} 上限 ${pairText(selection?.cap ? ask.retryMaxKbps ?? null : ask.maxKbps, qos.direction)}`
  const applied = qos.applied || qos.failure
  const removed = qos.restored || qos.restoreFailure || qos.status === 'restore_failed'
  const evidence = (title: string, row?: Observation | null) => row && <PolicyWindow seen={row} title={title} reasonText={contentionReason} />

  const stages: Stage[] = [
    qualityStage(baseline, name, '基準'),
    { key: 'discuss', title: '代理討論', tone: 'idle', summary: '政策紀錄沒有代理討論' },
    { key: 'plan', title: ask.controller === 'fixed' ? '固定規則' : '政策決定', tone: why ? undefined : 'idle',
      seconds: selection?.attempts === 0 ? undefined : choice?.modelSeconds ?? undefined,
      summary: why || '沒有套用或維持的決定紀錄',
      detail: why ? <><p>{why}</p>{selection?.attempts ? <p>模型呼叫 {selection.attempts} 次</p> : null}
        <DecisionEvidence selection={selection} historyScope="本次上限" showFollowUp={Boolean(ask.retryMaxKbps)} />
        {replan && <><p className="font-semibold">第二次政策{replan.selection.modelSeconds !== null && ` · ${index(replan.selection.modelSeconds)} 秒`}</p>
          <p>{replan.selection.action === 'apply' ? '收緊上限' : '維持'} · {contentionReason(replan.reason ?? replan.selection.reason)}</p>
          <DecisionEvidence selection={replan.selection} historyScope="第一上限之後收緊至第二上限" /></>}
      </> : undefined },
    { key: 'resource', title: replan ? '政策套用與再評估' : applied || qos.status === 'applying' ? '政策套用' : '政策範圍', chip: cap,
      tone: proven(qos.applied) ? undefined : qos.status === 'failed' ? 'bad' : 'idle',
      summary: replan ? `第二上限：${replanOutcome(replan)}` : applyOutcome(qos),
      detail: <><p><code>{cap}</code></p><p>{applyOutcome(qos)}</p>
        {qos.failure && <Readback title="套用失敗" row={qos.failure} />}
        {qos.applied && <Readback title="套用時讀回" row={qos.applied} />}
        {replan && <><p><code>{ask.profile} 上限 {capText(replan.maxKbps)}</code></p><p>結果：{replanOutcome(replan)}</p>
          {replan.applied && <Readback title="第二上限套用時讀回" row={replan.applied} />}</>}
      </> },
    { key: 'verify', title: '成效驗證', tone: qos.status === 'restore_failed' ? 'bad' : first || removed ? 'warn' : 'idle',
      summary: [second || first || '沒有政策後量測', removed && (proven(qos.restored) ? '已讀回基準' : '未能證實撤銷')].filter(Boolean).join('；'),
      detail: first || second || removed ? <>
        {evidence('受保護需求', qos.protectedObservation)}
        {evidence(qos.protectedObservation ? '背景需求' : proven(qos.applied) ? '套用後量測' : '服務量測', qos.observation)}
        {evidence('受保護需求（第二上限）', replan?.protectedObservation)}
        {evidence('背景需求（第二上限）', replan?.observation)}
        {qos.restoreFailure && <Readback removal title="撤銷失敗" row={qos.restoreFailure} />}
        {qos.restored && <Readback removal title="撤銷後讀回" row={qos.restored} />}
      </> : undefined },
  ]
  return { id: 'qos', tab: 'PCF 政策', headline: 'PCF QoS 政策', pill: status, tone, stages }
}

// 本機顯示策略（非 3GPP）：只呈現報告已保存的紀錄；沒有時間戳就不推算耗時。
export function Decisions({ rows, name, ids, empty = '尚無決策紀錄。', report, duration, liveDemands, observing }: {
  rows: ManagementDecision[]; name: Name; ids: string[]; empty?: string; report?: ManagementReport; duration?: string
  liveDemands?: AssuranceDemand[]; observing?: boolean
}) {
  const qos = report?.qosPolicy
  const download = rows.length === 1 && !qos ? downloadChange(report) : undefined
  const shown = rows.slice(-20)
  const adjustments = rows.filter(row => row.change).length
  const views = shown.map((row, i) => {
    const view = decisionView(row, rows.length > 1 ? `第 ${rows.length - shown.length + i + 1} 次` : '代理決策', adjustments, ids, name, download)
    if (report) view.history = <DecisionTimeline key={report.roundId + '/' + row.id} roundId={report.roundId} decision={row} />
    return view
  })
  if (qos) views.push(policyView(qos, report!, name))
  const monitoring = report?.observeOnly || observing
  if (!views.length) {
    const demands = liveDemands ?? report?.final?.demands ?? report?.baseline?.demands
    views.push({ id: 'none', tab: '', headline: monitoring ? '本回合不變更網路' : '尚無代理決策',
      pill: monitoring ? '僅監測' : liveDemands ? '觀察中' : '無紀錄', tone: 'idle',
      stages: demands ? [qualityStage(demands, name, liveDemands ? '最新量測' : report?.final ? '最終量測' : '基準')] : [] })
  }
  return <AiDecisionCard views={views} initial={qos && (!rows.length || qos.replan) ? 'qos' : shown[shown.length - 1]?.id} duration={duration}>
    {!rows.length && !qos && !monitoring && empty !== '尚無決策紀錄。' && (empty.length > 40 ? <details><summary>紀錄說明</summary><p>{empty}</p></details> : <p>{empty}</p>)}
    {rows.length > 20 && <p>僅顯示最近 20 筆決策。</p>}
  </AiDecisionCard>
}

const ambrLabels = { pending: '等待中，尚未確認套用', verified: '設定讀回相符', restored: '已回復原值', failed: '失敗', blocked: '受阻' }
type Rates = { uplink: number; downlink: number } | null | undefined
const sameRates = (a: Rates, b: Rates) => Boolean(a && b && a.uplink === b.uplink && a.downlink === b.downlink)

// TS 23.501 §5.7.2.6 (Aggregate Bit Rates); TS 28.312 §4.2.2、§4.2.3。成功狀態須有相符讀值是本機顯示策略。
function SessionAmbr({ report, requested }: { report: ManagementReport; requested?: Rates }) {
  const ambr = report.sessionAmbr
  if (report.sessionAmbrInvalid) return <p role="alert" className="text-red-700">UPF QER 限速紀錄格式無法辨識。</p>
  if (!ambr) return requested ? <p className="text-amber-700">本報告沒有 UPF QER 限速紀錄，無法確認是否套用。</p> : null
  const unproven = (ambr.status === 'verified' && !sameRates(ambr.readback, ambr.requested))
    || (ambr.status === 'restored' && !sameRates(ambr.restored, ambr.before))
  const rows: Array<[string, Rates]> = [['要求上限', ambr.requested], ['套用前', ambr.before], ['套用後讀回', ambr.readback], ['回復後讀回', ambr.restored]]
  return <div data-testid="session-ambr" className="rounded border p-2">
    <p className={`font-semibold ${ambr.status === 'failed' ? 'text-red-700' : unproven || ambr.status === 'blocked' ? 'text-amber-700' : ''}`}>
      僅供歷史查看（已停用的直接 QER）· UPF QER 限速 · {unproven ? `回報「${ambrLabels[ambr.status]}」但缺少相符讀值，無法確認` : ambrLabels[ambr.status]}</p>
    {rows.map(([title, rates]) => <p key={title}>{title}：{rates ? `上行 ${rates.uplink}／下行 ${rates.downlink} kbps` : '沒有紀錄'}</p>)}
    <p className="text-slate-600">該 PDU Session 的 non-GBR 流量共用。讀值僅代表設定，不代表實際吞吐量。</p>
  </div>
}

const qosStatusLabels = { pending: '等待中，尚未請求', skipped: '未套用', applying: '請求中，尚未驗證', applied: '套用時讀回相符',
  failed: '失敗', restored: '已撤銷並讀回基準', terminated: 'PDU Session 已終止，無法驗證還原', restore_failed: '撤銷未能證實' }
const qosReasons: Record<string, string> = { baseline_met: '基準量測已達標', qos_internal_error: '系統內部錯誤',
  session_ambr_unchanged: '要求的 Session-AMBR 與目前相同，無須變更',
  invalid_af_request: '無法依本輪的流量端點和速率建立政策請求',
  'Policy was not verified on SMF, UE and UPF in time': '未能在期限內核對 SMF、UE 和 UPF 的政策狀態',
  'SMF did not apply the policy update': 'SMF 未完成政策更新',
  'Application session creation is unconfirmed; PCF state is unknown': '無法確認 PCF 是否已建立應用工作階段',
  'PCF readback does not confirm the application session': 'PCF 讀回與請求不符',
  'Session has no clean, verified policy baseline': '無法確認此連線的政策基準',
  'PDU session changed; nothing is written to the new session': '原 PDU Session 已變更，未寫入新連線',
  qos_restore_error: '撤銷時發生系統錯誤', evidence_timeout: '逾時沒有政策套用後的有效量測', partial_evidence: '部分指標缺測' }
const confirmText = (required: boolean | null, confirmed: boolean | null) =>
  required === false ? '不需要' : confirmed === true ? '已確認' : confirmed === false ? '未確認' : '沒有紀錄'
const yesNo = (v: boolean | null, yes: string, no: string) => v === null ? '沒有紀錄' : v ? yes : no
const packetText = (rows: Array<{ qfi: string; packets: number }> | null) =>
  rows?.length ? rows.map(row => `QFI ${row.qfi}：${row.packets}`).join('、') : '沒有紀錄'

function Readback({ title, row, removal = false }: { title: string; row: QosReadback; removal?: boolean }) {
  return <div>
    <p className="font-semibold">{title}{row.reason && `：${qosReasons[row.reason] ?? row.reason}`}</p>
    <p>PCF {yesNo(row.pcfConfirmed, removal ? '已確認移除應用工作階段' : '已讀回相符的應用工作階段', '未確認')}</p>
    <p>SMF：狀態 {row.state ?? '沒有紀錄'}{row.revision !== null && `（版本 ${row.revision}）`}；N1 {confirmText(row.n1Required, row.n1Confirmed)}；N2 {confirmText(row.n2Required, row.n2Confirmed)}；N4 {yesNo(row.n4Accepted, '已接受', '無接受紀錄')}</p>
    <p>UPF：{yesNo(row.upfVerified, '讀回相符', '讀回未相符')}；Session-AMBR 授權 {pairText(row.sessionAmbr)}；UPF 讀值 {pairText(row.upfAmbr)}</p>
    {row.rules.map((rule, i) => <p key={i}>規則優先序 {rule.precedence ?? '—'}・QFI {rule.qfi ?? '—'}・5QI {rule.fiveQi ?? '—'}・ARP {rule.arp ?? '—'}・最大 {pairText(rule.maxKbps, rule.direction)}{rule.gbrKbps && (rule.gbrKbps.ul > 0 || rule.gbrKbps.dl > 0) && `・GFBR ${pairText(rule.gbrKbps, rule.direction)}`}</p>)}
    <p>UE：Session-AMBR {pairText(row.ueAmbr)}；QoS Flow {row.ueFlows.length ? row.ueFlows.map(f => `QFI ${f.qfi}（5QI ${f.fiveQi ?? '—'}）`).join('、') : '沒有紀錄'}；此 PDU Session 累計上行封包 {packetText(row.uplinkPackets)}</p>
  </div>
}

type Observation = NonNullable<NonNullable<ManagementReport['qosPolicy']>['observation']>

// 本機顯示策略（非 3GPP）：只呈現政策生效後採用的接收窗口；缺測不視為達標。
function PolicyWindow({ seen, finalSequence, title = '套用後量測', reasonText = (code: string) => qosReasons[code] ?? code }:
  { seen: Observation; finalSequence?: number | null; title?: string; reasonText?: (code: string) => string }) {
  const { window, values } = seen
  const sequence = window?.sequence ?? seen.evidenceSequence
  const missing = values.filter(v => v.value === null)
  const leg = (title: string, row: NonNullable<Observation['window']>['ul']) => row && <p>{title}接收 {row.receivedMbps === null ? '無資料' : formatRate(row.receivedMbps * 1e6)}
    {row.seconds !== null && `（量測 ${Number(row.seconds.toFixed(2))} 秒${row.targetSeconds !== null && Math.abs(row.seconds - row.targetSeconds) > 0.05 ? `，與 ${row.targetSeconds} 秒判定窗口不符，僅供參考` : ''}）`}
    ・應用資料封包遺失 {row.lostPackets === null || row.packets === null ? '無資料' : `${row.lostPackets}/${row.packets}`}</p>
  return <div>
    <p className="font-semibold">{title}：{label(seen.status)}{seen.reason && `（${reasonText(seen.reason)}）`}{sequence != null && ` · 窗口序號 ${sequence}`}</p>
    {!window && values.length > 0 && <>
      <p className="text-slate-600">此回合只保存判定指標，未保存完整窗口明細。</p>
      {values.map(v => <p key={v.id}>{label(v.metric)}{v.direction && v.direction !== 'round-trip' && ` ${label(v.direction.toUpperCase())}`} {amount(v.value, v.unit)}</p>)}
    </>}
    {window && <>
      {leg('上行', window.ul)}
      {leg('下行', window.dl)}
      <p>RTT P95 {window.rttP95Ms === null ? '缺測' : amount(window.rttP95Ms, 'ms')}；UDP Echo 探測遺失率 {window.probeLossRatio === null ? '缺測' : amount(window.probeLossRatio, 'ratio')}</p>
      <p>{echoSplitText(window.probeSent, window.probeLate, window.probeUnseen)}。丟包目標以 UDP Echo 探測遺失率判定；應用資料封包遺失不列入。</p>
    </>}
    {missing.length > 0 && <p className="text-amber-700">證據不足，無法判定的目標包括{missing.map(v => `${label(v.metric)}${v.direction && v.direction !== 'round-trip' ? ` ${label(v.direction.toUpperCase())}` : ''}`).join('、')}。</p>}
    {sequence != null && finalSequence !== undefined && finalSequence !== sequence
      && <p className="text-slate-600">總表採回合定案時的窗口（{finalSequence === null ? '無可用窗口' : `序號 ${finalSequence}`}），不限政策生效後，數值與判定可能不同。</p>}
  </div>
}

// 本機回報契約（非 3GPP）：多 UE 保護的固定原因代碼。
const contentionReasons: Record<string, string> = {
  contention_relief_expected: '預期限速有助於受保護需求', fixed_policy: '受保護需求持續未達標，依固定規則',
  benefit_unproven: '效益未能確認', harm_outweighs_benefit: '限制背景需求的損害大於預期效益',
  rtt_only_unexplained: '僅延遲未達標，無法歸因於背景流量', evidence_insufficient: '證據不足', evidence_missing: '缺少量測證據',
  planner_unavailable: '決策代理無法使用', model_timeout: '模型回應逾時', model_unavailable: '模型服務無法使用',
  model_response_invalid: '模型回應無效', decision_failed: '決策程序失敗',
  contention_path_not_shared: '兩項需求不符合「不同 UE、同一 UPF、流量進行中」', protected_not_violated: '受保護需求未持續未達標',
  target_below_cap: '未確認背景流量超過同意的上限，或缺少同方向的壅塞證據', fixed_rule: '受保護需求持續未達標，依固定規則',
  contention_binding_unverified: '無法核對兩項需求的連線、政策基準與服務 UPF', contention_stale: '決定期間狀態已變更，未套用',
  combined_not_authorized: '授權內容不符合「啟動前分配＋競爭保護」組合', startup_plan_unproven: '啟動前 UPF 分配紀錄缺漏或增開結果未證實',
}
// 未知代碼只在符合固定代碼格式時顯示，其他文字一律不原樣呈現。
const contentionReason = (code: string) => qosReasons[code] ?? contentionReasons[code]
  ?? (/^[a-z][a-z0-9_]{0,63}$/.test(code) ? `其他原因（代碼 ${code}）` : '其他原因')

// 本機顯示策略（非 3GPP）：回合基準與決定後窗口的前後並列，不代表因果；缺值不視為達標。
function DemandEffect({ title, baseline, seen, after, finalSequence }: { title: string; baseline?: AssuranceDemand;
  seen?: Observation | null; after: string; finalSequence?: number | null }) {
  const measured = Boolean(seen?.values.length)
  const known = (value: number | null, unit: string) => value === null ? '未知（缺量測）' : amount(value, unit)
  return <div className="rounded border p-2">
    <p className="font-semibold">{title}</p>
    {!baseline?.values.length && <p className="text-amber-700">基準量測：未知，無法比較前後。</p>}
    {(measured ? seen!.values : baseline?.values ?? []).map(v => <p key={v.id} className={measured && v.met === false ? 'text-amber-800' : ''}>
      {label(v.metric)}{v.direction && v.direction !== 'round-trip' && ` ${label(v.direction.toUpperCase())}`}：基準 {known(baseline?.values.find(old => old.id === v.id)?.value ?? null, v.unit)} → {after} {known(measured ? v.value : null, v.unit)}
      ・目標 {v.comparator === 'gte' ? '≥' : '≤'} {amount(v.threshold, v.unit)}{measured && ` · ${label(v.met === null ? 'unknown' : v.met ? 'met' : 'violated')}`}
    </p>)}
    {seen ? <PolicyWindow seen={seen} title={after} reasonText={contentionReason} finalSequence={finalSequence} />
      : <p>沒有{after}。</p>}
  </div>
}

type QosPolicy = NonNullable<ManagementReport['qosPolicy']>

const proven = (row: QosReadback | null) => row?.verified === true && row.pcfConfirmed === true
  && row.upfVerified === true && row.n4Accepted === true
  && row.ueFlows.length > 0 && row.ueAmbr != null && row.sessionAmbr != null
  && row.ueAmbr.ul === row.sessionAmbr.ul && row.ueAmbr.dl === row.sessionAmbr.dl
  && (row.n1Required === false || row.n1Confirmed === true)
  && (row.n2Required === false || row.n2Confirmed === true)

// 決定與實際結果分開：決定套用不代表政策已生效。
const applyOutcome = (qos: QosPolicy) => proven(qos.applied) ? '已套用上限（套用時讀回相符）'
  : qos.failure || qos.status === 'failed' ? '套用失敗'
    : qos.applied || qos.uncertain ? '無法確認是否套用' : qos.status === 'skipped' ? '未套用'
      : qos.status === 'pending' ? '尚未送出請求' : qos.status === 'applying' ? '請求中，尚未驗證' : '無法確認是否套用'

type Selection = NonNullable<QosPolicy['selection']>
type Replan = NonNullable<QosPolicy['replan']>

// 耗時與呼叫次數只在有紀錄且確實呼叫過模型時顯示。
function decisionText(selection: Selection, controller: 'fixed' | 'agent', chosen: string) {
  const { reason, modelSeconds, attempts } = selection
  const cost = controller === 'agent' && attempts !== 0 ? [
    modelSeconds !== null && `模型耗時 ${index(modelSeconds)} 秒`, attempts !== null && `呼叫 ${attempts} 次`].filter(Boolean).join('，') : ''
  return `${controller === 'agent' ? '模型流程' : '固定規則'}決定：${chosen}；理由：${contentionReason(reason)}${cost && `（${cost}）`}`
}

// 本機顯示策略（非 3GPP）：只陳述選了哪個上限與速率，是否送達、套用另以實際結果呈現。
function chosenCap({ requested: ask, direction }: QosPolicy, { action, cap }: Selection) {
  if (action !== 'apply') return '維持不變'
  if (cap) return `依您明確同意，直接選第二上限（${pairText(ask.retryMaxKbps ?? null, direction)}）`
  return `選擇${ask.retryMaxKbps ? '第一上限' : '同意的上限'}（${pairText(ask.maxKbps, direction)}）`
}

// 本機顯示策略（非 3GPP）：直接選第二上限須另行同意，控制方式文字依同意內容區分。
const controlText = ({ controller, allowDirectRetryCap }: QosPolicy['requested']) => allowDirectRetryCap
  ? '模型決定：可選您同意的第一上限；另經您明確同意，量測證據符合時可直接選第二上限；也可維持不變'
  : qosControllers[controller!]

// 本機顯示策略（非 3GPP）：只呈現次數，不換算成功機率；單窗口達標與結果不確定不算持續達標。
function historyText(history: NonNullable<Selection['history']>, scope: string) {
  const title = `${scope}的歷史參考`
  if (history.status !== 'observed') return `${title}：${history.status === 'unavailable' ? '無法取得' : '紀錄格式無法辨識'}。`
  const { trials, measured, uncertain, protectedSustained, protectedMetSingleWindow, backgroundMet, pathTrialExcluded } = history
  return (trials ? `${title}（同條件限速 ${trials} 次，非成功機率）：有效量測 ${measured} 次、結果不確定 ${uncertain} 次；`
    + `受保護需求持續達標 ${protectedSustained} 次、僅單窗口達標 ${protectedMetSingleWindow} 次（不算持續）；背景需求達標 ${backgroundMet} 次`
    : `${title}：沒有可比較的限速紀錄（效果未知）`)
    + (pathTrialExcluded ? `；另有 ${pathTrialExcluded} 次含路徑試用或代理決策，未列入。` : '。')
}

// 本機回報契約（非 3GPP）：首次決定附的歷史一律是第一上限流程，直接選第二上限的回合不列入統計。
function DecisionEvidence({ selection, historyScope, showFollowUp }: { selection?: Selection | null; historyScope: string; showFollowUp?: boolean }) {
  const followUp = showFollowUp && selection?.history?.status === 'observed' ? selection.history.followUp : undefined
  return <>
    {selection?.evidence?.map(({ direction, senderBps, shortfallBps, age, ceiling, egress }) =>
      <p key={direction} className="text-slate-600">
        決策時{direction === 'ul' ? '上行' : '下行'}
        {senderBps !== null && `，背景實測送出 ${index(senderBps / 1e6)} Mbps`}
        {shortfallBps !== null && `，受保護需求短缺 ${index(shortfallBps / 1e6)} Mbps`}
        {egress != null && `，UPF 介面實測送出 ${formatRate(egress)}`}
        {ceiling != null && `，IPv4 整體限速 ${formatRate(ceiling)}（非剩餘頻寬）`}
        {age !== null ? `，UPF 同方向有丟包（樣本距決策 ${index(age)} 秒，無法歸因到單一 UE）` : '，未確認 UPF 同方向丟包'}
      </p>)}
    {selection?.history && <p data-testid="pcc-history" className="text-slate-600">
      {selection.cap && '本次直接選第二上限，以下統計只涵蓋先試第一上限的回合。'}
      {historyText(selection.history, historyScope)}
      {followUp && followUp.measured > 0 && `有效量測中另有後續紀錄：${followUp.measured} 次其後收緊至第二上限並完成驗證量測，其中受保護需求持續達標 ${followUp.protectedSustained} 次、背景需求達標 ${followUp.backgroundMet} 次（非第一上限或直接選第二上限的結果）。`}</p>}
  </>
}

// 本機顯示策略（非 3GPP）：套用與 UPF 讀回皆證實才呈現本階段的連續達標窗口數；3 個窗口門檻同後端本機規則。
function HeldWindows({ cap, cost, seen }: { cap: QosReadback | null; cost?: Observation | null; seen?: Observation | null }) {
  const met = seen?.consecutiveMet
  if (met == null || !proven(cap) || cost?.readback?.state !== 'applied' || cost.readback.upfVerified !== true) return null
  return <p data-testid="held-windows">本階段觀測期間，受保護需求連續達標 {met} 個量測窗口（已含判定採用的最新窗口，不另外加計）{met < 3 && '；未達 3 個，不算持續達標'}。</p>
}

const capText = (cap: { ul: number | null; dl: number | null }) =>
  [cap.ul !== null && `上行 ${cap.ul}`, cap.dl !== null && `下行 ${cap.dl}`].filter(Boolean).join('／') + ' kbps'

const replanOutcome = (replan: Replan) => replan.status === 'applied'
  ? proven(replan.applied) ? '已套用（套用時讀回相符）' : '回報已套用但缺少相符讀值，無法確認'
  : replan.status === 'skipped' ? '略過，未套用' : replan.status === 'failed' ? '套用失敗' : '請求中，尚未驗證'

// 本機顯示策略（非 3GPP）：單一窗口、且套用與全部指標都有證據才稱達標；不推論恢復或因果。
function protectedResult(cap: QosReadback | null, seen: Observation | null | undefined) {
  if (!proven(cap)) return '無法判定（沒有經讀回證實的套用）'
  if (seen?.status === 'violated') return '量測窗口未達標'
  return seen?.status === 'met' && seen.values.length > 0 && seen.values.every(v => v.value !== null && v.met === true)
    ? '判定採用的最新量測窗口達標（不推論觀測期後仍持續，或由限速造成）' : '無法判定（量測缺漏或不完整）'
}

const profileName = (id: string) => hasKey(qosProfiles, id) ? `${qosProfiles[id].label}（5QI ${qosProfiles[id].fiveQi}）` : id

const choiceReasons = { primary_match: '主要設定檔較符合需求', alternative_match: '替代設定檔較符合需求', no_benefit: '看不出套用的效益',
  unavailable: '模型無法提供有效決定', stale: '決定期間狀態已變更', insufficient_evidence: '證據不足' }

// TS 23.503 §6.3.1、TS 29.514 §4.2.2：模型只挑 AF 申請的候選設定檔，是否授權由 PCF 決定。原因代碼與退回分類是本機回報契約。
function choiceText({ requested: ask, profileChoice: choice }: QosPolicy) {
  if (!choice) return '尚無 AI 設定檔選擇紀錄。'
  const source = choice.reason === 'unavailable' || choice.reason === 'stale' ? '安全退回（非模型的效益判斷）' : 'AI 模型決定'
  const picked = choice.profile
    ? `選${choice.profile === ask.profile ? '主要' : '替代'}設定檔 ${profileName(choice.profile)} 作為 AF 申請候選`
    : '維持不變（不申請任何設定檔）'
  return `${source}：${picked}；理由：${choiceReasons[choice.reason]}${choice.modelSeconds !== null ? `（模型耗時 ${index(choice.modelSeconds)} 秒）` : ''}。`
}

// 本機顯示策略（非 3GPP）：PCF 政策不列入代理決策紀錄，空清單時另行摘要。
function pcfSummary(report: ManagementReport | undefined) {
  if (report?.qosPolicyInvalid) return 'PCF QoS 政策紀錄格式無法辨識，無法判定是否套用。'
  const qos = report?.qosPolicy
  if (!qos) return null
  const { controller } = qos.requested
  const decision = !controller ? ''
    : `決定：${qos.selection ? chosenCap(qos, qos.selection) : '尚無紀錄'}；`
  const removal = qos.status === 'restored' ? proven(qos.restored) ? '已撤銷並讀回基準' : '回報已撤銷，但缺少相符讀值'
    : qos.status === 'restore_failed' || qos.status === 'terminated' ? qosStatusLabels[qos.status]
      : qos.applied || qos.uncertain || qos.status === 'applying' ? '尚無撤銷結果' : null
  const { profile, agentAlternative } = qos.requested
  const method = controller ? controlText(qos.requested)
    : agentAlternative ? `單次設定檔選擇：主要 ${profileName(profile)}、替代 ${profileName(agentAlternative)}` : '使用者授權的固定流程，非模型'
  return `PCF QoS 控制（${method}）：${agentAlternative ? choiceText(qos) : decision}`
    + `實際結果：${applyOutcome(qos)}${qos.reason ? `（${contentionReason(qos.reason)}）` : ''}${qos.replan ? `；第二上限：${replanOutcome(qos.replan)}` : ''}${removal ? `；撤銷：${removal}` : ''}。`
}

// 本機顯示策略（非 3GPP）：啟用 UPF 與新連線指派分開呈現；未證實的結果不顯示成功。
const startupStatus = { not_activated: '未增開', pending: '啟用中，尚未驗證', applied: '已啟用（副本就緒讀回，PFCP 關聯已驗證）',
  skipped: '未增開（送出前檢查未通過，沒有寫入變更）', failed: '啟用失敗，已回復原副本', unknown: '結果不明，不能視為啟用成功' }
const startupReasons: Record<string, string> = { single_path: '僅一條可用路徑，且沒有足以增開的證據', insufficient_evidence: '可用 UPF 證據不足',
  interrupted: '決定遭中斷或控制狀態已改變', timeout: '模型逾時', unavailable: '未取得模型決策', model_hold: '模型決定維持現況',
  not_activated: '條件不符或無法確認' }
const startupCleanup = { restored: '已驗證還原', blocked: '受阻，尚未還原', unknown: '尚無證實，結果不明' }
type InitialUpf = NonNullable<ManagementReport['initialUpf']>
function startupText({ startup, startupInvalid }: InitialUpf) {
  if (startupInvalid) return '啟動前增開 UPF 紀錄格式無法辨識，不能視為啟用成功。'
  if (!startup) return ''
  const { strategy, status, reason, projectedBps, limitBps, assigned, costBefore, costAfter, cleanup } = startup
  const rates = (pair: { ul: number | null; dl: number | null }) => `上行 ${amount(pair.ul, 'bps')}、下行 ${amount(pair.dl, 'bps')}`
  return `啟動前增開 UPF（已同意；${strategy === 'fixed' ? '固定規則' : '模型流程'}）：${startupStatus[status]}`
    + (reason ? `（${startupReasons[reason] ?? '原因未知'}）` : '')
    + (projectedBps ? `；依設定流量推估需求 ${rates(projectedBps)}` : '')
    + (limitBps ? `；觀測到的介面出口限速 ${rates(limitBps)}` : '')
    + (assigned !== null ? `；新 UPF 實際指派新連線 ${assigned} 個（啟用不等於指派，既有連線不搬移）` : '')
    + (costBefore !== null && costAfter !== null ? `；增開前後成本指標 ${index(costBefore)} → ${index(costAfter)}（NF 佔用比例，非金額）` : '')
    + (cleanup ? `；清理還原：${startupCleanup[cleanup]}` : '') + '。'
}
// 曾送出或可能送出副本變更時，不能宣稱本輪沒有調整資源。
const startupTouched = (initial: InitialUpf | undefined) => Boolean(initial?.startupInvalid
  || initial?.startup && !['not_activated', 'skipped'].includes(initial.startup.status))

// 本機顯示策略（非 3GPP）：同一回合含啟動前分配（TS 23.501 §6.3.3）與競爭保護（TS 23.503 §6.3.1）時，說明為何有或沒有 PCF 動作。
function combinedText({ initialUpf, qosPolicy: qos, final }: ManagementReport) {
  if (!initialUpf || !qos?.requested.protectedDemandId) return null
  const measured = Boolean(qos.observation && qos.protectedObservation)
  const why = qos.status === 'skipped'
    ? qos.reason === 'contention_path_not_shared' && measured ? '量測確認兩項需求由不同 UPF 服務，沒有實際共用路徑，因此未向 PCF 請求限速'
      : qos.reason === 'protected_not_violated' ? '受保護需求未持續未達標，因此未向 PCF 請求限速'
        : `未向 PCF 請求限速：${contentionReason(qos.reason ?? qos.selection?.reason ?? 'evidence_insufficient')}`
    : qos.selection?.action === 'apply' ? '受保護需求持續未達標且符合共用 UPF 等限速條件，因此依授權向 PCF 請求限速'
      : final ? '沒有向 PCF 請求限速的紀錄' : '尚在量測是否需要限速'
  return `本輪同時授權啟動前 UPF 分配（僅新連線）與競爭保護：${why}。`
}

function initialText(initial: InitialUpf) {
  const { strategy, reason, assignments, reused } = initial
  const method = strategy === 'offered' ? '按設定的流量需求' : strategy === 'sessions' ? '按連線數' : '沿用預設路徑'
  const source = reason === 'model' ? 'AI 選擇' : reason === 'fixed' ? '固定規則' : reason === 'timeout' ? '模型逾時'
    : reason === 'single_path' ? '僅一條路徑' : reason === 'insufficient_evidence' ? '可用 UPF 不足' : '未取得模型決策'
  const placed = assignments.map(a => a.upf + ' × ' + a.count +
    (a.ul != null && a.dl != null ? `（設定上行 ${formatRate(a.ul)}、下行 ${formatRate(a.dl)}）` : '') +
    (a.ceilingUl != null ? `，選路前 N6 上行 IPv4 限速 ${formatRate(a.ceilingUl)}` : '') +
    (a.ceilingDl != null ? `，選路前 N3 下行 IPv4 限速 ${formatRate(a.ceilingDl)}` : ''))
  return `${source} · ${method}。新連線分配 ${placed.join('、') || '尚無'}，沿用既有連線 ${reused} 個。${startupText(initial)}`
}

export function noDecisionText(report: ManagementReport | undefined) {
  if (report?.observeOnly) return '僅監測 · 本回合不變更網路'
  if (report?.initialUpf) {
    const pcf = pcfSummary(report)
    return initialText(report.initialUpf) + (pcf ? `${combinedText(report) ?? ''}${pcf}` : '')
  }
  const pcf = pcfSummary(report)
  return pcf ? `沒有 NF 調整等代理決策紀錄。${pcf}` : '尚無決策紀錄。'
}

// TS 29.514 §4.2.2/§4.2.4 (建立／刪除 AF 應用工作階段)、TS 23.502 §4.3.3.2。需有相符讀回才顯示成功是本機顯示策略。
export function QosPolicyReport({ report, requested, name = id => id }: { report: ManagementReport; requested?: unknown; name?: Name }) {
  const qos = report.qosPolicy
  if (report.qosPolicyInvalid) return <p role="alert" className="text-red-700">PCF QoS 政策紀錄格式無法辨識。</p>
  if (!qos) return requested ? <p className="text-amber-700">本報告沒有 PCF QoS 政策紀錄，無法確認是否套用。</p> : null
  const unproven = (qos.status === 'applied' && !proven(qos.applied)) || (qos.status === 'restored' && !proven(qos.restored))
  const { requested: ask, observation } = qos
  const profile = hasKey(qosProfiles, ask.profile) ? qosProfiles[ask.profile] : null
  const header = <>
    <p className={`font-semibold ${qos.status === 'failed' || qos.status === 'restore_failed' ? 'text-red-700' : unproven || qos.status === 'terminated' ? 'text-amber-700' : ''}`}>
      PCF QoS 政策 · {unproven ? `回報「${qosStatusLabels[qos.status]}」但缺少相符讀值，無法確認`
        : report.final && qos.status === 'pending' ? '實驗已結束，未送出請求' : qosStatusLabels[qos.status]}
      {qos.status === 'skipped' && qos.profileChoice?.action === 'hold' && '（維持不變，未向 PCF 請求）'}</p>
    {ask.allowPathTrial && <p>{qos.pathTrialReady
      ? '已確認撤銷限速，受保護需求仍持續未達標。後續 UPF 試用結果請見代理決策。'
      : '另行允許撤銷並驗證後評估一次 UPF 試用，目前未進入評估。'}</p>}
    <p>已授權{profile?.label ?? ask.profile}{ask.profile !== 'session' && `（5QI ${profile?.fiveQi ?? '—'}）`}・{qosTriggers[ask.trigger as keyof typeof qosTriggers] ?? ask.trigger}・最大 {pairText(ask.maxKbps, qos.direction)}{ask.gbrKbps && `・GFBR ${pairText(ask.gbrKbps)}`}</p>
    {/* TS 23.501 §5.7.4 Table 5.7.4-1：5QI 9／7 為 Non-GBR；同一最大速率、不帶 GFBR 是本機授權策略。 */}
    {ask.agentAlternative && <div data-testid="profile-choice">
      <p>另授權替代{profileName(ask.agentAlternative)}：Non-GBR，最大速率相同，不含 GFBR。以上 GFBR（若有）只屬於主要設定檔的申請內容。</p>
      <p className="font-semibold">{choiceText(qos)}</p>
      <p>PCF 授權與套用結果：{applyOutcome(qos)}。</p>
      <p className="text-slate-600">選擇只是申請候選，不代表已授權或生效；套用以讀回為準，成效以量測 KPI 為準。5QI 不保證延遲。</p>
    </div>}
  </>
  const attempt = <>
    {qos.uncertain && <p className="text-amber-700">PCF 端可能仍有應用工作階段，套用結果不明。</p>}
    {qos.failure && <Readback title="套用失敗" row={qos.failure} />}
    {qos.applied && <Readback title="套用時讀回" row={qos.applied} />}
  </>
  const removal = <>
    {qos.restoreFailure && <Readback removal title="撤銷失敗" row={qos.restoreFailure} />}
    {qos.status === 'terminated'
      ? <p>{qos.restored?.pcfConfirmed ? 'PCF 已確認移除應用工作階段。' : '尚無 PCF 移除確認。'}原連線已結束，無法讀回原 PDU Session 的基準。</p>
      : qos.restored && <Readback removal title="撤銷後讀回" row={qos.restored} />}
  </>
  const { targetDemandId: target, protectedDemandId: guarded, controller } = ask
  if (target && guarded && controller) {
    const { selection, protectedObservation } = qos
    const applied = proven(qos.applied)
    const { replan } = qos
    const retry = ask.retryMaxKbps
    const tiered = Boolean(replan || retry)
    const direct = Boolean(selection?.cap)
    const tier = direct ? '第二上限（直接選用）' : tiered && '第一上限'
    const after = applied ? '套用後量測' : selection?.action === 'hold' ? '維持不變後量測' : '後續量測'
    const demand = (title: string, id: string, seen?: Observation | null, when = after) => <DemandEffect title={`${title}：${name(id)}`}
      baseline={report.baseline?.demands.find(row => row.id === id)} seen={seen} after={when}
      finalSequence={report.final ? report.final.demands.find(row => row.id === id)?.sequence ?? null : undefined} />
    return <div data-testid="qos-policy" className="space-y-1 rounded border p-2">
      {header}
      {report.initialUpf && <p data-testid="combined-management">{combinedText(report)}啟動前分配：{initialText(report.initialUpf)}</p>}
      <p>控制方式：{controlText(ask)}</p>
      {tiered && <p className="font-semibold">第一上限：{pairText(ask.maxKbps, qos.direction)}{retry && `；另行同意的第二上限：${pairText(retry, qos.direction)}`}{ask.allowDirectRetryCap && '；另允許 AI 直接選第二上限'}</p>}
      <p>{selection ? decisionText(selection, controller, chosenCap(qos, selection)) : '尚無套用或維持的決定紀錄。'}</p>
      <DecisionEvidence selection={selection} historyScope={tiered ? '第一上限' : '同意的上限'} showFollowUp={Boolean(retry)} />
      <p className="font-semibold">{tier}實際結果：{applyOutcome(qos)}</p>
      {qos.reason && qos.reason !== selection?.reason && <p>原因：{contentionReason(qos.reason)}</p>}
      {attempt}
      {(observation || protectedObservation) && <p className="text-slate-600">背景與受保護需求各自取量測窗口（序號、時間各自獨立），不一定是同一時段。</p>}
      {demand('限制的背景需求', target, observation)}
      {observation?.readback && <p>背景需求量測時 SMF {observation.readback.state ?? '沒有紀錄'}，UPF {yesNo(observation.readback.upfVerified, '讀回相符', '讀回未相符')}，此 PDU Session 累計上行封包 {packetText(observation.readback.uplinkPackets)}</p>}
      {demand('受保護需求', guarded, protectedObservation)}
      <HeldWindows cap={qos.applied} cost={observation} seen={protectedObservation} />
      {tiered && <p className="font-semibold">{tier}的受保護需求結果：{protectedResult(qos.applied, protectedObservation)}</p>}
      {tiered && !direct && <div data-testid="qos-replan" className="space-y-1 rounded border p-2">
        {replan ? <>
          <p className="font-semibold">第二上限（{capText(replan.maxKbps)}）：{replanOutcome(replan)}</p>
          <p>{decisionText(replan.selection, controller, replan.selection.action === 'apply' ? `選擇第二上限（${capText(replan.maxKbps)}）` : '維持不變')}</p>
          <DecisionEvidence selection={replan.selection} historyScope="第一上限之後收緊至第二上限" />
          {replan.reason && <p>原因：{contentionReason(replan.reason)}</p>}
          {replan.applied && <Readback title="第二上限套用時讀回" row={replan.applied} />}
          {(replan.status === 'applied' || replan.observation || replan.protectedObservation) && <>
            {demand('限制的背景需求（代價，第二上限）', target, replan.observation, '第二上限後量測')}
            {demand('受保護需求（第二上限）', guarded, replan.protectedObservation, '第二上限後量測')}
            <HeldWindows cap={replan.applied} cost={replan.observation} seen={replan.protectedObservation} />
          </>}
        </> : <p className="font-semibold">第二上限：沒有嘗試紀錄，不視為已套用。</p>}
        <p className="font-semibold">第二上限的受保護需求結果：{protectedResult(replan?.status === 'applied' ? replan.applied : null, replan?.protectedObservation)}</p>
      </div>}
      <div className="rounded border p-2">
        <p className="font-semibold">政策撤銷與基準讀回</p>
        {qos.releaseObservation && <p data-testid="release-observation">
          已確認出口限制消失，在回合內撤銷臨時政策後，背景需求{labels[qos.releaseObservation.background]}，
          受保護需求{labels[qos.releaseObservation.protected]}。
          {qos.releaseObservation.consecutiveMet >= 3
            ? `兩者均已連續達標至少 ${qos.releaseObservation.consecutiveMet} 個量測窗口。`
            : '尚未確認兩者都能連續三個量測窗口達標。'}
        </p>}
        {qos.restoreFailure || qos.restored || qos.status === 'terminated' ? removal : <p>沒有撤銷紀錄。</p>}
      </div>
      <p className="text-slate-600">讀回僅代表設定；前後量測不保證吞吐量或因果。</p>
    </div>
  }
  return <div data-testid="qos-policy" className="space-y-1 rounded border p-2">
    {header}
    {qos.reason && <p>原因：{qosReasons[qos.reason] ?? qos.reason}</p>}
    {attempt}
    {removal}
    {report.final && qos.status === 'pending' && <p className="text-amber-700">尚未送出政策請求。</p>}
    {report.final && qos.status !== 'skipped' && qos.status !== 'pending' && !observation?.values.length &&
      <p className="text-amber-700">沒有政策生效後的有效量測，套用前的基準僅供參考。
        {(report.final.status === 'met' || report.final.status === 'violated') &&
          `此舊回合保存的「${label(report.final.status)}」無法用來判定政策效果。`}</p>}
    {observation && <>
      <PolicyWindow seen={observation} title={qos.profileChoice?.action === 'hold' ? '維持不變後量測' : !qos.applied && (qos.status === 'pending' || qos.status === 'skipped') ? '後續量測' : undefined} finalSequence={report.final ? report.final.demands[0]?.sequence ?? null : undefined} />
      <p>{observation.readback ? `量測時 SMF ${observation.readback.state ?? '沒有紀錄'}，UPF ${yesNo(observation.readback.upfVerified, '讀回相符', '讀回未相符')}，此 PDU Session 累計上行封包 ${packetText(observation.readback.uplinkPackets)}` : '沒有附帶讀回'}</p>
    </>}
    <p className="text-slate-600">讀回僅代表設定，不保證吞吐量或因果。</p>
  </div>
}

const statusOrder = ['violated', 'unknown', 'pending', 'met']

type SummaryRow = Pick<AssuranceDemand, 'id' | 'status' | 'values' | 'reasons'>
const summaryMetrics: Array<[title: string, metric: string, direction: string | null]> = [
  ['UL', 'app_received_bps', 'ul'], ['DL', 'app_received_bps', 'dl'], ['RTT P95', 'app_rtt_ms', null], ['探測丟包', 'app_probe_loss_ratio', null],
]
const statusColor = (status: string) => status === 'violated' ? 'text-amber-800' : status === 'met' ? 'text-slate-900' : 'text-slate-600'
const statusBadge = (status: string) => status === 'violated' ? 'bg-amber-100 text-amber-800' : status === 'met' ? 'bg-emerald-100 text-emerald-800' : 'bg-slate-100 text-slate-600'

// 本機顯示策略（非 3GPP）：未達標優先，超過 3 個 UE 收合；只標示異常指標，完整狀態可展開；缺值顯示「無資料」，丟包是 UDP Echo 探測遺失率。
// before 只在同一指標前後都有量測值時並列。
function DemandSummary({ rows, name, ueOf = id => id, before, goals, stats }: { rows: SummaryRow[]; name: Name; ueOf?: Name; before?: SummaryRow[]; goals?: ManagementGoalsValue['targets']; stats?: boolean }) {
  const count = (status: string) => rows.filter(row => row.status === status).length
  const met = count('met'), violated = count('violated'), total = rows.length
  const sorted = [...rows].sort((a, b) => statusOrder.indexOf(a.status) - statusOrder.indexOf(b.status))
  const first = [...new Set(sorted.map(row => ueOf(row.id)))].slice(0, 3)
  const shown = sorted.filter(row => first.includes(ueOf(row.id)))
  const more = sorted.filter(row => !first.includes(ueOf(row.id)))
  let compared = false
  const cells = (row: SummaryRow) => summaryMetrics.flatMap(([title, metric, direction]) => {
      // 量測紀錄的方向可能是大寫 UL／DL。
      const same = (v: SummaryRow['values'][number]) => v.metric === metric && (!direction || v.direction?.toLowerCase() === direction)
      const prior = before?.find(other => other.id === row.id)?.values ?? []
      const now = row.values.find(same)
      const old = prior.find(same)
      if (!now && !old) {
        // 未配置的指標不顯示；吞吐量目標完全沒有量測時（方向不明）只列一次。
        const wanted = goals?.some(goal => goal.demandId === row.id && goal.metric === goalMetrics[metric])
        if (!wanted || direction === 'dl' || (direction && [...row.values, ...prior].some(v => v.metric === metric))) return []
        return [{ title: direction ? '接收速率' : title, value: '無資料', state: 'unknown', mark: '' }]
      }
      const pair = old && old.value !== null && now && now.value !== null
      const unchanged = pair && old.value === now.value && old.unit === now.unit
      if (pair && !unchanged) compared = true
      const measured = Boolean(now && now.value !== null)
      const state = !measured || now!.met === null ? 'unknown' : now!.met ? 'met' : 'violated'
      const value = unchanged ? `${amount(now.value, now.unit)}（同基準）`
        : `${pair ? `${amount(old.value, old.unit)} → ` : ''}${now ? amount(now.value, now.unit) : '無資料'}`
      const target = state === 'violated' ? `· 目標 ${now!.comparator === 'gte' ? '≥' : '≤'}${amount(now!.threshold, now!.unit)}` : ''
      return [{ title, value, state, mark: !measured || state === 'met' ? '' : target || '未判定' }]
  })
  const item = (row: SummaryRow) => <li key={row.id} className="space-y-1 border-t border-emerald-100 pt-2">
    <p className="flex items-start justify-between gap-2"><span className="min-w-0 break-words font-semibold">{name(row.id)}</span>
      <span className={`shrink-0 rounded-full px-2 text-xs font-semibold ${statusBadge(row.status)}`}>{label(row.status)}</span></p>
    {row.reasons.length > 0 && <p className="text-xs text-slate-600">{row.reasons.map(label).join('、')}</p>}
    <dl className="demand-metrics">{cells(row).map(cell => <div key={cell.title} className="min-w-0 rounded-lg border border-slate-200 bg-white px-3 py-2">
      <dt className="text-xs text-slate-600">{cell.title}</dt>
      <dd className={`break-words tabular-nums ${statusColor(cell.state)}`}>{cell.value}{cell.mark && <span className="ml-1 text-xs font-semibold">{cell.mark}</span>}</dd>
    </div>)}</dl>
  </li>
  const list = shown.map(item), rest = more.map(item)
  return <div data-testid="demand-summary" className="space-y-2">
    {stats && <p className="font-semibold">達標 {met} / {total} · 未達標 {violated} · 未能判定 {total - met - violated}</p>}
    {total > 0 && <ul aria-label="各需求摘要" className="space-y-2">{list}</ul>}
    {rest.length > 0 && <details><summary>更多 UE（{new Set(more.map(row => ueOf(row.id))).size}）</summary><ul className="space-y-2">{rest}</ul></details>}
    {compared && <p className="text-xs text-slate-600">基準 → 最終</p>}
    {total > 0 && <details><summary className="text-xs">各指標狀態</summary>
      {sorted.map(row => <p key={row.id} className="text-xs">{name(row.id)}：{cells(row).map(cell => `${cell.title} ${cell.value} ${label(cell.state)}`).join('；')}</p>)}
    </details>}
  </div>
}

const demandUe = (draft: DemandDraft | null | undefined): Name => id =>
  draft?.serviceDemands.find(row => row.demandId === id)?.ueId ?? id

// 本機顯示策略（非 3GPP）：只陳述有紀錄的首次 hold；固定規則或模型未能決定時不稱 AI 決定。
export function holdText(report: ManagementReport | undefined) {
  const qos = report?.qosPolicy
  if (!qos || qos.selection?.action !== 'hold' || qos.applied || qos.uncertain) return null
  const { reason } = qos.selection
  const byAi = qos.requested.controller === 'agent'
    && !['planner_unavailable', 'model_timeout', 'model_unavailable', 'model_response_invalid', 'decision_failed'].includes(reason)
  return `${byAi ? 'AI ' : ''}維持原設定 · ${contentionReason(reason)}`
}

// 本機顯示策略（非 3GPP）：收合明細前，把失敗、結果不明、缺量測的狀態留在首屏。
function ActionStatus({ report, noted }: { report: ManagementReport; noted?: boolean }) {
  const rows = report.decisions
  const last = [...rows].reverse().find(row => row.action && row.action !== 'hold')
  const count = (test: (row: ManagementDecision) => boolean) => rows.filter(test).length
  const failed = count(row => Boolean(row.failedPhase) && !(row.source === 'guard' && row.phase === 'completed'))
  const rollbackFailed = count(row => row.rollback === 'failed' || row.compensation === 'failure')
  const uncertain = count(row => row.compensation === 'unknown')
  const waiting = count(row => Boolean(row.rollbackPending))
  const restored = count(row => row.rollback === 'success' || row.compensation === 'success')
  const qos = report.qosPolicy
  const warnings = [
    failed && `${failed} 筆 AI 操作未完成`,
    rollbackFailed && `${rollbackFailed} 筆回復失敗`,
    uncertain && `${uncertain} 筆回復結果不明`,
    waiting && `${waiting} 筆等待回復結果`,
    qos && (qos.status === 'failed' || qos.status === 'restore_failed' || qos.status === 'terminated') && `PCF QoS 政策：${qosStatusLabels[qos.status]}`,
    qos && ((qos.status === 'applied' && !proven(qos.applied)) || (qos.status === 'restored' && !proven(qos.restored))) && 'PCF QoS 政策缺少相符讀值，無法確認',
    qos?.uncertain && 'PCF 端套用結果不明',
    qos?.replan?.status === 'failed' && 'PCF 第二上限套用失敗',
    report.final && qos && qos.status !== 'skipped' && qos.status !== 'pending' && !qos.observation?.values.length && '沒有政策生效後的有效量測',
    report.qosPolicyInvalid && 'PCF QoS 政策紀錄格式無法辨識',
    report.sessionAmbrInvalid && 'UPF QER 限速紀錄格式無法辨識',
    (report.sessionAmbr?.status === 'failed' || report.sessionAmbr?.status === 'blocked') && `UPF QER 限速：${ambrLabels[report.sessionAmbr.status]}`,
    report.planeObservationInvalid && '5GC 資料面紀錄格式無法辨識',
    report.windowOutcomesInvalid && '量測窗口次數紀錄格式無法辨識',
    report.upfHealthInvalid && '部分 UPF 狀態紀錄無法辨識',
    report.upfHealth?.some(row => row.lossObserved || ['suspect', 'association_lost', 'recovering'].includes(row.status)) && 'UPF 的 PFCP 關聯需注意',
    (report.initialUpf?.startupInvalid || report.initialUpf?.startup?.status === 'failed' || report.initialUpf?.startup?.status === 'unknown'
      || report.initialUpf?.startup?.cleanup === 'blocked' || report.initialUpf?.startup?.cleanup === 'unknown') && '啟動前增開 UPF 失敗、結果或還原不明',
  ].filter((line): line is string => Boolean(line))
  const held = holdText(report)
  return <div data-testid="action-status" className="space-y-1">
    {held && <p className="font-semibold">{held}</p>}
    {/* noted：呼叫端已用一行說明無操作／不歸因，這裡不重複；有紀錄的 hold 結論仍顯示。 */}
    {(last?.action || restored > 0) ? <p>最近 AI 操作：{last?.action ? `${label(last.action)} · ${statusText(last)}` : '尚無實際動作'}{restored > 0 && ` · 已回復 ${restored} 筆`}</p>
      : !noted && !held && qos?.status !== 'pending' && <p>{rows.length ? `尚無實際動作（已記錄 ${rows.length} 筆決策）` : report.qosPolicy || report.initialUpf ? '無代理決策紀錄' : '尚無決策紀錄'}</p>}
    {!noted && !held && qos?.status === 'pending' && <p className="text-amber-700">尚未觸發限速</p>}
    {warnings.length > 0 && <p role="alert"className="text-red-700">{warnings.join('；')}。詳見下方明細。</p>}
  </div>
}

// 本機顯示策略（非 3GPP）：箭頭只表示有紀錄的變更；未記錄的值不推測。
function Change({ from, to }: { from: string; to: string }) {
  return <p className="flex flex-wrap items-center gap-2 tabular-nums">
    <span className="rounded border border-slate-200 bg-white px-2 py-1">{from}</span><span aria-label="變更為">→</span>
    <span className="rounded border border-emerald-200 bg-emerald-50 px-2 py-1 font-semibold">{to}</span>
  </p>
}

// 本機顯示策略（非 3GPP）：只摘要本回合的 QoS 政策嘗試、UE 改接與 UPF 副本變更；沒有就不顯示。
export function Adjustments({ report, draft, name }: { report: ManagementReport; draft?: DemandDraft | null; name: Name }) {
  const moves = report.decisions.filter(row => row.movedUes?.length || row.change?.nfType === 'UPF')
  const qos = report.qosPolicy && (report.qosPolicy.applied || report.qosPolicy.uncertain || report.qosPolicy.failure
    || report.qosPolicy.status === 'applying' || report.qosPolicy.status === 'failed') ? report.qosPolicy : null
  if (!moves.length && !qos) return null
  const policy = () => {
    if (!qos) return null
    const { requested: ask, selection, profileChoice, replan, direction } = qos
    const byAi = profileChoice ? profileChoice.action === 'apply' && profileChoice.reason !== 'unavailable' && profileChoice.reason !== 'stale'
      : ask.controller === 'agent' && selection?.action === 'apply'
        && !['planner_unavailable', 'model_timeout', 'model_unavailable', 'model_response_invalid', 'decision_failed'].includes(selection.reason)
    const source = byAi ? 'AI 決定' : ask.controller === 'fixed' ? '固定規則' : ask.controller || profileChoice ? '無法歸因於 AI' : '使用者授權的固定流程（非 AI）'
    const id = ask.targetDemandId ?? (draft?.serviceDemands.length === 1 ? draft.serviceDemands[0].demandId : undefined)
    const applied = proven(qos.applied)
    const second = replan?.status === 'applied' && proven(replan.applied)
    const cap = `上限 ${pairText(ask.maxKbps, direction)}`
    const last = second ? `第二上限 ${capText(replan!.maxKbps)}` : cap
    return <div className="space-y-1">
      <p className="font-semibold">QoS 政策 · {source} · {id ? name(id) : '報告未指明受影響需求'}</p>
      {applied ? <>
        <Change from="原政策（套用前數值未列出）" to={`${cap}（套用時讀回相符）`} />
        {second && <Change from={cap} to={`${last}（套用時讀回相符）`} />}
        {qos.status === 'restored' && proven(qos.restored)
          ? <Change from={last} to={ask.profile === 'session' ? `基準 Session-AMBR ${pairText(qos.restored!.sessionAmbr)}（撤銷後讀回）` : '政策已撤銷（已讀回基準）'} />
          : <p className="text-amber-700">{qos.status === 'applied' ? '報告中沒有撤銷紀錄。' : '撤銷尚未證實。'}</p>}
      </> : <p className="text-amber-700">要求{cap}；{applyOutcome(qos)}，不視為已生效。</p>}
      {replan && !second && replan.status !== 'skipped' && <p className="text-amber-700">第二上限：{replanOutcome(replan)}</p>}
      {qos.uncertain && <p className="text-amber-700">PCF 端結果不明。</p>}
    </div>
  }
  return <div data-testid="adjustments" className="space-y-2 rounded border border-emerald-200 p-2">
    <p className="font-bold">本回合的網路調整</p>
    {policy()}
    {moves.map(row => {
      const moved = row.movedUes ?? []
      const source = row.source === 'model' ? 'AI 決策' : row.source === 'guard' ? '防護規則' : '決策來源未標示'
      return <div key={row.id} className="space-y-1">
        <p className="font-semibold">UPF · {source}</p>
        {moved.length > 0 ? moved.map(ue => <div key={ue} className="flex flex-wrap items-center gap-1"><span>{ue}</span>
          <Change from={row.previousUpfs?.[ue] ?? '原 UPF（報告未記錄）'} to={row.change?.deployment ?? '目的 UPF 未記錄'} /></div>)
          : <p>{row.change!.deployment} 副本 {row.change!.previousReplicas} → {row.change!.replicas}；沒有 UE 改接紀錄，不代表流量已移動。</p>}
        {row.rollbackPending ? <p className="text-amber-700">回復結果待定，目前路徑無法確認。</p>
          : row.rollback === 'success' ? <p>{moved.length ? '其後已回復：UE 接回原路徑。' : '其後已回復原副本。'}</p>
            : row.rollback === 'failed' ? <p className="text-red-700">回復失敗；{row.rollbackFailure?.routesRestored ? 'UE 已接回原路徑。' : '目前路徑無法確認。'}</p>
              : moved.length > 0 && <p className="text-slate-600">改接當時的紀錄，不代表目前路徑。</p>}
      </div>
    })}
  </div>
}

type LiveProps = { roundId: string; decisions: boolean; draft?: DemandDraft | null }

export function LiveManagement(props: LiveProps) {
  return <Live key={props.roundId} {...props} />
}

function Live({ roundId, decisions, draft }: LiveProps) {
  const { data, loadFailed: failed } = useRoundAssurance(roundId, 5000)

  const report = data?.managementReport
  const name = demandName(draft, assuranceName(data))
  // 本機顯示策略（非 3GPP）：未授權 UPF 選擇、擴縮或 QoS 實驗時，本回合只讀取觀察。
  const goals = draft?.managementGoals
  const observing = Boolean(goals && !goals.allowScaling && !goals.initialUpfSelection && !goals.qosPolicy && !goals.sessionAmbrKbps)
  return <section data-testid="live-management" aria-label={decisions ? '代理決策' : '即時品質'} className={decisions ? 'min-w-0 space-y-2 break-words text-xs' : card}>
    <h4 className={decisions ? 'sr-only' : 'font-bold'}>{!decisions ? '即時品質與診斷' : observing ? '僅讀取觀察' : '代理決策'}{data && ` · ${decisions && observing ? '服務目標' : ''}${label(data.status)}`}</h4>
    {failed && <p role="alert" className="text-red-700">資料讀取失敗，顯示內容可能不是最新。</p>}
    {data === null && <p>回合已停止，即時監測已結束。</p>}
    {data === undefined && !failed && <p>讀取中。</p>}
    {report && !decisions && <ActionStatus report={report} />}
    {report && !decisions && <Adjustments report={report} draft={draft} name={name} />}
    {data && !decisions && (data.demands.length ? <DemandSummary stats rows={data.demands} name={name} ueOf={demandUe(draft)} goals={goals?.targets} /> : <p>尚無需求量測。</p>)}
    {data?.managementReportInvalid && <p role="alert" className="text-red-700">決策紀錄格式無法辨識。</p>}
    {data && !decisions && <>
      {data.demands.length > 0 && <details className="space-y-2"><summary>各需求量測與診斷</summary>
        {data.demands.map(row => <div key={row.id} className="rounded border p-2">
          <p className="font-semibold">{name(row.id)} · {label(row.status)} · {row.ageSeconds === null ? '尚無量測' : `${Math.round(row.ageSeconds)} 秒前量測`}</p>
          {row.reasons.length > 0 && <p>{row.reasons.map(label).join('、')}</p>}
          {row.values.map(m => <p key={m.id} className={m.met === false ? 'text-amber-800' : ''}>
            {label(m.metric)}{m.direction && m.direction !== 'round-trip' && ` ${label(m.direction.toUpperCase())}`} {amount(m.value, m.unit)} · 目標 {m.comparator === 'gte' ? '≥' : '≤'} {amount(m.threshold, m.unit)}
          </p>)}
          <Diagnoses row={row} />
        </div>)}
      </details>}
      <details className="space-y-2"><summary>資源狀態與節點配置</summary><ResourceEvidence data={data} name={name} /></details>
    </>}
    {report && !decisions && <details className="space-y-2"><summary>5GC 與政策技術資訊</summary>
      <UpfHealth report={report} />
      <PlaneObservation report={report} name={name} />
      <SessionAmbr report={report} />
      <QosPolicyReport report={report} name={name} />
    </details>}
    {data && decisions && <>
      {!data.managementReportInvalid && <Decisions report={report ?? undefined} rows={report?.decisions ?? []} name={name} ids={data.demands.map(row => row.id)} liveDemands={data.demands} observing={observing} empty={noDecisionText(report)} />}
      {report && <details><summary>操作與政策細節</summary>
        <ActionStatus report={report} />
        <Adjustments report={report} draft={draft} name={name} />
        <QosPolicyReport report={report} name={name} />
      </details>}
      <details className="space-y-2"><summary>各代理的審查依據與歷史成效</summary><AgentEvidence data={data} name={name} /></details>
    </>}
  </section>
}

type Props = { draft: DemandDraft; onNext?: (goals?: ManagementGoalsValue) => void }

function demandName(draft: DemandDraft | null | undefined, fallback: Name = id => id): Name {
  if (!draft) return fallback
  return id => {
    const at = draft.serviceDemands.findIndex(row => row.demandId === id)
    if (at < 0) return fallback(id)
    const demand = draft.serviceDemands[at]
    return `${demand.ueId}・${serviceName(demand.serviceId, at)}・${trafficName('', '', at, demand.traffic.profileId)}`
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
  if (after === null) return '本報告沒有可用量測'
  const short = spec.comparator === 'gte' ? spec.threshold - after : after - spec.threshold
  return short > 0 ? `與目標相差 ${amount(short, spec.unit)}` : '符合目標值'
}

function recommendations(report: ManagementReport, name: Name) {
  if (!report.final) return ['沒有最終評估，下一輪請先確認服務啟動與量測正常，再判斷是否調整資源。']
  const of = (status: string) => report.final!.demands.filter(row => row.status === status).map(row => name(row.id)).join('、')
  const violated = of('violated'), unclear = [of('unknown'), of('pending')].filter(Boolean).join('、')
  const kept = report.decisions.some(row => row.change && !row.rollback && !row.rollbackPending)
  const tried = report.decisions.some(row => row.action === 'scale_nf')
  return [
    violated && (report.qosPolicy && report.initialUpf ? `${violated} 仍未達標；本輪同時含啟動前 UPF 分配與競爭保護，請先核對兩者紀錄與各項診斷。`
      : report.qosPolicy ?`${violated} 仍未達標；本輪走 PCF QoS 政策路徑，請先核對政策狀態與各項診斷。`
      : kept ?`${violated} 調整資源後仍未達標；建議先核對各項診斷，或重新協商目標值。`
      : tried ? `${violated} 未達標，且嘗試的資源調整未確認保留；請先核對決策紀錄中的失敗或回復原因。`
      : startupTouched(report.initialUpf) ? `${violated} 未達標。本輪曾進行啟動前增開 UPF，請先核對增開狀態與各項診斷。`
      : report.stopReason === 'observation_only' ?`${violated} 未達標。本輪僅觀測，請先核對診斷，再決定是否授權調整。`
      : `${violated} 未達標。本輪沒有調整資源，請核對決策原因與同一量測窗口的網路負載。`),
    unclear && `${unclear} 無法判定；下一輪請先確保量測完整。`,
    !violated && !unclear && '本報告採用的量測均達標；可沿用目前流量與目標再驗證一次。',
    report.decisions.some(row => row.rollback === 'failed' || row.compensation === 'failure' || row.compensation === 'unknown')
      && '本輪有回復失敗或結果不明的紀錄，開始下一輪前請先核對網路資源狀態。',
    (report.initialUpf?.startupInvalid || report.initialUpf?.startup?.status === 'unknown'
      || report.cleanup === 'ended' && report.initialUpf?.startup?.cleanup === 'unknown')
      && '啟動前增開 UPF 的結果或還原不明，開始下一輪前請先核對網路資源狀態。',
    report.nfRestore?.some(row => row.status === 'blocked') &&'實驗清理的 NF 副本還原受阻，請先處理並重試清理，再開始下一輪。',
    (report.qosPolicy?.status === 'restore_failed' || report.qosPolicy?.uncertain && report.qosPolicy.status === 'failed')
      && 'PCF QoS 政策的撤銷或套用結果不明，開始下一輪前請先核對網路政策狀態。',
  ].filter((row): row is string => Boolean(row))
}

export function ExperimentReview({ draft, onNext, samples, noted }: Props & { samples?: QosSample[]; noted?: boolean }) {
  const report = draft.managementReport
  if (!report) return <section data-testid="experiment-review" className={card}><p>尚無實驗量測報告，無法回顧本輪結果。</p></section>
  return onNext ? <Questions key={`${report.roundId}/${report.revision}`} draft={draft} report={report} onNext={onNext} />
    : <Report draft={draft} report={report} samples={samples} noted={noted} />
}

function Stale({ draft, report }: { draft: DemandDraft; report: ManagementReport }) {
  return report.revision === draft.revision ? null
    : <p role="alert" className="text-amber-700">此報告屬於另一版需求，內容可能與目前草稿不一致。</p>
}

function AdoptedWindow({ row, roundId, samples = [] }: { row: AssuranceDemand; roundId: string; samples?: QosSample[] }) {
  if (row.sequence === null) return null
  const sequence = row.sequence
  const round = samples.filter(s => s.roundId === roundId).sort((a, b) => observationTime(a.observedAt) - observationTime(b.observedAt))
  const own = round.filter(s => s.demandId === row.id)
  const used = own.find(s => s.sequence === sequence)
  const newer = own.filter(s => s.sequence > sequence).pop()
  const at = row.observedAt === null ? '時間未記錄' : `${displayTime(row.observedAt)} UTC+8`
  // The report stores the receiver window close time and its age when evaluation froze.
  const evaluatedAt = row.observedAt !== null && row.ageSeconds !== null ? row.observedAt + row.ageSeconds : null
  const receivedAt = observationTime(newer?.observedAt)
  const later = evaluatedAt !== null && receivedAt > evaluatedAt * 1000 + 1
  const sameSecond = later && Math.floor(receivedAt / 1000) === Math.floor(evaluatedAt)
  const title = (s: QosSample) => {
    const index = round.filter(o => o.scenario === s.scenario).indexOf(s) + 1
    return `W${index}（${displayTime(s.observedAt, s === newer && sameSecond)} UTC+8 · 序號 ${s.sequence}）`
  }
  return <>
    <p>本次判定採用 {used ? title(used) : `序號 ${sequence} · 接收端量測時間 ${at}`}。</p>
    {used && row.values.some(v => v.metric === 'app_probe_loss_ratio') && <p>{lossText(used)}</p>}
    {newer && <p className="text-amber-700">
      {later && <>報告約於 {displayTime(evaluatedAt, sameSecond)} UTC+8 定案。</>}
      {title(newer)}{later ? '在定案後才收到，因此' : ''}未納入本次判定。
      {newer.rttMs === null && newer.rttP95Ms === null ? '該窗口沒有 RTT 探測結果。' :
        newer.rttP95Ms === null && row.values.some(v => v.metric === 'app_rtt_ms') ? '該窗口沒有 RTT P95。' : null}
    </p>}
  </>
}

function Report({ draft, report, samples, noted }: { draft: DemandDraft; report: ManagementReport; samples?: QosSample[]; noted?: boolean }) {
  const name = demandName(draft)
  // 判定定案後仍有較新的接收窗口（同 AdoptedWindow 的條件），首屏須提醒。
  const outdated = (report.final?.demands ?? []).filter(row => row.sequence !== null && samples?.some(s =>
    s.roundId === report.roundId && s.demandId === row.id && s.sequence > row.sequence!))
  return <section data-testid="experiment-review" aria-label="實驗量測報告" className={card}>
    {/* 本機顯示策略（非 3GPP）：此狀態只是目標判定，不代表整輪實驗成功；停止原因另列。 */}
    <h4 className="font-bold">實驗量測報告 · {report.final ? '最終量測' : '目前量測'}{label(report.status)}</h4>
    <Stale draft={draft} report={report} />
    <ActionStatus report={report} noted={noted} />
    <Adjustments report={report} draft={draft} name={name} />
    {report.stopReason && <p>{stopText(report)}</p>}
    {unfinishedNote(report) && <p className="text-amber-700">{unfinishedNote(report)}</p>}
    {!report.baseline && <p>沒有調整前量測，無法比較前後差異。</p>}
    {!report.final && <p>沒有最終評估，無法判定結果。</p>}
    {report.final && <DemandSummary name={name} ueOf={demandUe(draft)} before={report.baseline?.demands} goals={draft.managementGoals?.targets} rows={compare(report, draft.managementGoals)
      .map(row => row.after ?? { id: row.id, status: 'unknown' as const, values: [], reasons: [] })} />}
    {outdated.length > 0 && <details className="text-amber-700"><summary>部分較新窗口未納入判定</summary><p>{outdated.map(row => name(row.id)).join('、')}</p></details>}
    {draft.managementGoals?.qosPolicy && !report.qosPolicy && !report.qosPolicyInvalid && <p className="text-amber-700">沒有 PCF QoS 政策紀錄，無法確認是否套用。</p>}
    {draft.managementGoals?.sessionAmbrKbps && !report.sessionAmbr && !report.sessionAmbrInvalid && <p className="text-amber-700">沒有 UPF QER 限速紀錄，無法確認是否套用。</p>}
    <NfRestore report={report} />
    <details className="space-y-2"><summary>5GC 與政策技術資訊</summary>
      <UpfHealth report={report} />
      <PlaneObservation report={report} name={name} />
      <SessionAmbr report={report} requested={draft.managementGoals?.sessionAmbrKbps} />
      <QosPolicyReport report={report} requested={draft.managementGoals?.qosPolicy} name={name} />
    </details>
    <details className="space-y-2"><summary>量測窗口與各需求前後比較</summary>
    <WindowOutcomes report={report} name={name} />
    <div className="max-h-96 space-y-2 overflow-auto">{compare(report, draft.managementGoals).map(demand => <div key={demand.id} className="rounded border p-2">
      <p className="font-semibold">{name(demand.id)} · {label(demand.after?.status ?? 'unknown')}</p>
      <TrafficQuery roundId={report.roundId} demandId={demand.id} ueId={demandUe(draft)(demand.id)} />
      {demand.after && <AdoptedWindow row={demand.after} roundId={report.roundId} samples={samples} />}
      {demand.after && demand.after.reasons.length > 0 && <p>{demand.after.reasons.map(label).join('、')}</p>}
      {demand.rows.map(row => <div key={row.targetId} className={row.met === false ? 'text-amber-800' : ''}>
        <p>{label(row.spec.metric)}{row.spec.direction && row.spec.direction !== 'round-trip' && ` ${label(row.spec.direction.toUpperCase())}`}：{amount(row.before, row.spec.unit)} → {amount(row.after, row.spec.unit)}</p>
        <p>目標 {row.spec.comparator === 'gte' ? '≥' : '≤'} {amount(row.spec.threshold, row.spec.unit)} · {label(row.met === null ? 'unknown' : row.met ? 'met' : 'violated')} · {gap(row)}
          {row.goal?.limit !== undefined && ` · 最差可接受 ${formatGoal(row.goal.metric, row.goal.limit)}`}</p>
      </div>)}
      {demand.unmeasured.map(goal => <p key={goal.metric}>{goalLabel(goal.metric)}：目標 {metricUnits[goal.metric].comparator} {formatGoal(goal.metric, goal.threshold)}，沒有量測結果。</p>)}
      {demand.after && <Diagnoses row={demand.after} />}
    </div>)}</div>
    </details>
    <Decisions report={report} rows={report.decisions} name={name} ids={draft.serviceDemands.map(row => row.demandId)} empty={noDecisionText(report)} />
    <details className="space-y-2"><summary>下一輪建議</summary>
      <ul className="list-disc pl-4">{recommendations(report, name).map(row => <li key={row}>{row}</li>)}</ul>
    </details>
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
    `${label(row.action!)}：${row.reason ? readable(label(row.reason), (report.final?.demands ?? report.baseline?.demands ?? []).map(d => d.id), name) : '沒有記錄理由'}；${cutOff(row) || row.rollbackPending ? statusText(row) : `${label(row.outcome ?? row.phase)}${row.rollback ? `；回復${label(row.rollback)}` : ''}`}`)
  const evidence = scales.slice(-5).flatMap(row => details(row, name))
  const summary = pcfSummary(report)
  const pcf = summary ? [summary] : []
  const startup = report.initialUpf && startupText(report.initialUpf)
  const prewarm = startup ? [startup] : []
  if (topic === 'scale') {
    if (!scales.length) return ['本輪紀錄沒有回合中的 NF 擴充決策。', ...prewarm, ...reasons(holds), ...pcf, stopText(report)]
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
    const target = report.qosPolicy?.requested.targetDemandId, guarded = report.qosPolicy?.requested.protectedDemandId
    return [...pcf, ...(target && guarded ? [`PCF 政策的背景需求（限速對象）：${name(target)}；受保護需求：${name(guarded)}`] : []),
      covered.length ? `資源調整涵蓋需求：${covered.join('、')}` : '沒有已送出調整的需求範圍紀錄。',
      rows.length ? `擴充決策規劃時涉及：${rows.join('、')}` : '紀錄無法指出擴充決策涉及的需求。',
      changed.length ? `前後狀態改變：${changed.join('、')}` : '前後量測沒有可辨識的達標狀態變化。',
      '狀態變化不代表一定由某項決策造成。']
  }
  if (topic === 'cost') {
    return ['本報告沒有成本金額，無法比較花費。',
      ...evidence,
      ...(holds.length ? reasons(holds) : ['代理決策紀錄中沒有「維持現況」決策。']),
      ...pcf, ...prewarm,
      scales.length || startupTouched(report.initialUpf) ? '若當時不擴充，結果會如何並沒有量測，無法推定。' : '本輪沒有擴充紀錄；擴充後的效果同樣沒有量測依據。']
  }
  if (topic === 'gap') {
    if (!report.final) return ['沒有最終評估，無法判定哪些需求未達標。', stopText(report)]
    const rows = report.final.demands.filter(row => row.status !== 'met')
    return [...(rows.length ? rows.map(row => `${name(row.id)}：${label(row.status)}；${row.diagnosis.map(item => item.summary).join('、')
      || row.reasons.map(label).join('、') || '沒有診斷紀錄'}`) : ['本報告評估的需求均達標。']), stopText(report)]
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
    <ActionStatus report={report} />
    <details className="space-y-2"><summary>5GC 與政策技術資訊</summary>
      <UpfHealth report={report} />
      <PlaneObservation report={report} name={name} />
      <SessionAmbr report={report} requested={draft.managementGoals?.sessionAmbrKbps} />
      <QosPolicyReport report={report} requested={draft.managementGoals?.qosPolicy} name={name} />
    </details>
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
    <p>下一輪草稿沿用原有流量與管理目標；擴充、重新連線授權、UPF QER 限速實驗與 PCF QoS 政策授權會清除，須由您重新同意。</p>
    <button type="button" className="min-h-9 rounded bg-primary-600 px-4 font-semibold text-white"
      onClick={() => next([])}>建立下一輪草稿</button>
    {options.length > 0 && <fieldset className="space-y-2 rounded border p-2">
      <legend className="font-semibold">可選：放寬未達標的目標（依優先級排列）</legend>
      <p>僅列出本次評估仍在您設定的最差可接受值內的需求。下一輪的量測結果可能不同。</p>
      {options.map(({ goal, threshold, key }) => <label key={key} className="flex items-start gap-2">
        <input type="checkbox" checked={chosen.includes(key)} onChange={event => setChosen(rows => event.target.checked ? [...rows, key] : rows.filter(row => row !== key))} />
        <span>優先級 {goal.priority}・{name(goal.demandId)}・{goalLabel(goal.metric)}：目標 {formatGoal(goal.metric, goal.threshold)} → {formatGoal(goal.metric, threshold)}（最差可接受 {formatGoal(goal.metric, goal.limit!)}）</span>
      </label>)}
      <button type="button" className={button} disabled={!selected.length} onClick={() => next(selected)}>確認放寬勾選項目並建立草稿</button>
    </fieldset>}
  </section>
}
