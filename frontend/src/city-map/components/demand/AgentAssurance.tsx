import { useEffect, useState } from 'react'
import { formatRate } from '../../domain/rateFormat'
import { actionLabels } from '../../../i18n/terms'
import { retryCityDiscussion } from '../../../onprem/services/scenarioFlow'
import { readAssurance, setAgentMode, type Assurance, type Mode } from '../../../services/intent/assurance'

const labels: Record<string, string> = {
  app_received_bps: '平均接收速率', app_rtt_ms: '往返時間 P95', app_probe_loss_ratio: '探測遺失率',
  met: '達標', violated: '未達標', unknown: '無法判定', pending: '等待中',
  feasible: '可行', infeasible: '不可行', fresh: '最新', stale: '過期',
  qos: '品質代理', resource: '資源代理', ran: '無線接取代理', core: '核心網代理',
  no_targets: '沒有品質目標', awaiting_service: '等待服務啟動', round_not_running: '回合未在執行',
  service_not_active: '服務未啟用', measurement_error: '量測錯誤', measurement_failed: '量測失敗',
  evidence_missing: '缺少量測證據', evidence_malformed: '量測證據格式錯誤', evidence_partial: '量測區間不完整',
  evidence_stale: '量測證據過期', wrong_job: '量測工作不符', job_changed: '量測工作已更換，連續性中斷',
  window_overlap: '量測區間重疊，連續性中斷', observation_gap: '觀測出現空缺，連續性中斷',
  target_missed: '未達品質目標', target_not_met: '未達品質目標', metric_unavailable: '指標無法取得',
  metric_stale: '指標過期', metric_missing: '缺少指標', value_missing: '缺少數值', not_live: '服務未運作',
  resource_stale: '資源資料過期', resource_missing: '缺少資源資料', no_workloads: '沒有工作負載',
  pod_not_ready: 'Pod 未就緒', pod_unreported: '未回報 Pod', pod_missing: '找不到 Pod',
  replicas_missing: '缺少副本數', deployment_unavailable: '部署不可用',
  topology_stale: '拓撲資料過期', topology_missing: '缺少拓撲資料', attachment_missing: '缺少連接資訊',
  gnb_mismatch: 'gNB 與預期不符', gnb_not_ready: 'gNB 未就緒', gnb_unknown: 'gNB 狀態不明',
  pdu_not_established: 'PDU 工作階段未建立', pdu_missing: '缺少 PDU 工作階段', continuity_lost: '傳輸中斷',
  session_changed: 'PDU 工作階段已變更', no_demands: '沒有需求',
}
const display = (value: number | null, unit: string) => value === null ? '無資料'
  : unit === 'bps' ? formatRate(value) : unit === 'ratio' ? (100 * value).toFixed(2) + '%' : value.toFixed(2) + ' ' + unit
const label = (code: string) => labels[code] ?? code
const reasons = (codes: string[]) => codes.map(label).join('、')
const seconds = (value: number | null) => value === null ? '時間不明' : `${Math.round(value)} 秒前`

type Props = { roundId: string; onRenegotiate?: () => void }

export function AgentAssurance(props: Props) {
  return <Panel key={props.roundId} {...props} />
}

export function useRoundAssurance(roundId: string, intervalMs: number, reload = 0) {
  const [data, setData] = useState<Assurance | null>()
  const [loadFailed, setLoadFailed] = useState(false)
  const ended = data === null

  useEffect(() => {
    if (ended) return
    const abort = new AbortController()
    let loading = false
    async function load() {
      if (loading || document.visibilityState !== 'visible') return
      loading = true
      try {
        const value = await readAssurance(roundId, abort.signal)
        if (!abort.signal.aborted) { setData(value); setLoadFailed(false) }
      } catch {
        if (!abort.signal.aborted) setLoadFailed(true)
      } finally { loading = false }
    }
    const refresh = () => void load()
    refresh()
    const timer = setInterval(refresh, intervalMs)
    document.addEventListener('visibilitychange', refresh)
    return () => { abort.abort(); clearInterval(timer); document.removeEventListener('visibilitychange', refresh) }
  }, [roundId, intervalMs, reload, ended])
  return { data, setData, loadFailed }
}

function Panel({ roundId, onRenegotiate }: Props) {
  const [open, setOpen] = useState(false)
  const [actionFailed, setActionFailed] = useState(false)
  const [decision, setDecision] = useState('')
  const [busy, setBusy] = useState(false)
  const [reload, setReload] = useState(0)
  const { data, setData, loadFailed } = useRoundAssurance(roundId, open ? 5000 : 15000, reload)

  async function requestDecision() {
    setBusy(true)
    setDecision('')
    try {
      const result = await retryCityDiscussion(roundId, crypto.randomUUID())
      setDecision(result.status === 'blocked' ? '目前無法啟動決策，請先核對回合和待處理操作。' : '已送出決策要求，請至操作與授權核對待核准動作。')
    } catch { setDecision('尚未確認決策要求，請核對回合狀態。') }
    finally { setBusy(false) }
  }

  async function control(mode: Mode) {
    setDecision('')
    setBusy(true)
    setActionFailed(false)
    try {
      await setAgentMode(roundId, mode)
      setData(value => value && { ...value, mode })
    } catch { setActionFailed(true) }
    finally { setBusy(false); setReload(n => n + 1) }
  }

  const manual = data?.mode === 'manual'
  const name = assuranceName(data)

  const rank = { violated: 0, unknown: 1, pending: 2, met: 3 }
  const demands = data ? [...data.demands].sort((a, b) => rank[a.status] - rank[b.status]) : []
  const decisions = data?.managementReport?.decisions ?? []
  const recent = [...decisions].reverse().find(row => row.action && row.action !== 'hold')
  const change = recent?.change

  return <div className="space-y-2 text-xs">
  {data && <section aria-label="即時服務品質" className="space-y-2 rounded border border-emerald-200 bg-emerald-50/40 p-3">
    <h4 className="font-bold">服務品質{loadFailed && '（可能不是最新）'}</h4>
    {demands.length === 0 && <p>尚無品質量測。</p>}
    {demands.map(row => <div key={row.id} className="break-words">
      <p className={row.status === 'violated' ? 'font-semibold text-amber-800' : row.status === 'met' ? '' : 'font-semibold'}>{name(row.id)} · {label(row.status)}{row.ageSeconds !== null && ` · ${seconds(row.ageSeconds)}`}</p>
      {row.values.length === 0 && <p>量測不足{row.reasons.length > 0 && `：${reasons(row.reasons)}`}</p>}
      {row.values.map(m => <p key={m.id} className={m.met === false ? 'text-amber-800' : ''}>
        {label(m.metric)} {display(m.value, m.unit)}（目標 {m.comparator === 'gte' ? '≥' : '≤'} {display(m.threshold, m.unit)}）
      </p>)}
    </div>)}
    {recent && <p className="break-words border-t pt-2">最近 AI 操作：{recent.action === 'scale_nf' ?'調整網元副本' : actionLabels[recent.action ?? ''] ?? '其他操作'}
      {change ? ` · 副本 ${change.previousReplicas} → ${change.replicas}` : ' · 尚無套用讀回'}
      {recent.failedPhase && ' · 未完成'}{recent.rollbackPending && ' · 等待回復'}{recent.rollback === 'success' && ' · 已回復'}{recent.rollback === 'failed' && ' · 回復失敗'}{(recent.compensation === 'failure' || recent.compensation === 'unknown') && ' · 回復失敗或結果不明'}
      <br/>代價（NF 佔用指標，非金額）：{change && change.costBefore !== null && change.costAfter !== null ? `${change.costBefore.toFixed(3)} → ${change.costAfter.toFixed(3)}` : '未記錄'}</p>}
    {!recent && decisions.length > 0 && <p className="border-t pt-2">最近 AI 操作：尚無實際動作</p>}
  </section>}
  <details data-testid="agent-assurance" className="space-y-2 rounded border p-3" onToggle={event => setOpen(event.currentTarget.open)}>
    <summary className="font-bold">閉環保證{data && <span role="status" className="ml-2">{label(data.status)} · {manual ? '手動接管' : '自動閉環'}{data.needsRenegotiation && ' · 需要重新協商'}</span>}</summary>
    {loadFailed && <p role="alert" className="text-red-700">保證資料讀取失敗，顯示內容可能不是最新。</p>}
    {actionFailed && <p role="alert" className="text-red-700">模式切換結果未確認，請核對最新狀態後再操作。</p>}
    {data === null && <p>回合已停止，即時監測已結束。</p>}
    {data === undefined && !loadFailed && <p>讀取中。</p>}
    <p>手動接管會停止之後的自動決策並拒絕待核准項目，已在執行的原生操作仍可能完成，也可以手動重試。</p>
    <button type="button" disabled={busy || !data || loadFailed} onClick={() => void control(manual ? 'automatic' : 'manual')} className="min-h-9 rounded border px-3">{manual ? '恢復自動' : '手動接管'}</button>
    {manual && <button type="button" disabled={busy || loadFailed} onClick={() => void requestDecision()} className="ml-2 min-h-9 rounded border px-3">要求單次決策</button>}
    {decision && <p role="status">{decision}</p>}
    {data && <>
      {data.needsRenegotiation && <div role="alert" className="space-y-1 rounded border border-amber-600 p-2">
        <p>需求持續未達標，請重新協商。此操作只建立修訂草稿，不會變更執行中的需求。</p>
        <button type="button" disabled={!onRenegotiate || loadFailed} onClick={onRenegotiate} className="min-h-9 rounded bg-amber-700 px-4 font-semibold text-white">建立修訂草稿</button>
        {!onRenegotiate && <p>請先確認目前草稿及待完成的操作。</p>}
      </div>}
      <section aria-label="需求達標狀態">
        <h4 className="font-bold">需求達標狀態</h4>
        {data.demands.map(row => <details key={row.id} className="break-all">
          <summary>{name(row.id)} · {label(row.status)} · 連續違反 {row.breaches} 次 · 量測 {row.ageSeconds === null ? '無' : seconds(row.ageSeconds)}</summary>
          {row.reasons.length > 0 && <p>{reasons(row.reasons)}</p>}
          {row.values.map(m => <p key={m.id} className={m.met === false ? 'text-amber-800' : ''}>
            {label(m.metric)} {display(m.value, m.unit)} · 目標 {m.comparator === 'gte' ? '≥' : '≤'} {display(m.threshold, m.unit)}
          </p>)}
        </details>)}
      </section>
      <ResourceEvidence data={data} name={name} />
      <AgentEvidence data={data} name={name} />
    </>}
  </details>
  </div>
}

// Agent evidence can also identify a workload by its human-readable name.
export function assuranceName(data: Assurance | null | undefined) {
  return (id: string) => {
    const index = data?.demands.findIndex(row => row.id === id) ?? -1
    if (index >= 0) return `需求 ${index + 1}`
    return /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(id) ? '未命名需求' : id
  }
}

type EvidenceProps = { data: Assurance; name: (id: string) => string }

export function ResourceEvidence({ data, name }: EvidenceProps) {
  return <>
    <section aria-label="資源新鮮度">
      <h4 className="font-bold">資源新鮮度</h4>
      <p>{data.resources.map(row => `${row.kind} ${label(row.status)}`).join(' · ')}</p>
      {data.metrics.map(row => <p key={row.id} className="break-all">{name(row.id)} 指標 {label(row.status)} · {seconds(row.ageSeconds)}</p>)}
    </section>
    <section aria-label="節點配置">
      <h4 className="font-bold">節點配置 · {label(data.nodeStatus)}</h4>
      {data.nodes.length === 0 && <p>沒有節點資料。</p>}
      {data.nodes.map(node => <p key={node.name} className="break-all">
        {node.name} · {node.ready === null ? '狀態不明' : node.ready ? '已就緒' : '未就緒'} · 可配置 CPU {node.cpu ?? '不明'} · 記憶體 {node.memory ?? '不明'}
      </p>)}
      {data.nodesTruncated && <p>僅顯示部分節點。</p>}
    </section>
  </>
}

export function AgentEvidence({ data, name }: EvidenceProps) {
  return <>
    <section aria-label="代理審查">
      <h4 className="font-bold">代理審查</h4>
      {data.reviews.length === 0 && <p>沒有代理審查。</p>}
      {data.reviews.map(review => <details key={review.sender}>
        <summary>{label(review.sender)} · {label(review.assessment)}{review.reasons.length > 0 && ` · ${reasons(review.reasons)}`}</summary>
        <p>共 {review.total} 項證據，顯示 {review.items.length} 項</p>
        <ul className="max-h-48 overflow-auto">{review.items.map((item, index) => <li key={index} className="break-all">
          {item.id ? name(item.id) : '整體'} · {label(item.assessment)}{item.reasons.length > 0 && ` · ${reasons(item.reasons)}`}
        </li>)}</ul>
      </details>)}
    </section>
    <section aria-label="過往量測成效">
      <h4 className="font-bold">過往量測成效</h4>
      {data.memory.length === 0 && <p>尚無紀錄。</p>}
      {data.memory.map(row => <p key={row.action} className="break-all">
        {row.action} · 樣本 {row.samples} · 品質改善 {row.improved}{row.costReduced !== undefined && ` · 僅降成本 ${row.costReduced}`} · 品質退步 {row.regressed} · 達標 {row.met}
      </p>)}
    </section>
  </>
}
