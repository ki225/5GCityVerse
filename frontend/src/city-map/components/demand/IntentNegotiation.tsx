import { useEffect, useState } from 'react'
import { serviceName } from '../../../i18n/terms'
import { WorkspaceError, type DemandCatalog, type DemandDraft, type ServiceDemand } from '../../../services/intent/cityDemandWorkspace'
import { evaluateIntent, negotiateIntent, readNegotiations, settleIntent, type Alternative, type Assessment, type Offer } from '../../../services/intent/negotiation'
import { formatRate } from '../../domain/rateFormat'

interface Props { catalog: DemandCatalog; draft: DemandDraft; negotiableIds: string[]; onSettled: () => void }

const statusLabels = { feasible: '可行', infeasible: '不可行', unknown: '無法確認' }
const offerLabels = { pending: '待決定', accepted: '已接受', rejected: '已拒絕', superseded: '已被取代' }
const alternativeLabels: Record<string, string> = { fewest_changes: '最少變更', proportional_concession: '按比例讓步', basic_quality: '改採基本品質' }
const pathLabels = { maintain:'維持現況', adjust:'調整後可達', negotiate:'需協商', unknown:'待確認' }
const reasonLabels: Record<string, string> = {
  automatic_association:'服務啟動時依 UE 位置自動選站',
  no_coverage:'無可用基地台覆蓋', no_application_site:'沒有符合部署條件的站點', inventory_unknown:'尚未取得最新部署狀態',
  position_unknown:'缺少 UE 位置', latency_model_disabled:'距離模型未啟用', session_conflict:'同一 UE 需共用切片及 DNN',
  rtt_exceeded:'預估來回延遲過高', rate_exceeded:'預估接收速率不足', loss_exceeded:'預估探測丟包率過高',
  unknown_ue: '找不到 UE', service_not_entitled: 'UE 未獲授權使用服務', unknown_service: '找不到服務',
  unknown_traffic_profile: '找不到流量類型', continuity_requirement_unsupported: '不支援所選連線保持要求',
  service_mapping_missing: '缺少服務網路對應', quality_definition_missing: '缺少品質定義',
  traffic_rate_not_editable: '此流量速率不可修改', traffic_definition_missing: '缺少流量定義',
  traffic_rate_out_of_catalog_range: '速率超出目錄範圍', 'scenario.demand_exceeds_application_slots': '需求數超過可用名額',
  slot_limit_unknown: '名額上限未知', slots_not_commissioned: '名額尚未經部署確認',
  execution_pipeline_not_commissioned: '執行環境尚未部署', capacity_unknown: '容量未知',
  budget_exceeded: '超過指定的速率預算', empty_demands: '請先新增需求', capacity_exceeded: '超過容量上限', negotiable_headroom_insufficient: '可協商流量的調降空間不足',
}
const button = 'min-h-9 rounded border px-3 disabled:opacity-40'
const rateText = (bps: number | null) => bps === null ? '未知' : formatRate(bps)

function budget(input: string) {
  if (!input.trim()) return null
  const bps = Number(input) * 1e6, rounded = Math.round(bps)
  return Number.isSafeInteger(rounded) && rounded > 0 && rounded % 1000 === 0 && Math.abs(bps - rounded) < 1e-3 ? rounded : undefined
}

export function IntentNegotiation(props: Props) {
  return <Panel key={`${props.draft.scenarioRunId}:${props.draft.revision}`} {...props} />
}

function Panel({ catalog, draft, negotiableIds, onSettled }: Props) {
  const [selected, setSelected] = useState(negotiableIds)
  const [input, setInput] = useState('')
  const [evaluation, setEvaluation] = useState<{ key: string; result: Assessment }>()
  const [offers, setOffers] = useState<Offer[]>()
  const [reload, setReload] = useState(0)
  const [busy, setBusy] = useState(false)
  const [message, setMessage] = useState('')
  const [historyFailed, setHistoryFailed] = useState(false)

  useEffect(() => {
    const abort = new AbortController()
    setHistoryFailed(false)
    setOffers(undefined)
    readNegotiations(catalog, draft, abort.signal)
      .then(items => { if (!abort.signal.aborted) setOffers(items) })
      .catch(() => { if (!abort.signal.aborted) setHistoryFailed(true) })
    return () => abort.abort()
  }, [reload, draft.scenarioRunId, draft.revision])

  const rateOf = (row: ServiceDemand) => row.traffic.loadParameters.targetSendRateBps
    ?? catalog.catalog.services[row.serviceId]?.trafficProfiles[row.traffic.profileId]?.defaultBps
  const editable = (row: ServiceDemand) => catalog.catalog.services[row.serviceId]?.trafficProfiles[row.traffic.profileId]?.supportsTargetSendRate === true
  const label = (demandId: string) => {
    const i = draft.serviceDemands.findIndex(row => row.demandId === demandId)
    const row = draft.serviceDemands[i]
    return row ? `${row.ueId} · ${serviceName(row.serviceId, i)}` : demandId
  }

  const budgetBps = budget(input)
  const ids = draft.serviceDemands.filter(row => editable(row) && selected.includes(row.demandId)).map(row => row.demandId)
  const key = JSON.stringify([ids, budgetBps])
  const result = evaluation?.key === key ? evaluation.result : undefined
  const active = offers?.find(offer => offer.status === 'pending' && offer.revision === draft.revision)

  async function run(action: () => Promise<void>) {
    setBusy(true)
    setMessage('')
    try {
      await action()
    } catch (error) {
      const stale = error instanceof WorkspaceError && error.status === 409
      setMessage(stale ? '資料已變更，已重新讀取，請確認後再試。' : '操作失敗或結果未知，已重新讀取，請核對紀錄後再試。')
      setEvaluation(undefined)
      setReload(n => n + 1)
      onSettled()
    } finally {
      setBusy(false)
    }
  }

  const evaluate = () => run(async () => {
    setEvaluation({ key, result: await evaluateIntent(catalog, draft, { negotiableIds: ids, budgetBps: budgetBps! }) })
  })
  const propose = () => run(async () => {
    await negotiateIntent(catalog, draft, { negotiableIds: ids, budgetBps: budgetBps! })
    setReload(n => n + 1)
  })
  const settle = (offerId: string, choice: number | null) => run(async () => {
    await settleIntent(catalog, draft, offerId, choice)
    setReload(n => n + 1)
    onSettled()
  })

  const summary = (assessment: Assessment) => <div className="space-y-1">
    <p className="font-semibold">結果 · {statusLabels[assessment.status]}</p>
    <p>要求總速率 {rateText(assessment.requestedBps)}，需求 {assessment.demandCount} 項／名額 {assessment.slotLimit ?? '未知'}</p>
    {assessment.capacityBps!==null && <p>容量上限 {rateText(assessment.capacityBps)}</p>}
    {assessment.shortfallBps!==null && <p>速率缺口 {rateText(assessment.shortfallBps)}</p>}
    {Object.entries(assessment.paths??{}).map(([id,p])=><div className="rounded border p-2" key={id}>
      <strong>{label(id)} · {pathLabels[p.status]}</strong>
      {p.gnbId && <p>{p.gnbId} → {p.applicationSite}</p>}
      {p.minimumRttMs!==null && <p>現有路徑最低預估 RTT {p.minimumRttMs.toFixed(2)} ms</p>}
      {p.selectedRttMs!==null && p.selectedRttMs!==p.minimumRttMs && <p>所選路徑預估 RTT {p.selectedRttMs.toFixed(2)} ms</p>}
      {p.echoLossRatio!==null && <p>預估探測丟包率 {(p.echoLossRatio*100).toFixed(2)}%</p>}
      {p.reasons.map(code=><p key={code}>{reasonLabels[code]??code}</p>)}
    </div>)}
    {assessment.reasons.length > 0 && <ul className="list-disc pl-4">{assessment.reasons.map(code => <li key={code}>{reasonLabels[code] ?? code}</li>)}</ul>}
    <p className="text-amber-700">KPI 顯示目標門檻，實際達成情況須由執行後量測確認。</p>
  </div>

  const alternative = (option: Alternative, i: number, offerId?: string) => {
    const changes = option.serviceDemands.flatMap(row => {
      const before = draft.serviceDemands.find(item => item.demandId === row.demandId)
      if (!before) return []
      if (before.qualityLevel!==row.qualityLevel) return [{id:row.demandId, from:before.qualityLevel, to:row.qualityLevel}]
      return rateOf(before) !== rateOf(row) ? [{ id: row.demandId, from: formatRate(rateOf(before)), to: formatRate(rateOf(row)) }] : []
    })
    return <article key={i} className="space-y-1 rounded border p-2 break-all">
      <p className="font-semibold">方案 {i + 1} · {alternativeLabels[option.reason] ?? option.reason}</p>
      <p>總速率 {formatRate(option.totalBps)}，代價（調降） {formatRate(option.costBps)}，效用（平均保留速率） {(option.utility * 100).toFixed(1)}%</p>
      <ul className="list-disc pl-4">{changes.map(change => <li key={change.id}>
        {label(change.id)} · {change.from} → {change.to}
        <ul className="pl-3">{(option.targets[change.id] ?? []).map(t => <li key={t.targetId}>
          調整後 {t.direction} {t.metric}（{t.statistic}） {t.comparator === 'gte' ? '≥' : '≤'} {t.threshold} {t.unit}
        </li>)}</ul>
      </li>)}</ul>
      {offerId && <button type="button" disabled={busy} onClick={() => void settle(offerId, i)} className="min-h-9 rounded bg-emerald-700 px-4 font-semibold text-white disabled:opacity-40">接受方案 {i + 1}</button>}
    </article>
  }

  return <section data-testid="intent-negotiation" aria-label="需求協商" className="space-y-2 rounded border p-3 text-xs">
    <h4 className="font-bold">可行性評估與協商</h4>
    <fieldset disabled={busy} className="space-y-1">
      <legend>勾選可協商速率或品質的流量，未勾選者為硬性需求</legend>
      {draft.serviceDemands.map(row => <label key={row.demandId} className="flex items-center gap-2 break-all">
        <input type="checkbox" disabled={!editable(row)} checked={ids.includes(row.demandId)}
          onChange={event => setSelected(event.target.checked ? [...selected, row.demandId] : selected.filter(id => id !== row.demandId))} />
        <span>{label(row.demandId)}（{formatRate(rateOf(row))}） · {!editable(row) ? '硬性（不可調整）' : ids.includes(row.demandId) ? '可協商' : '硬性'}</span>
      </label>)}
      <label className="block space-y-1">
        <span>總速率上限 (Mbps，選填，以 0.001 為單位)</span>
        <input type="number" min="0.001" step="0.001" className="w-full rounded border p-2" value={input} onChange={event => setInput(event.target.value)} />
      </label>
      <p>雙向流量分別計入上下行速率。協商方案須經您接受才會變更需求。</p>
    </fieldset>
    {budgetBps === undefined && <p role="alert" className="text-red-700">上限須為正數，且為 0.001 Mbps 的整數倍。</p>}
    <div className="flex flex-wrap gap-2">
      <button type="button" disabled={busy || budgetBps === undefined} onClick={() => void evaluate()} className={button}>{busy ? '處理中…' : '預先評估'}</button>
      <button type="button" disabled={busy || !result?.alternatives.length} onClick={() => void propose()} className={button}>{active ? '以新條件提出反方案' : '正式提出方案'}</button>
    </div>
    {message && <p role="alert" className="text-red-700">{message}</p>}
    {evaluation && !result && <p role="status" className="text-amber-700">條件已變更，請重新評估。</p>}
    {result && <div className="space-y-2">
      {summary(result)}
      {result.alternatives.length === 0 && <p>沒有可提出的替代方案。</p>}
      {result.alternatives.map((option, i) => alternative(option, i))}
    </div>}
    {historyFailed && <p role="alert" className="text-red-700">無法讀取協商紀錄。</p>}
    {!offers && !historyFailed && <p role="status">讀取協商紀錄中…</p>}
    <button type="button" disabled={busy} onClick={() => { setMessage(''); setReload(n => n + 1); onSettled() }} className={button}>重新整理</button>
    {active && <div className="space-y-2 rounded border-2 p-2">
      <p className="font-bold">目前方案（接受前不會變更需求）</p>
      <p>總速率上限 · {active.terms.budgetBps === null ? '未設定' : formatRate(active.terms.budgetBps)}，可協商 · {active.terms.negotiableIds.map(label).join('、') || '無'}</p>
      {summary(active.terms)}
      {active.terms.alternatives.map((option, i) => alternative(option, i, active.offerId))}
      <button type="button" disabled={busy} onClick={() => void settle(active.offerId, null)} className={button}>拒絕方案</button>
    </div>}
    {offers && offers.length > 0 && <details>
      <summary>協商紀錄（{offers.length}）</summary>
      <ul className="list-disc pl-4">{offers.map(offer => <li key={offer.offerId}>
        {new Date(offer.createdAt).toLocaleString('zh-TW')} · 版本 {offer.revision} · {offerLabels[offer.status]}
        {offer.choice !== null && ` · 方案 ${offer.choice + 1}`} · 上限 {offer.terms.budgetBps === null ? '未設定' : formatRate(offer.terms.budgetBps)}
      </li>)}</ul>
    </details>}
  </section>
}
