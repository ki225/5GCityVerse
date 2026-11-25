import { useEffect, useRef, useState, type FormEvent } from 'react'
import { readCityAllocation, readCityAllocationContext } from '../services/allocations'
import { interruptionLabel, resourceState, runtimeLabels, type AllocationContext, type AllocationSummary } from '../services/allocationPresentation'

const demandLabels: Record<string, string> = {
  accepted: '需求受理', planning_infrastructure: 'AI 規劃', preparing_infrastructure: '資源準備',
  admitting_sessions: 'UE 接入／重建', measuring: '流量驗證', operating: '持續服務',
  draining_demand: '停止本輪需求中', released: '本輪需求已釋放',
  blocked: '受阻', recovery_required: '待恢復',
}
const sessionStatusLabels: Record<string, string> = {
  pending: '待接入', admitting: '接入中', serving: '持續服務中', retiring: '退役中',
  retired: '已退役', recovery_required: '接入結果待恢復',
}
const sessionPhaseLabels: Record<string, string> = {
  waiting_infrastructure: '等待設施', admission_reserved: '接入資格已保留',
  admission_installed: '接入資格已安裝', ran_connecting: 'RAN 連線中',
  registered: '已註冊', pdu_established: 'PDU 已建立', binding_verified: '綁定已核對',
  receiver_verified: '接收端已核對', verify_destination: '核對重建目的地',
  stop_owned_flows: '停止原有流量', close_old_admission: '關閉舊接入資格',
  retire_owned_session_and_context: '退役原有會話', confirm_absence: '確認原有會話消失', retired: '已退役',
}
const verdictLabels: Record<string, string> = {unknown: '待確認', passed: '通過', failed: '失敗'}

/** Read-only until the backend commissions continuous native actions. */
export function CityAllocationStatusPanel() {
  const [draft, setDraft] = useState('')
  const [allocation, setAllocation] = useState<AllocationSummary | null>(null)
  const [context, setContext] = useState<AllocationContext | null>(null)
  const [loading, setLoading] = useState(false)
  const [error, setError] = useState('')
  const [contextError, setContextError] = useState('')
  const pending = useRef<AbortController | null>(null)
  useEffect(() => () => pending.current?.abort(), [])

  async function inspect(event: FormEvent) {
    event.preventDefault()
    const id = draft.trim()
    if (!id || id.length > 128) { setError('請輸入有效的城市配置 ID。'); return }
    pending.current?.abort()
    const controller = new AbortController()
    pending.current = controller
    setLoading(true); setError(''); setContextError(''); setAllocation(null); setContext(null)
    const [summary, census] = await Promise.allSettled([
      readCityAllocation(id, controller.signal), readCityAllocationContext(id, controller.signal),
    ])
    if (controller.signal.aborted) return
    if (summary.status === 'fulfilled') setAllocation(summary.value)
    else setError(summary.reason instanceof Error && summary.reason.message === 'allocation_not_configured'
      ? '城市持續配置尚未啟用，無法讀取配置。' : '城市配置讀取失敗；請核對 ID 與後端狀態。')
    if (census.status === 'fulfilled' && summary.status === 'fulfilled'
        && census.value.revision !== summary.value.revision) {
      setContextError('配置在讀取期間已有變更；請重新讀取以取得同一 revision 的狀態。')
    } else if (census.status === 'fulfilled') setContext(census.value)
    else setContextError(census.reason instanceof Error && census.reason.message === 'allocation_not_configured'
      ? '原生資源 census 尚未配置；目前無法確認部署或可服務狀態。'
      : '資源 census 讀取失敗；資源狀態待確認。')
    setLoading(false)
  }

  return <details className="rounded-xl border border-slate-200 bg-white p-3 text-sm" data-testid="city-allocation-status">
    <summary className="cursor-pointer font-semibold">城市持續配置狀態</summary>
    <p className="mt-2 text-xs text-slate-600">輸入既有配置 ID 查看公開狀態。此頁的舊版情境操作仍依原流程執行。</p>
    <form onSubmit={event => void inspect(event)} className="mt-2 flex flex-wrap gap-2">
      <label className="min-w-48 flex-1 text-xs">配置 ID
        <input value={draft} maxLength={128} onChange={event => setDraft(event.target.value)} className="mt-1 min-h-10 w-full rounded border px-2" autoComplete="off"/>
      </label>
      <button type="submit" disabled={loading} className="self-end rounded border px-3 py-2 disabled:opacity-50">{loading ? '讀取中…' : '讀取狀態'}</button>
    </form>
    {error && <p role="status" className="mt-2 text-amber-900">{error}</p>}
    {allocation && <section className="mt-3 space-y-1" aria-label="城市配置摘要">
      <p><strong>{allocation.allocationId}</strong> · revision {allocation.revision} · {allocation.status === 'active' ? '持續配置中' : allocation.status === 'releasing' ? '配置釋放中' : '配置已釋放'}</p>
      {allocation.recoveryRequired && <p role="status" className="text-amber-900">有待恢復的原生操作。</p>}
      <p className="text-xs text-slate-600">{allocation.activeDemandId ? `目前需求：${allocation.activeDemandId}` : '目前沒有 active demand；城市配置狀態仍須另行核對。'}</p>
    </section>}
    {contextError && <p role="status" className="mt-2 text-amber-900">{contextError}</p>}
    {context && <section className="mt-3 space-y-2" aria-label="城市配置觀測">
      <p className="text-xs">{context.complete ? '公開 census 已完成' : '公開 census 不完整；缺口不可視為資源不存在'} · 觀測於 {new Date(context.capturedAt).toLocaleString('zh-TW')}</p>
      <p>{context.demand ? `本輪 ${context.demand.roundId}：${demandLabels[context.demand.status] ?? '待確認'}（${context.demand.executionOutcome === 'succeeded' ? '執行結果已回報；SLA 需另核對' : '尚無服務達標結論'}）` : '尚無本輪需求；不推定原生資源已停用。'}</p>
      {context.declarations.length > 0 && <ul aria-label="已宣告設施" className="list-disc pl-5 text-xs">{context.declarations.map(item => <li key={item.id}>{item.id}：{runtimeLabels.planned}</li>)}</ul>}
      {context.resources.length > 0 ? <ul aria-label="資源原生狀態" className="space-y-1 text-xs">{context.resources.map(item => <li key={item.resourceId}>
        <strong>{item.kind} · {item.resourceId}</strong>：{runtimeLabels[resourceState(item, context.complete)]} · 階段 {item.phase}{item.reasonCode ? ` · ${item.reasonCode}` : ''}
      </li>)}</ul> : <p className="text-xs text-slate-600">尚無可顯示的 runtime instance；不代表已確認 inactive。</p>}
      {context.sessions.length > 0 ? <ul aria-label="會話接入與重建狀態" className="space-y-2 text-xs">{context.sessions.map(session => <li key={session.bindingId} className="rounded border border-slate-200 p-2">
        <strong>裝置 {session.deviceId} · 綁定 {session.bindingId}</strong>：{sessionStatusLabels[session.status]} · {sessionPhaseLabels[session.phase]}
        <div>{interruptionLabel(session, context.demand?.continuityPolicy.maximumInterruptionSeconds ?? null)}</div>
        <div>預期路徑：{session.expectedPath.gnbId} → {session.expectedPath.upfId} → {session.expectedPath.endpointId}</div>
        <div>觀測路徑：{session.actualPath.gnbId ?? '待確認'} → {session.actualPath.upfId ?? '待確認'} → {session.actualPath.endpointId ?? '待確認'}</div>
        <div>核對：註冊 {verdictLabels[session.verdicts.registration]} · PDU {verdictLabels[session.verdicts.pdu]} · 路由 {verdictLabels[session.verdicts.routing]} · 接收端 {verdictLabels[session.verdicts.receiver]}</div>
        {session.reasonCode && <div>原因：{session.reasonCode}</div>}
      </li>)}</ul> : <p className="text-xs text-slate-600">尚無公開會話綁定；接入與重建狀態待確認。</p>}
      {context.evidenceGaps.length > 0 && <p className="text-xs text-amber-900">證據缺口：{context.evidenceGaps.map(item => `${item.resourceId}（${item.reasonCode}）`).join('、')}</p>}
      <p className="text-xs text-slate-600">操作能力：{context.capabilities.length ? context.capabilities.map(item => `${item.action}：${item.status === 'configured' ? '已配置' : item.status === 'unavailable' ? '暫不可用' : '未配置'}`).join('、') : '尚無已配置操作'}。202 回條僅代表後端受理，不代表部署、路徑或 SLA 成功。</p>
    </section>}
  </details>
}
