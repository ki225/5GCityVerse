import { useEffect, useRef, useState } from 'react'
import type { Locale } from '../../../i18n'
import { acceptUeStatus, MAX_ONPREM_UES, parseUeCounts, requestUeStatus, subscribeUeStatus, UE_SLICES, type OnpremUeStatus, type UeSlice } from '../../services/onpremUe'
import { useOnpremScenario } from './ScenarioContext'
import type { ScenarioSnapshot } from '../../services/onpremScenarios'

const LABELS = { embb: 'eMBB', urllc: 'URLLC', mmtc: 'mMTC', v2x: 'V2X' }
const EMPTY_DRAFT = { embb: '0', urllc: '0', mmtc: '0', v2x: '0' }

export function fleetStatusFresh(status: OnpremUeStatus | null, now = Date.now()): boolean {
  if (!status?.observedAt || ['not_configured', 'verification_unavailable'].includes(status.status)) return false
  const age = now - Date.parse(status.observedAt)
  return Number.isFinite(age) && age >= -1000 && age <= 15_000
}

export function roundAssignmentEvidence(status: OnpremUeStatus | null, round: ScenarioSnapshot | null, roundFresh: boolean, now = Date.now()) {
  const inactiveStages = ['idle', 'results_ready', 'cleaning', 'completed', 'failed', 'blocked', 'verification_unavailable']
  if (!fleetStatusFresh(status, now) || !roundFresh || !round?.roundId || round.generation === null
    || inactiveStages.includes(round.stage) || status?.generation !== round.generation || !status.perUe) return { assigned: null, remaining: null }
  const validIdentity = (identity: { supi: string; podUid: string; sessionId: string }) =>
    [identity.supi, identity.podUid, identity.sessionId].every((value) => typeof value === 'string' && value.length > 0)
  if (!status.perUe.every(validIdentity) || !round.perUe.every(validIdentity)) return { assigned: null, remaining: null }
  const fleetKeys = new Set(status.perUe.map((identity) => `${identity.supi}\u0000${identity.podUid}\u0000${identity.sessionId}`))
  const leasedKeys = round.perUe.map((identity) => `${identity.supi}\u0000${identity.podUid}\u0000${identity.sessionId}`)
  if (fleetKeys.size !== status.perUe.length || new Set(leasedKeys).size !== leasedKeys.length
    || leasedKeys.some((key) => !fleetKeys.has(key))) return { assigned: null, remaining: null }
  return { assigned: round.perUe.length, remaining: null }
}

export function OnpremRuntime({ locale, setLocale, onOpenLearning }: { locale: Locale; setLocale: (locale: Locale) => void; onOpenLearning?: () => void }) {
  const zh = locale === 'zh-TW'
  return <main className="min-h-screen bg-slate-50 p-4 text-slate-900 sm:p-8"><div className="mx-auto max-w-6xl space-y-6">
    <header className="flex flex-wrap items-center justify-between gap-4"><div><p className="text-sm font-bold text-blue-700">5GCityVerse · On-prem</p><h1 className="text-2xl font-bold">{zh ? '常駐 UE 與 PDU Session' : 'Persistent UEs & PDU sessions'}</h1></div><div className="flex gap-2">{onOpenLearning && <button type="button" onClick={onOpenLearning} className="rounded-lg border border-blue-300 bg-white px-4 py-2">{zh ? '認識 5GC NF' : 'Learn 5GC NFs'}</button>}<button type="button" onClick={() => setLocale(zh ? 'en' : 'zh-TW')} className="rounded-lg border border-slate-300 bg-white px-4 py-2">{zh ? 'English' : '繁體中文'}</button></div></header>
    <PersistentFleetPanel locale={locale} />
  </div></main>
}

export function PersistentFleetPanel({ locale }: { locale: Locale }) {
  const zh = locale === 'zh-TW'
  const round = useOnpremScenario()
  const [draft, setDraft] = useState<Record<UeSlice, string>>(EMPTY_DRAFT)
  const [status, setStatus] = useState<OnpremUeStatus | null>(null)
  const [error, setError] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const requestVersion = useRef(0)
  const edited = useRef(false)
  const initialized = useRef(false)
  const counts = parseUeCounts(draft)
  const total = counts ? Object.values(counts).reduce((sum, count) => sum + count, 0) : null
  const fresh = !error && fleetStatusFresh(status)
  const assignment = roundAssignmentEvidence(status, round?.snapshot ?? null, round?.fresh === true)

  useEffect(() => subscribeUeStatus((incoming) => setStatus((current) => acceptUeStatus(current, incoming))), [])
  useEffect(() => {
    let stopped = false
    let timer: ReturnType<typeof setTimeout>
    let active: AbortController | null = null
    async function poll() {
      const version = requestVersion.current
      active = new AbortController()
      try {
        const incoming = await requestUeStatus(undefined, active.signal)
        if (!stopped && version === requestVersion.current) {
          setStatus((current) => acceptUeStatus(current, incoming)); setError('')
          if (!initialized.current) {
            initialized.current = true
            if (!edited.current) setDraft(Object.fromEntries(UE_SLICES.map((slice) => [slice, String(incoming.slices[slice].requested)])) as Record<UeSlice, string>)
          }
        }
      } catch (cause) { if (!stopped && version === requestVersion.current) setError(String(cause)) }
      finally { if (!stopped) timer = setTimeout(poll, 3000) }
    }
    void poll()
    return () => { stopped = true; active?.abort(); clearTimeout(timer) }
  }, [])

  async function submit() {
    if (!counts || submitting) return
    requestVersion.current += 1; setSubmitting(true); setError('')
    try {
      const incoming = await requestUeStatus(counts)
      setStatus((current) => acceptUeStatus(current, incoming))
    }
    catch (cause) { setError(String(cause)) }
    finally { requestVersion.current += 1; setSubmitting(false) }
  }

  return <section className="space-y-4" data-testid="persistent-fleet-panel" aria-label={zh ? '常駐 UE 與 PDU 狀態' : 'Persistent UE and PDU status'}>
    <div className="rounded-xl border border-blue-200 bg-blue-50 p-4"><div className="flex flex-wrap items-start justify-between gap-3"><div><h2 className="text-lg font-black text-blue-950">{zh ? '常駐上線 UE / PDU' : 'Persistent online UEs / PDUs'}</h2><p className="mt-1 text-xs text-blue-900">{zh ? '此清單獨立於每輪情境流量；停止或完成情境不代表 UE 下線。' : 'This fleet is independent of per-round scenario traffic. Stopping or completing a round does not take UEs offline.'}</p></div><span data-testid="fleet-freshness" className={`rounded-full px-2.5 py-1 text-[10px] font-black ${fresh ? 'bg-emerald-100 text-emerald-800' : 'bg-amber-100 text-amber-900'}`}>{fresh ? (zh ? '新鮮核心網證據' : 'FRESH CORE EVIDENCE') : (status ? (zh ? '過期／未知狀態' : 'STALE / UNKNOWN') : (zh ? '等待核心網證據' : 'AWAITING EVIDENCE'))}</span></div></div>
    <dl className="grid grid-cols-2 gap-2 text-sm"><div className="rounded-lg border border-slate-200 bg-white p-3"><dt className="text-xs text-slate-600">{zh ? '本輪已指派（實際 binding）' : 'Round assigned (actual bindings)'}</dt><dd data-testid="fleet-round-assigned" className="font-mono font-bold">{assignment.assigned ?? '—'}</dd></div><div className="rounded-lg border border-slate-200 bg-white p-3"><dt className="text-xs text-slate-600">{zh ? '剩餘可用（待 identity join）' : 'Remaining available (awaiting identity join)'}</dt><dd data-testid="fleet-round-remaining" className="font-mono font-bold">{assignment.remaining ?? '—'}</dd></div></dl>
    <form className="rounded-xl border border-slate-200 bg-white p-4" onSubmit={(event) => { event.preventDefault(); void submit() }}>
      <h3 className="font-bold">{zh ? '期望常駐 UE（依切片）' : 'Desired persistent UEs by slice'}</h3><p id="ue-count-help" className="mt-1 text-xs text-slate-600">{zh ? '四個非負整數，總數上限 500。這是期望設定，不是已註冊或流量證據。' : 'Four non-negative integers, up to 500 total. Desired values are not registration or traffic evidence.'}</p>
      <div className="my-3 grid grid-cols-2 gap-3 sm:grid-cols-4">{UE_SLICES.map((slice) => <label key={slice} className="text-sm font-semibold" htmlFor={`ue-${slice}`}>{LABELS[slice]}<input id={`ue-${slice}`} type="number" inputMode="numeric" min="0" max={MAX_ONPREM_UES} step="1" required value={draft[slice]} aria-describedby="ue-count-help ue-total" aria-invalid={!counts} onChange={(event) => { edited.current = true; setDraft((current) => ({ ...current, [slice]: event.target.value })) }} className="mt-1 block w-full rounded-lg border border-slate-300 p-2 font-mono" /></label>)}</div>
      <div className="flex flex-wrap items-center justify-between gap-3"><p id="ue-total" className={counts ? 'text-sm text-slate-600' : 'text-sm font-semibold text-red-700'}>{counts ? `${zh ? '期望總數' : 'Desired total'}: ${total} / ${MAX_ONPREM_UES}` : (zh ? '每欄需為 0–500 的整數，且總數不得超過 500。' : 'Each value must be an integer from 0 to 500; total cannot exceed 500.')}</p><button type="submit" disabled={!counts || submitting} className="rounded-lg bg-blue-700 px-4 py-2 text-sm font-bold text-white disabled:opacity-50">{submitting ? (zh ? '送出中…' : 'Submitting…') : (zh ? '套用常駐 UE 設定' : 'Apply persistent UE settings')}</button></div>
    </form>
    {error && <p role="alert" className="rounded-lg border border-amber-300 bg-amber-50 p-3 text-sm text-amber-900">{zh ? '最新證據無法取得；下方僅為最後一次觀測。' : 'Latest evidence is unavailable; values below are the last observation.'}</p>}
    <UeEvidence status={status} zh={zh} stale={!fresh} />
  </section>
}

export function UeEvidence({ status, zh, stale = false }: { status: OnpremUeStatus | null; zh: boolean; stale?: boolean }) {
  const unavailable = stale || !status || !status.observedAt || ['not_configured', 'verification_unavailable'].includes(status.status)
  const columns = ['requested', 'allocated', 'registered', 'pduEstablished', 'trafficVerified', 'failed'] as const
  const headers = zh ? ['期望', '已配置', '已註冊', 'PDU 已建立', '流量已驗證', '失敗'] : ['Desired', 'Allocated', 'Registered', 'PDU established', 'Traffic verified', 'Failed']
  return <section className="overflow-hidden rounded-xl border border-slate-200 bg-white p-4" aria-label={zh ? '核心網 fleet 證據' : 'Core-network fleet evidence'}><div className="flex flex-wrap items-center justify-between gap-2"><h3 className="font-bold">{zh ? '上線狀態（非本輪流量人數）' : 'Online status (not round participants)'}</h3><p role="status" className="text-xs">Generation {status?.generation ?? '—'} · {unavailable ? 'verification_unavailable' : status?.status}</p></div>
    {unavailable && <p className="my-2 text-xs text-amber-800">{zh ? '缺少新鮮的核心網觀測；已註冊與 PDU 欄位顯示為未知。' : 'Fresh core-network observation is unavailable; registration and PDU values are unknown.'}</p>}
    <div className="mt-2 overflow-x-auto"><table className="w-full text-right text-xs"><thead><tr><th scope="col" className="p-2 text-left">Slice</th>{headers.map((header) => <th key={header} scope="col" className="p-2">{header}</th>)}</tr></thead><tbody>{[...UE_SLICES, 'total' as const].map((slice) => { const counters = slice === 'total' ? status : status?.slices[slice]; return <tr key={slice} className="border-t border-slate-200"><th scope="row" className="p-2 text-left">{slice === 'total' ? (zh ? '總計' : 'Total') : LABELS[slice]}{slice !== 'total' && <small className="block font-normal text-slate-500">{counters?.status ?? 'unknown'}</small>}</th>{columns.map((column) => <td key={column} className="p-2 font-mono">{!counters || (unavailable && !['requested', 'allocated'].includes(column)) ? '—' : counters[column]}</td>)}</tr> })}</tbody></table></div>
    <p className="mt-3 text-xs text-slate-600">{zh ? '觀測時間' : 'Observed at'}: {status?.observedAt ?? '—'}{stale && status ? (zh ? '（過期或無法確認）' : ' (stale or unconfirmed)') : ''}</p><p className="mt-1 break-words text-xs text-slate-600">{zh ? '證據來源' : 'Evidence sources'}: {status?.evidenceSources.join(', ') || '—'}</p>{status?.errors.map((message, index) => <p role="alert" key={index} className="mt-2 text-sm text-red-700">{message}</p>)}
  </section>
}
