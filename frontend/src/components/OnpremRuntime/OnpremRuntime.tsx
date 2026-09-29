import { useEffect, useRef, useState } from 'react'
import type { Locale } from '../../i18n'
import { acceptUeStatus, parseUeCounts, requestUeStatus, subscribeUeStatus, UE_SLICES, type OnpremUeStatus, type UeSlice } from '../../services/onpremUe'

const LABELS = { embb: 'eMBB', urllc: 'URLLC', mmtc: 'mMTC', v2x: 'V2X' }
const EMPTY_DRAFT = { embb: '0', urllc: '0', mmtc: '0', v2x: '0' }

export function OnpremRuntime({ locale, setLocale, onOpenLearning }: { locale: Locale; setLocale: (locale: Locale) => void; onOpenLearning?: () => void }) {
  const zh = locale === 'zh-TW'
  const [draft, setDraft] = useState<Record<UeSlice, string>>(EMPTY_DRAFT)
  const [status, setStatus] = useState<OnpremUeStatus | null>(null)
  const [error, setError] = useState('')
  const [submitting, setSubmitting] = useState(false)
  const requestVersion = useRef(0)
  const edited = useRef(false)
  const initialized = useRef(false)
  const counts = parseUeCounts(draft)
  const total = counts ? Object.values(counts).reduce((sum, count) => sum + count, 0) : null

  useEffect(() => subscribeUeStatus((incoming) => {
    setStatus((current) => acceptUeStatus(current, incoming))
  }), [])

  useEffect(() => {
    let stopped = false
    let timer: ReturnType<typeof setTimeout>
    const abort = new AbortController()
    async function poll() {
      const version = requestVersion.current
      try {
        const incoming = await requestUeStatus(undefined, abort.signal)
        if (!stopped && version === requestVersion.current) {
          setStatus((current) => acceptUeStatus(current, incoming))
          setError('')
          if (!initialized.current) {
            initialized.current = true
            if (!edited.current) setDraft(Object.fromEntries(UE_SLICES.map((slice) => [slice, String(incoming.slices[slice].requested)])) as Record<UeSlice, string>)
          }
        }
      } catch (cause) {
        if (!stopped && version === requestVersion.current) setError(String(cause))
      } finally {
        if (!stopped) timer = setTimeout(poll, 3000)
      }
    }
    void poll()
    return () => { stopped = true; abort.abort(); clearTimeout(timer) }
  }, [])

  async function submit() {
    if (!counts || submitting) return
    requestVersion.current += 1
    setSubmitting(true)
    setError('')
    try {
      const incoming = await requestUeStatus(counts)
      setStatus((current) => acceptUeStatus(current, incoming))
    } catch (cause) {
      setError(String(cause))
    } finally {
      requestVersion.current += 1
      setSubmitting(false)
    }
  }

  return <main className="min-h-screen bg-slate-50 p-4 text-slate-900 sm:p-8">
    <div className="mx-auto max-w-6xl space-y-6">
      <header className="flex flex-wrap items-center justify-between gap-4">
        <div><p className="text-sm font-bold text-blue-700">5GCityVerse · On-prem</p><h1 className="text-2xl font-bold">{zh ? '真實 UE 與 PDU Session' : 'UE registration & PDU sessions'}</h1><p className="mt-1 text-sm text-slate-600">kubeadm · free5GC · UERANSIM</p></div>
        <div className="flex gap-2">{onOpenLearning && <button type="button" onClick={onOpenLearning} className="rounded-lg border border-blue-300 bg-white px-4 py-2">{zh ? '認識 5GC NF' : 'Learn 5GC NFs'}</button>}<button type="button" onClick={() => setLocale(zh ? 'en' : 'zh-TW')} className="rounded-lg border border-slate-300 bg-white px-4 py-2">{zh ? 'English' : '繁體中文'}</button></div>
      </header>
      <form className="rounded-xl border border-slate-200 bg-white p-5 shadow-sm" onSubmit={(event) => { event.preventDefault(); void submit() }}>
        <h2 className="text-lg font-bold">{zh ? '各切片目標 UE 數量' : 'Desired UEs per slice'}</h2>
        <p id="ue-count-help" className="mt-1 text-sm text-slate-600">{zh ? '四個非負整數，總數上限 50。全部設為 0 會釋放所有 UE；gNB 保持運作。' : 'Four non-negative integers, up to 50 in total. All zeros release every UE and retain the gNBs.'}</p>
        <p className="mt-2 text-sm text-slate-600">{zh ? 'UERANSIM 提供軟體 UE；每個 UE 有唯一 SUPI 與獨立 PDU Session，並透過自己的 TUN 驗證實際封包。每個 shard 共用認證參數，不代表實體 USIM。' : 'UERANSIM provides software UEs with unique SUPIs and individual PDU sessions. Traffic is verified through each UE TUN. UEs in a shard share authentication parameters; they are not physical USIMs.'}</p>
        <div className="my-4 grid grid-cols-2 gap-4 sm:grid-cols-4">
          {UE_SLICES.map((slice) => <label key={slice} className="font-semibold" htmlFor={`ue-${slice}`}>{LABELS[slice]}<input id={`ue-${slice}`} type="number" inputMode="numeric" min="0" max="50" step="1" required value={draft[slice]} aria-describedby="ue-count-help ue-total" aria-invalid={!counts} onChange={(event) => { edited.current = true; setDraft((current) => ({ ...current, [slice]: event.target.value })) }} className="mt-2 block w-full rounded-lg border border-slate-300 p-3 font-mono" /></label>)}
        </div>
        <p id="ue-total" className={counts ? 'text-sm text-slate-600' : 'text-sm font-semibold text-red-700'}>{counts ? `${zh ? '目標總數' : 'Desired total'}: ${total} / 50` : (zh ? '每項須為 0～50 的整數，總和不得超過 50。' : 'Each value must be an integer from 0 to 50; the total cannot exceed 50.')}</p>
        <button type="submit" disabled={!counts || submitting} className="mt-4 rounded-lg bg-blue-700 px-5 py-3 font-bold text-white disabled:opacity-50">{submitting ? (zh ? '提交中…' : 'Submitting…') : (zh ? '套用 UE 數量' : 'Apply UE counts')}</button>
      </form>
      {error && <p role="alert" className="rounded-lg border border-amber-300 bg-amber-50 p-4 text-amber-900">{zh ? '無法取得最新證據，以下僅為最後一次觀測。' : 'Latest evidence is unavailable. Any values below are the last observation.'} {error}</p>}
      <UeEvidence status={status} zh={zh} stale={Boolean(error)} />
    </div>
  </main>
}

export function UeEvidence({ status, zh, stale = false }: { status: OnpremUeStatus | null; zh: boolean; stale?: boolean }) {
  const unavailable = !status || !status.observedAt || status.status === 'not_configured' || status.status === 'verification_unavailable'
  const columns = ['requested', 'allocated', 'registered', 'pduEstablished', 'trafficVerified', 'failed'] as const
  const headers = zh ? ['要求', '分配', '已註冊', 'PDU 已建立', '流量已驗證', '失敗'] : ['Requested', 'Allocated', 'Registered', 'PDU established', 'Traffic verified', 'Failed']
  return <section className="overflow-hidden rounded-xl border border-slate-200 bg-white p-5 shadow-sm" aria-label={zh ? '核心網觀測證據' : 'Core network evidence'}>
    <h2 className="text-lg font-bold">{zh ? '核心網觀測證據' : 'Core network evidence'}</h2>
    <p role="status" className="my-2 text-sm">Generation {status?.generation ?? '—'} · {stale ? 'verification_unavailable' : status?.status ?? 'verification_unavailable'}</p>
    {unavailable && <p className="mb-3 text-sm text-amber-800">{zh ? '尚無完整可驗證證據；缺少的觀測以 — 表示。' : 'Complete verification evidence is unavailable; missing observations are shown as —.'}</p>}
    <div className="overflow-x-auto"><table className="w-full text-right text-sm"><thead><tr><th scope="col" className="p-2 text-left">Slice</th>{headers.map((header) => <th key={header} scope="col" className="p-2">{header}</th>)}</tr></thead><tbody>
      {[...UE_SLICES, 'total' as const].map((slice) => {
        const counters = slice === 'total' ? status : status?.slices[slice]
        return <tr key={slice} className="border-t border-slate-200"><th scope="row" className="p-2 text-left">{slice === 'total' ? (zh ? '總計' : 'Total') : LABELS[slice]}{slice !== 'total' && <small className="block font-normal text-slate-500">{counters?.status ?? 'unknown'}</small>}</th>{columns.map((column) => <td key={column} className="p-2 font-mono">{!counters || (unavailable && column !== 'requested' && column !== 'allocated') ? '—' : counters[column]}</td>)}</tr>
      })}
    </tbody></table></div>
    <p className="mt-4 text-xs text-slate-600">{zh ? '觀測時間' : 'Observed at'}: {status?.observedAt ?? '—'}{stale ? (zh ? '（資料可能已過期）' : ' (possibly stale)') : ''}</p>
    <p className="mt-1 break-words text-xs text-slate-600">{zh ? '證據來源' : 'Evidence sources'}: {status?.evidenceSources.join(', ') || '—'}</p>
    {status?.errors.map((message, index) => <p role="alert" key={index} className="mt-2 text-sm text-red-700">{message}</p>)}
  </section>
}
