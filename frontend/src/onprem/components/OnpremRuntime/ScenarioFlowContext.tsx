import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from 'react'
import { useOnpremScenario } from './ScenarioContext'
import { getScenarioRound, type ScenarioRequest } from '../../services/onpremScenarios'
import { watchConnectionProgress, type ConnectionPollState } from '../../services/progress/ueConnectionProgress'
import { useScenarioStopLog } from './useScenarioStopLog'
import { scenarioAiAdmission } from '../../services/scenarioAiAdmission'
import { parseOperationProgress } from '../../services/progress/progressState'
import { cancelledSubmissionMatches, cancelledSubmissionSettled, mayCancelQueuedSubmission, mayStopCurrentRound } from '../../services/scenarioStop'
import { getScenarioReadiness, getScenarioSubmission, parseScenarioSubmission, cancelScenarioSubmission, stopCityScenario, provedScenarioReady, scenarioFlowProgress, type ScenarioBinding, type ScenarioReference, type ScenarioReadiness, type ScenarioSubmission } from '../../services/scenarioFlow'
const JOURNAL = 'cityverse:scenario-flow:pending:v1', ACTIVE = 'cityverse:scenario-flow:active:v1'
type Frozen = { request: ScenarioRequest; submission?: ScenarioSubmission; startedAt?: number; stoppedAt?: number; cancelReceiptAt?: number }
function useFlow() {
 const adapter = useOnpremScenario()!
 const [request, setRequest] = useState<ScenarioRequest | null>(null), [reference, setBinding] = useState<ScenarioReference | null>(null)
 const binding = reference?.generation != null ? reference as ScenarioBinding : null
 const [pending, setPending] = useState(false), [uncertain, setUncertain] = useState(false), [error, setError] = useState('')
 const [readiness, setReadiness] = useState<ScenarioReadiness | null>(null), [observedAt, setObservedAt] = useState(0)
 const [queued, setQueued] = useState<ScenarioSubmission | null>(null), [stopping, setStopping] = useState(false)
 const [startedAt, setStartedAt] = useState(0)
 const [submissionStoppedAt, setSubmissionStoppedAt] = useState(0)
 const [connection, setConnection] = useState<ConnectionPollState>({progress:null, logs:[], receivedAt:0, fetching:false, error:false, more:false})
 const stopLog = useScenarioStopLog(reference, connection, adapter, stopping)
 useEffect(() => {
  if (!reference) return
  setConnection({progress:null, logs:[], receivedAt:0, fetching:false, error:false, more:false})
  return watchConnectionProgress(reference.roundId, setConnection)
 }, [reference?.roundId])
 const busy = useRef(false), frozen = useRef<Frozen | null>(null)
 const stopKeys = useRef(new Map<string,string>())
 const currentActive = useRef({reference, request, startedAt, stopping})
 currentActive.current = {reference, request, startedAt, stopping}
 useEffect(() => {
  try { const active = sessionStorage.getItem(ACTIVE); if (active) { const saved = JSON.parse(active); if (!saved.binding?.roundId || !saved.request?.requestId || saved.binding.requestId !== saved.request.requestId) throw Error(); setRequest(saved.request); setBinding(saved.binding); setStopping(saved.stopping === true); setStartedAt(saved.startedAt || 0) }
   const raw = sessionStorage.getItem(JOURNAL); if (raw) { const saved = JSON.parse(raw); if (!saved.request?.requestId) throw Error(); frozen.current = saved; setStartedAt(saved.startedAt || Date.now()); if (saved.submission) { const submission = parseScenarioSubmission(saved.submission); if (submission.requestId !== saved.request.requestId) throw Error(); setQueued(submission) } else setUncertain(true) }
  } catch { setError('已保存情境需人工核對'); setUncertain(true) }
 }, [])
 function activate(record: Frozen, roundId: string, generation: number | null) {
  const identity = {roundId, generation, requestId: record.request.requestId, scenarioId: roundId}
  sessionStorage.setItem(ACTIVE, JSON.stringify({request: record.request, binding: identity, startedAt: record.startedAt})); sessionStorage.removeItem(JOURNAL)
  frozen.current = null; setRequest(record.request); setBinding(identity); setUncertain(false); setQueued(null); setStopping(false); setError('')
 }
 useEffect(() => {
  if (!frozen.current || (!queued && !uncertain) || (queued && ['blocked','interrupted','cancelled'].includes(queued.status))) return
  const requestId = frozen.current.request.requestId
  const abort = new AbortController(); let timer: ReturnType<typeof setTimeout>
  const poll = async () => { try {
   const value = await getScenarioSubmission(requestId, abort.signal)
   if (abort.signal.aborted) return
   if ((queued && value.queueId !== queued.queueId) || !frozen.current || frozen.current.request.requestId !== value.requestId) throw Error('identity')
   if ((value.status === 'active' || value.status === 'completed') && value.roundId) { activate(frozen.current, value.roundId, null); return }
   if (['blocked','interrupted','cancelled'].includes(value.status)) { setQueued(value); setUncertain(false); setError('情境啟動未完成；請先結束這次請求，再核對網路狀態。'); return }
   if (!queued) { setQueued(value); setUncertain(false); return }
   setError('')
  } catch { if (!abort.signal.aborted) setError('切換回條暫時無法確認；保留原提交並繼續查詢。') }
   if (!abort.signal.aborted) timer = setTimeout(poll, 3000)
  }
  void poll(); return () => { abort.abort(); clearTimeout(timer) }
 }, [queued, uncertain])
 useEffect(() => {
  if (!queued || !['blocked','interrupted','cancelled'].includes(queued.status)) { setSubmissionStoppedAt(0); return }
  const saved = frozen.current
  const stoppedAt = saved?.stoppedAt && Number.isFinite(saved.stoppedAt) ? saved.stoppedAt : Date.now()
  setSubmissionStoppedAt(stoppedAt)
  if (saved) { const record = {...saved, submission: queued, stoppedAt}; frozen.current = record; sessionStorage.setItem(JOURNAL, JSON.stringify(record)) }
 }, [queued])
 useEffect(() => {
  if (reference || queued?.status !== 'cancelled') return
  const cancelled = queued
  // A cancelled replay may leave the authority revision unchanged. Start a
  // separate GET after the cancellation receipt; a pre-POST adapter snapshot
  // cannot prove that the authority has settled.
  const receiptAt = frozen.current?.cancelReceiptAt ?? Date.now()
  let stopped = false, settled = false, active: AbortController | null = null
  let timer: ReturnType<typeof setTimeout>
  const poll = async () => {
   const controller = new AbortController(); active = controller
   const deadline = setTimeout(() => controller.abort(), 10000)
   const startedAt = Date.now()
   try {
    const current = await getScenarioRound(controller.signal)
    const saved = frozen.current
    if (stopped || controller.signal.aborted || !saved || saved.request.requestId !== cancelled.requestId
        || saved.submission?.queueId !== cancelled.queueId || saved.submission.status !== 'cancelled') return
    if (cancelledSubmissionSettled(current, startedAt, receiptAt)) {
     settled = true
     setQueued(null); setRequest(null); setError(''); setStartedAt(0)
     frozen.current = null; sessionStorage.removeItem(JOURNAL)
    }
   } catch { /* Preserve the cancelled journal and retry the authority read. */ }
   finally {
    clearTimeout(deadline); active = null
    if (!stopped && !settled) timer = setTimeout(poll, 3000)
   }
  }
  void poll(); return () => { stopped = true; active?.abort(); clearTimeout(timer) }
 }, [queued?.status, queued?.queueId, queued?.requestId, reference])
 useEffect(() => {
  if (reference && !adapter.blockingError && adapter.snapshot?.roundId === reference.roundId && adapter.snapshot.requestId === reference.requestId && (reference.generation === null || adapter.snapshot.generation === reference.generation) && adapter.snapshot.stage === 'completed' && adapter.snapshot.cleanupStatus === 'verified') {
   setBinding(null); setRequest(null); setStopping(false); sessionStorage.removeItem(ACTIVE)
   if (!frozen.current) setStartedAt(0)
  }
 }, [stopping, reference, adapter.snapshot, adapter.fresh, adapter.blockingError])
 // Cleanup failure is durable command state. A failed UE registration may
 // never produce a native observedAt timestamp; that must not hide the failure.
 const cleanupFailed = !!reference && adapter.snapshot?.roundId === reference.roundId
  && adapter.snapshot.requestId === reference.requestId
  && adapter.snapshot.cleanupStatus === 'blocked'
 const cleanupRetryable = cleanupFailed && parseOperationProgress(adapter.snapshot?.cleanupProgress)?.reasonCode === 'cleanup.intent_restoration_required'
 useEffect(() => {
  if (!cleanupFailed || !stopping) return
  setStopping(false)
  sessionStorage.setItem(ACTIVE, JSON.stringify({request, binding: reference, startedAt, stopping: false}))
 }, [cleanupFailed, stopping, request, reference, startedAt])
 useEffect(() => {
  setReadiness(null); setObservedAt(0)
  if (!reference) return
  const abort = new AbortController(); let timer: ReturnType<typeof setTimeout>
  const poll = async () => { try { const value = await getScenarioReadiness(reference.roundId, abort.signal); if (!abort.signal.aborted) {
    if (reference.generation === null && value.roundId === reference.roundId && value.requestId === reference.requestId && value.scenarioId === reference.scenarioId && value.generation !== null && Number.isSafeInteger(value.generation) && value.generation >= 0) {
      const identity = {...reference, generation: value.generation}; const active = currentActive.current
      sessionStorage.setItem(ACTIVE, JSON.stringify({request: active.request, binding: identity, startedAt: active.startedAt, stopping: active.stopping})); setBinding(identity)
    }
    setReadiness(value); setObservedAt(Date.now())
  } }
   catch { if (!abort.signal.aborted) { setReadiness(null); setObservedAt(0) } }
   finally { if (!abort.signal.aborted) timer = setTimeout(poll, 3000) } }
  void poll(); return () => { abort.abort(); clearTimeout(timer) }
 }, [reference])
 const sameRound = adapter.snapshot?.roundId === binding?.roundId && adapter.snapshot?.generation === binding?.generation && adapter.snapshot?.requestId === binding?.requestId
 const waiting = pending || stopping || queued !== null
 const ready = !waiting && !uncertain && !adapter.blockingError && adapter.fresh && sameRound && provedScenarioReady(readiness, binding, observedAt, adapter.now)
 return { request, binding, reference, startedAt, submissionStoppedAt, cleanupFailed, cleanupRetryable, connection, stopLog: stopLog.record, pending: waiting, submitting: pending, queued, stopping, uncertain, error, readiness, ready, aiAdmission:scenarioAiAdmission, sameRound, progress: scenarioFlowProgress(readiness, waiting, uncertain),
  retry: async () => { if (!frozen.current || busy.current) return; try {
   const value = await getScenarioSubmission(frozen.current.request.requestId)
   if ((value.status === 'active' || value.status === 'completed') && value.roundId) activate(frozen.current,value.roundId,null)
   else { setQueued(value); setUncertain(false) }
  } catch { setError('尚未確認受理回條，會繼續查詢；未重複啟動情境。') } },
  stop: async () => { const canStopRound = mayStopCurrentRound(reference, adapter.snapshot, adapter.fresh && !adapter.blockingError && !adapter.error && !adapter.uncertain)
   const queuedOnly = !reference && mayCancelQueuedSubmission(queued)
   if ((!canStopRound && !queuedOnly) || busy.current || stopping || (cleanupFailed && !cleanupRetryable)) return
   busy.current = true; setPending(true); setReadiness(null); setError('')
   const key = reference?.roundId ?? queued!.queueId
   stopLog.begin(key, reference?.roundId ?? null); setStopping(Boolean(reference))
   try {
    if (queued) {
     const cancelled = parseScenarioSubmission(await cancelScenarioSubmission(queued.queueId))
     if (!cancelledSubmissionMatches(queued, cancelled)) throw Error('submission_cancellation_unconfirmed')
     stopLog.accepted(key, !reference)
     if (queuedOnly) {
      const saved = frozen.current
      if (saved) { const record = {...saved, submission: cancelled, cancelReceiptAt: Date.now()}; frozen.current = record; sessionStorage.setItem(JOURNAL, JSON.stringify(record)) }
      setQueued(cancelled)
     } else { setQueued(null); frozen.current = null; sessionStorage.removeItem(JOURNAL) }
    }
    if (canStopRound && reference) {
     const commandKey=stopKeys.current.get(reference.roundId)??crypto.randomUUID()
     stopKeys.current.set(reference.roundId,commandKey)
     await stopCityScenario(reference.roundId,commandKey); stopLog.accepted(key)
     const active = currentActive.current
     if (active.reference?.roundId === reference.roundId) sessionStorage.setItem(ACTIVE, JSON.stringify({request: active.request, binding: active.reference, startedAt: active.startedAt, stopping: true}))
    }
   } catch { stopLog.failed(key); setStopping(false); setError('停止請求未能確認：請查看停止日誌並核對資源狀態；可能仍有 AI 需求持有資源。') } finally { busy.current = false; setPending(false) } }
 }
}
type Flow = ReturnType<typeof useFlow>
const Context = createContext<Flow | null>(null)
export const useScenarioFlow = () => useContext(Context)!
export function ScenarioFlowProvider({children}: {children: ReactNode}) { return <Context.Provider value={useFlow()}>{children}</Context.Provider> }
