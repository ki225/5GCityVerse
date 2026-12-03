import { adaptivePoll, ROUND_ENDED_POLL_MS } from '../../../services/pollingPolicy'
import { api, withQuery } from '../../../services/apiPaths'
import { apiBaseUrl } from '../../../services/runtimeConfig'
import { sessionHeaders } from '../../../services/browserSession'
import { parseOperationProgress, resolveOperationProgress, type OperationProgress } from './progressState'

export type ConnectionTimestamp = string | number | null
export interface ConnectionLog { id: string; timestamp: ConnectionTimestamp; source: string; level: string; message: string; deviceId?: string | null }
export interface UeConnectionRow {
 deviceId: string; groupId: string; profileId: string; expectedGnbId: string | null; actualGnbId: string | null;
 status: string; ranConnected?: boolean | null; registered: boolean | null; pduEstablished: boolean | null; trafficStarted: boolean | null; receiverVerified: boolean | null;
 observedAt: ConnectionTimestamp; podName: string | null; podUid: string | null; logs: ConnectionLog[]; logError?: string | null
}
export interface ConnectionProgress {
 operationProgress?: unknown;
 cleanupProgress?: unknown;
 schemaVersion: 'cityverse.ue-connection-progress/v1'; roundId: string; generation: number | null; sequence: number;
 stage: string; status: 'preparing' | 'retrying' | 'blocked' | 'failed' | 'ready' | 'stopped';
 observedAt: ConnectionTimestamp; updatedAt: ConnectionTimestamp; refreshAfterSeconds: number; staleAfterSeconds?: number; requestedUes: number;
 counts: Record<'allocated' | 'registered' | 'pduEstablished' | 'approvedGnb' | 'trafficStarted' | 'receiverVerified', number | null>;
 error: {code: string; detail: string} | null; ues: UeConnectionRow[]; logSourceError?: string | null; logRetention?: string;
 logs: {items: ConnectionLog[]; after: number; nextAfter: number; hasMore: boolean; total: number}
}
const safeText = (value: unknown, max: number) => typeof value === 'string' && value.length <= max && !/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/.test(value)
const timestamp = (value: unknown) => value === null || (typeof value === 'number' && Number.isFinite(value) && value >= 0) || (typeof value === 'string' && value.length <= 64 && Number.isFinite(Date.parse(value)))
const optionalText = (value: unknown, max: number) => value === null || safeText(value,max)
export const connectionTimeMs = (value: ConnectionTimestamp) => value === null ? 0 : typeof value === 'string' ? Date.parse(value) : value < 1e12 ? value * 1000 : value
const logValid = (log: ConnectionLog) => log && safeText(log.id, 256) && safeText(log.message, 4000) && safeText(log.source, 128) && safeText(log.level, 32) && timestamp(log.timestamp)
export function parseConnectionProgress(value: ConnectionProgress, roundId: string): ConnectionProgress {
 const countKeys = ['allocated','registered','pduEstablished','approvedGnb','trafficStarted','receiverVerified'] as const
 if (!value || value.schemaVersion !== 'cityverse.ue-connection-progress/v1' || value.roundId !== roundId
  || !['preparing','retrying','blocked','failed','ready','stopped'].includes(value.status) || !safeText(value.stage, 128)
  || !Number.isSafeInteger(value.requestedUes) || value.requestedUes < 0 || value.requestedUes > 10000
  || !timestamp(value.observedAt) || !timestamp(value.updatedAt) || !Number.isSafeInteger(value.sequence)
  || (value.generation !== null && (!Number.isSafeInteger(value.generation) || value.generation < 0))
  || !countKeys.every(key => value.counts?.[key] === null || (Number.isSafeInteger(value.counts?.[key]) && value.counts[key]! >= 0 && value.counts[key]! <= value.requestedUes))
  || !Array.isArray(value.ues) || value.ues.length !== value.requestedUes || new Set(value.ues.map(row => row.deviceId)).size !== value.ues.length
  || value.ues.some(row => !safeText(row.deviceId, 256) || !safeText(row.groupId, 256) || !safeText(row.profileId, 128)
   || !['waiting','connecting','registered','pdu_established','traffic_started','ready','blocked','failed'].includes(row.status)
   || !['registered','pduEstablished','trafficStarted','receiverVerified'].every(key => row[key as 'registered'] === null || typeof row[key as 'registered'] === 'boolean')
   || !optionalText(row.expectedGnbId,256) || !optionalText(row.actualGnbId,256) || !optionalText(row.podName,256) || !optionalText(row.podUid,256)
   || !timestamp(row.observedAt) || !Array.isArray(row.logs) || row.logs.length > 1000 || row.logs.some(log => !logValid(log)))
  || !value.logs || !Array.isArray(value.logs.items) || value.logs.items.length > 200 || value.logs.items.some(log => !logValid(log))
  || !Number.isSafeInteger(value.logs.nextAfter) || value.logs.nextAfter < 0 || typeof value.logs.hasMore !== 'boolean'
  || (value.error !== null && (!safeText(value.error?.code, 128) || !safeText(value.error?.detail, 2000)))) throw Error('connection_progress_invalid')
 return {...value, ...(value.operationProgress === undefined ? {} : {operationProgress: parseOperationProgress(value.operationProgress)}),
  ...(value.cleanupProgress === undefined ? {} : {cleanupProgress: parseOperationProgress(value.cleanupProgress)})}
}
/** Connection state machine: a missing first/native sample is waiting, not a NAS
 * rejection. Terminal server outcomes and confirmed UE errors remain authoritative.
 * Poll failures retain history; only the independent readiness API unlocks Part 2.
 */
export function connectionProgressState(value: ConnectionProgress): OperationProgress {
 const unavailable = value.error?.code === 'native_verification_unavailable'
 const confirmedRow = value.ues.some(ue => ue.status === 'failed' || ue.status === 'blocked' && !unavailable)
 if (['failed','stopped'].includes(value.status)) return resolveOperationProgress(value.operationProgress, value.status, value.stage)
 if (value.ues.some(ue => ue.status === 'failed')) return resolveOperationProgress(null, 'failed', value.stage)
 if (confirmedRow) return resolveOperationProgress(null, 'needs_input', value.stage)
 if (value.status === 'blocked' && !(unavailable && !confirmedRow))
  return resolveOperationProgress(null, 'needs_input', value.stage)
 return resolveOperationProgress(value.operationProgress,
  unavailable && !confirmedRow && ['preparing', 'blocked'].includes(value.status) ? 'waiting_evidence' : value.status, value.stage)
}
export async function getConnectionProgress(roundId: string, after: number, signal: AbortSignal): Promise<ConnectionProgress> {
 const response = await fetch(apiBaseUrl() + withQuery(api.connectionProgress,{roundId,after,limit:200}), {cache:'no-store', headers:sessionHeaders(), signal})
 if (!response.ok) throw Error('connection_progress_http')
 return parseConnectionProgress(await response.json(), roundId)
}
/** The progress answer is current only while it is inside the window the backend stated; no stated window means not current. */
export function connectionFresh(state: ConnectionPollState, now: number): boolean {
 const window = state.progress?.staleAfterSeconds
 return !state.error && typeof window === 'number' && Number.isFinite(window) && window > 0 && state.receivedAt > 0
  && now >= state.receivedAt - 1000 && now - state.receivedAt <= window * 1000
}
export interface ConnectionPollState { progress: ConnectionProgress | null; logs: ConnectionLog[]; receivedAt: number; fetching: boolean; error: boolean; more: boolean }
const noConnection: ConnectionPollState = {progress:null,logs:[],receivedAt:0,fetching:false,error:false,more:false}
/** What the screen may show: the answer while it is current, otherwise nothing (never the last old value). */
export const currentConnection = (state: ConnectionPollState, now: number, systemLive = true): ConnectionPollState =>
 systemLive && connectionFresh(state, now) ? state : noConnection
/** One in-flight request. Rescan the bounded native tail so rotation cannot hide new events. */
export function watchConnectionProgress(roundId: string, publish: (state: ConnectionPollState) => void, fetcher = getConnectionProgress) {
 const abort = new AbortController()
 let busy = false, nextCursor = 0
 let state: ConnectionPollState = {progress:null,logs:[],receivedAt:0,fetching:false,error:false,more:false}
 const emit = (patch: Partial<ConnectionPollState>) => { if (!abort.signal.aborted) { state = {...state,...patch}; publish(state) } }
 const poll = async () => {
  if (busy || abort.signal.aborted) return
  busy = true; emit({fetching:true}); let cursor = nextCursor
  try {
   // Drain bounded pages; continue next tick if the server has more history.
   for (let page = 0; page < 5; page++) {
    const request = new AbortController()
    const cancel = () => request.abort()
    abort.signal.addEventListener('abort',cancel,{once:true})
    const timeout = setTimeout(cancel,15000)
    let result: ConnectionProgress
    try { result = await fetcher(roundId,cursor,request.signal) }
    finally { clearTimeout(timeout); abort.signal.removeEventListener('abort',cancel) }
    if (abort.signal.aborted) return
    if (result.roundId !== roundId || result.logs.nextAfter < cursor || (result.logs.hasMore && result.logs.nextAfter === cursor)) throw Error('connection_progress_cursor')
    const logs = new Map(state.logs.map(log => [log.id,log]))
    for (const log of [...result.logs.items,...result.ues.flatMap(ue=>ue.logs)]) logs.set(log.id,log)
    cursor = result.logs.nextAfter
    nextCursor = result.logs.hasMore ? cursor : 0
    emit({progress:result,logs:[...logs.values()].sort((a,b) => connectionTimeMs(a.timestamp)-connectionTimeMs(b.timestamp) || a.id.localeCompare(b.id)),receivedAt:Date.now(),error:false,more:result.logs.hasMore})
    if (!result.logs.hasMore) break
   }
  } catch { emit({error:true}) }
  finally { busy = false; emit({fetching:false}) }
 }
 const stopPolling = adaptivePoll(poll, 10000, 10000, ROUND_ENDED_POLL_MS)
 return () => { abort.abort(); stopPolling() }
}
