import { useEffect, useState } from 'react'
import type { ScenarioAdapter } from './ScenarioContext'
import type { ScenarioReference } from '../../services/scenarioFlow'
import type { ConnectionPollState } from '../../services/progress/ueConnectionProgress'
import { parseOperationProgress, progressReasonLabel, progressWaitingLabel } from '../../services/progress/progressState'

export type StopLogStatus = 'waiting' | 'failed' | 'completed'
export interface StopLogEntry {
 id: number; at: number; level: 'info' | 'success' | 'warning' | 'error'; message: string
 source: 'client' | 'server'; detail: Record<string, unknown>
}
export interface ScenarioStopRecord {
 key: string; roundId: string | null; status: StopLogStatus; startedAt: number; updatedAt: number
 entries: StopLogEntry[]; lastSignature: string; omitted: number
}
const entry = (message: string, source: StopLogEntry['source'], level: StopLogEntry['level'], detail: Record<string, unknown> = {}) => ({at: Date.now(), message, source, level, detail})
function append(record: ScenarioStopRecord, event: Omit<StopLogEntry, 'id'>, status: StopLogStatus, signature: string): ScenarioStopRecord {
 if (record.lastSignature === signature || record.status === 'completed') return record
 const entries = [...record.entries, {...event, id: (record.entries[record.entries.length - 1]?.id ?? 0) + 1}]
 return {...record, status, updatedAt: event.at, lastSignature: signature, entries: entries.slice(-300), omitted: record.omitted + Math.max(0, entries.length - 300)}
}
function initial(key: string, roundId: string | null): ScenarioStopRecord {
 return {key, roundId, status: 'waiting', startedAt: Date.now(), updatedAt: Date.now(), entries: [], lastSignature: '', omitted: 0}
}

/** A bounded history of observed cleanup transitions, never fabricated native log lines. */
export function useScenarioStopLog(reference: ScenarioReference | null, connection: ConnectionPollState, adapter: ScenarioAdapter, stopping: boolean) {
 const [record, setRecord] = useState<ScenarioStopRecord | null>(null)
 const progress = connection.progress?.roundId === reference?.roundId
  && (reference?.generation === null || connection.progress?.generation === reference?.generation) ? connection.progress : null
 const cleanup = parseOperationProgress(progress?.cleanupProgress)
 const snapshot = adapter.snapshot
 const exact = !!reference && snapshot?.roundId === reference.roundId && snapshot.requestId === reference.requestId
  && (reference.generation === null || snapshot.generation === reference.generation)
 // Durable cleanup receipts remain authoritative without a UE observation.
 const released = exact && !adapter.blockingError && snapshot.stage === 'completed' && snapshot.cleanupStatus === 'verified'
 const blocked = exact && snapshot.cleanupStatus === 'blocked'
 const cleaning = exact && snapshot.stage === 'cleaning'
 const freshProgress = !!progress && !connection.error && connection.receivedAt > 0 && adapter.now - connection.receivedAt <= 20000
 const signature = JSON.stringify(cleanup)

 useEffect(() => {
  if (!reference || !(stopping || cleaning || released || blocked || cleanup)) return
  setRecord(previous => {
   const current = previous?.key === reference.roundId ? previous : initial(reference.roundId, reference.roundId)
   if (released) return append(current, entry('資源釋放已確認，情境已停止。', 'server', 'success', {stage: snapshot!.stage, cleanupStatus: snapshot!.cleanupStatus}), 'completed', 'released')
   if (blocked) return append(current, entry('資源回收失敗，尚未確認釋放；請查看診斷。', 'server', 'error', {cleanupStatus: snapshot!.cleanupStatus}), 'failed', 'blocked')
   if (freshProgress && cleanup) {
    const failed = ['failed', 'needs_input'].includes(cleanup.status)
    const message = cleanup.status === 'failed' ? '資源回收失敗，尚未確認釋放。'
     : cleanup.status === 'needs_input' ? '資源回收需要處理，請查看診斷。'
     : cleanup.status === 'succeeded' ? '清理步驟已完成，等待最終資源釋放確認。'
     : cleanup.status === 'running' ? '正在停止流量並回收情境資源。'
     : cleanup.status === 'accepted' ? '已受理資源清理，等待處理。'
     : `${cleanup.status === 'retrying' ? '正在重新核對' : '正在等待'}：${progressWaitingLabel(cleanup)}。`
    const reason = progressReasonLabel(cleanup)
    return append(current, entry(message + (reason ? ` ${reason}` : ''), 'server', failed ? 'error' : 'info', {...cleanup}), failed ? 'failed' : 'waiting', signature)
   }
   if (current.entries.length) return current
   return append(current, entry('正在查詢停止與資源釋放狀態，尚未確認完成。', 'client', 'info'), 'waiting', 'waiting')
  })
 }, [reference?.roundId, reference?.generation, reference?.requestId, stopping, cleaning, released, blocked, signature, freshProgress])

 function begin(key: string, roundId: string | null) {
  setRecord(previous => append(previous?.key === key && previous.status !== 'completed' ? previous : initial(key, roundId),
   entry('正在送出停止請求，等待後端回覆。', 'client', 'info'), 'waiting', `request:${Date.now()}`))
 }
 function accepted(key: string, queued = false) {
  setRecord(previous => previous?.key === key ? append(previous, entry(queued ? '後端已確認取消排隊情境。' : '後端已受理停止請求，等待資源釋放確認。', 'server', queued ? 'success' : 'info'), queued ? 'completed' : 'waiting', 'accepted') : previous)
 }
 function failed(key: string) {
  setRecord(previous => previous?.key === key ? append(previous, entry('停止請求未能確認，請查看錯誤並核對資源狀態。', 'client', 'error'), 'failed', 'request-failed') : previous)
 }
 return {record, begin, accepted, failed}
}
