import { useOnpremScenario } from '../../../onprem/components/OnpremRuntime/ScenarioContext'
import { useScenarioFlow } from '../../../onprem/components/OnpremRuntime/ScenarioFlowContext'
import { UeConnectionProgressView, describeConnection } from './UeConnectionProgressPanel'
import type {ConnectionPollState} from '../../../onprem/services/progress/ueConnectionProgress'
import { terms } from '../../../i18n/terms'
import type { NetworkStatus } from '../../../theme/status'
import { useEffect, useRef } from 'react'

export function ScenarioLaunchProgress({connection,stopRequested,status}:{connection?:ConnectionPollState;stopRequested?:boolean;status?:NetworkStatus} = {}) {
 const flow = useScenarioFlow(), adapter = useOnpremScenario()!
 const panel = useRef<HTMLElement>(null)
 useEffect(() => {
  if ((flow.reference || flow.pending || flow.uncertain) && flow.startedAt > 0 && Date.now() - flow.startedAt < 5000) {
   panel.current?.scrollIntoView({block:'nearest'})
   panel.current?.focus({preventScroll:true})
  }
 },[flow.startedAt])
 // 本機顯示策略（非 3GPP）：已就緒且量測未過期時收起進度，改由啟動摘要呈現。
 if(connection && describeConnection(connection,adapter.now,stopRequested).status==='running')return null
 if(connection)return <section className="experiment-launch" data-testid="scenario-launch-progress"><UeConnectionProgressView state={connection} now={adapter.now} stopRequested={stopRequested} status={status}/></section>
 if (!flow.reference && !flow.pending && !flow.uncertain && !flow.queued) return null
 const allocation = adapter.snapshot && flow.reference && adapter.snapshot.roundId === flow.reference.roundId
  ? adapter.snapshot.actions.find(action => action.kind === 'ue_allocation') as {requestedAt?: unknown} | undefined : undefined
 const serverStart = typeof allocation?.requestedAt === 'string' ? Date.parse(allocation.requestedAt) : 0
 const startedAt = Number.isFinite(serverStart) && serverStart > 0 ? serverStart : flow.startedAt
 const submissionStopped = Boolean(flow.queued && ['blocked','interrupted','cancelled'].includes(flow.queued.status))
 const displayNow = submissionStopped && flow.submissionStoppedAt > 0 ? flow.submissionStoppedAt : adapter.now
 const seconds = startedAt > 0 ? Math.max(0, Math.floor((displayNow - startedAt) / 1000)) : 0
 return <section ref={panel} tabIndex={-1} className="experiment-launch" data-testid="scenario-launch-progress" aria-label="情境啟動進度">
  {flow.uncertain || !flow.reference ? <div className="experiment-launch-pending" role={submissionStopped ? 'alert' : 'status'} aria-live="polite">
   <div className="experiment-launch-heading">{!submissionStopped && <span className="experiment-spinner" aria-hidden="true"/>}<h3>{submissionStopped ? flow.queued?.status === 'cancelled' ? '情境已取消' : '情境啟動異常' : flow.uncertain ? '正在確認提交結果' : flow.queued ? '已送出，等待啟動' : '正在送出情境'}</h3><span className="experiment-elapsed">{submissionStopped ? '本次等待' : '經過時間'} {Math.floor(seconds / 60)}:{String(seconds % 60).padStart(2, '0')}</span></div>
  </div> : <UeConnectionProgressView state={!flow.connection.progress || flow.connection.progress.roundId === flow.reference.roundId ? flow.connection : {progress:null, logs:[], receivedAt:0, fetching:true, error:false, more:false}} now={adapter.now} startedAt={startedAt} stopRequested={flow.stopping} cleanupInLog={Boolean(flow.stopLog && flow.stopLog.key === flow.reference.roundId)}/>}
  {flow.error && !flow.uncertain && <p role="alert" className="experiment-launch-error">{terms.failed}</p>}
 </section>
}
