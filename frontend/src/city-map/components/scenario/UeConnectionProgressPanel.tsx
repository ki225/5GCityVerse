import { useEffect, useState } from 'react'
import { connectionProgressState, watchConnectionProgress, type ConnectionPollState } from '../../../onprem/services/progress/ueConnectionProgress'
import { parseOperationProgress, progressStatusLabel, progressWaitingLabel, progressRetryLabel, progressReasonLabel } from '../../../onprem/services/progress/progressState'
import { type NetworkStatus } from '../../../theme/status'
import { PulseValue } from '../CityMotion'
import { StatusBadge, StatusDot } from '../../../theme/StatusBadge'
const stages: Record<string,string> = {allocating:'分配 UE',connecting:'UE 連接基地台',registering:'UE 註冊與認證',pdu_establishing:'建立資料連線',establishing_pdu:'建立資料連線',starting_traffic:'啟動上／下行流量',measuring:'收集接收端量測',receiving:'收集接收端量測',ready:'連線與流量已確認',stopped:'情境已停止'}
Object.assign(stages, {connection_setup:'建立 UE 連線', receiver_measurement:'收集接收端量測', cleanup:'回收情境資源', results:'核對情境結果'})
export function UeConnectionProgressPanel({roundId, startedAt = 0}: {roundId:string; startedAt?:number}) {
 const [state,setState] = useState<ConnectionPollState>({progress:null,logs:[],receivedAt:0,fetching:false,error:false,more:false})
 const [now,setNow] = useState(Date.now())
 useEffect(() => {
  setState({progress:null,logs:[],receivedAt:0,fetching:false,error:false,more:false})
  const stop = watchConnectionProgress(roundId,setState)
  const clock = setInterval(() => setNow(Date.now()),1000)
  return () => { stop(); clearInterval(clock) }
 },[roundId])
 return <UeConnectionProgressView state={state.progress && state.progress.roundId !== roundId ? {progress:null,logs:[],receivedAt:0,fetching:true,error:false,more:false} : state} now={now} startedAt={startedAt}/>
}
/** Local display policy shared by every startup indicator, so one observation yields one badge. */
export function describeConnection(state:ConnectionPollState,now:number,stopRequested = false) {
 const data = state.progress
 const age = state.receivedAt ? Math.max(0,Math.floor((now-state.receivedAt)/1000)) : null
 const stale = state.error || (age !== null && age > 20)
 const operation = data ? connectionProgressState(data) : null
 const explicitProgress = data ? parseOperationProgress(data.operationProgress) : null
 // Cleanup has its own lifecycle: execution failure remains historical truth,
 // while waiting for release proof is normal cleanup progress, not a new failure.
 const cleanup = data ? parseOperationProgress(data.cleanupProgress) : null
 const blocked = operation?.status === 'needs_input' || operation?.status === 'failed' || data?.status === 'failed'
 const failed = data?.status === 'failed' || operation?.status === 'failed' || data?.error?.code === 'ue_registration_failed'
 const finished = data?.status === 'ready' || data?.status === 'stopped'
 // An unavailable observation is unknown, not proof of invalid UE identity.
 // Keep terminal outcomes and all other errors authoritative.
 const observationUnavailable = data?.error?.code === 'native_verification_unavailable'
 const waitingForObservation = observationUnavailable && !stale && !['failed','needs_input'].includes(operation?.status ?? '') && ['preparing','retrying','blocked'].includes(data.status) && !data.ues.some(ue => ue.status === 'failed')
 // Cleanup stops traffic jobs one by one, so launch counters would look like a regression.
 const cleanupBlocked = data?.cleanupStatus === 'blocked' || cleanup?.status === 'failed' || cleanup?.status === 'needs_input'
 const stopping = stopRequested || data?.stage === 'cleaning' || data?.status === 'stopping' || cleanupBlocked
 const status: NetworkStatus = failed || cleanupBlocked ? 'error' : stale ? 'unknown'
  : data?.status === 'stopped' ? 'ended' : stopping ? 'stopping' : !data ? 'unknown'
  : waitingForObservation ? 'deploying' : blocked || data.status === 'blocked' ? 'error' : data.status === 'ready' ? 'running' : 'deploying'
 return {data,stale,operation,explicitProgress,cleanup,blocked,failed,finished,waitingForObservation,cleanupBlocked,stopping,status}
}
const cleanupBlockedTitle = '資源回收受阻，尚未確認釋放'
export function UeConnectionProgressView({state,now,startedAt = 0,cleanupInLog = false,stopRequested = false,status:sharedStatus}: {state:ConnectionPollState;now:number;startedAt?:number;cleanupInLog?:boolean;stopRequested?:boolean;status?:NetworkStatus}) {
 const {data,stale,operation,explicitProgress,cleanup,blocked,failed,finished,waitingForObservation,cleanupBlocked,stopping,status} = describeConnection(state,now,stopRequested)
 const elapsed = startedAt > 0 ? Math.max(0,Math.floor((now-startedAt)/1000)) : null
 const showLaunch = !stopping && data?.status !== 'stopped'
 const title = data?.error?.code === 'ue_registration_failed' ? 'UE 註冊失敗，情境尚未啟動'
  : failed ? '情境連線失敗'
  : cleanupBlocked ? cleanupBlockedTitle
  : state.error ? '接入進度暫時無法更新，保留上次紀錄' : stale ? '接入狀態已過期，等待更新'
  : stopping && data?.status !== 'stopped' ? '等待情境資源回收確認'
  : !data ? '正在建立情境連線，等待首次進度…'
  : explicitProgress && operation?.status === 'waiting_evidence' ? '等待實際連線狀態'
  : explicitProgress && operation?.status === 'needs_input' ? 'UE 連線需要補充設定'
  : explicitProgress && operation?.status === 'retrying' ? '正在重新建立情境連線'
  : explicitProgress && operation?.status === 'accepted' ? '已送出情境，正在準備連線'
  : explicitProgress && operation?.status === 'succeeded' && data.status !== 'ready' && data.status !== 'stopped' ? '正在確認連線與流量'
  : waitingForObservation && data.status === 'blocked' ? '等待實際連線狀態' : data.status === 'blocked' ? 'UE 連線異常' : data.status === 'retrying' ? '正在重新建立情境連線' : data.status === 'stopped' ? '情境已結束執行，請查看資源清理狀態' : data.status === 'ready' ? 'UE 已連線並收到流量' : '正在建立情境連線'
 const steps = [
  {label:'分配 UE', key:'allocated'}, {label:'註冊連線', key:'registered'},
  {label:'建立通道', key:'pduEstablished'}, {label:'啟動流量', key:'trafficStarted'}, {label:'確認接收', key:'receiverVerified'},
 ] as const
 const activeStep = data && data.requestedUes > 0 ? steps.findIndex(step => data.counts[step.key] === null || data.counts[step.key]! < data.requestedUes) : -1
 return <section data-testid="scenario-readiness" aria-label="UE 即時連線進度" className="experiment-connection">
  <div role={blocked || cleanupBlocked ? 'alert' : 'status'} aria-live="polite">
   <div className="experiment-launch-heading">{!blocked && !cleanupBlocked && !finished && <span className="experiment-spinner" aria-hidden="true"/>}<h3>{title}</h3><StatusBadge status={sharedStatus ?? status}/></div>
   {cleanupBlocked && failed && <p className="experiment-error-summary">{cleanupBlockedTitle}</p>}
   {data && <p className="experiment-launch-subtitle">{showLaunch && (stages[data.stage] ?? stages[explicitProgress?.phase ?? ''] ?? '確認連線與流量') + ' · '}{data.requestedUes} 個 UE</p>}
  </div>
  {showLaunch && <>
  <div className="experiment-progress-label"><b>執行進度</b>{elapsed !== null && <span className="experiment-elapsed">{finished || failed ? '開始於 ' + new Date(startedAt).toLocaleTimeString('zh-TW', {hour12:false}) : '經過時間 ' + Math.floor(elapsed/60) + ':' + String(elapsed%60).padStart(2,'0')}</span>}</div>
  <ol className="experiment-stage-rail" aria-label="情境建立步驟">{steps.map((step,index) => {
   const count = data?.counts[step.key]
   const complete = !stale && data && count !== null && count !== undefined && count >= data.requestedUes && data.requestedUes > 0
   const active = !finished && index === activeStep
   const stepStatus: NetworkStatus = stale || !data ? 'unknown' : complete ? 'running'
    : active && status === 'error' ? 'error' : active ? 'deploying' : count == null ? 'unknown' : 'idle'
   return <li key={step.key} aria-current={!stale && active ? 'step' : undefined}>
    <StatusDot status={stepStatus}/><span>{step.label}</span><small><PulseValue value={stale ? undefined : count ?? undefined}>{count == null || stale ? '—' : `${count} / ${data!.requestedUes}`}</PulseValue></small>
   </li>
  })}</ol>
  </>}
  {data && <>
   {!cleanupInLog && data.cleanupProgress !== undefined && <section aria-label="情境資源回收進度" className="experiment-cleanup-summary">
    <p role={cleanup?.status === 'failed' ? 'alert' : 'status'}><b>資源回收：{stale ? '狀態待更新' : cleanup?.status === 'running' ? '回收中' : cleanup ? progressStatusLabel(cleanup.status) : '狀態待確認'}</b></p>
    {!stale && cleanup && <>
     {['waiting_evidence','retrying'].includes(cleanup.status) && <p>正在等待：{progressWaitingLabel(cleanup)}</p>}
     {progressRetryLabel(cleanup) && !['failed','succeeded','needs_input'].includes(cleanup.status) && <p>{progressRetryLabel(cleanup)}</p>}
     {progressReasonLabel(cleanup) && <p>{progressReasonLabel(cleanup)}</p>}
    </>}
   </section>}
   {operation && ['failed','needs_input'].includes(operation.status) && progressReasonLabel(operation) && <p role="alert" className="experiment-error-summary">{progressReasonLabel(operation)}</p>}
   {explicitProgress && operation && !stale && progressRetryLabel(operation) && <p className="text-slate-500">{progressRetryLabel(operation)}</p>}

  </>}
 </section>
}
