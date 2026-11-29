import { useEffect, useState } from 'react'
import { connectionTimeMs, connectionProgressState, watchConnectionProgress, type ConnectionTimestamp, type ConnectionPollState } from '../../../onprem/services/progress/ueConnectionProgress'
import { parseOperationProgress, progressStatusLabel, progressWaitingLabel, progressRetryLabel, progressReasonLabel } from '../../../onprem/services/progress/progressState'

const stages: Record<string,string> = {allocating:'分配既有市民',connecting:'UE 連接基地台',registering:'UE 註冊與認證',pdu_establishing:'建立 PDU session',establishing_pdu:'建立 PDU session',starting_traffic:'啟動上／下行流量',measuring:'收集接收端量測',receiving:'收集接收端量測',ready:'接入與流量證據完整',stopped:'情境已停止'}
const ueStages: Record<string,string> = {waiting:'等待接入',connecting:'正在連線',registered:'已註冊',pdu_established:'PDU 已建立',traffic_started:'流量已啟動',ready:'接收證據完整',blocked:'接入受阻',failed:'連線失敗'}
Object.assign(stages, {connection_setup:'建立 UE 連線', receiver_measurement:'收集接收端量測', cleanup:'回收情境資源', results:'核對情境結果'})
const verified = (value: boolean | null) => value === true ? '已確認' : value === false ? '尚未完成' : '尚無有效證據'
const time = (value: ConnectionTimestamp) => value === null ? '尚無觀測' : new Date(connectionTimeMs(value)).toLocaleTimeString('zh-TW')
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
export function UeConnectionProgressView({state,now,startedAt = 0,cleanupInLog = false}: {state:ConnectionPollState;now:number;startedAt?:number;cleanupInLog?:boolean}) {
 const data = state.progress
 const age = state.receivedAt ? Math.max(0,Math.floor((now-state.receivedAt)/1000)) : null
 const stale = state.error || (age !== null && age > 20)
 const operation = data ? connectionProgressState(data) : null
 const explicitProgress = data ? parseOperationProgress(data.operationProgress) : null
 // Cleanup has its own lifecycle: execution failure remains historical truth,
 // while waiting for release proof is normal cleanup progress, not a new failure.
 const cleanup = data ? parseOperationProgress(data.cleanupProgress) : null
 const elapsed = startedAt > 0 ? Math.max(0,Math.floor((now-startedAt)/1000)) : null
 const blocked = operation?.status === 'needs_input' || operation?.status === 'failed' || data?.status === 'failed'
 const failed = data?.status === 'failed' || operation?.status === 'failed' || data?.error?.code === 'ue_registration_failed'
 const finished = data?.status === 'ready' || data?.status === 'stopped'
 // An unavailable observation is unknown, not proof of invalid UE identity.
 // Keep terminal outcomes and all other errors authoritative.
 const observationUnavailable = data?.error?.code === 'native_verification_unavailable'
 const waitingForObservation = observationUnavailable && !stale && !['failed','needs_input'].includes(operation?.status ?? '') && ['preparing','retrying','blocked'].includes(data.status) && !data.ues.some(ue => ue.status === 'failed')
 const title = data?.error?.code === 'ue_registration_failed' ? '裝置註冊失敗，情境尚未啟動'
  : data?.status === 'failed' || operation?.status === 'failed' ? '情境連線失敗'
  : state.error ? '接入進度暫時無法更新，保留上次紀錄' : !data ? '正在建立情境連線，等待首次進度…' : stale ? '接入狀態已過期，等待更新'
  : explicitProgress && operation?.status === 'waiting_evidence' ? '等待原生連線觀測'
  : explicitProgress && operation?.status === 'needs_input' ? 'UE 接入受阻，需要補充設定'
  : explicitProgress && operation?.status === 'retrying' ? '正在重新建立情境連線'
  : explicitProgress && operation?.status === 'accepted' ? '已受理情境，正在準備連線'
  : explicitProgress && operation?.status === 'succeeded' && data.status !== 'ready' && data.status !== 'stopped' ? '本階段已完成，核對接入與流量證據'
  : waitingForObservation && data.status === 'blocked' ? '等待原生連線觀測' : data.status === 'blocked' ? 'UE 接入受阻，需要處理錯誤' : data.status === 'retrying' ? '正在重新建立情境連線' : data.status === 'stopped' ? '情境已結束執行，請查看資源清理狀態' : data.status === 'ready' ? 'UE 接入與接收端證據完整' : '正在建立情境連線'
 const steps = [
  {label:'分配裝置', key:'allocated'}, {label:'註冊連線', key:'registered'},
  {label:'建立通道', key:'pduEstablished'}, {label:'啟動流量', key:'trafficStarted'}, {label:'確認接收', key:'receiverVerified'},
 ] as const
 const activeStep = data ? Math.max(0,steps.findIndex(step => data.counts[step.key] === null || data.counts[step.key]! < data.requestedUes)) : 0
 return <section data-testid="scenario-readiness" aria-label="UE 即時連線進度" className={`experiment-connection ${failed ? 'is-failed' : blocked ? 'is-blocked' : finished ? 'is-finished' : ''}`}>
  <div className="experiment-card-eyebrow"><span>目前實驗</span><span className="experiment-status-badge">{failed ? '失敗' : blocked ? '需要處理' : data?.status === 'ready' ? '流量就緒' : data?.status === 'stopped' ? '執行已結束' : stale ? '等待更新' : '執行中'}</span></div>
  <div role={blocked ? 'alert' : 'status'} aria-live="polite">
   <div className="experiment-launch-heading">{!blocked && !finished && <span className="experiment-spinner" aria-hidden="true"/>}<h3>{title}</h3></div>
   {data && <p className="experiment-launch-subtitle">{stages[data.stage] ?? stages[explicitProgress?.phase ?? ''] ?? '確認連線與流量'} · {data.requestedUes} 位裝置</p>}
  </div>
  <div className="experiment-progress-label"><b>執行進度</b>{elapsed !== null && <span className="experiment-elapsed">{finished || failed ? '開始於 ' + new Date(startedAt).toLocaleTimeString('zh-TW', {hour12:false}) : '經過時間 ' + Math.floor(elapsed/60) + ':' + String(elapsed%60).padStart(2,'0')}</span>}</div>
  <ol className="experiment-stage-rail" aria-label="情境建立步驟">{steps.map((step,index) => {
   const count = data?.counts[step.key]
   const complete = !stale && data && count !== null && count !== undefined && count >= data.requestedUes && data.requestedUes > 0
   const active = !finished && index === activeStep
   const notRun = !stale && blocked && index > activeStep && !complete
   return <li key={step.key} title={notRun ? '前一步受阻，尚無本步驟完成證據' : undefined} data-state={complete ? 'complete' : active && failed ? 'failed' : active && blocked ? 'blocked' : active ? 'active' : 'waiting'} aria-current={active ? 'step' : undefined}><span className="experiment-stage-dot" aria-hidden="true">{complete ? '✓' : active && blocked ? '!' : index+1}</span><span>{step.label}</span><small>{notRun ? '未確認' : active && failed ? '失敗' : count === null || count === undefined || stale ? '待確認' : `${count} / ${data!.requestedUes}`}</small></li>
  })}</ol>
  <p className={`experiment-update-note ${stale ? 'is-stale' : ''}`}>{age === null ? '正在取得第一筆連線進度…' : `資料更新：${age} 秒前`}{stale ? ' · 更新暫時中斷，保留上次紀錄' : state.fetching ? ' · 正在更新' : ' · 自動更新'}</p>
  {!blocked && !finished && elapsed !== null && elapsed >= 90 && <p role="status" className="experiment-wait-note">這個步驟等待較久。可展開連線紀錄查看原因，或停止情境。</p>}
  {data && <>
   {!cleanupInLog && data.cleanupProgress !== undefined && <section aria-label="情境資源回收進度" className="experiment-cleanup-summary">
    <p role={cleanup?.status === 'failed' ? 'alert' : 'status'}><b>資源回收：{stale ? '狀態待更新' : cleanup ? progressStatusLabel(cleanup.status) : '狀態待確認'}</b></p>
    {!stale && cleanup && <>
     {['waiting_evidence','retrying'].includes(cleanup.status) && <p>正在等待：{progressWaitingLabel(cleanup)}。尚未確認釋放，系統會繼續核對。</p>}
     {progressRetryLabel(cleanup) && !['failed','succeeded','needs_input'].includes(cleanup.status) && <p>{progressRetryLabel(cleanup)}</p>}
     {progressReasonLabel(cleanup) && <p>{progressReasonLabel(cleanup)}</p>}
    </>}
   </section>}
   {operation && ['failed','needs_input'].includes(operation.status) && progressReasonLabel(operation) && <p role="alert" className="experiment-error-summary">{progressReasonLabel(operation)}</p>}
   {explicitProgress && operation?.status === 'waiting_evidence' && !stale && <p role="status">正在等待：{progressWaitingLabel(operation)}。尚未取得證據不代表 UE 連線失敗。</p>}
   {explicitProgress && operation && !stale && progressRetryLabel(operation) && <p className="text-slate-500">{progressRetryLabel(operation)}</p>}
   {data.error && (observationUnavailable ? <div role={waitingForObservation ? 'status' : 'alert'} className={waitingForObservation ? 'rounded bg-slate-50 p-2 text-slate-600' : 'rounded bg-amber-50 p-2 text-amber-900'}>
    <p>目前尚無可驗證的原生連線觀測，UE 接入結果尚待確認。{waitingForObservation ? '畫面會持續更新連線進度。' : ''}</p>
    <details className="mt-1"><summary className="cursor-pointer">觀測診斷</summary><p>診斷代碼：{data.error.code}</p></details>
   </div> : <div role="alert" className={failed ? 'experiment-error-summary' : 'experiment-wait-note'}><p>{data.error.detail || '後端回報接入驗證異常，尚未確認連線成功。'}</p><p>可展開下方連線紀錄查看原因；重新啟動前需先停止並確認資源釋放。</p></div>)}
   <details className="experiment-connection-details"><summary>連線紀錄與診斷 · {data.ues.length} 位裝置</summary>
    {data.error && <p className="my-2 text-slate-500">診斷代碼：{data.error.code}</p>}
    <p className="my-2 text-slate-500">核准 gNB {data.counts.approvedGnb ?? '—'} · 原生觀測 {time(data.observedAt)}</p>
    <p className="my-2 text-slate-500">包含全部指定 UE；未知表示尚無有效證據。低接收速率不等同於連線失敗。</p>
    <p className="my-2 text-slate-500">原生紀錄為目前容器最近的連線事件摘要，每個 UE 最多 128 行；本頁持續保留已取得事件，重新整理後會重新讀取目前可用紀錄。</p>
    {data.logSourceError && <p className="text-amber-800">原生連線紀錄暫時無法讀取；不代表 UE 已失敗。</p>}
    <ol className="space-y-2">{[...data.ues].sort((a,b)=>a.deviceId.localeCompare(b.deviceId)).map(ue => <li key={ue.deviceId} className="rounded border p-2" data-testid="ue-connection-row">
     <b>{ue.deviceId} · {ueStages[ue.status]}</b><p>預計 gNB：{ue.expectedGnbId ?? '待確認'} · 實際 gNB：{ue.actualGnbId ?? '尚未確認'}</p>
     <p>RAN 連線紀錄：{ue.ranConnected === true ? '曾連接 RAN 控制平面' : '尚無紀錄'} · 5G 註冊：{verified(ue.registered)} · PDU：{verified(ue.pduEstablished)}</p><p>UL／DL 流量：{verified(ue.trafficStarted)} · 接收窗口：{verified(ue.receiverVerified)}</p>
     <p className="text-slate-500">觀測時間：{time(ue.observedAt)}{ue.podName ? ` · Pod：${ue.podName}` : ''}</p>
     {ue.logError && <p className="text-amber-800">此 UE 的原生紀錄暫不可讀取，等待下一次更新。</p>}
     {ue.logs.length > 0 && <ul className="mt-1 space-y-1 font-mono">{[...new Map([...state.logs.filter(log=>log.deviceId===ue.deviceId),...ue.logs].map(log=>[log.id,log])).values()].sort((a,b)=>connectionTimeMs(a.timestamp)-connectionTimeMs(b.timestamp)||a.id.localeCompare(b.id)).map(log=><li key={log.id} className="break-words">{time(log.timestamp)} [{log.level}] {log.message}</li>)}</ul>}
    </li>)}</ol>
    <h4 className="mt-3 font-semibold">情境事件紀錄</h4><ol className="mt-1 max-h-80 space-y-1 overflow-auto font-mono">{state.logs.map(log=><li key={log.id} className="break-words">{time(log.timestamp)} [{log.level}] {log.deviceId ? `${log.deviceId} · ` : ''}{log.message}</li>)}</ol>
    {state.more && <p className="mt-2 text-slate-500">紀錄超過單次載入範圍；既有紀錄已保留，下一次更新重新核對目前可用紀錄。</p>}
   </details>
  </>}
 </section>
}
