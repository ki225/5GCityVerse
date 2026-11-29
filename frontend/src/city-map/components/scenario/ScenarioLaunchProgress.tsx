import { useOnpremScenario } from '../../../onprem/components/OnpremRuntime/ScenarioContext'
import { useScenarioFlow } from '../../../onprem/components/OnpremRuntime/ScenarioFlowContext'
import { mayCancelQueuedSubmission, mayStopCurrentRound } from '../../../onprem/services/scenarioStop'
import { UeConnectionProgressView } from './UeConnectionProgressPanel'
import { useEffect, useRef } from 'react'

export function ScenarioLaunchProgress() {
 const flow = useScenarioFlow(), adapter = useOnpremScenario()!
 const panel = useRef<HTMLElement>(null)
 useEffect(() => {
  if ((flow.reference || flow.pending || flow.uncertain) && flow.startedAt > 0 && Date.now() - flow.startedAt < 5000) {
   panel.current?.scrollIntoView({block:'nearest'})
   panel.current?.focus({preventScroll:true})
  }
 },[flow.startedAt])
 if (!flow.reference && !flow.pending && !flow.uncertain) return null
 const allocation = adapter.snapshot && flow.reference && adapter.snapshot.roundId === flow.reference.roundId
  ? adapter.snapshot.actions.find(action => action.kind === 'ue_allocation') as {requestedAt?: unknown} | undefined : undefined
 const serverStart = typeof allocation?.requestedAt === 'string' ? Date.parse(allocation.requestedAt) : 0
 const startedAt = Number.isFinite(serverStart) && serverStart > 0 ? serverStart : flow.startedAt
 const submissionStopped = Boolean(flow.queued && ['blocked','interrupted','cancelled'].includes(flow.queued.status))
 const displayNow = submissionStopped && flow.submissionStoppedAt > 0 ? flow.submissionStoppedAt : adapter.now
 const seconds = startedAt > 0 ? Math.max(0, Math.floor((displayNow - startedAt) / 1000)) : 0
 const stopProblem = flow.cleanupFailed || flow.stopLog?.key === flow.reference?.roundId && flow.stopLog?.status === 'failed'
 const mayStop = mayStopCurrentRound(flow.reference, adapter.snapshot, adapter.fresh && !adapter.blockingError && !adapter.error && !adapter.uncertain)
  || (!flow.reference && mayCancelQueuedSubmission(flow.queued))
 const stopControl = (testId: string) => (flow.reference || flow.queued) && <button type="button" data-testid={testId} disabled={!mayStop || flow.submitting || flow.stopping || flow.uncertain || (flow.cleanupFailed && !flow.cleanupRetryable)} onClick={() => void flow.stop()}>{flow.cleanupRetryable ? '重新確認並回收' : flow.cleanupFailed ? '資源回收失敗' : stopProblem && flow.stopping ? '停止未完成' : flow.stopping ? '停止中…' : flow.queued?.status === 'cancelled' ? '等待控制權釋放' : submissionStopped ? '結束這次請求' : '停止情境'}</button>
 return <section ref={panel} tabIndex={-1} className="experiment-launch" data-testid="scenario-launch-progress" aria-label="情境啟動進度">
  {(flow.reference || flow.queued) && <div className="experiment-mobile-controls">{stopControl('scenario-stop-mobile')}</div>}
  {flow.uncertain || !flow.reference ? <div className="experiment-launch-pending" role={submissionStopped ? 'alert' : 'status'} aria-live="polite">
   <div className="experiment-launch-heading">{!submissionStopped && <span className="experiment-spinner" aria-hidden="true"/>}<h3>{submissionStopped ? flow.queued?.status === 'cancelled' ? '提交已取消，等待收斂' : '情境啟動受阻' : flow.uncertain ? '正在確認提交結果' : flow.queued ? '已受理，等待啟動' : '正在送出情境'}</h3><span className="experiment-elapsed">{submissionStopped ? '本次等待' : '經過時間'} {Math.floor(seconds / 60)}:{String(seconds % 60).padStart(2, '0')}</span></div>
   <p>{flow.queued?.status === 'cancelled' ? '取消回條已確認；系統仍在核對控制權，暫勿再次提交。' : submissionStopped ? '這次請求已停止等待。需求草稿已保留；請先結束這次請求，再確認網路狀態。' : flow.uncertain ? '正在查詢這次請求的回條，請勿重複啟動。' : flow.queued ? '正在確認啟動條件，完成後會自動開始。' : '收到回條後，這裡會顯示裝置連線與流量進度。'}</p>
   {submissionStopped && flow.queued?.errorCode && <details><summary>查看原因</summary><p>診斷代碼：{flow.queued.errorCode}</p></details>}
   {!submissionStopped && seconds >= 30 && <p className="experiment-wait-note">等待較久，系統仍在確認這次請求；草稿已保留。</p>}
  </div> : <UeConnectionProgressView state={!flow.connection.progress || flow.connection.progress.roundId === flow.reference.roundId ? flow.connection : {progress:null, logs:[], receivedAt:0, fetching:true, error:false, more:false}} now={adapter.now} startedAt={startedAt} cleanupInLog={Boolean(flow.stopLog && flow.stopLog.key === flow.reference.roundId)}/>}
  <div className="experiment-launch-actions">
   <span role={stopProblem ? 'alert' : 'status'}>{stopProblem ? '停止尚未完成，請展開下方停止日誌查看原因。' : flow.stopping ? '正在確認本輪停止與清理狀態。' : mayStop ? flow.reference ? '伺服器已開放本輪正常結束。' : '尚未取得本輪控制權，可以取消排隊請求。' : flow.ready ? '連線與接收檢查已通過，但不代表 AI 准入；情境 AI 授權尚未配置。' : '可在全城服務需求建立下一個情境草稿；不修改目前情境。'}</span>
   
   {stopControl('scenario-stop')}
  </div>
  {flow.error && !flow.uncertain && <p role="alert" className="experiment-launch-error">{flow.error}</p>}
 </section>
}
