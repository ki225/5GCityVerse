import {useState} from 'react'
import {useSystemState} from '../../context/useSystemState'
import {effectiveAllowed,systemStateStore} from '../../../services/systemState'
import {api} from '../../../services/apiPaths'
import {sessionHeaders} from '../../../services/browserSession'
import {workspaceRequest} from '../../../services/intent/cityDemandWorkspace'
import type {RoundObservability} from '../../../onprem/services/evidence/roundObservability'

export function IterationControl({data,stale}:{data:RoundObservability;stale:boolean}){
  const snapshot=useSystemState()
  const {state}=snapshot
  const [reviewed,acknowledge]=useState(false)
  const [status,setStatus]=useState<'ready'|'pending'|'confirmed'|'failed'>('ready')
  const {roundId,generation,iterationControl:control,humanHandoff:incident}=data
  if(!control)return null
  const paused=control.paused||!!incident
  const blocked=incident&&!['verification_timeout','target_regression','peer_regression'].includes(incident.reasonCode)
  const allowed=effectiveAllowed(snapshot)
  const canChange=!stale&&state?.scenario.roundId===roundId&&state.scenario.stage==='running'
    &&(paused?allowed.retryAi:allowed.stop)&&(!incident||(!blocked&&reviewed))
    &&status!=='pending'&&status!=='confirmed'
  async function change(){
    if(!canChange||!control||!state)return
    setStatus('pending')
    try{
      const result=await workspaceRequest(api.iterationControl,{method:'POST',headers:sessionHeaders(),body:JSON.stringify({
        operation:paused?'resume':'pause',roundId,generation,stateRevision:state.stateRevision,
        controlRevision:control.revision,handoffOperationId:incident?.operationId,
      })}) as {schemaVersion:string;roundId:string;revision:number;paused:boolean}
      if(result.schemaVersion!=='cityverse.iteration-control/v1'||result.roundId!==roundId||
        result.revision!==control.revision+1||result.paused!==!paused)throw Error()
      setStatus('confirmed')
    }catch{setStatus('failed')}finally{void systemStateStore.refresh()}
  }
  return <section className="board-decision">
    <b>{incident?'等待人工處理':paused?'自動協商已暫停':'自動協商控制'}</b>
    {incident&&<p>{incident.reason} 操作編號 {incident.operationId}</p>}
    {blocked?<p>寫入或回復結果仍待確認，已停用自動恢復。請先核對網路狀態。</p>:<>
      {incident&&<label><input type="checkbox" checked={reviewed} onChange={e=>acknowledge(e.target.checked)}/> 已檢查此操作與受影響的服務</label>}
      <button type="button" className="events-link" disabled={!canChange} onClick={change}>
        {status==='pending'?'處理中…':status==='confirmed'?'已受理，等待更新':paused?'重新檢查並恢復協商':'暫停自動協商'}</button>
      <small>{paused?' 恢復需有近期且穩定的量測，沿用原輪數上限。':' 暫停後仍持續量測，已開始的網路操作會完成確認。'}</small>
    </>}
    {status==='failed'&&<p role="alert">尚未確認變更，請檢查最新控制狀態與量測。</p>}
  </section>
}
