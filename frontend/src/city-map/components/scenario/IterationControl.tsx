import {useRef,useState} from 'react'
import {useSystemState} from '../../context/useSystemState'
import {effectiveAllowed,systemStateStore} from '../../../services/systemState'
import {api} from '../../../services/apiPaths'
import {sessionHeaders} from '../../../services/browserSession'
import {WorkspaceError,workspaceRequest} from '../../../services/intent/cityDemandWorkspace'
import {apiBaseUrl} from '../../../services/runtimeConfig'
import type {RoundObservability} from '../../../onprem/services/evidence/roundObservability'

const errors:Record<string,string>={
  'scenario.operator_denied':'請使用有協商控制權限的身分，或重新輸入有效的操作憑證。',
  'scenario.operator_unavailable':'未取得操作權限。請管理員設定操作憑證或授予協商控制權限。',
  'scenario.secure_control_required':'操作憑證僅能透過 HTTPS 或直連本機使用。',
  'scenario.unconfirmed_write':'尚有操作或量測待核對，無法恢復。',
  'scenario.evidence_not_ready':'尚缺近期且穩定的量測，請核對服務品質後再試。',
  'scenario.control_changed':'控制狀態已變更，請查看最新一輪。',
}
function secure(url:URL){
  return url.protocol==='https:'||(url.protocol==='http:'&&['localhost','127.0.0.1','[::1]'].includes(url.hostname))
}

export function IterationControl({data,stale}:{data:RoundObservability;stale:boolean}){
  const snapshot=useSystemState()
  const {state}=snapshot
  const [reviewed,acknowledge]=useState(false)
  const credential=useRef<HTMLInputElement>(null)
  const [error,setError]=useState('')
  const [status,setStatus]=useState<'ready'|'pending'|'confirmed'|'failed'>('ready')
  const {roundId,generation,iterationControl:control,humanHandoff:incident}=data
  if(!control)return null
  const paused=control.paused||!!incident
  const blocked=incident&&!['verification_timeout','target_regression','peer_regression'].includes(incident.reasonCode)
  const allowed=effectiveAllowed(snapshot)
  const canUseToken=typeof location!=='undefined'&&secure(new URL(location.href))
    &&secure(new URL(apiBaseUrl()+api.iterationControl,location.href))
  const canChange=!stale&&state?.scenario.roundId===roundId&&state.scenario.stage==='running'
    &&(paused?allowed.retryAi:allowed.stop)&&(!incident||(!blocked&&reviewed))
    &&status!=='pending'&&status!=='confirmed'
  async function change(){
    if(!canChange||!control||!state)return
    setStatus('pending');setError('')
    try{
      const headers=sessionHeaders()
      if(canUseToken&&credential.current?.value){
        headers.Authorization='Bearer '+credential.current.value
        credential.current.value=''
      }
      const result=await workspaceRequest(api.iterationControl,{method:'POST',headers,body:JSON.stringify({
        operation:paused?'resume':'pause',roundId,generation,stateRevision:state.stateRevision,
        controlRevision:control.revision,handoffOperationId:incident?.operationId,
      })}) as {schemaVersion:string;roundId:string;revision:number;paused:boolean}
      if(result.schemaVersion!=='cityverse.iteration-control/v1'||result.roundId!==roundId||
        result.revision!==control.revision+1||result.paused!==!paused)throw Error()
      setStatus('confirmed')
    }catch(e){
      setError((e instanceof WorkspaceError&&errors[e.code])||'尚未確認變更，請檢查最新控制狀態與量測。')
      setStatus('failed')
    }finally{void systemStateStore.refresh()}
  }
  return <section className="board-decision">
    <b>{incident?'等待人工處理':paused?'自動協商已暫停':'自動協商控制'}</b>
    {incident&&<p>{incident.reason} 操作編號 {incident.operationId}</p>}
    {blocked?<p>寫入或回復結果仍待確認，已停用自動恢復。請先核對網路狀態。</p>:<>
      <p>需要協商控制權限。已驗證的操作員可直接操作。</p>
      {canUseToken?<label>操作憑證 <input ref={credential} type="password" autoComplete="off" maxLength={130}
        className="rounded border px-2 py-1" disabled={status==='pending'||status==='confirmed'} placeholder="僅用於此次操作"/></label>
        :<small>{errors['scenario.secure_control_required']}</small>}
      {incident&&<label><input type="checkbox" checked={reviewed} onChange={e=>acknowledge(e.target.checked)}/> 已檢查此操作與受影響的服務</label>}
      <button type="button" className="events-link" disabled={!canChange} onClick={change}>
        {status==='pending'?'處理中…':status==='confirmed'?'已受理，等待更新':paused?'重新檢查並恢復協商':'暫停自動協商'}</button>
      <small>{paused?' 恢復需有近期且穩定的量測，沿用原輪數上限。':' 暫停後仍持續量測，已開始的網路操作會完成確認。'}</small>
    </>}
    {status==='failed'&&<p role="alert">{error}</p>}
  </section>
}
