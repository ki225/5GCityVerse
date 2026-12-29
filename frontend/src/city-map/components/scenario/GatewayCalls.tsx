import {useEffect,useState} from 'react'
import {api,withQuery} from '../../../services/apiPaths'
import {scenarioRead} from '../../../onprem/services/onpremScenarios'

type Entry={callId:string;parentCallId?:string;attemptId?:string;event:string;sourceCallId?:string;traceId?:string
  agent?:string;phase?:string;kind?:string;name?:string;outcome?:string;reason?:string;ms?:number
  number?:number;transport?:string;target?:string;retry?:number;inputTokens?:number;outputTokens?:number}
type Page={status:string;events:Entry[];nextCursor:number;hasMore:boolean}
type Response={schemaVersion:string;roundId:string;decisionId:string;gateway:Page}
const states:Record<string,string>={success:'成功',denied:'拒絕',failed:'失敗',cache_hit:'快取命中',timeout:'逾時',cancelled:'取消'}
const status=(r:Entry)=>(states[r.outcome??'']??'未收到完成紀錄')+(r.ms==null?'':' · '+r.ms+' ms')+(r.reason?' · '+r.reason:'')

function CallList({rows}:{rows:Entry[]}){
  const calls=new Map<string,Entry>(),attempts=new Map<string,Map<string,Entry>>()
  for(const row of rows){
    if(!row.attemptId){calls.set(row.callId,row);continue}
    if(!calls.has(row.callId))calls.set(row.callId,{callId:row.callId,event:'missing'})
    if(!attempts.has(row.callId))attempts.set(row.callId,new Map())
    attempts.get(row.callId)!.set(row.attemptId,row)
  }
  return <div className="board-table"><table>
    <thead><tr><th>角色與階段</th><th>Gateway 調用</th><th>處理結果</th><th>下游請求</th></tr></thead>
    <tbody>{Array.from(calls.values(),row=><tr key={row.callId}>
      <td>{row.agent??'系統'} · {row.phase??row.kind??'未記錄'}</td>
      <td>{row.name??'未記錄'}<details><summary>{row.callId.slice(0,8)}…</summary>調用 {row.callId}
        {row.parentCallId&&<small>上層 {row.parentCallId}</small>}{row.sourceCallId&&<small>快取來源 {row.sourceCallId}</small>}
        {row.traceId&&<small>Trace {row.traceId}</small>}</details></td>
      <td>{status(row)}{row.inputTokens!=null&&<small>Token · 輸入 {row.inputTokens} / 輸出 {row.outputTokens??'—'}</small>}</td>
      <td>{attempts.has(row.callId)?Array.from(attempts.get(row.callId)!.values(),a=><details key={a.attemptId}>
        <summary>#{a.number} {a.transport} · {a.target} · {status(a)}</summary>
        <small>重試 {a.retry??0} · 請求 {a.attemptId}</small>
      </details>):'未記錄外部請求'}</td>
    </tr>)}</tbody>
  </table></div>
}

export function GatewayCalls({roundId,decisionId}:{roundId:string;decisionId:string}){
  const [open,setOpen]=useState(false)
  const [page,setPage]=useState<Page|null>(null)
  const [cursor,load]=useState(0)
  const [error,fail]=useState(false)
  useEffect(()=>{
    if(!open)return
    const controller=new AbortController()
    fail(false)
    scenarioRead<Response>(withQuery(api.decisionHistory,{roundId,decisionId,callsAfter:cursor}),controller.signal,'no-store').then(value=>{
      const next=value.gateway
      if(value.schemaVersion!=='cityverse.decision-history/v1'||value.roundId!==roundId||value.decisionId!==decisionId||
        next?.status!=='available'||!Array.isArray(next.events)||next.events.some(e=>!e||typeof e.callId!=='string')||
        !Number.isSafeInteger(next.nextCursor)||next.nextCursor<cursor||typeof next.hasMore!=='boolean'||
        (next.hasMore&&next.nextCursor===cursor))throw Error()
      if(!controller.signal.aborted)setPage(previous=>({...next,events:cursor&&previous?[...previous.events,...next.events]:next.events}))
    }).catch(()=>{if(!controller.signal.aborted)fail(true)})
    return ()=>controller.abort()
  },[open,roundId,decisionId,cursor])
  return <details className="board-decision" onToggle={e=>{
    setOpen(e.currentTarget.open)
    if(!e.currentTarget.open){setPage(null);load(0)}
  }}>
    <summary>Gateway 調用與下游請求</summary>
    {open&&<>
      <small>顯示目前保留的紀錄。寫入延遲或保留期限可能造成缺漏。</small>
      {page?.events.length?<CallList rows={page.events}/>:!error&&<p>{page?'此決策沒有可讀紀錄。':'讀取中…'}</p>}
      {error?<p role="alert">暫時無法讀取調用紀錄，請重新展開。</p>:page?.hasMore&&
        <button type="button" className="events-link" disabled={cursor===page.nextCursor} onClick={()=>load(page.nextCursor)}>載入更多</button>}
    </>}
  </details>
}
