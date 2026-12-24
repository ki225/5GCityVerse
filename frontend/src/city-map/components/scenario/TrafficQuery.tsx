import {useState,type FormEvent} from 'react'
import {api} from '../../../services/apiPaths'
import {sessionHeaders} from '../../../services/browserSession'
import {workspaceRequest} from '../../../services/intent/cityDemandWorkspace'

type TrafficResult={
  schemaVersion:string;roundId:string;demandId:string;road:string;stage:string
  application:{answer:string;status:string}
  assignments?:{task:string;agent:string|null}[]
  references?:{id:string;document:string;version:string;clause:string;url:string;guidance:string}[]
  network:{measurementState:'met'|'not_met'|'undecided';observedAt?:string}
}
const states={met:'達標',not_met:'未達標',undecided:'待驗證'}

export function TrafficQuery({roundId,demandId,ueId}:{roundId:string;demandId:string;ueId:string}){
  const [report,setReport]=useState(false)
  const [busy,setBusy]=useState(false)
  const [result,show]=useState<TrafficResult|null>(null)
  const [failed,fail]=useState(false)
  async function submit(event:FormEvent<HTMLFormElement>){
    event.preventDefault()
    const fields=new FormData(event.currentTarget)
    const road=String(fields.get('road')).trim()
    if(!road||busy)return
    setBusy(true);fail(false);show(null)
    try{
      const observation=report?{speedKmh:Number(fields.get('speed')),congestedBelowKmh:Number(fields.get('threshold')),
        observedAt:new Date(String(fields.get('observed'))).toISOString()}:undefined
      const value=await workspaceRequest(api.trafficQuery,{method:'POST',headers:sessionHeaders(),body:JSON.stringify({roundId,demandId,road,observation})}) as TrafficResult
      if(value?.schemaVersion!=='cityverse.traffic-query/v1'||value.roundId!==roundId||value.demandId!==demandId||
        value.road!==road||typeof value.application?.answer!=='string'||!Object.prototype.hasOwnProperty.call(states,value.network?.measurementState))throw Error()
      show(value)
    }catch{fail(true)}finally{setBusy(false)}
  }
  return <details className="board-decision"><summary>道路壅塞查詢 · {ueId}</summary>
    <form onSubmit={submit} onChange={()=>{show(null);fail(false)}}>
      <fieldset disabled={busy} className="traffic-query">
        <label>路段 <input name="road" required maxLength={120} placeholder="輸入路段名稱"/></label>
        <label className="traffic-toggle"><input type="checkbox" checked={report} onChange={e=>setReport(e.target.checked)}/>提供現場觀測</label>
        {report&&<>
          <label>觀測時間 <input name="observed" type="datetime-local" required/></label>
          <label>車速 km/h <input name="speed" type="number" min="0" max="300" step="any" required/></label>
          <label>低於此速率判為壅塞 km/h <input name="threshold" type="number" min="0.1" max="300" step="any" required/></label>
        </>}
        <button type="submit" className="events-link">{busy?'查詢中…':'查詢路況與承載品質'}</button>
      </fieldset>
    </form>
    {failed&&<p role="alert">無法查詢，請確認服務需求與輸入資料。</p>}
    {result&&<div role="status"><p>{result.road} · {result.application.answer}</p>
      <p>網路承載 · {ueId} · {states[result.network.measurementState]}{result.stage!=='running'?'（歷史）':''}
        {result.network.observedAt&&' · '+new Date(result.network.observedAt).toLocaleString('zh-TW')}</p>
      <small>{result.assignments?.map(a=>(a.task==='road_congestion'?'路況':'承載')+' · '+(a.agent??'無適任角色')).join('　')}</small>
      {result.references?.length&&<details><summary>規格與研究依據 · 下載原文</summary>
        {result.references.map(r=><p key={r.id}><a className="events-link" target="_blank" rel="noopener noreferrer"
          href={r.url.startsWith('https://www.3gpp.org/ftp/Specs/archive/')?r.url:undefined}>
          {r.document} V{r.version} §{r.clause}</a> · {r.guidance}</p>)}
      </details>}</div>}
  </details>
}
