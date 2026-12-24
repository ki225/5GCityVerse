import {useEffect,useState} from 'react'
import {api,withQuery} from '../../../services/apiPaths'
import {scenarioRead} from '../../../onprem/services/onpremScenarios'
import type {RoundDecision} from '../../../onprem/services/evidence/roundObservability'
import {GatewayCalls} from './GatewayCalls'

const phases:Record<string,string>={brief:'服務需求',propose:'提案',review:'服務審查',cross_review:'跨域審查',
  revise:'修訂',review_revision:'修訂審查',cross_review_revision:'跨域複審',arbitrate:'仲裁',hold:'維持現狀',
  execute:'執行',verify:'接收端驗證'}
type Step={phase:string;agent?:string;at?:number|string;seconds?:number;failed?:boolean;candidateId?:string
  proposed?:string[];reviews?:{candidateId:string;verdict:string}[];issues?:number
  accepted?:boolean|null;applied?:boolean|null;effective?:boolean|null;fulfilled?:boolean|null;missing?:number}
type History={schemaVersion:string;roundId:string;decisionId:string;timeline:Step[]
  checkpoints?:{phase:string;at:number;calls:number}[]
  contributions?:Record<string,{uniqueEvidence:number;kinds:Record<string,number>;changedWinner:boolean}>}
const checked=(v?:boolean|null)=>v==null?'未知':v?'是':'否'

function StepResult({step:s}:{step:Step}){
  if(s.failed)return <>未完成</>
  if(s.phase==='brief')return <>發現 {s.issues??0} 項問題</>
  if(s.phase==='execute')return <>受理 {checked(s.accepted)} · 套用 {checked(s.applied)}</>
  if(s.phase==='verify')return <>資料面生效 {checked(s.effective)} · 服務履行 {checked(s.fulfilled)}{s.missing?' · 待驗證 '+s.missing+' 項':''}</>
  if(s.phase==='arbitrate')return <>選出 {s.candidateId}</>
  if(s.phase==='hold')return <>未執行變更</>
  if(s.phase==='propose'||s.phase==='revise')return <>{s.proposed?.join('、')||'未提案'}</>
  return <>{s.reviews?.map(r=>r.candidateId+(r.verdict==='object'?' 異議':' 接受')).join('、')||'無審查紀錄'}</>
}

function HistoryView({roundId,decision,decisions}:{roundId:string;decision:RoundDecision;decisions:RoundDecision[]}){
  const [record,setRecord]=useState<History|null>(null)
  const [failed,fail]=useState(false)
  const [reload,refresh]=useState(0)
  const id=decision.id
  const attributed=decisions.filter(d=>d.winnerChanges!==undefined)
  useEffect(()=>{
    const controller=new AbortController()
    fail(false)
    scenarioRead<History>(withQuery(api.decisionHistory,{roundId,decisionId:id}),controller.signal,'no-store').then(value=>{
      if(value.schemaVersion!=='cityverse.decision-history/v1'||value.roundId!==roundId||value.decisionId!==id||!Array.isArray(value.timeline))throw Error()
      if(!controller.signal.aborted)setRecord(value)
    }).catch(()=>{if(!controller.signal.aborted)fail(true)})
    return ()=>controller.abort()
  },[roundId,id,decision.phase,reload])
  return <>
    <button className="events-link" type="button" onClick={()=>refresh(i=>i+1)}>更新紀錄</button>
    {failed?<p role="alert">此輪決策紀錄暫時無法載入。</p>:!record?<p>讀取中…</p>:<>
      {!!record.checkpoints?.length&&<small>已保存的協商階段 · {record.checkpoints.map(c=>
        phases[c.phase]+' '+new Date(c.at).toLocaleTimeString('zh-TW',{hour12:false})+'（'+c.calls+' 次調用）').join(' → ')}</small>}
      {record.timeline.length?<ol className="list-decimal pl-5">{record.timeline.map((s,i)=><li key={i}>
        <strong>{phases[s.phase]??'其他流程'}</strong> {s.agent}
        {s.at&&<small> · {new Date(typeof s.at==='number'?s.at*1000:s.at).toLocaleTimeString('zh-TW',{hour12:false})}</small>}
        {s.seconds!=null&&<small> · {s.seconds.toFixed(2)} 秒</small>}
        <div><StepResult step={s}/></div>
      </li>)}</ol>:<p>尚無可顯示的階段紀錄。</p>}
      {record.contributions&&<>
        <h3>角色貢獻</h3>
        <div className="board-table"><table><thead><tr><th>角色</th><th>本輪獨有證據</th><th>改變本輪勝出選擇</th><th>累計改變次數</th></tr></thead>
          <tbody>{Object.entries(record.contributions).map(([role,r])=><tr key={role}>
            <td>{role}</td><td>{r.uniqueEvidence} 筆<small>{Object.entries(r.kinds).map(([k,n])=>k+' × '+n).join('、')}</small></td>
            <td>{r.changedWinner?'是':'否'}</td>
            <td>{attributed.length?attributed.filter(d=>d.winnerChanges?.includes(role)).length+' / '+attributed.length:'無歷史統計'}</td>
          </tr>)}</tbody>
        </table></div>
        <small>以來源、統計口徑與內容去重。僅計入有紀錄的最終異議或修訂，各角色可能共同促成同一改變。實際服務效果以接收端驗證為準。</small>
      </>}
    </>}
  </>
}

export function DecisionTimeline({roundId,decisions}:{roundId:string;decisions:RoundDecision[]}){
  const [selected,select]=useState('')
  const [open,setOpen]=useState(false)
  const decision=decisions.find(d=>d.id===selected)??decisions[decisions.length-1]
  if(!decision)return null
  return <details className="board-decision" onToggle={e=>setOpen(e.currentTarget.open)}>
    <summary>協商與執行時間軸 · 第 {decision.cycle+1} 輪</summary>
    {open&&<>
      <label>決策輪次 <select value={selected} onChange={e=>select(e.target.value)}>
        <option value="">跟隨最新決策</option>
        {decisions.map(d=><option key={d.id} value={d.id}>第 {d.cycle+1} 輪</option>)}
      </select></label>{' '}
      <HistoryView key={decision.id} roundId={roundId} decision={decision} decisions={decisions}/>
      <GatewayCalls key={'calls-'+decision.id} roundId={roundId} decisionId={decision.id}/>
    </>}
  </details>
}
