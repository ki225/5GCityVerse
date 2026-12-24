import {useEffect,useState} from 'react'
import {useRoundList} from '../../../onprem/components/OnpremRuntime/results/useRoundEvents'
import {roundLabel} from '../../../onprem/services/evidence/roundEvents'
import {actionLabels} from '../../../i18n/terms'
import {policyName} from '../../../services/intent/cityDemandWorkspace'
import {readObservationView,type AgentStep,type RoundDecision,type RoundObservability} from '../../../onprem/services/evidence/roundObservability'

const roles:Record<string,string>={service:'服務品質',ran:'無線接取 RAN',core:'核心網路 Core'}
const phases:Record<string,string>={brief:'需求分析',propose:'提出方案',review:'審查提案',revise:'修正提案',review_revision:'複審',
  deciding:'收集網路資料',discussed:'分析候選方案',negotiated:'仲裁與安全檢查',applying:'正在套用',applied:'已套用',measured:'量測完成',failed:'執行失敗',cancelled:'已取消'}
const results:Record<string,string>={improved:'目標 UE 改善',mixed:'目標 UE 有升有降','no-improvement':'目標 UE 未見整體改善',incomparable:'目標 UE 無法比較',not_measured:'未量測'}
const errors:Record<string,string>={provider_http_401:'模型認證失敗（401）',provider_http_403:'模型存取被拒（403）',provider_http_429:'模型額度或頻率受限（429）'}
const skips:Record<string,string>={negotiation_failed:'協商失敗，未變更',negotiation_timeout:'協商逾時，未變更',negotiation_incomplete:'部分代理失敗，未變更',insufficient_samples:'樣本不足，未變更',qos_state_changed:'狀態已變更，未變更'}
const metric:Record<string,string>={rate:'速率',rtt_p95:'RTT p95',loss:'遺失率',none:'其他'}
const severity:Record<string,string>={critical:'嚴重',major:'主要',minor:'輕微'}

/** The recorded stage of a decision that is still being made; undefined once it ended. */
export const decidingStage=(d?:RoundDecision)=>
  d&&['deciding','discussed','negotiated'].includes(d.phase??'')?phases[d.trace?.pending||d.phase!]:undefined

export function decisionStatus(d:RoundDecision){
  const label=d.action?(actionLabels[d.action]??d.action):''
  const failure=d.trace?.steps?.find(s=>s.error)?.error
  const phase=d.trace?.pending||d.phase||''
  const result=d.measurementState==='awaiting_interval'?'量測中':d.measurementState==='round_ended'?'量測未完成':results[d.outcome??'']
  const state=d.applied?'已套用':d.evidence?.validationError?'安全檢查未通過'
    :d.action==='hold'?[skips[d.skipReason??'']??'本輪不操作',failure&&(errors[failure]??failure)].filter(Boolean).join(' · '):phases[phase]??phase
  return ['第 '+(d.cycle+1)+' 輪',label,state,result,d.impact?.status==='insufficient'&&'全城樣本不足'].filter(Boolean).join(' · ')
}

function Step({step:s,decision:d}:{step:AgentStep;decision:RoundDecision}){
  const candidate=(id:string)=>{
    const c=d.evidence?.candidates?.find(c=>c.id===id)
    return [id,c?.ueId,c&&(actionLabels[c.kind]??c.kind)].filter(Boolean).join(' · ')
  }
  const recipient=s.phase==='brief'?'網路提案方':s.agent==='service'?'仲裁器':s.proposals?.length?'服務品質':null
  return <article className="agent-step" data-running={s.running} data-error={!!s.error}>
    <header><strong>{roles[s.agent]??s.agent}</strong> {phases[s.phase]??s.phase}
      <small>{s.running?'處理中':[s.model,s.requests!=null&&s.requests+' 次請求',s.seconds!=null&&s.seconds+' 秒'].filter(Boolean).join(' · ')}</small></header>
    {!s.error&&!s.running&&<small>{recipient?'傳送至 '+recipient:'未提出變更'}</small>}
    {s.error&&<p role="alert">{errors[s.error]??s.error}</p>}
    {s.summary&&<p>{s.summary}</p>}
    {s.issues?.map((v,i)=><span className="agent-tag" key={i}>{v.ueId} · {metric[v.metric]} · {severity[v.severity]}</span>)}
    {s.proposals?.map(p=><p key={p.candidateId}><b>{candidate(p.candidateId)}</b>　{p.rationale}{p.expectedEffect&&<><br/>目標與預期效果　{p.expectedEffect}</>}</p>)}
    {s.reviews?.map((r,i)=><p key={i}><b data-alert={r.verdict!=='accept'}>{r.candidateId} · {r.verdict==='accept'?'同意':'反對'}</b>　{r.reason??r.reasonCode}</p>)}
    {s.tools?.length?<details open={s.running}><summary>工具請求 · {s.toolCount??s.tools.length} 次　{s.tools[0].name}{s.tools.length>1?' …':''}</summary>
      {s.tools.map((t,i)=><div key={i} data-alert={t.failed}>{t.name}　{t.blocked?'未執行':t.failed?'失敗':t.ms==null?'未記錄耗時':'完成 · '+t.ms+' ms'}</div>)}
      {s.toolCount!=null&&s.toolCount>s.tools.length&&<small>僅顯示前 {s.tools.length} 筆</small>}</details>
      :!s.running&&<small>{s.toolCount===0?'未呼叫工具':'缺少工具紀錄'}</small>}
  </article>
}

function value(key:string,n:number|null){
  if(n==null||!Number.isFinite(n))return '—'
  if(key==='app_received_bps')return (n/1e6).toFixed(2)+' Mbps'
  if(key==='app_probe_loss_ratio')return (n*100).toFixed(2)+'%'
  return n.toFixed(2)+' ms'
}

const bounds:Record<string,string>={FEASIBLE:'容量足夠',RECONFIGURATION_REQUIRED:'需要重新分配',INFEASIBLE:'需求超過來源速率',UNKNOWN:'資料不足'}
const indications:Record<string,string>={gnb_tc:'基地台壅塞',upf_tc:'UPF 壅塞',qer_drops:'QER 丟包'}
const percent=(n:number|null)=>n==null||!Number.isFinite(n)?'—':(100*n).toFixed(1)+'%'

function DecisionEvidence({assessment:a,impact:i}:RoundDecision){
  const f=a?.feasibility
  const complete=i&&i.status!=='insufficient'&&i.total>0&&i.compared===i.total
  const {before,after}=complete?i:{}
  return <>
    {f&&<details className="board-decision">
      <summary>速率需求 · {bounds[f.status]??f.status}{f.gapBps!=null&&f.gapBps>0&&' · 缺 '+(f.gapBps/1e6).toFixed(2)+' Mbps'}
        {a.route==='fast'?' · 快速調整':a.route==='hybrid_fallback'?' · 已改選替代方案':''}</summary>
      <p>容量估算僅比較發送速率、接收目標與基地台各方向的容量。</p>
      {Object.entries(f.hotspots??{}).map(([id,h])=><p key={id}>{id} 下輪預估負載 {percent(h.predictedUtilization)}</p>)}
      {f.restrictions?.map((r,n)=><p key={n}>{r.ueId} 限速 {r.capKbps} kbps · 已過 {r.decisionsSinceRestriction} 輪
        {r.recoveryCandidateId?' · 可恢復':r.escalationRequired?' · 仍未達標，需另尋方案':''}</p>)}
      {!!a.ranking?.length&&<div className="board-table"><table><thead><tr><th>候選</th><th>預估收益</th><th>降級代價</th><th>操作成本</th><th>淨分</th></tr></thead>
        <tbody>{a.ranking.map(r=><tr key={r.candidateId}><td>{r.candidateId} · {actionLabels[r.kind]??r.kind}</td>
          <td>{r.gain}</td><td>{r.harm}</td><td>{r.cost}</td><td>{r.score}</td></tr>)}</tbody></table></div>}
    </details>}
    {i&&<details className="board-decision">
      <summary>接收端實測 · {i.compared??'—'}/{i.total??'—'} 台可比較 · {before&&after?
        '加權達標率 '+percent(before.weightedFulfilment)+' → '+percent(after.weightedFulfilment):'缺少樣本，無法判斷全城成效'}
        {!!i.newViolations?.length&&<span data-alert> · 新未達標 {i.newViolations.length} 台</span>}
        {!!i.collateralUes?.length&&<span data-alert> · 其他受損 {i.collateralUes.length} 台</span>}</summary>
      {before&&after&&<p>加權滿足度 {percent(before.weighted)} → {percent(after.weighted)}
        {i.utilityDelta!=null&&<span data-alert={i.utilityDelta<0}>（{i.utilityDelta>0?'+':''}{(i.utilityDelta*100).toFixed(1)} 個百分點）</span>}
        {' · '}Jain 公平指數 {before.jain?.toFixed(3)??'—'} → {after.jain?.toFixed(3)??'—'} · 調整後最低 {after.worstUe} {percent(after.worst)}</p>}
      {i.affectedUeCount!=null&&<p>可觀測到顯著變化的 UE 共 {i.affectedUeCount} 台</p>}
      {i.violationUeSeconds!=null&&<p>觀測到的未達標時間合計 {i.violationUeSeconds.toFixed(1)} UE 秒</p>}
      {!!i.collateralUes?.length&&<p data-alert>其他受損 UE　{i.collateralUes.join('、')}</p>}
      {!!i.newViolations?.length&&<p data-alert>新未達標 UE　{i.newViolations.join('、')}</p>}
      {i.priorCpuPressurePercent!=null&&<p>調整前主機 CPU 壓力 {i.priorCpuPressurePercent.toFixed(1)}%</p>}
      {!!i.perUe?.length&&<div className="board-table"><table><thead><tr><th>UE</th><th>原滿足度</th><th>新滿足度</th><th>調整前可能瓶頸</th></tr></thead>
        <tbody>{i.perUe.map(r=><tr key={r.ueId}><td>{r.ueId}</td><td>{percent(r.before)}</td><td>{percent(r.after)}</td>
          <td>{[...new Set(r.priorSignals?.flatMap(s=>s.indications??[]).map(k=>indications[k]??k))].join('、')||'—'}</td></tr>)}</tbody></table></div>}
    </details>}
  </>
}

export function AgentHistory({data,active,stale}:{data?:RoundObservability|null;active:boolean;stale:boolean}){
  const rounds=useRoundList(true)
  const [selected,select]=useState('')
  const [archive,setArchive]=useState<RoundObservability>()
  const [failed,setFailed]=useState('')
  const [attempt,retry]=useState(0)
  const id=selected||data?.roundId||(!active&&rounds[0]?.roundId)||''
  const other=id&&id!==data?.roundId?id:''
  useEffect(()=>{
    if(!other)return
    const request=new AbortController()
    setFailed('')
    readObservationView(other,null,0,request.signal).then(v=>{if(!request.signal.aborted)setArchive(v.observability)})
      .catch(()=>{if(!request.signal.aborted)setFailed(other)})
    return ()=>request.abort()
  },[other,attempt])
  const record=other?(archive?.roundId===other?archive:null):data
  return <>
    <label className="events-round">場次
      <select value={id} onChange={e=>select(e.target.value===data?.roundId?'':e.target.value)}>
        {!id&&<option value="">{active?'讀取本場資料中…':'尚無場次'}</option>}
        {data?.roundId&&!rounds.some(r=>r.roundId===data.roundId)&&<option value={data.roundId}>{data.roundId}</option>}
        {other&&!rounds.some(r=>r.roundId===other)&&<option value={other}>{other}</option>}
        {rounds.map(r=><option key={r.roundId} value={r.roundId}>{roundLabel(r)}</option>)}
      </select>
    </label>
    {other&&!record?<p role="status">{failed===other
      ?<>讀取決策紀錄失敗　<button type="button" className="underline" onClick={()=>retry(n=>n+1)}>重試</button></>
      :'讀取決策紀錄中…'}</p>
      :<AgentPanel key={id} data={record} ended={!!other||!active} stale={!other&&stale}/>}
  </>
}

export function AgentPanel({data,ended,stale,expand}:{expand?:()=>void;data?:RoundObservability|null;ended:boolean;stale:boolean}){
  const [selected,select]=useState('')
  const rounds=data?.decisions??[], latest=rounds[rounds.length-1]
  const d=rounds.find(row=>row.id===selected)??latest
  const policy=d?.decisionPolicy??data?.city?.policy
  if(!d)return <p className="events-empty">{stale?'觀測中斷':ended?'沒有決策紀錄':'等待情境啟動與 UE 量測。樣本足夠後會顯示決策過程。'}</p>
  const {arbitration,totals}=d.evidence?.negotiation??{}
  // Historical rounds stored source as a plain string and kept the protocol only in the negotiation evidence.
  const models=Array.isArray(d.source?.models)?d.source.models.filter(m=>m&&typeof m==='object'):[]
  const protocol=[d.source?.protocol,(d.evidence?.negotiation as {protocol?:unknown}|undefined)?.protocol].find(p=>p&&typeof p==='string') as string|undefined
  const trace=d.trace, receipt=trace?.receipt
  return <div className="city-board agent-panel">
    <header><strong>{ended?'已結束 · ':stale?'資料中斷 · ':''}{policy?policyName(policy):'決策紀錄'}　{decisionStatus(d)}</strong>
      {(d.source||protocol)&&<span>模型 {models.map(m=>m.reported??(m.requested??'未記錄')+'（請求值）').join('、')||'無紀錄'} · 協定 {protocol??'無紀錄'}</span>}
      {totals&&<span>{totals.seconds} 秒 · 模型 {totals.modelCalls} 次 · 工具請求 {totals.toolCalls} 次 · 輸入 / 輸出 {totals.inputTokens} / {totals.outputTokens} tokens{totals.attemptsWithoutUsage?'（用量不完整）':''}</span>}</header>
    <nav className="events-chips" aria-label="決策輪次">
      {expand&&<button onClick={expand}>展開全頁 ↗</button>}
      <button aria-pressed={d===latest} onClick={()=>select('')}>跟隨最新</button>
      {rounds.slice(0,-1).map(r=><button key={r.id} aria-pressed={r===d} onClick={()=>select(r.id)}>第 {r.cycle+1} 輪 · {actionLabels[r.action??'']??r.outcome}</button>)}
    </nav>
    {(arbitration||d.reason||d.evidence?.validationError)&&<section className="board-decision">
      {arbitration&&<b>{d.assessment?.route==='hybrid_fallback'?'原仲裁選擇（已改選）':'仲裁選擇'} {arbitration.candidateId}　{arbitration.reason}</b>}
      {d.evidence?.validationError&&<p role="alert">{d.evidence.validationError}</p>}
      {d.reason&&d.reason!==arbitration?.reason&&<p>{d.reason}</p>}
    </section>}
    <DecisionEvidence {...d}/>
    {trace===null&&<p className="events-notice">此輪僅顯示摘要，未載入協商及逐項量測明細。</p>}
    {d.applied&&receipt&&<section>
      {receipt.actualGnbId&&<p>執行回讀　{receipt.ueId} · {receipt.actualGnbId} · 應用站點 {receipt.applicationSite}</p>}
      {receipt.slotId&&<p>執行回讀　{receipt.slotId} · {receipt.site} · {receipt.state}</p>}
      {receipt.beforeAmbrKbps&&receipt.afterAmbrKbps&&<p>會話 AMBR 回讀（上行 / 下行 kbps）　
        {receipt.beforeAmbrKbps.ul} / {receipt.beforeAmbrKbps.dl} → {receipt.afterAmbrKbps.ul} / {receipt.afterAmbrKbps.dl}</p>}
    </section>}
    {trace?.timedOut&&<p className="events-notice">量測逾時，僅列出有足夠樣本的 UE，無法判定整體成效。</p>}
    {trace?.comparisons?.length?<><p>本次調整前後的量測窗口。全城達標狀態另依近期量測與連續確認判定。</p><div className="board-table"><table><thead><tr><th>UE</th><th>指標</th><th>調整前</th><th>調整後</th><th>目標</th></tr></thead>
      <tbody>{trace.comparisons.map((m,index)=><tr key={m.ue+m.metric+index}><td>{m.ue}</td><td>{m.metric==='app_rtt_ms'?'RTT p95':m.metric==='app_received_bps'?'接收速率':'探測遺失率'}</td>
        <td>{value(m.metric,m.before)}</td><td data-alert={m.metAfter===false}>{value(m.metric,m.after)}</td><td>{value(m.metric,m.target)}</td></tr>)}</tbody></table></div></>:null}
    {!!trace?.steps?.length&&<div className="agent-thread">{trace.steps.map((s,i)=>
      <Step key={d.id+i} step={s} decision={d}/>)}</div>}
  </div>
}
