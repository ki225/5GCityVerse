import {useState} from 'react'
import {TrafficQuery} from './TrafficQuery'
import {DecisionTimeline} from './DecisionTimeline'
import {IntentStatus} from './IntentStatus'
import {IterationControl} from './IterationControl'
import {actionLabels} from '../../../i18n/terms'
import {policyName,useCases} from '../../../services/intent/cityDemandWorkspace'
import {failedMetricLabels,type RoundObservability,type RoundVerdict} from '../../../onprem/services/evidence/roundObservability'

const clock=(s?:string|null)=>s?new Date(s).toLocaleTimeString('zh-TW',{hour12:false}):'—'
const num=(v?:number|null,scale=1)=>v==null?'—':Number((v*scale).toFixed(2))
const pct=(v?:number|null)=>v==null?'—':num(v,100)+'%'
const states={met:'達標',not_met:'未達標',undecided:'待判定'}
const missing:Record<string,string>={no_targets:'無品質目標',no_measurement:'尚無量測',stale_measurement:'量測過期',no_rate:'暫無速率',no_echo_probe:'等待探測'}
const load:Record<string,string>={congested:'壅塞',marginal:'接近飽和',not_congested:'正常',unknown:'待量測'}
const nfState:Record<string,string>={ok:'正常',busy:'繁忙',saturated:'飽和',unknown:'待量測'}

export function VerdictSummary({verdict}:{verdict:RoundVerdict}){
  const {counts,perUe}=verdict
  const issue=perUe.find(d=>d.verdict==='not_met')
  return <span>達標 {counts.met}　未達標 {counts.not_met}　待判定 {counts.undecided}
    {issue&&<strong> · {issue.ueId} {issue.failedMetrics?.map(k=>failedMetricLabels[k]).join('、')}</strong>}</span>
}

export function CityDashboard({data,ended,stale}:{data?:RoundObservability|null;ended:boolean;stale:boolean}){
  const [selected,select]=useState('')
  const city=data?.city
  if(!data||!city?.demands.length)return <p className="events-empty">{stale?'城市觀測暫時中斷':'啟動情境後，這裡會顯示 UE 路徑、服務品質和決策。'}</p>
  const {demands,policy,sites,scale}=city
  const verdicts=new Map(data.verdict?.perUe.map(d=>[d.demandId,d]))
  const focus=demands.find(d=>d.demandId===selected)??demands.find(d=>verdicts.get(d.demandId)?.verdict==='not_met')??demands[0]
  const snapshot=data.decisions.find(d=>d.id===city.decisionId)
  const path=snapshot?.accessOptions?.[focus.demandId]
  const latest=data.decisions[data.decisions.length-1]
  const evidence=snapshot?.evidence
  return <div className="city-board" data-testid="city-dashboard">
    <header><b>{policyName(policy)} ·{ended?'結束快照':stale?'更新中斷，保留上次資料':'觀測時間'} {clock(data.observedAt)}</b>
      {data.verdict&&<VerdictSummary verdict={data.verdict}/>}</header>
    {!ended&&policy==='negotiate'&&data.iterationControl&&
      <IterationControl key={data.roundId+':'+data.iterationControl.revision+':'+(data.humanHandoff?.operationId??'')} data={data} stale={stale}/>}
    <div className="board-table"><table>
      <thead><tr><th>UE · 座標</th><th>需求 · 優先級</th><th>gNB → UPF → 應用站點</th><th>接收 / 目標 Mbps</th><th>RTT p95 / 上限 ms</th><th>探測遺失 / 上限 %</th><th>最新窗口</th><th>穩定判定 · 確認進度</th></tr></thead>
      <tbody>{demands.map(d=>{
        const v=verdicts.get(d.demandId)
        return <tr key={d.demandId} data-selected={d===focus}>
          <td><button type="button" className="events-link" aria-pressed={d===focus} onClick={()=>select(d.demandId)}>{d.ueId}</button>
            <small>{d.position?'('+Math.round(d.position.x)+', '+Math.round(d.position.y)+') m':'—'}</small></td>
          <td>{d.useCase?useCases[d.useCase]?.name:'自訂'} · {d.priority==='high'?'高':d.priority==='low'?'低':'一般'}
            <small>{d.direction?.toUpperCase()} {num(d.offeredBps,1e-6)} Mbps · {d.qualityLevel}</small></td>
          <td>{d.actualGnbId??'—'} → {d.upfId??'—'} → {d.applicationSite??'—'}
            <small>{d.pduEstablished?'PDU 已建立':d.state}{d.expectedGnbId&&d.expectedGnbId!==d.actualGnbId?' · 預期 '+d.expectedGnbId:''}</small></td>
          {(['rate','rtt_p95','loss'] as const).map(key=>{
            const m=v?.metrics?.find(r=>r.key===key)
            const factor=key==='rate'?1e-6:key==='loss'?100:1
            return <td key={key} data-alert={m?.met===false}>{num(m?.value,factor)} / {num(m?.target,factor)}
              <small>{m?.sampleCount??0} 筆{m?.met===false?' · '+failedMetricLabels[key]:''}</small></td>
          })}
          <td data-alert={v?.latest==='not_met'}>{v?.latest?states[v.latest]:'—'}<small>{clock(v?.observedAt)}</small></td>
          <td data-alert={v?.verdict==='not_met'} title={v?.reason??''}>{missing[v?.reason??'']??states[v?.verdict??'undecided']}
            <small>{v?.pending?'轉為'+states[v.pending]+(v.confirmation?' 尚需 '+v.confirmation.remaining+' 個窗口':' 待確認'):
              v?.latest&&v.latest!==v.verdict&&v.confirmation?'未越過遲滯門檻':v?.confirmation?'已確認':'—'}</small></td>
        </tr>
      })}</tbody>
    </table></div>
    <TrafficQuery key={data.roundId+':'+focus.demandId} roundId={data.roundId} demandId={focus.demandId} ueId={focus.ueId}/>
    <IntentStatus data={data} demandId={focus.demandId}/>
    <DecisionTimeline key={data.roundId} roundId={data.roundId} decisions={data.decisions}/>
    {latest&&latest!==snapshot&&<p>第 {latest.cycle+1} 輪 · {latest.reason||latest.outcome||'收集資料中'}</p>}
    {!snapshot?<p>等待第一輪資源觀測。每輪先收集流量和探測樣本。</p>:<>
      <h3>第 {snapshot.cycle+1} 輪 · {clock(snapshot.at)} 決策前快照</h3>
      <section className="board-decision">
        <b>{snapshot.action?(actionLabels[snapshot.action]??snapshot.action):snapshot.outcome==='failed'?'決策失敗':'決策中'} · {snapshot.applied?'已執行':snapshot.action==='hold'?'未變更':'尚未執行'}</b>
        {scale&&<b> · {scale.component} 就緒副本 {scale.before?.readyReplicas} → {scale.after?.readyReplicas}</b>}
        <p>{evidence?.validationError||snapshot.reason||evidence?.negotiation?.arbitration?.reason}</p>
      </section>
      <h3>{focus.ueId} · 站點比較 <small>點選上方 UE 切換。固定 {path?.currentGnbId??'gNB'}，模型 RTT 不含排隊，實測以上表為準。</small></h3>
      <div className="board-table"><table><thead><tr><th>站點</th><th>應用 Pod / 上限</th><th>CPU 請求 / 預算 m</th><th>記憶體 MiB</th><th>只移應用</th><th>UPF 與應用同站</th></tr></thead>
        <tbody>{Object.entries(sites??{}).map(([id,s])=>{
          const app=path?.siteOptions.find(o=>o.site===id)
          const upfs=path?.upfOptions?.filter(u=>u.site===id)
          return <tr key={id}><td>{id}{s.tier&&s.tier!==id?' · '+s.tier:''}{app?.current?'（當時位置）':''}</td>
            <td data-alert={s.applications>=s.maxApplications}>{s.applications} / {s.maxApplications}{s.unknown?' · 資料不足':''}</td>
            <td>{s.requestedMillicores??'—'} / {s.budgetMillicores??'—'}</td>
            <td>{num(s.requestedMemoryBytes,1/1048576)} / {num(s.budgetMemoryBytes,1/1048576)}</td>
            <td>{num(app?.modelRttMs)} ms</td><td>{upfs?.length?upfs.map(u=><div key={u.upfId}>{u.upfId} · {num(u.modelRttMsWithApp)} ms · {u.accepting?'負載 '+pct(u.utilization):u.deployed?'停止接入':'未部署'}</div>):'—'}</td>
          </tr>})}</tbody></table></div>
      <h3>gNB · 需求負載與實測壅塞</h3>
      <div className="board-strip">{Object.entries(snapshot.gnbLoad??{}).map(([id,g])=><span key={id} data-alert={g.bottleneck==='congested'}>{id} · {pct(g.utilization)} / {num(g.capacityMbps)} Mbps · {load[g.bottleneck??'unknown']}</span>)}</div>
      <h3>5GC 控制面 · Pod、CPU 使用率、節流比例</h3>
      <div className="board-strip">{city.nfs?.length?city.nfs.map(n=><span key={n.nf} data-alert={n.verdict==='saturated'}>{n.nf} × {n.pods} · {nfState[n.verdict]}<small>CPU {pct(n.cpuUtil)} · 節流 {pct(n.throttleRatio)}</small></span>):'暫無控制面量測'}</div>
    </>}
  </div>
}
