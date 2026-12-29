import { terms } from '../../../i18n/terms'
import type {DiscussionView} from '../../../services/intent/discussion'
import {ManagedDecisionEvidence} from '../demand/ManagedDecisionEvidence'
import {verdictMeta} from '../../../theme/status'
import {AgentConversation} from '../../../components/LearningLab/AgentConversation'

const executionLabels = {not_started:'尚未執行',prepared:'已準備',authorized:'已授權',applying:'套用中',verifying:'驗證中',succeeded:'執行成功',partially_applied:terms.partialApplied,failed:'執行失敗',unknown:terms.checkActual}
const fulfilmentLabels = {not_measured:'尚未量測',met:'達標',not_met:'未達標',unknown:'無法判定'}
const mbps=(bps:number|null)=>bps===null?'—':(bps/1e6).toFixed(3)
// status is only the sign of the receive-rate delta, not a QoS verdict.
const progressLabels:Record<string,string>={improved:'接收速率上升',worse:'接收速率下降',unchanged:'接收速率持平',incomparable:'無法比較'}
const met=(flag:boolean|null)=>verdictMeta[flag===null?'undecided':flag?'met':'notMet'].label
// Local display choice: a nonzero change below the 3-decimal resolution must not read as +0.000.
const delta=(bps:number)=>bps!==0&&Math.abs(bps)<1000?`${bps>0?'增加':'減少'}不到 0.001`
  :`${bps>0?'+':bps<0?'-':''}${mbps(Math.abs(bps))}`

// Rows are per-direction receive rates of the latest decision; they may be partial and carry no RTT/loss.
function RateProgress({rows}:{rows:NonNullable<DiscussionView['perUeProgress']>}){
  const targets=rows.filter(row=>row.targetBps!==null)
  const unknown=targets.filter(row=>row.metAfter===null).length
  const ues=new Set(rows.flatMap(row=>row.ueRef?[row.ueRef]:[])).size
  // Unmet or unjudgeable targets stay visible; the rest is folded.
  const open=(row:typeof rows[number])=>row.targetBps!==null&&row.metAfter!==true
  const item=(row:typeof rows[number],index:number)=><li key={index} className="break-words">{row.ueRef??'未知 UE'} {row.direction} · {mbps(row.beforeBps)} → {mbps(row.afterBps)} Mbps
      {row.deltaBps!==null&&<>（{delta(row.deltaBps)}）</>}{row.targetBps!==null&&<> · 目標 {mbps(row.targetBps)} Mbps · 速率目標 {met(row.metBefore)} → {met(row.metAfter)}</>} · {progressLabels[row.status]}</li>
  return <section data-testid="per-ue-progress" aria-label="逐方向接收速率比較">
    <p>接收速率逐方向比較（最近一次決策：派送前樣本 → 套用後樣本）</p>
    <p>目前可比對的速率目標中，套用後樣本達成 {targets.filter(row=>row.metAfter===true).length}／{targets.length} 項{unknown>0&&`（${unknown} 項尚無法判定）`}{ues>0&&` · 表列可辨識 UE ${ues} 個`}。</p>
    <p>僅涵蓋表列資料，可能尚未齊全；不含 RTT／遺失率，不代表整體 QoS 達標。</p>
    <ul>{rows.filter(open).map(item)}</ul>
    {rows.some(row=>!open(row))&&<details><summary>其他量測列（{rows.filter(row=>!open(row)).length}）</summary><ul>{rows.filter(row=>!open(row)).map(item)}</ul></details>}
  </section>
}

const roleLabels={capacity_deployment:'容量部署代理',qos_policy:'QoS 政策代理',session_continuity:'連線連續性代理'}
const usageLabels={modelCalls:'模型呼叫',toolReads:'工具讀取',totalTokens:'Token'}
const CHAT='M4 5h16v11H9l-5 4z', TERMINAL='M3 5h18v14H3zM7 9l3 3-3 3M13 15h4'
const Icon=({d}:{d:string})=><svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="1.8" aria-hidden="true" className="mr-1 inline-block align-[-2px]"><path d={d}/></svg>

export function CityDiscussionView({view}:{view:DiscussionView|undefined}){
  if(!view)return null
  const usage=Object.entries(usageLabels).flatMap(([key,label])=>typeof view.usage[key]==='number'?[`${label} ${view.usage[key]}`]:[])
  return <section data-testid="city-discussion-result" className="space-y-1 rounded-lg border border-slate-200 p-3 text-xs" aria-label="AI 討論與可行性">
    <header className="flex flex-wrap items-baseline justify-between gap-2">
      <h4 className="font-bold">AI 討論與執行{view.placementOutcome==='no-op'?'（維持現況）':view.executionState==='not_started'?'（尚未執行）':''}</h4>
      {typeof view.usage.elapsedSeconds==='number'&&<span className="text-slate-600">總耗時 {view.usage.elapsedSeconds.toFixed(1)} 秒</span>}
    </header>
    <p data-testid={view.executionState === 'partially_applied' ? 'partially-applied' : undefined}>動作執行：{executionLabels[view.executionState]} · 服務品質：{fulfilmentLabels[view.observedFulfilment]}</p>
    {view.executionAllowed&&<p>操作生效：{view.operationApplied===null?'尚未確認':view.operationApplied?'已確認':'未通過'}</p>}
    {view.placementOutcome==='no-op'&&<p>本輪決策：維持現況，未派發資源調整。</p>}
    {view.placementOutcome==='preflight-failed'&&<p role="alert">部署前檢查失敗，本輪未派發動作。</p>}
    {view.operations?.some(row=>row.state==='failed'||row.state==='unknown')&&<p role="alert" className="text-red-700">有 {view.operations.filter(row=>row.state==='failed'||row.state==='unknown').length} 項動作失敗或結果不明。</p>}
    {view.operations?.map(row=>row.orphanedGnb&&<strong key={row.operationId} role="alert" data-testid="orphaned-gnb" className="block break-words text-red-700">殘留 gNB：{row.orphanedGnb.facilityId}（{row.orphanedGnb.workload}）已建立但未提供服務；系統不會自動移除，需人工移除。已建立：{row.orphanedGnb.createdKinds.join('、')||'未知'}</strong>)}
    <ManagedDecisionEvidence view={view}/>
    <details><summary>決策紀錄</summary>
    <p>討論：{view.discussionState} · 判定：{view.decisionState} · 嘗試：{view.attempt??'尚未開始'}</p>
    <p>結構／資源：{view.structuralResourceFeasibility} · 預測品質：{view.predictedServiceFeasibility}</p>
    {view.systemAuthorization && view.systemAuthorization.state!=='not_evaluated' && <p>系統授權：{view.systemAuthorization.state}</p>}
    {view.operations?.length>0&&<ul aria-label="逐動作執行結果">{view.operations.map(row=><li key={row.operationId} className="break-all">{row.operationId} · {row.state}</li>)}</ul>}
    </details>
    {view.placements?.some(row=>row.serviceState==='deployed-not-serving')&&<ul data-testid="gnb-not-serving" className="text-amber-800">{view.placements.filter(row=>row.serviceState==='deployed-not-serving').map(row=><li key={row.facilityId}>gNB {row.facilityId}：已部署但目前沒有服務任何 UE（可能是失敗部署的殘留，需人工確認或移除）</li>)}</ul>}
    {view.perUeProgress&&view.perUeProgress.length>0&&<RateProgress rows={view.perUeProgress}/>}
    {view.pauseReason&&<details><summary>停止原因</summary>{view.pauseReason}</details>}
    {view.reasonCodes.length>0&&<details><summary>診斷紀錄</summary>{view.reasonCodes.join("、")}</details>}
    {view.candidates.some(candidate=>candidate.actionKinds.length>0)&&<details><summary>候選資源調整</summary><ul>{view.candidates.map((candidate,index)=><li key={candidate.proposalId??index}>{candidate.actionKinds.join('、')||'維持現況'}</li>)}</ul></details>}
    {view.discussionState==='running'&&<p role="status">代理討論進行中…</p>}
    {view.discussionState==='not_started'&&<p>代理討論尚未開始，沒有操作紀錄。</p>}
    {view.discussionState==='completed'&&!view.operations?.length&&<p>沒有派發任何操作{view.placementOutcome==='no-op'?'：本輪決策為維持現況。':view.executionAllowed?'。':'：本輪未獲執行授權或未通過檢查。'}</p>}
    {view.messages.length>0&&<details><summary><Icon d={CHAT}/>代理討論（{view.messages.length}）</summary>
      <AgentConversation messages={view.messages.map((row,index)=>({key:row.messageId??index,role:row.senderRole,name:roleLabels[row.senderRole],assessment:row.assessment,
        meta:<>
          <p>階段 {row.phase??'未記錄'} · 異議 {row.objections.length}／回覆 {row.responses.length}</p>
          {row.reasonCodes.length>0&&<p>決策理由代碼：{row.reasonCodes.join('、')}</p>}
          {row.requestedEvidenceRefs.length>0&&<p>要求的證據：{row.requestedEvidenceRefs.join('、')}</p>}
        </>}))}/>
    </details>}
    {(view.toolTrace.length>0||usage.length>0)&&<details><summary><Icon d={TERMINAL}/>工具紀錄（{view.toolTrace.length}）</summary>
      {usage.length>0&&<p>{usage.join(' · ')}</p>}
      <ol className="space-y-1">{view.toolTrace.map((row,index)=><li key={row.callId??index} className="break-all">{roleLabels[row.role]} · {row.phase??'未記錄'} · {row.tool??'未記錄'} · {row.status==='available'?'有資料':'不明'}{row.observationId&&` · ${row.observationId}`}</li>)}</ol>
    </details>}
  </section>
}

