import { terms } from '../../../i18n/terms'
import type {DiscussionView} from '../../../services/intent/discussion'
import {ManagedDecisionEvidence} from '../demand/ManagedDecisionEvidence'
import {verdictMeta} from '../../../theme/status'

const executionLabels:Record<string,string>={partially_applied:terms.partialApplied,unknown:terms.checkActual}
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
  return <section data-testid="per-ue-progress" aria-label="逐方向接收速率比較">
    <p>接收速率逐方向比較（最近一次決策：派送前樣本 → 套用後樣本）</p>
    <p>目前可比對的速率目標中，套用後樣本達成 {targets.filter(row=>row.metAfter===true).length}／{targets.length} 項{unknown>0&&`（${unknown} 項尚無法判定）`}{ues>0&&` · 表列可辨識 UE ${ues} 個`}。</p>
    <p>僅涵蓋表列資料，可能尚未齊全；不含 RTT／遺失率，不代表整體 QoS 達標。</p>
    <ul>{rows.map((row,index)=><li key={index}>{row.ueRef??'未知 UE'} {row.direction} · {mbps(row.beforeBps)} → {mbps(row.afterBps)} Mbps
      {row.deltaBps!==null&&<>（{delta(row.deltaBps)}）</>}{row.targetBps!==null&&<> · 目標 {mbps(row.targetBps)} Mbps · 速率目標 {met(row.metBefore)} → {met(row.metAfter)}</>} · {progressLabels[row.status]}</li>)}</ul>
  </section>
}

export function CityDiscussionView({view}:{view:DiscussionView|undefined}){
  if(!view)return null
  return <section data-testid="city-discussion-result" className="space-y-1 rounded border p-2 text-xs" aria-label="AI 討論與可行性">
    <h4 className="font-bold">AI 討論與執行{view.placementOutcome==='no-op'?'（維持現況）':view.executionState==='not_started'?'（尚未執行）':''}</h4>
    <details><summary>決策紀錄</summary>
    <p>討論：{view.discussionState} · 判定：{view.decisionState} · 嘗試：{view.attempt??'尚未開始'}</p>
    <p>結構／資源：{view.structuralResourceFeasibility} · 預測品質：{view.predictedServiceFeasibility}</p>
    <p data-testid={view.executionState === 'partially_applied' ? 'partially-applied' : undefined}>動作執行：{executionLabels[view.executionState]??view.executionState} · 實際履約：{view.observedFulfilment}</p>
    {view.systemAuthorization && view.systemAuthorization.state!=='not_evaluated' && <p>系統授權：{view.systemAuthorization.state}</p>}
    {view.executionAllowed&&<p>操作生效：{view.operationApplied===null?'尚未確認':view.operationApplied?'已確認':'未通過'}</p>}
    {view.placementOutcome==='no-op'&&<p>本輪決策：維持現況，未派發資源調整。</p>}
    {view.placementOutcome==='preflight-failed'&&<p>部署前檢查失敗，本輪未派發動作。</p>}
    {view.operations?.length>0&&<ul aria-label="逐動作執行結果">{view.operations.map(row=><li key={row.operationId}>{row.operationId} · {row.state}
      {row.orphanedGnb&&<strong role="alert" data-testid="orphaned-gnb" className="block text-red-700">殘留 gNB：{row.orphanedGnb.facilityId}（{row.orphanedGnb.workload}）已建立但未提供服務；系統不會自動移除，需人工移除。已建立：{row.orphanedGnb.createdKinds.join('、')||'未知'}</strong>}</li>)}</ul>}
    </details>
    {view.placements?.some(row=>row.serviceState==='deployed-not-serving')&&<ul data-testid="gnb-not-serving" className="text-amber-800">{view.placements.filter(row=>row.serviceState==='deployed-not-serving').map(row=><li key={row.facilityId}>gNB {row.facilityId}：已部署但目前沒有服務任何 UE（可能是失敗部署的殘留，需人工確認或移除）</li>)}</ul>}
    {view.perUeProgress&&view.perUeProgress.length>0&&<RateProgress rows={view.perUeProgress}/>}
    {view.pauseReason&&<details><summary>停止原因</summary>{view.pauseReason}</details>}
    {view.reasonCodes.length>0&&<details><summary>診斷紀錄</summary>{view.reasonCodes.join("、")}</details>}
    {view.candidates.some(candidate=>candidate.actionKinds.length>0)&&<details><summary>候選資源調整</summary><ul>{view.candidates.map((candidate,index)=><li key={candidate.proposalId??index}>{candidate.actionKinds.join('、')||'維持現況'}</li>)}</ul></details>}
    <ManagedDecisionEvidence view={view}/>
    {view.toolTrace.length>0&&<details><summary>資料查詢紀錄</summary><ol>{view.toolTrace.map((row,index)=><li key={row.callId??index}>
      {row.role} · {row.phase} · {row.tool} · {row.status} · {row.observationId}
    </li>)}</ol></details>}
    {view.messages.length>0&&<details><summary>AI 決策紀錄</summary><ol>{view.messages.map((row,index)=><li key={row.messageId??index}>
      {row.senderRole} · {row.phase} · {row.assessment} · 異議 {row.objections.length}／回覆 {row.responses.length}
    </li>)}</ol></details>}
  </section>
}

