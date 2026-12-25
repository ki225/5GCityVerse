import { terms } from '../../../i18n/terms'
import type {DiscussionView} from '../../../services/intent/discussion'
import {ManagedDecisionEvidence} from '../demand/ManagedDecisionEvidence'
import {verdictMeta} from '../../../theme/status'

const executionLabels:Record<string,string>={partially_applied:terms.partialApplied,unknown:terms.checkActual}
const mbps=(bps:number|null)=>bps===null?'—':(bps/1e6).toFixed(3)
const progressLabels:Record<string,string>={improved:'改善',worse:'變差',unchanged:'無明顯變化',incomparable:'無法比較'}
const met=(flag:boolean|null)=>verdictMeta[flag===null?'undecided':flag?'met':'notMet'].label

export function CityDiscussionView({view}:{view:DiscussionView|undefined}){
  if(!view)return null
  return <section data-testid="city-discussion-result" className="space-y-1 rounded border p-2 text-xs" aria-label="AI 討論與可行性">
    <h4 className="font-bold">AI 討論與執行{view.executionState==='not_started'?'（尚未執行）':''}</h4>
    <details><summary>決策紀錄</summary>
    <p>討論：{view.discussionState} · 判定：{view.decisionState} · 嘗試：{view.attempt??'尚未開始'}</p>
    <p>結構／資源：{view.structuralResourceFeasibility} · 預測品質：{view.predictedServiceFeasibility}</p>
    <p data-testid={view.executionState === 'partially_applied' ? 'partially-applied' : undefined}>動作執行：{executionLabels[view.executionState]??view.executionState} · 實際履約：{view.observedFulfilment}</p>
    {view.systemAuthorization && view.systemAuthorization.state!=='not_evaluated' && <p>系統授權：{view.systemAuthorization.state}</p>}
    {view.executionAllowed&&<p>操作生效：{view.operationApplied===null?'尚未確認':view.operationApplied?'已確認':'未通過'}</p>}
    {view.placementOutcome==='no-op'&&<p>模型選擇維持現況。</p>}
    {view.placementOutcome==='preflight-failed'&&<p>部署前檢查失敗，本輪未派發動作。</p>}
    {view.operations?.length>0&&<ul aria-label="逐動作執行結果">{view.operations.map(row=><li key={row.operationId}>{row.operationId} · {row.state}
      {row.orphanedGnb&&<strong role="alert" data-testid="orphaned-gnb" className="block text-red-700">殘留 gNB：{row.orphanedGnb.facilityId}（{row.orphanedGnb.workload}）已建立但未提供服務；系統不會自動移除，需人工移除。已建立：{row.orphanedGnb.createdKinds.join('、')||'未知'}</strong>}</li>)}</ul>}
    </details>
    {view.placements?.some(row=>row.serviceState==='deployed-not-serving')&&<ul data-testid="gnb-not-serving" className="text-amber-800">{view.placements.filter(row=>row.serviceState==='deployed-not-serving').map(row=><li key={row.facilityId}>gNB {row.facilityId}：已部署但目前沒有服務任何 UE（可能是失敗部署的殘留，需人工確認或移除）</li>)}</ul>}
    {view.perUeProgress&&view.perUeProgress.length>0&&<section data-testid="per-ue-progress" aria-label="逐 UE 進度"><p>逐 UE 進度（{view.perUeProgress.filter(row=>row.metAfter===true).length}/{view.perUeProgress.length} 達標）</p>
      <ul>{view.perUeProgress.map((row,index)=><li key={index}>{row.ueRef??'未知 UE'} {row.direction} · {mbps(row.beforeBps)} → {mbps(row.afterBps)} Mbps
        {row.deltaBps!==null&&<>（{row.deltaBps>=0?'+':''}{mbps(row.deltaBps)}）</>}{row.targetBps!==null&&<> · 目標 {mbps(row.targetBps)} Mbps</>} · {met(row.metBefore)} → {met(row.metAfter)} · {progressLabels[row.status]}</li>)}</ul></section>}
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

