import {useEffect,useMemo,useSyncExternalStore} from 'react'
import type {CityDemandRequest} from '../../../services/intent/cityDemand'
import type {DemandCatalog,ServiceDemand} from '../../../services/intent/cityDemandWorkspace'
import {CityDemandWorkspaceModel,type WorkspaceState} from '../../domain/cityDemandWorkspaceModel'
import type {DiscussionView} from '../../../services/intent/discussion'
import {useActiveBootstrapScenario} from '../../../onprem/components/OnpremRuntime/CityBootstrapGate'
import { ManagedDecisionEvidence } from './ManagedDecisionEvidence'
import {resolveDemandLimit,demandLimitMessage} from '../../../domain/scenarioLimits'
import {summarizeReceivers,receiverSummaryText,noMeasurementReason} from '../../domain/startupDisplay'

const executionLabels:Record<string,string>={partially_applied:'部分套用（已完成的動作已生效，其餘動作未生效）',unknown:'結果未知（需核對原生狀態；已知殘留資源見下）'}
const mbps=(bps:number|null)=>bps===null?'—':(bps/1e6).toFixed(3)
const progressLabels:Record<string,string>={improved:'改善',worse:'變差',unchanged:'無明顯變化',incomparable:'無法比較'}
const met=(flag:boolean|null)=>flag===null?'未知':flag?'達標':'未達標'

export function CityDiscussionView({view}:{view:DiscussionView|undefined}){
  if(!view)return null
  return <section data-testid="city-discussion-result" className="space-y-1 rounded border p-2 text-xs" aria-label="AI 討論與可行性">
    <h4 className="font-bold">AI 討論與執行{view.executionState==='not_started'?'（尚未執行）':''}</h4>
    <p>討論：{view.discussionState} · 判定：{view.decisionState} · 嘗試：{view.attempt??'尚未開始'}</p>
    <p>結構／資源：{view.structuralResourceFeasibility} · 預測品質：{view.predictedServiceFeasibility}</p>
    <p>動作執行：{executionLabels[view.executionState]??view.executionState} · 實際履約：{view.observedFulfilment}</p>
    {view.executionState==='partially_applied'&&<p role="status" data-testid="partially-applied">本輪只有部分動作已套用；請看下方逐動作結果，未套用的動作需下一輪重新決策。</p>}
    {view.systemAuthorization && view.systemAuthorization.state!=='not_evaluated' && <p>系統授權：{view.systemAuthorization.state}</p>}
    {view.executionAllowed&&<p>操作生效：{view.operationApplied===null?'尚未確認':view.operationApplied?'已確認':'未通過'}</p>}
    {view.placementOutcome==='no-op'&&<p>模型選擇維持現況。</p>}
    {view.placementOutcome==='preflight-failed'&&<p>部署前檢查失敗，本輪未派發動作。</p>}
    {view.operations?.length>0&&<ul aria-label="逐動作執行結果">{view.operations.map(row=><li key={row.operationId}>{row.operationId} · {row.state}
      {row.orphanedGnb&&<strong role="alert" data-testid="orphaned-gnb" className="block text-red-700">殘留 gNB：{row.orphanedGnb.facilityId}（{row.orphanedGnb.workload}）已建立但未提供服務；系統不會自動移除，需人工移除。已建立：{row.orphanedGnb.createdKinds.join('、')||'未知'}</strong>}</li>)}</ul>}
    {view.placements?.some(row=>row.serviceState==='deployed-not-serving')&&<ul data-testid="gnb-not-serving" className="text-amber-800">{view.placements.filter(row=>row.serviceState==='deployed-not-serving').map(row=><li key={row.facilityId}>gNB {row.facilityId}：已部署但目前沒有服務任何 UE（可能是失敗部署的殘留，需人工確認或移除）</li>)}</ul>}
    {view.perUeProgress&&view.perUeProgress.length>0&&<section data-testid="per-ue-progress" aria-label="逐 UE 進度"><p>逐 UE 進度（{view.perUeProgress.filter(row=>row.metAfter===true).length}/{view.perUeProgress.length} 達標）</p>
      <ul>{view.perUeProgress.map((row,index)=><li key={row.ueRef??index}>{row.ueRef??'未知 UE'} · {mbps(row.beforeBps)} → {mbps(row.afterBps)} Mbps
        {row.deltaBps!==null&&<>（{row.deltaBps>=0?'+':''}{mbps(row.deltaBps)}）</>}{row.targetBps!==null&&<> · 目標 {mbps(row.targetBps)} Mbps</>} · {met(row.metBefore)} → {met(row.metAfter)} · {progressLabels[row.status]}</li>)}</ul></section>}
    <p>討論完成或方案可行，不代表已調整資源，也不代表品質或連線保持已驗證。</p>
    {view.pauseReason&&<p>停止原因：{view.pauseReason}</p>}
    {view.reasonCodes.length>0&&<ul>{view.reasonCodes.map(code=><li key={code}>{code}</li>)}</ul>}
    <p>已保存 {view.messages.length} 則領域訊息、{view.candidates.length} 個候選方案。</p>
    {view.candidates.some(candidate=>candidate.actionKinds.length>0)&&<details><summary>候選資源調整</summary><ul>{view.candidates.map((candidate,index)=><li key={candidate.proposalId??index}>{candidate.actionKinds.join('、')||'維持現況'}</li>)}</ul></details>}
    <p>唯讀工具查詢：{view.toolTrace.length} 次；模型呼叫：{String(view.usage.modelCalls??'未知')}。</p>
    <ManagedDecisionEvidence view={view}/>
    {view.toolTrace.length>0&&<details><summary>唯讀查證紀錄</summary><ol>{view.toolTrace.map((row,index)=><li key={row.callId??index}>
      {row.role} · {row.phase} · {row.tool} · {row.status} · {row.observationId}
    </li>)}</ol></details>}
    {view.messages.length>0&&<details><summary>領域討論紀錄</summary><ol>{view.messages.map((row,index)=><li key={row.messageId??index}>
      {row.senderRole} · {row.phase} · {row.assessment} · 異議 {row.objections.length}／回覆 {row.responses.length}
    </li>)}</ol></details>}
  </section>
}

function defaults(catalog:DemandCatalog,_ueId:string,serviceId:string,profileId:string):ServiceDemand['traffic']{
  const choice=catalog.catalog.services[serviceId]?.trafficProfiles[profileId]
  return {profileId,loadParameters:choice?.supportsTargetSendRate&&choice.defaultBps!==undefined?{targetSendRateBps:choice.defaultBps}:{}}
}
const message:Record<string,string>={
  city_definition_changed:'城市配置已變更；保留需求，但不能以舊版本送出。',
  scenario_demands_not_editable:'目前需求不可編輯；請更新伺服器狀態或建立下一個情境。',
  save_demands_before_freeze:'請先保存全部變更，再凍結需求。',
  frozen_demands_required:'需先保存並凍結全城需求。',
  traffic_rate_out_of_catalog_range:'目標發送速率必須符合 profile 的數值範圍。',
  traffic_rate_not_editable:'此 profile 不允許修改發送速率。',
  service_not_entitled:'所選 UE 未被授權使用此服務。',
  unknown_outcome_retry_exact_request:'前次寫入結果未知，請使用原請求核對，不可建立新請求。',
  workspace_request_failed:'請求或回覆無法確認；未宣稱成功。',
  'draft.definition_incomplete':'系統品質或連線保持定義尚未完整，需求仍保留為可編輯草稿。',
  'draft.startup_position_missing':'情境來源尚未提供參與 UE 的座標；需修正系統情境資料。',
  'draft.startup_mapping_not_configured':'系統尚未配置服務與情境啟動對應。',
  'draft.startup_commission_not_configured':'原生執行環境尚未完成核准配置。',
  'draft.startup_traffic_unsupported':'目前執行器不支援所選流量模式；未替換或降低需求。',
  'draft.startup_application_unsupported':'目前執行器不支援所需應用設定；未替換需求。',
  'draft.startup_rate_not_representable':'所選速率無法由目前執行器精確執行；未調整速率。',
  'draft.startup_source_changed':'系統情境來源已變更，不能以不同來源啟動已凍結需求。',
  'draft.startup_source_conflict':'情境來源與凍結需求不一致；未送出啟動。',
  'draft.source_manifest_unavailable':'此歷史凍結需求沒有完整啟動來源；可建立新情境需求。',
  service_demands_over_limit:'需求數超過後端提供的上限；請先移除多餘需求。',
  service_demands_limit:'需求數超過畫面可處理的上限。',
  'scenario.runtime_unavailable':'城市執行服務目前無法使用；未宣稱已啟動。',
}
export function CityAdmissionView({state,refresh}:{state:WorkspaceState;refresh:()=>void}){
  const admission=state.admission
  if(!admission)return state.operationRef?<section role="status" className="rounded border p-3 text-xs">
    <p>操作 {state.operationRef.operationId} 的最新結果待確認；保留原操作，不重建提交。</p>
    <button type="button" disabled={state.pending} onClick={refresh}>重查原操作</button>
  </section>:null
  return <section data-testid="city-admission-result" className="space-y-2 rounded border p-3 text-xs" aria-label="全城需求受理與操作">
    <h4 className="font-bold">全城需求與操作</h4>
    <p className="break-all">需求 {admission.intent_id} · 操作 {admission.operation_id}</p>
    <dl><dt>受理</dt><dd>{admission.status}</dd><dt>決策</dt><dd>{admission.decision}</dd>
      <dt>動作執行</dt><dd>{admission.execution.status}</dd><dt>後端履約狀態（非獨立驗收）</dt><dd>{admission.fulfilment}</dd></dl>
    <p>受理或動作成功不代表品質達標；尚未具備完整證據的結果不能當作 HA 通過。</p>
    <CityDiscussionView view={admission.orchestration}/>
    {admission.reasonCodes.length>0&&<ul>{admission.reasonCodes.map(code=><li key={code}>{code==='execution_pipeline_not_commissioned'
      ?'需求解析只記錄受理結果。請用「啟動凍結情境」查看原生啟動進度。':code}</li>)}</ul>}
    <button type="button" disabled={state.pending} onClick={refresh} className="min-h-9 rounded border px-3">查詢這筆操作</button>
  </section>
}
export function CityStartupView({state,refresh,stop,canStop,resumeApplication,retryProbe,readReceiver,recoverWorkload,runDiscussion,canRunDiscussion=false}: {
  state:WorkspaceState;refresh:()=>void;stop:()=>void;canStop:boolean;resumeApplication?:()=>void;retryProbe?:(id:string)=>void;readReceiver?:()=>void;recoverWorkload?:()=>void;runDiscussion?:()=>void;canRunDiscussion?:boolean
}){
  const draft=state.nativeDraft
  if(!draft)return null
  const execution=draft.nativeExecution,readiness=state.nativeReadiness
  const submission=execution.submission
  const receiverMeasured=execution.demands?.some(row=>row.receiverMeasurement)
  const receiverSummary=summarizeReceivers(execution.demands)
  const recoveredObservation=submission?.errorCode==='scenario.startup_observation_failed'
    &&submission.status==='active'&&execution.status==='running'&&receiverMeasured
  return <section data-testid="city-startup-result" className="space-y-2 rounded border p-3 text-xs" aria-label="城市情境啟動與實際連線">
    <h4 className="font-bold">城市情境啟動</h4>
    <p className="break-all">情境 {draft.scenarioRunId} · 凍結版本 {draft.revision}</p>
    <p>執行狀態：{execution.status}</p>
    {execution.operationRef&&<p className="break-all">啟動操作：{execution.operationRef.operationId}（與需求受理操作分開）</p>}
    {submission&&<p>排程：{submission.status} · 輪次：{submission.roundId??'尚未取得'}</p>}
    {submission?.errorCode&&<p className="break-all">{recoveredObservation?'歷史啟動錯誤（其後已補登實收）':'啟動錯誤'}：{submission.errorCode}</p>}
    {submission?.status==='queued'&&!execution.demands?.length&&<p role="status">啟動已受理，等待 UE 註冊回讀。</p>}
    {execution.demands&&execution.demands.length>0&&<ul>{execution.demands.map(row=><li key={row.demandId}>{row.demandId} · {row.ueId}：{row.state}{row.reason&&row.reason!=='application-deployment-pending'&&<> · {row.reason}</>}
      {(row.registrationObserved||row.pduSessionId!==undefined)&&<> · UE 註冊已回讀</>}
      {row.registrationObserved&&row.pduSessionId===undefined&&row.state!=='blocked'&&<> · 等待 PDU 回讀</>}
      {row.pduSessionId!==undefined&&<> · 已回讀 PDU session {row.pduSessionId}</>}
      {row.reason==='application-deployment-pending'&&<> · 接收端應用部署中</>}
      {row.applicationReady!==undefined&&<> · 接收端{row.applicationReady?'已就緒':'尚未就緒'}</>}
      {row.trafficRunIds?.length?<> · 流量執行 ID {row.trafficRunIds.join('、')} · {row.receiverTrafficObserved?'接收端已收到情境流量':'等待首筆收包量測'}</>:null}
      {!row.receiverMeasurement?<> · 尚無量測：{noMeasurementReason(row)}</>:null}
      {row.receiverMeasurement&&<> · {row.receiverMeasurement.seconds.toFixed(2)} 秒內收到 {(row.receiverMeasurement.packets-row.receiverMeasurement.lostPackets).toLocaleString()}/{row.receiverMeasurement.packets.toLocaleString()} 包 · {row.receiverMeasurement.lostPackets===0?'零丟包':`丟包 ${row.receiverMeasurement.lostPackets.toLocaleString()} 包`} · {row.receiverMeasurement.receivedMbps.toFixed(3)} Mbps</>}
      </li>)}</ul>}
    {execution.demands&&execution.demands.length>0&&<p data-testid="city-receiver-summary">{receiverMeasured?'接收端實收已驗證：':''}{receiverSummaryText(receiverSummary)}{receiverMeasured&&'。上方為已保存的量測結果。'}</p>}
    {readiness?<><p>最近一次即時連線檢查：{readiness.status} · 觀測 UE {readiness.observedUes}/{readiness.requestedUes}</p>
      <p>UE 註冊{readiness.checks.registered?'已確認':'待確認'} · 即時接收端量測{readiness.checks.receiverWindowFresh?'已回讀':'待回讀'}</p>
      <p>查詢時間：{new Date(state.nativeObservedAt).toISOString()}</p>
      {readiness.blockers.length>0&&<ul>{readiness.blockers.map((row,index)=><li key={index}>{row.code}</li>)}</ul>}</>
      :<p>{state.nativeReadinessPending?'即時連線檢查進行中。':'即時連線檢查尚未取得。'}{!receiverMeasured&&'排程受理不代表已啟動。'}</p>}
    <CityDiscussionView view={draft.orchestration}/>
    {state.discussionBlocker&&<p role="alert">本輪 AI 決策受阻：{state.discussionBlocker==='scenario.ai_execution_or_evidence_unavailable'?'最新流量證據或執行能力無法確認。':state.discussionBlocker}</p>}
    {runDiscussion&&submission?.status==='active'&&(draft.orchestration?.discussionState==='not_started'||execution.discussionRetryAvailable)&&<div className="space-y-1">
      <button type="button" data-testid={execution.discussionRetryAvailable?'city-ai-retry':'city-ai-run'} disabled={!canRunDiscussion} onClick={runDiscussion} className="min-h-9 rounded border px-3">{execution.discussionRetryAvailable?'重新執行本輪 AI 決策':'執行本輪 AI 決策'}</button>
      <p>伺服器會先重查本輪流量與所有權，依本輪計畫執行已配置的資源調整。</p>
    </div>}
    <p>{draft.orchestration?.observedFulfilment!=='met'&&'品質與連線保持尚未獨立驗證；'}啟動完成不代表 QoS 或 HA 達標；動作執行與品質驗證結果另列。</p>
    <button type="button" disabled={state.pending||state.nativeReadinessPending||state.uncertain} onClick={refresh} className="min-h-9 rounded border px-3">查詢原情境啟動結果</button>
    {resumeApplication&&<button type="button" data-testid="city-resume-application" disabled={state.pending||state.uncertain||state.nativeStopRequested} onClick={resumeApplication} className="ml-2 min-h-9 rounded border px-3">核對現有應用並繼續啟動</button>}
    {readReceiver&&<button type="button" data-testid="city-reconcile-receiver" disabled={state.pending||state.uncertain||state.nativeStopRequested} onClick={readReceiver} className="ml-2 min-h-9 rounded border px-3">核對此接收端量測</button>}
    {recoverWorkload&&<button type="button" data-testid="city-recover-workload" disabled={state.pending||state.uncertain||state.nativeStopRequested} onClick={recoverWorkload} className="ml-2 min-h-9 rounded border px-3">接回執行中的流量</button>}
    {retryProbe&&submission?.status==='active'&&execution.demands?.map(row=>row.probeRetryAvailable&&row.retryableProbeCommandId
      ? <button key={row.demandId} type="button" data-testid="city-retry-probe" disabled={state.pending||state.uncertain||state.nativeStopRequested} onClick={()=>retryProbe(row.retryableProbeCommandId!)} className="ml-2 min-h-9 rounded border px-3">重新檢查 {row.ueId} 到接收端的連線</button> : null)}
    {execution.submission&&<button type="button" data-testid="city-startup-stop" disabled={!canStop} onClick={stop} className="ml-2 min-h-9 rounded border px-3">{execution.resumeEndCommandKey?'繼續原情境清理':state.nativeStopRequested?'已送出結束請求，查詢結果中':execution.submission.status==='active'?'結束這個情境':'取消這個排隊請求'}</button>}
    <p>結束請求仍由伺服器確認目前情境所有權及生命週期；送出不代表清理完成。</p>
  </section>
}
export function CityDemandWorkspaceView({state,model}:{state:WorkspaceState;model:CityDemandWorkspaceModel}){
  const catalog=state.catalog,editable=model.editable()
  const limit=resolveDemandLimit(catalog?.limits),limitText=demandLimitMessage(state.demands.length,limit),atLimit=state.demands.length>=limit.max
  function replace(index:number,row:ServiceDemand){model.replaceDemands(state.demands.map((current,i)=>i===index?row:current))}
  function add(){
    if(!catalog||!editable||atLimit)return
    const ue=catalog.cityDefinition.ueRoster.find(row=>row.serviceIds.some(id=>Object.keys(catalog.catalog.services[id]?.trafficProfiles??{}).length>0))
    const serviceId=ue?.serviceIds.find(id=>Object.keys(catalog.catalog.services[id]?.trafficProfiles??{}).length>0)
    if(!ue||!serviceId)return
    const profileId=Object.keys(catalog.catalog.services[serviceId].trafficProfiles)[0]
    model.replaceDemands([...state.demands,{demandId:crypto.randomUUID(),ueId:ue.ueId,serviceId,
      traffic:defaults(catalog,ue.ueId,serviceId,profileId),qualityLevel:'基本',continuityRequirement:'嚴格連線保持'}])
  }
  return <section data-testid="structured-city-demand-workspace" className="space-y-3 rounded-xl border border-emerald-200 bg-white p-3">
    <h3 className="font-bold">全城服務需求</h3>
    <p className="text-xs">同一 UE 可有多項服務需求；這裡保存完整城市需求，不依地圖目前顯示區域裁切。</p>
    {state.error&&<p role="alert" className="text-xs text-red-700">{message[state.error]??'後端未允許這項操作：'+state.error}</p>}
    {!catalog&&<p role="status" className="text-xs text-amber-800">等待伺服器提供可信全城需求目錄與認證；缺少設定時不使用內建 UE、服務或預設版本。</p>}
    <button type="button" disabled={state.pending} onClick={()=>void model.refresh()} className="min-h-9 rounded border px-3 text-xs">更新可信需求目錄／草稿</button>
    {catalog&&<>
      <p className="break-all text-xs">城市 {catalog.cityDefinitionRef.cityId} · 配置 {catalog.cityDefinitionRef.revision} · 服務目錄 {catalog.catalogRef.version}</p>
      <p className="text-xs">全城名冊 {catalog.cityDefinition.ueRoster.length} UE；參與需求 {new Set(state.demands.map(d=>d.ueId)).size} UE／{state.demands.length} 項。未參與 UE 仍在全城範圍。</p>
      {state.draft&&<p data-testid="city-demand-revision" className="break-all text-xs">情境需求 {state.draft.scenarioRunId} · 版本 {state.draft.revision} · {state.draft.status==='frozen'?'已凍結，不能修改；凍結不代表流量啟動':'啟動前草稿'}</p>}
      <p data-testid="city-demand-limit" className="text-xs">需求上限 {limit.max} 項（{limit.source==='backend'?'由後端目錄提供':'後端未提供，使用保守後備值'}）；目前 {state.demands.length} 項。</p>
      {limitText&&<p role="alert" data-testid="city-demand-over-limit" className="text-xs text-red-700">{limitText}</p>}
      {state.demands.length===0&&<p className="text-xs">明確空需求：保存後仍不是流量就緒或品質達標。</p>}
      <div className="space-y-3">{state.demands.map((d,index)=>{
        const ue=catalog.cityDefinition.ueRoster.find(row=>row.ueId===d.ueId)
        const service=catalog.catalog.services[d.serviceId],profile=service?.trafficProfiles[d.traffic.profileId]
        return <fieldset key={d.demandId} disabled={!editable} className="space-y-2 rounded border p-2 text-xs" data-testid="structured-service-demand">
          <legend>需求 {index+1}</legend>
          <label className="block">UE<select aria-label={'UE '+(index+1)} value={d.ueId} onChange={event=>{
            const nextUe=catalog.cityDefinition.ueRoster.find(row=>row.ueId===event.target.value)!
            const serviceId=nextUe.serviceIds.find(id=>catalog.catalog.services[id])??''
            const profileId=Object.keys(catalog.catalog.services[serviceId]?.trafficProfiles??{})[0]??''
            replace(index,{...d,ueId:nextUe.ueId,serviceId,traffic:defaults(catalog,nextUe.ueId,serviceId,profileId)})
          }} className="min-h-9 w-full rounded border">{catalog.cityDefinition.ueRoster.map(row=><option key={row.ueId} value={row.ueId}>{row.ueId}</option>)}</select></label>
          <label className="block">服務<select aria-label={'服務 '+(index+1)} value={d.serviceId} onChange={event=>{
            const serviceId=event.target.value,profileId=Object.keys(catalog.catalog.services[serviceId]?.trafficProfiles??{})[0]??''
            replace(index,{...d,serviceId,traffic:defaults(catalog,d.ueId,serviceId,profileId)})
          }} className="min-h-9 w-full rounded border">{(ue?.serviceIds??[]).filter(id=>catalog.catalog.services[id]).map(id=><option key={id} value={id}>{id}</option>)}</select></label>
          <label className="block">流量 profile<select aria-label={'流量 profile '+(index+1)} value={d.traffic.profileId} onChange={event=>replace(index,{...d,traffic:defaults(catalog,d.ueId,d.serviceId,event.target.value)})} className="min-h-9 w-full rounded border">{Object.keys(service?.trafficProfiles??{}).map(id=><option key={id} value={id}>{id}</option>)}</select></label>
          {profile&&<p>{profile.protocol}／{profile.direction}（系統設定）</p>}
          {profile?.supportsTargetSendRate?<label className="block">目標發送速率（bps）
            <input aria-label={'目標發送速率 '+(index+1)} type="number" min={profile.minBps} max={profile.maxBps} step="any" value={d.traffic.loadParameters.targetSendRateBps??''} onChange={event=>replace(index,{...d,traffic:{...d.traffic,loadParameters:event.target.value===''?{}:{targetSendRateBps:Number(event.target.value)}}})} className="min-h-9 w-full rounded border px-2"/>
            <span>{profile.minBps}–{profile.maxBps} bps；發送需求不等於 QoS 保證。</span>
          </label>:<p>本 profile 不開放速率調整；使用伺服器定義的流量。</p>}
          <label className="block">品質等級<select aria-label={'品質等級 '+(index+1)} value={d.qualityLevel} onChange={event=>replace(index,{...d,qualityLevel:event.target.value as ServiceDemand['qualityLevel']})} className="min-h-9 w-full rounded border"><option value="基本">基本</option><option value="高品質">高品質</option></select></label>
          <label className="block">連線保持<select aria-label={'連線保持 '+(index+1)} value={d.continuityRequirement} onChange={event=>replace(index,{...d,continuityRequirement:event.target.value as ServiceDemand['continuityRequirement']})} className="min-h-9 w-full rounded border">{(catalog.continuityRequirements??['嚴格連線保持']).map(mode=><option key={mode} value={mode}>{mode}</option>)}</select></label>
          <button type="button" onClick={()=>model.replaceDemands(state.demands.filter((_,i)=>i!==index))} className="min-h-9 rounded border px-3">移除此需求</button>
        </fieldset>
      })}</div>
      <div className="flex flex-wrap gap-2 text-xs">
        <button type="button" disabled={!editable||atLimit} onClick={add} className="min-h-9 rounded border px-3">新增服務需求</button>
        <button type="button" disabled={!editable||Boolean(limitText)} onClick={()=>void model.save()} className="min-h-9 rounded border px-3">保存全城需求</button>
        <button type="button" disabled={!editable||!state.draft||Boolean(limitText)} onClick={()=>void model.freeze()} className="min-h-9 rounded border px-3">凍結已保存需求</button>
        {state.draft?.status==='frozen'&&<button type="button" disabled={state.pending||state.uncertain} onClick={model.newScenario} className="min-h-9 rounded border px-3">建立下一情境需求</button>}
      </div>
      <p className="text-xs">凍結不可逆，不能在同一情境修改需求。品質數值、政策、資源與 UPF 由系統解析；高品質不授予搶占權。</p>
      <button type="button" data-testid="city-demand-submit" disabled={state.draft?.status!=='frozen'||state.pending||state.uncertain||Boolean(state.operationRef)||Boolean(limitText)} onClick={()=>void model.submit()} className="min-h-10 rounded border px-3 text-sm">提交此凍結版本供系統解析（非開始 AI 執行）</button>
      <button type="button" data-testid="scenario-start" disabled={!model.canStart()} onClick={()=>void model.start()} className="ml-2 min-h-10 rounded border px-3 text-sm">啟動凍結情境</button>
      {model.canRetryStart()&&<button type="button" data-testid="scenario-start-retry" onClick={()=>void model.start(true)} className="ml-2 min-h-10 rounded border px-3 text-sm">重試此凍結版本</button>}
    </>}
    {state.uncertain&&<section role="status" className="text-xs text-amber-800"><p>前次寫入結果未知。禁止修改需求或重建請求；先核對原始操作。</p><button type="button" disabled={state.pending} onClick={()=>void model.retry()} className="min-h-9 rounded border px-3">以原請求核對受理</button></section>}
    <CityAdmissionView state={state} refresh={()=>void model.refreshOperation()}/>
    <CityStartupView state={state} refresh={()=>void model.refreshNative()} stop={()=>void model.stopNative()} canStop={model.canStopNative()}
      resumeApplication={model.hasPendingApplication()?()=>void model.resumePendingStartup():undefined}
      retryProbe={id=>void model.resumePendingStartup(id)}
      readReceiver={model.hasRetainedReceiver()?()=>void model.readRetainedReceiver():undefined}
      recoverWorkload={model.hasRetainedWorkload()?()=>void model.readRetainedReceiver(true):undefined}
      runDiscussion={()=>void model.runDiscussion()} canRunDiscussion={model.canRunDiscussion()}/>
  </section>
}
export function CityDemandWorkspace({cityRef}:{cityRef:CityDemandRequest['cityDefinitionRef']}){
  const activeScenarioId=useActiveBootstrapScenario()
  const model=useMemo(()=>new CityDemandWorkspaceModel(cityRef),[cityRef.cityId,cityRef.revision])
  const state=useSyncExternalStore(model.subscribe,model.getSnapshot,model.getSnapshot)
  useEffect(()=>()=>model.dispose(),[model])
  useEffect(()=>{void model.restoreStart(activeScenarioId??undefined)},[model,activeScenarioId])
  const nativeStatus=state.nativeDraft?.nativeExecution.status
  const discussionState=state.nativeDraft?.orchestration?.discussionState
  const executionState=state.nativeDraft?.orchestration?.executionState
  useEffect(()=>{
    if(!state.nativeDraft||!(['queued','running','partial','unknown'].includes(nativeStatus??'')
      ||discussionState==='running'||['prepared','authorized','applying','verifying'].includes(executionState??'')))return
    const timer=setInterval(()=>{if(!model.getSnapshot().pending)void model.pollNative()},3000)
    return()=>clearInterval(timer)
  },[model,state.nativeDraft?.scenarioRunId,nativeStatus,discussionState,executionState])
  return <CityDemandWorkspaceView key={cityRef.cityId+'\u0000'+cityRef.revision} state={state} model={model}/>
}
