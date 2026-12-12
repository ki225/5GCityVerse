import {adaptivePoll,ROUND_ENDED_POLL_MS} from '../../../services/pollingPolicy'
import {useEffect,useMemo,useRef,useSyncExternalStore} from 'react'
import {policies,type DecisionPolicy,useCases} from '../../../services/intent/cityDemandWorkspace'
import {formatRate} from '../../domain/rateFormat'
import type {CityDemandRequest} from '../../../services/intent/cityDemand'
import {availableUes,type DemandSelection} from './DemandEditor'
import {CityDemandWorkspaceModel,type WorkspaceState} from '../../domain/cityDemandWorkspaceModel'
import {useActiveBootstrapScenario} from '../../../onprem/components/OnpremRuntime/CityBootstrapGate'
import {resolveDemandLimit,demandLimitMessage,demandLimitReached} from '../../../domain/scenarioLimits'
import {summarizeReceivers,receiverSummaryText} from '../../domain/startupDisplay'
import { residentForDemand } from '../../../onprem/services/city/cityPopulation'
import { useCityDemand } from '../../context/CityDemandContext'
import { terms, workspaceMessage, slotReasonMessage, serviceName, positionText } from '../../../i18n/terms'
import { StatusBadge } from '../../../theme/StatusBadge'
import { operationStatus } from '../../../theme/status'
import { PulseValue } from '../CityMotion'
import { CatalogState } from './CatalogState'
import { useSystemState } from '../../context/useSystemState'
import { expectedGnb } from './DemandMapLayer'
import { gnbChange } from '../../domain/actualGnb'
export function CityStartupView({state,refresh,resumeApplication,retryProbe,readReceiver,recoverWorkload,runDiscussion,canRunDiscussion=false}: {
  state:WorkspaceState;refresh:()=>void;resumeApplication?:()=>void;retryProbe?:(id:string)=>void;readReceiver?:()=>void;recoverWorkload?:()=>void;runDiscussion?:()=>void;canRunDiscussion?:boolean
}){
  const draft=state.roundDraft
  if(!draft)return null
  const execution=draft.nativeExecution,readiness=state.executionReadiness
  const submission=execution.submission
  const receiverSummary=summarizeReceivers(execution.demands)
  return <section data-testid="city-startup-result" className="space-y-2 rounded border p-3 text-xs" aria-label="城市情境啟動與實際連線">
    <div className="flex items-center justify-between gap-2"><h4 className="font-bold">情境啟動</h4>
      <StatusBadge status={execution.status==='running'?'running':operationStatus(execution.status)}/>
    </div>
    {execution.demands&&execution.demands.length>0&&<p data-testid="city-receiver-summary"><PulseValue value={receiverSummaryText(receiverSummary)}>{receiverSummaryText(receiverSummary)}</PulseValue></p>}
    {execution.demands?.filter(row=>row.position && row.positionSource).map(row=><div key={row.demandId}>{row.ueId} · {positionText(row.position,row.positionSource)}</div>)}
    {readiness?<><p>最近一次即時連線檢查 · 觀測 UE {readiness.observedUes}/{readiness.requestedUes}</p>
      <p>UE 註冊{readiness.checks.registered?'已確認':'待確認'} · 即時接收端量測{readiness.checks.receiverWindowFresh?'已回讀':'待回讀'}</p>
      </>:null}
    {runDiscussion&&submission?.status==='active'&&(draft.orchestration?.discussionState==='not_started'||execution.discussionRetryAvailable)&&<div className="space-y-1">
      <button type="button" data-testid={execution.discussionRetryAvailable?'city-ai-retry':'city-ai-run'} disabled={!canRunDiscussion} onClick={runDiscussion} className="min-h-9 rounded border px-3">{execution.discussionRetryAvailable?'重新執行本輪 AI 決策':'執行本輪 AI 決策'}</button>
    </div>}
    <button type="button" disabled={state.pending||state.readinessPending||state.uncertain} onClick={refresh} className="min-h-9 rounded border px-3">查詢原情境啟動結果</button>
    {resumeApplication&&<button type="button" data-testid="city-resume-application" disabled={state.pending||state.uncertain||state.stopRequested} onClick={resumeApplication} className="ml-2 min-h-9 rounded border px-3">核對現有應用並繼續啟動</button>}
    {readReceiver&&<button type="button" data-testid="city-reconcile-receiver" disabled={state.pending||state.uncertain||state.stopRequested} onClick={readReceiver} className="ml-2 min-h-9 rounded border px-3">核對此接收端量測</button>}
    {recoverWorkload&&<button type="button" data-testid="city-recover-workload" disabled={state.pending||state.uncertain||state.stopRequested} onClick={recoverWorkload} className="ml-2 min-h-9 rounded border px-3">接回執行中的流量</button>}
    {retryProbe&&submission?.status==='active'&&execution.demands?.map(row=>row.probeRetryAvailable&&row.retryableProbeCommandId
      ? <button key={row.demandId} type="button" data-testid="city-retry-probe" disabled={state.pending||state.uncertain||state.stopRequested} onClick={()=>retryProbe(row.retryableProbeCommandId!)} className="ml-2 min-h-9 rounded border px-3">重新檢查 {row.ueId} 到接收端的連線</button> : null)}
  </section>
}
export function CityDemandWorkspaceView({state,model,onStarted,onSelectDemand,actualGnb}:{actualGnb?:ReadonlyMap<string,string>;onSelectDemand?:(s:DemandSelection)=>void;state:WorkspaceState;model:CityDemandWorkspaceModel;onStarted?:()=>void}){
  const city=useCityDemand()
  const system=useSystemState()
  const activeScenarioId=useActiveBootstrapScenario()
  function refresh(){
    city?.refreshCatalog()
    if(!state.catalog && !state.draft && !state.roundDraft)void model.restoreStart(activeScenarioId??undefined)
    else void model.refresh()
  }
  const catalog=state.catalog,editable=model.editable()
  const limit=resolveDemandLimit(catalog?.limits),limitText=demandLimitMessage(state.demands.length,limit),atLimit=demandLimitReached(state.demands.length,limit)
  // Why 啟動情境 is greyed out, in the order the operator can fix it; undefined when it can start.
  const startBlock=!state.draft?terms.startNeedSave
    :state.pending?terms.startPending
    :limitText?terms.startOverLimit
    :(state.uncertain&&!state.launchStage)?terms.startUncertain
    :(!state.launchStage&&Boolean(state.draft.nativeExecution.submission)&&!model.canRetryStart())?terms.startAlreadySubmitted
    :(state.draft.status==='draft'&&model.hasUnsavedChanges())?terms.startNeedSave
    :undefined
  const addHint=atLimit?terms.limitReached:catalog&&!availableUes(catalog,state.demands).length?terms.noUnusedUe:undefined
  return <section data-testid="structured-city-demand-workspace" className="space-y-3 rounded-xl border border-emerald-200 bg-white p-3">
    {!catalog && <CatalogState failed={Boolean(state.error)} refresh={refresh} message={state.catalogLoadFailed ? terms.loadFailed : workspaceMessage(state.error)}/>}
    {catalog && state.error && <p role="alert" className="text-xs text-red-700">{state.launchStage && terms[state.launchStage]+' · '}{workspaceMessage(state.error)}</p>}
    {catalog&&<>
      <div className="flex items-center justify-between gap-3 text-xs">
        <span className="rounded-full bg-slate-100 px-2 py-1">{state.demands.length} {terms.demandCount}</span>
        {limit.max===null&&<span data-testid="city-demand-limit-unknown" className="text-slate-600">{terms.limitUnknown}{limit.reason?' · '+slotReasonMessage(limit.reason):''}</span>}
      </div>
      {limitText&&<p role="alert" data-testid="city-demand-over-limit" className="text-xs text-red-700">{limitText}</p>}
      {state.demands.length===0&&<p role="status" className="text-sm">{terms.emptyDemand}</p>}
      <div className="demand-list">{state.demands.map(d=>{
        const profile=catalog.catalog.services[d.serviceId]?.trafficProfiles[d.traffic.profileId]
        const rate=d.traffic.loadParameters.targetSendRateBps??profile?.defaultBps
        const resident=residentForDemand(city?.population,d.ueId)
        const position=d.position??resident?.position
        const source=d.position ? (catalog.positionedDemands ? 'demand' : undefined) : resident?.positionSource
        const ue=catalog.cityDefinition.ueRoster.find(row=>row.ueId===d.ueId)
        // The gNB this demand will register on: the operator's choice, else what the access mode decides (nearest / fixed).
        const gnb=expectedGnb(catalog,city?.caps?.cityAccessCatalog?.gnbs??[],position??undefined,d.servingGnbId)?.cellId??d.servingGnbId
        return <button type="button" key={d.demandId} data-testid="structured-service-demand" className="row-pulse"
          onClick={()=>onSelectDemand?.({kind:'edit',id:d.demandId,focus:true})}>
          <strong>{d.ueId}</strong><span>{d.useCase?useCases[d.useCase].name:serviceName(d.serviceId,ue?.serviceIds.indexOf(d.serviceId)??0)}</span>
          <span>{profile?.direction} · {formatRate(rate)}</span>
          <span className="demand-tag" data-testid="demand-quality">{d.qualityLevel}</span>
          <span className="demand-tag" data-testid="demand-priority">{terms.priority} {d.priority==='high'?terms.priorityHigh:d.priority==='low'?terms.priorityLow:terms.priorityNormal}</span>
          {(()=>{const moved=gnbChange(gnb,actualGnb?.get(d.ueId));return moved
            ? <span className="demand-tag" data-testid="demand-gnb" data-moved="true" title={`草稿設定 ${moved.draft};目前實際連線在 ${moved.actual}(AI 已調整)`}>{terms.servingGnb} {moved.draft} → {moved.actual}(AI 已調整)</span>
            : <span className="demand-tag" data-testid="demand-gnb">{terms.servingGnb} {gnb??'—'}</span>})()}
          <small>{positionText(position??undefined,source)}</small>
        </button>
      })}</div>
      <label className="flex items-center justify-between gap-2 text-xs">網路調整策略
        <select className="rounded border px-2 py-2" disabled={!editable||state.launching} value={state.policy}
          onChange={e=>model.setPolicy(e.target.value as DecisionPolicy)}>
          {Object.entries(policies).map(([key,name])=><option key={key} value={key}>{name}</option>)}
        </select>
      </label>
      <div className="flex flex-wrap gap-2 text-xs">
        <button type="button" title={addHint} disabled={!editable||Boolean(addHint)} onClick={()=>onSelectDemand?.({kind:'place'})} className="min-h-9 rounded border px-3">{terms.addDemand}</button>
        <button type="button" disabled={state.pending || Boolean(limitText) || (!editable && !(state.uncertain && !state.launchStage && (!state.draft || state.draft.editable)))}
          onClick={()=>void (state.uncertain ? model.retry() : model.save())} className="min-h-9 rounded border px-3">{state.uncertain && !state.launchStage ? terms.reconcile : terms.save}</button>
        <button type="button" data-testid="scenario-start" disabled={Boolean(startBlock)} title={startBlock}
          onClick={async()=>{if(await model.launch())onStarted?.()}} className="min-h-9 rounded bg-emerald-700 px-4 font-semibold text-white disabled:opacity-40">
          {state.operationRef && !state.admission ? terms.readOperation : state.launchStage && state.error ? (state.uncertain ? terms.reconcile : terms.retry) : terms.start}</button>
      </div>
      <p data-testid="ai-auto-note" className="text-xs text-slate-600">{state.policy==='hold'?'持續量測，不呼叫模型或調整網路。':state.policy==='rule'?'依負載與品質規則調整，不呼叫模型。':terms.aiAutoNote(system.state?.ai.maxCycles??null)}</p>
      {startBlock && state.demands.length>0 && <p role="status" data-testid="scenario-start-hint" className="text-xs text-slate-600">{terms.startDisabledPrefix}{startBlock}</p>}
    </>}
  </section>
}
export function useDemandWorkspace(cityRef:CityDemandRequest['cityDefinitionRef']){
  const activeScenarioId=useActiveBootstrapScenario()
  const caps=useCityDemand()?.caps
  const spatial=useRef(caps)
  spatial.current=caps
  const model=useMemo(()=>new CityDemandWorkspaceModel(cityRef,undefined,()=>({
    bounds:spatial.current?.cityAccessCatalog?.coordinates.bounds
  })),[cityRef.cityId,cityRef.revision])
  const state=useSyncExternalStore(model.subscribe,model.getSnapshot,model.getSnapshot)
  useEffect(()=>()=>model.dispose(),[model])
  useEffect(()=>{
    if(!cityRef.cityId)return
    const restore = () => {
      if(model.getSnapshot().pending)return
      unsubscribe()
      void model.restoreStart(activeScenarioId??undefined)
    }
    const unsubscribe=model.subscribe(restore)
    restore()
    return unsubscribe
  },[model,activeScenarioId])
  const executionStatus=state.roundDraft?.nativeExecution.status
  const discussionState=state.roundDraft?.orchestration?.discussionState
  const executionState=state.roundDraft?.orchestration?.executionState
  useEffect(()=>{
    if(!state.roundDraft||!(['queued','running','partial','unknown'].includes(executionStatus??'')
      ||discussionState==='running'||['prepared','authorized','applying','verifying'].includes(executionState??'')))return
    const stopPolling=adaptivePoll(()=>{if(!model.getSnapshot().pending && !model.getSnapshot().launchStage)return model.pollRound()},3000,15000,ROUND_ENDED_POLL_MS)
    return stopPolling
  },[model,state.roundDraft?.scenarioRunId,executionStatus,discussionState,executionState])
  return {state,model}
}
