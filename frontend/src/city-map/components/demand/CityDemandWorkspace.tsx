import {useEffect,useMemo,useRef,useState,useSyncExternalStore} from 'react'
import {formatRate} from '../../domain/rateFormat'
import type {CityDemandRequest} from '../../../services/intent/cityDemand'
import {keepOriginalDemands} from '../../../services/intent/negotiation'
import {availableUes,type DemandSelection} from './DemandEditor'
import {CityDemandWorkspaceModel,type WorkspaceState} from '../../domain/cityDemandWorkspaceModel'
import {useActiveBootstrapScenario} from '../../../onprem/components/OnpremRuntime/CityBootstrapGate'
import {resolveDemandLimit,demandLimitMessage,demandLimitReached} from '../../../domain/scenarioLimits'
import {summarizeReceivers,receiverSummaryText} from '../../domain/startupDisplay'
import { useCityDemand } from '../../context/CityDemandContext'
import { terms, workspaceMessage, slotReasonMessage, serviceName, positionText, trafficName } from '../../../i18n/terms'
import { StatusBadge } from '../../../theme/StatusBadge'
import { operationStatus, type NetworkStatus } from '../../../theme/status'
import type { NativeExecution } from '../../../services/intent/cityDemandWorkspace'
import { PulseValue } from '../CityMotion'
import { CatalogState } from './CatalogState'
import { ManagementGoals, hasAuthorization } from './ManagementGoals'
import { objectiveLabels, qosPolicySummary, emptyManagementGoals as defaultGoals } from '../../domain/managementGoals'
const taskStatus:Record<string,string>={
  completed:'完成',skipped:'略過',pending:'待執行',running:'執行中',failed:'失敗',blocked:'受阻',canceled:'取消'
}

export function executionStatus(execution:NativeExecution):NetworkStatus {
  const summary=summarizeReceivers(execution.demands)
  return execution.status==='running' && summary.measured>0 && summary.measured===summary.total?'running':operationStatus(execution.status)
}
export function CityStartupView({state,status,receiverProgress,refresh,resumeApplication,retryProbe,readReceiver,recoverWorkload,runDiscussion,canRunDiscussion=false,progressShown=false}: {
  progressShown?:boolean;state:WorkspaceState;status?:NetworkStatus;receiverProgress?:Parameters<typeof receiverSummaryText>[1];refresh:()=>void;resumeApplication?:()=>void;retryProbe?:(id:string)=>void;readReceiver?:()=>void;recoverWorkload?:()=>void;runDiscussion?:()=>void;canRunDiscussion?:boolean
}){
  const draft=state.nativeDraft
  if(!draft)return null
  const execution=draft.nativeExecution,readiness=state.nativeReadiness
  const submission=execution.submission
  const summary=summarizeReceivers(execution.demands)
  const receiverText=receiverSummaryText(summary,receiverProgress)
  const ueCount=new Set(execution.demands?.map(row=>row.ueId)).size
  const receivedUes=receiverProgress
    ? receiverProgress.verified===null?'待更新':receiverProgress.verified+'/'+receiverProgress.requested
    : ueCount-new Set(summary.missing.map(row=>row.ueId)).size+'/'+ueCount
  const briefText='接收 UE '+receivedUes
    +' · 實收速率 '+(summary.measured?summary.mbps.toFixed(3)+' Mbps'+(summary.missing.length?'（部分）':''):'—')
    +' · 丟包 '+(summary.packets===0?'未知':(summary.lostPackets===0?'0 包':summary.lostPackets.toLocaleString()+'/'+summary.packets.toLocaleString()+' 包')+(summary.unknownLoss?'（部分未知）':''))
  const shownStatus=status??executionStatus(execution)
  const failedTasks=execution.demands?.flatMap(row=>Object.entries(row.subIntentTasks??{})
    .filter(([,task])=>task.outcome==='failed'||task.outcome==='blocked').map(([name,task])=>row.ueId+' · '+name+' '+taskStatus[task.outcome]))??[]
  const reattached=execution.demands?.filter(row=>row.reattachStarted).map(row=>row.ueId)??[]
  const normal=['running','deploying','stopping','ended'].includes(shownStatus)&&!state.uncertain&&!state.error&&failedTasks.length===0
  const query=<button type="button" disabled={state.pending||state.nativeReadinessPending||state.uncertain} onClick={refresh} className="min-h-9 rounded border px-3">查詢原情境啟動結果</button>
  return <section data-testid="city-startup-result" className={progressShown?'space-y-2 text-xs':'space-y-2 rounded-xl border border-emerald-100 bg-emerald-50/40 p-3 text-xs'} aria-label="城市情境啟動與實際連線">
    {!progressShown&&<div className="flex flex-wrap items-center justify-between gap-2">
      {execution.demands&&execution.demands.length>0?<p data-testid="city-receiver-summary"><PulseValue value={briefText}>{briefText}</PulseValue></p>:<span>情境啟動</span>}
      <StatusBadge status={shownStatus}/>
    </div>}
    {failedTasks.length>0&&<p role="alert" className="break-words text-red-700">{failedTasks.join('；')}</p>}
    {reattached.length>0&&<p role="status" className="text-amber-700">{reattached.join('、')} 已嘗試重新註冊（非換手），PDU 工作階段可能中斷。</p>}
    <details className="rounded border p-2"><summary className="cursor-pointer">連線細節</summary><div className="mt-2 space-y-2 break-words">
    {execution.demands&&execution.demands.length>0&&<p>{receiverText}</p>}
    {normal&&query}
    {execution.demands?.filter(row=>row.position && row.positionSource).map(row=><div key={row.demandId}>{row.ueId} · {positionText(row.position,row.positionSource)}</div>)}
    {execution.demands?.filter(row=>row.previousGnbId).map(row=><p key={row.demandId} data-testid="city-gnb-change">{row.ueId} · 原服務 gNB {row.previousGnbId} · 目標 {row.expectedGnbId??'—'} · 實際 {row.actualGnbId??'未確認'} · {
      row.reattachStarted
        ? row.actualGnbId&&row.actualGnbId!==row.previousGnbId ? '已重新註冊到另一座 gNB（非換手），原有 PDU 工作階段不保留' : '已嘗試重新註冊（非換手），PDU 可能已中斷，未確認切換'
        : '未執行跨站重新註冊'}</p>)}
    {execution.demands?.map(row=>row.subIntentTasks&&<details className="rounded border p-2" key={row.demandId}>
      <summary>{row.ueId} · 啟動任務 {Object.values(row.subIntentTasks).filter(t=>['completed','skipped'].includes(t.outcome)).length}/{Object.keys(row.subIntentTasks).length}</summary>
      <ol>{Object.entries(row.subIntentTasks).map(([name,task])=><li key={name} className="mt-1 break-words">
        <strong>{taskStatus[task.outcome]??task.outcome}</strong> · {name}
        {task.dependsOn.length>0&&<div className="text-slate-500">前置任務 {task.dependsOn.join('、')}</div>}
      </li>)}</ol>
    </details>)}
    {readiness?<><p>最近一次即時連線檢查 · 觀測 UE {readiness.observedUes}/{readiness.requestedUes}</p>
      <p>UE 註冊{readiness.checks.registered?'已確認':'待確認'} · 即時接收端量測{readiness.checks.receiverWindowFresh?'已回讀':'待回讀'}</p>
      </>:null}
    </div></details>
    {runDiscussion&&submission?.status==='active'&&(draft.orchestration?.discussionState==='not_started'||execution.discussionRetryAvailable)&&<div className="space-y-1">
      <button type="button" data-testid={execution.discussionRetryAvailable?'city-ai-retry':'city-ai-run'} disabled={!canRunDiscussion} onClick={runDiscussion} className="min-h-9 rounded border px-3">{execution.discussionRetryAvailable?'重新執行本輪 AI 決策':'執行本輪 AI 決策'}</button>
    </div>}
    {!normal&&query}
    {resumeApplication&&<button type="button" data-testid="city-resume-application" disabled={state.pending||state.uncertain||state.nativeStopRequested} onClick={resumeApplication} className="ml-2 min-h-9 rounded border px-3">核對現有應用並繼續啟動</button>}
    {readReceiver&&<button type="button" data-testid="city-reconcile-receiver" disabled={state.pending||state.uncertain||state.nativeStopRequested} onClick={readReceiver} className="ml-2 min-h-9 rounded border px-3">核對此接收端量測</button>}
    {recoverWorkload&&<button type="button" data-testid="city-recover-workload" disabled={state.pending||state.uncertain||state.nativeStopRequested} onClick={recoverWorkload} className="ml-2 min-h-9 rounded border px-3">接回執行中的流量</button>}
    {retryProbe&&submission?.status==='active'&&execution.demands?.map(row=>row.probeRetryAvailable&&row.retryableProbeCommandId
      ? <button key={row.demandId} type="button" data-testid="city-retry-probe" disabled={state.pending||state.uncertain||state.nativeStopRequested} onClick={()=>retryProbe(row.retryableProbeCommandId!)} className="ml-2 min-h-9 rounded border px-3">重新檢查 {row.ueId} 到接收端的連線</button> : null)}
  </section>
}
export function CityDemandWorkspaceView({state,model,onStarted,onSelectDemand,tab='demand',onGoals,locked=false,placing=false}:{onSelectDemand?:(s:DemandSelection)=>void;state:WorkspaceState;model:CityDemandWorkspaceModel;onStarted?:()=>void;tab?:'demand'|'goals';onGoals?:()=>void;locked?:boolean;placing?:boolean}){
  const city=useCityDemand()
  const activeScenarioId=useActiveBootstrapScenario()
  function refresh(){
    city?.refreshCatalog()
    if(!state.catalog && !state.draft && !state.nativeDraft)void model.restoreStart(activeScenarioId??undefined)
    else void model.refresh()
  }
  const catalog=state.catalog,editable=!locked&&model.editable()
  const [declining,setDeclining]=useState<'busy'|'failed'>()
  async function keepOriginal(){
    if(!state.catalog||!state.draft||declining==='busy')return
    setDeclining('busy')
    try{
      await keepOriginalDemands(state.catalog,state.draft)
      await model.refresh()
      setDeclining(undefined)
    }catch{setDeclining('failed')}
  }
  const goals=state.managementGoals??defaultGoals
  const [goalsPending,setGoalsPending]=useState(false)
  // 只擋仍可編輯的草稿；frozen 與已啟動情境的恢復、重試不受影響。
  const automatic=hasAuthorization(goals)&&Boolean(state.draft?.automaticOperations || model.hasUnsavedChanges() && !hasAuthorization(state.draft?.managementGoals??defaultGoals))
  const oldAuthorization=editable&&!automatic&&hasAuthorization(goals),held=editable&&(goalsPending||oldAuthorization)
  const demand=state.demands.length===1?state.demands[0]:undefined
  const trafficDirection=demand && catalog?.catalog.services[demand.serviceId]?.trafficProfiles[demand.traffic.profileId]?.direction
  const reconciling=state.uncertain&&!state.launchStage
  // 本機策略：含舊版直接 QER 欄位的草稿不得啟動；重新保存（或複製）只移除該欄位，不新增任何授權。
  const legacyRate=Boolean(state.draft?.managementGoals?.sessionAmbrKbps)&&!state.draft?.nativeExecution.submission
  const dirty=legacyRate||!state.draft||state.draft.status==='draft'&&(!state.managementGoals||model.hasUnsavedChanges())
  // 舊版凍結但未送出的草稿帶有預先授權：只能複製到新草稿；啟動中或待查詢的操作不受影響。
  const staleAuthorization=state.draft?.status==='frozen'&&!locked&&!state.draft.nativeExecution.submission&&!state.launchStage&&!state.operationRef&&!automatic&&hasAuthorization(goals)
  async function save(){
    if(!state.managementGoals&&model.editable())model.setManagementGoals(defaultGoals)
    await model.save()
  }
  const limit=resolveDemandLimit(catalog?.limits),limitText=demandLimitMessage(state.demands.length,limit),atLimit=demandLimitReached(state.demands.length,limit)
  const needsPosition=editable && state.demands.some(d=>!d.position)
  const addHint=atLimit?terms.limitReached:catalog&&!availableUes(catalog,state.demands).length?terms.noUnusedUe:undefined
  const empty=editable&&!state.demands.length&&!state.draft&&!state.uncertain&&!held
  return <section data-testid="structured-city-demand-workspace" className="demand-workspace space-y-3 rounded-xl border border-slate-200 bg-white p-3">
    {!catalog && <CatalogState failed={Boolean(state.error)} refresh={refresh} message={state.catalogLoadFailed ? terms.loadFailed : workspaceMessage(state.error)}/>}
    {catalog && state.error && state.error!=='negotiation.pending' && <p role="alert" className="text-xs text-red-700">{state.launchStage && terms[state.launchStage]+' · '}{workspaceMessage(state.error)}</p>}
    {catalog && state.error==='negotiation.pending' && <div className="space-y-2 rounded border border-primary-200 bg-white p-2 text-xs">
      <p role="alert">此草稿還有一個未決定的舊協商方案，需先結束才能啟動。保留原需求會拒絕該方案，需求與授權不變。</p>
      <button type="button" disabled={state.pending||state.uncertain||declining==='busy'} onClick={()=>void keepOriginal()} className="min-h-9 rounded border px-3 disabled:opacity-40">{declining==='busy'?'處理中…':'保留原需求'}</button>
      {declining==='failed'&&<p role="alert" className="text-red-700">無法確認是否已拒絕舊方案，請再試一次。</p>}
    </div>}
    {catalog&&empty&&<div className="demand-empty" role="tabpanel" id={`learn-${tab}-panel`} aria-labelledby={`learn-${tab}-tab`}>
      <svg width="56" height="56" viewBox="0 0 56 56" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
        <circle cx="28" cy="28" r="28" fill="var(--color-primary-100)" stroke="none"/>
        <path d="M28 37S18 27 18 21a10 10 0 1 1 20 0c0 6-10 16-10 16Z"/>
        <circle cx="28" cy="21" r="3.5"/><path d="M19 32c-10 3-5 10 9 10s19-7 9-10"/>
      </svg>
      <h3>{placing?'在地圖上選擇 UE 位置':tab==='goals'?'先建立流量需求':terms.emptyDemand}</h3>
      <p role="status">{addHint??(placing?'點選地圖空白處，再設定服務和流量。':tab==='goals'?'加入 UE 後，就能向 AI 說明管理目標。':'在地圖放置 UE，設定服務和流量。')}</p>
      <button type="button" disabled={!placing&&Boolean(addHint)} className={placing?'rounded-lg border':'rounded-lg bg-primary-600 text-white'}
        onClick={()=>onSelectDemand?.(placing?null:{kind:'place'})}>{placing?'取消定位':terms.addDemand}</button>
    </div>}
    {catalog&&!empty&&<>
      {locked&&<p role="status" className="text-xs text-slate-600">實驗進行中，以下設定僅供查看。</p>}
      {needsPosition&&<p role="status" className="text-sm">請為每台 UE 選擇位置。</p>}
      {limitText&&<p role="alert" data-testid="city-demand-over-limit" className="text-xs text-red-700">{limitText}</p>}
      <div role="tabpanel" id="learn-demand-panel" aria-labelledby="learn-demand-tab" hidden={tab!=='demand'} className="space-y-3">
      <div className="flex items-center justify-between gap-3 text-xs">
        <span className="rounded-full bg-slate-100 px-2 py-1">{state.demands.length} {terms.demandCount}</span>
        {limit.max===null&&<span data-testid="city-demand-limit-unknown" className="text-slate-600">{terms.limitUnknown}{limit.reason?' · '+slotReasonMessage(limit.reason):''}</span>}
      </div>
      {state.demands.length===0&&<p role="status" className="text-sm">{terms.emptyDemand}</p>}
      <div className="demand-list">{state.demands.map((d,i)=>{
        const profile=catalog.catalog.services[d.serviceId]?.trafficProfiles[d.traffic.profileId]
        const rate=d.traffic.loadParameters.targetSendRateBps??profile?.defaultBps
        const action=d.position?'移動':'在地圖定位'
        const ue=catalog.cityDefinition.ueRoster.find(row=>row.ueId===d.ueId)
        return <div key={d.demandId} className="flex gap-1">
          <button type="button" data-testid="structured-service-demand" className="row-pulse flex-1"
          onClick={()=>onSelectDemand?.({kind:'edit',id:d.demandId,focus:true})}>
          <strong>{d.ueId}</strong><span>{serviceName(d.serviceId,ue?.serviceIds.indexOf(d.serviceId)??0)}</span>
          <span>{trafficName(profile?.protocol??'',profile?.direction??'',i,d.traffic.profileId)}</span>
          <span>{formatRate(rate)}</span><small>{positionText(d.position,catalog.positionedDemands?'demand':undefined)}</small>
          </button>
          {editable&&<button type="button" aria-label={action+' '+d.ueId} onClick={()=>onSelectDemand?.({kind:'move',id:d.demandId})}>{action}</button>}
        </div>
      })}</div>
      {held&&<p role="status" className="text-xs text-amber-700">{oldAuthorization?'請先到 AI 管理目標「取消舊授權」，再重新保存。':'AI 管理目標有未處理的輸入或建議，處理或清除後才能保存。'}
        <button type="button" onClick={onGoals} className="ml-2 min-h-9 rounded border px-3">前往處理</button></p>}
      <div className="learning-actions text-xs">
        <button type="button" title={addHint}disabled={!editable||Boolean(addHint)} onClick={()=>onSelectDemand?.({kind:'place'})} className="min-h-9 rounded border px-3">{terms.addDemand}</button>
        <button type="button" disabled={held || state.pending || needsPosition || Boolean(limitText) || (!editable && !(reconciling && (!state.draft || state.draft.editable)))}
          onClick={async()=>{
            if(state.uncertain)await model.retry()
            else await save()
            const next=model.getSnapshot()
            if(!next.error&&!next.uncertain&&next.draft)onGoals?.()
          }} className="min-h-9 rounded bg-primary-600 px-4 font-semibold text-white disabled:opacity-40">{reconciling ? terms.reconcile : '保存並前往 AI 管理目標'}</button>
        {!editable&&<button type="button" onClick={onGoals} className="min-h-9 rounded border px-3">查看 AI 管理目標</button>}
      </div>
      </div>
      <div role="tabpanel" id="learn-goals-panel" aria-labelledby="learn-goals-tab" hidden={tab!=='goals'} className="space-y-3">
      <ManagementGoals demands={state.demands} trafficDirection={trafficDirection} value={goals} onChange={model.setManagementGoals} disabled={!editable} pccAvailable={catalog.limits?.dynamicPcc===true} onDirty={setGoalsPending} limits={catalog.limits} automatic={automatic}
        scope={state.draft?{cityId:state.draft.cityDefinitionRef.cityId,runId:state.draft.scenarioRunId,revision:state.draft.revision,phase:'setup'}:undefined}
        saved={editable&&!state.launchStage&&!legacyRate&&!model.hasUnsavedChanges()}/>
      <section className="learning-summary text-xs" aria-label="本次生效設定">
        <details><summary className="cursor-pointer font-bold">本次生效設定</summary>
        <dl>
          <div><dt>流量需求</dt><dd>{state.demands.length} 項</dd></div>
          <div><dt>指定目標</dt><dd>{goals.targets.length?goals.targets.length+' 項':'未指定'}</dd></div>
          <div><dt>管理方向</dt><dd>{objectiveLabels[goals.objective]}</dd></div>
          <div><dt>新連線 UPF</dt><dd>{goals.initialUpfSelection === 'agent' ? 'AI 選擇分配方式'
            : goals.initialUpfSelection === 'fixed' || goals.allowScaling && !goals.qosPolicy ? '依連線數分配' : '沿用預設路徑'}</dd></div>
          {goals.initialUpfSelection&&<div><dt className="shrink-0">啟動前增開 UPF</dt><dd className="min-w-0 text-right">{goals.allowStartupUpf?'最多一台；清理時重新註冊其上的 UE（連線中斷）':'不允許'}</dd></div>}
          <div><dt>自動擴縮資源</dt><dd>{goals.qosPolicy?.allowPathTrial?'僅撤銷後試用一個 UPF':goals.allowScaling?'允許':'不允許'}</dd></div>
          <div><dt>自動重新連線</dt><dd>{goals.allowReconnect?'允許':'不允許'}</dd></div>
          <div><dt>決策次數上限</dt><dd>{goals.maxDecisions} 次</dd></div>
          <div><dt className="shrink-0">PCF QoS 政策</dt><dd className="min-w-0 text-right">{goals.qosPolicy ? qosPolicySummary(goals.qosPolicy, trafficDirection, state.demands) : '未授權'}</dd></div>
        </dl>
        </details>
        {legacyRate&&<p role="status" className="text-amber-700">此設定含已停用的直接 QER 限速（僅供歷史查看），不會執行，也不會轉為 PCF 授權。{state.draft?.status==='draft'?'請按「保存管理目標」移除後再啟動。':'請複製到新草稿後再啟動。'}</p>}
        <p role="status">{dirty?'尚未保存，保存後才能啟動。':'已保存。'}</p>
      </section>
      {staleAuthorization&&<p role="status" className="text-xs text-amber-700">此草稿含已移除的預先授權，請複製到新草稿後再啟動。</p>}
      {state.draft?.status==='frozen'&&!locked&&!state.draft.nativeExecution.submission&&(state.error||legacyRate||staleAuthorization)&&
        <button type="button" disabled={state.pending||state.uncertain} className="text-xs underline" onClick={model.copyUnstarted}>複製到新草稿並清除授權</button>}
      {/* 重新註冊（TS 23.502 §4.2.2）不是換手（§4.9），不保留原 PDU 工作階段。 */}
      <p data-testid="city-reattach-notice" className="text-xs text-amber-700">換 gNB 會重新註冊（非換手）並斷線；要求連線保持者會被阻擋。</p>
      <div className="learning-actions text-xs">
        <button type="button" disabled={held || state.pending || needsPosition || Boolean(limitText) || (!editable && !(reconciling && (!state.draft || state.draft.editable)))}
          onClick={()=>void (state.uncertain ? model.retry() : save())} className="min-h-9 rounded border px-3">{reconciling ? terms.reconcile : '保存管理目標'}</button>
        <button type="button" data-testid="scenario-start" disabled={held || staleAuthorization || locked || needsPosition || state.pending|| !state.draft || Boolean(limitText) || reconciling ||
          (!state.launchStage && Boolean(state.draft.nativeExecution.submission) && !model.canRetryStart()) || dirty}
          onClick={async()=>{if(await model.launch())onStarted?.()}} className="min-h-9 rounded bg-primary-600 px-4 font-semibold text-white disabled:opacity-40">
          {state.operationRef && !state.admission ? terms.readOperation : state.launchStage && state.error ? (state.uncertain ? terms.reconcile : terms.retry) : terms.start}</button>
      </div>
      </div>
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
  const nativeStatus=state.nativeDraft?.nativeExecution.status
  const discussionState=state.nativeDraft?.orchestration?.discussionState
  const executionState=state.nativeDraft?.orchestration?.executionState
  const submissionActive=state.nativeDraft?.nativeExecution.submission?.status==='active'
  useEffect(()=>{
    if(!state.nativeDraft||!(submissionActive||['queued','running','partial','unknown'].includes(nativeStatus??'')
      ||discussionState==='running'||['prepared','authorized','applying','verifying'].includes(executionState??'')))return
    const timer=setInterval(()=>{
      const current=model.getSnapshot()
      if(!current.pending&&(!current.launchStage||current.nativeDraft?.nativeExecution.submission?.status==='active'))void model.pollNative()
    },3000)
    return()=>clearInterval(timer)
  },[model,state.nativeDraft?.scenarioRunId,submissionActive,nativeStatus,discussionState,executionState])
  return {state,model}
}
