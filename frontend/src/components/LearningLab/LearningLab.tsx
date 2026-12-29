import {CityDashboard} from '../../city-map/components/scenario/CityDashboard'
import {IterationControl} from '../../city-map/components/scenario/IterationControl'
import {CityDiscussionView} from '../../city-map/components/scenario/CityDiscussionView'
import {useEffect,useRef,useState} from 'react'
import {FormalIntentProgress} from './FormalIntentProgress'
import type {DemandSelection} from '../../city-map/components/demand/DemandEditor'
import {CityNetworkMap} from '../../city-map/CityNetworkMap'
import {CityDemandWorkspaceView,CityStartupView,executionStatus,useDemandWorkspace} from '../../city-map/components/demand/CityDemandWorkspace'
import {ScenarioLaunchProgress} from '../../city-map/components/scenario/ScenarioLaunchProgress'
import {describeConnection} from '../../city-map/components/scenario/UeConnectionProgressPanel'
import {EventLogDrawer,DrawerProvider,useEventEntries} from '../../city-map/components/scenario/EventLogDrawer'
import {useCityDemand} from '../../city-map/context/CityDemandContext'
import {useFormalIntent} from '../../city-map/context/FormalIntentContext'
import {CityMonitorProvider} from '../../city-map/context/CityMonitorContext'
import {CatalogState} from '../../city-map/components/demand/CatalogState'
import {operationStatus,statusMeta,verdictMeta} from '../../theme/status'
import {StatusBadge} from '../../theme/StatusBadge'
import {terms,workspaceMessage} from '../../i18n/terms'
import {useOnpremScenario} from '../../onprem/components/OnpremRuntime/ScenarioContext'
import {ScenarioFlowProvider,useScenarioFlow} from '../../onprem/components/OnpremRuntime/ScenarioFlowContext'
import {CityBootstrapBadge,useBootstrapReason} from '../../onprem/components/OnpremRuntime/CityBootstrapGate'
import {IntentVerificationSummary} from '../../onprem/components/OnpremRuntime/results/IntentVerificationSummary'
import {NetworkDiagnostics,ResourceChangeSummary} from '../../onprem/components/OnpremRuntime/results/NetworkAiPanel'
import {ExecutionTimeline} from '../../onprem/components/OnpremRuntime/results/ExecutionTimeline'
import {QosTimeline} from '../../onprem/components/OnpremRuntime/results/QosTimeline'
import {IntentWorkspace} from '../../onprem/components/IntentWorkspace/IntentWorkspace'
import {watchConnectionProgress,type ConnectionPollState} from '../../onprem/services/progress/ueConnectionProgress'
import {AgentGovernance} from '../../city-map/components/demand/AgentGovernance'
import {AgentAssurance} from '../../city-map/components/demand/AgentAssurance'
import {AiDecisionCard} from './AiDecisionCard'
import {ExperimentReview,goalWithheld,holdText,LiveManagement,NfRestore,noDecisionText,unfinishedNote} from './ExperimentManagement'
import type {ManagementGoalsValue} from '../../city-map/domain/managementGoals'
import {summarizeReceivers} from '../../city-map/domain/startupDisplay'
import type {AssuranceSnapshot} from '../../services/intent/managementReport'
import {mayCancelQueuedSubmission,mayStopCurrentRound} from '../../onprem/services/scenarioStop'
import {intentEvidence} from '../../onprem/components/IntentWorkspace/intentPresentation'
import '../../city-map/styles/city-workspace.css'
import '../../city-map/styles/city-observability.css'
import { PulseValue, useCityIntro } from '../../city-map/components/CityMotion'
import '../../city-map/styles/city-motion.css'
import '../../city-map/styles/learning-steps.css'
const STEPS = ['全城需求', '實驗進行中', '實驗結果'] as const;

// Cleanup can append another receiver sample after the verdict, even after PCC removal.
// Count a direction once if more than one target refers to the same observation.
function finalReceivers({demands}: AssuranceSnapshot) {
  let measured = 0, bps = 0
  for (const demand of demands) {
    const rates = new Map(demand.values.filter(v => v.metric === 'app_received_bps' && v.unit === 'bps')
      .map(v => [v.direction, v.value]))
    if (!rates.size || [...rates.values()].includes(null)) continue
    measured++
    for (const rate of rates.values()) bps += rate ?? 0
  }
  return {measured, total: demands.length, mbps: bps / 1e6}
}

function PanelTabs<T extends string>({label,tabs,value,onChange}:{label:string;tabs:readonly (readonly [T,string])[];value:T;onChange:(id:T)=>void}){
  return <div role="tablist" aria-label={label} className="learning-tabs" onKeyDown={e=>{
    const move=e.key==='ArrowRight'?1:e.key==='ArrowLeft'?-1:0
    if(!move)return
    e.preventDefault()
    const next=(tabs.findIndex(([id])=>id===value)+move+tabs.length)%tabs.length
    onChange(tabs[next][0])
    ;(e.currentTarget.children[next] as HTMLElement).focus()
  }}>{tabs.map(([id,text])=><button key={id} type="button" role="tab" id={'learn-'+id+'-tab'} aria-controls={'learn-'+id+'-panel'}
    aria-selected={value===id} tabIndex={value===id?0:-1} onClick={()=>onChange(id)}>{text}</button>)}</div>
}
const SPLIT_KEY='city-map-share', SPLIT_DEFAULT=.6, HANDLE_PX=16, PANE_MIN_PX=360
// The share is the map's fraction of the width left after the handle; CSS re-clamps it when the container changes.
function PaneSplitter(){
  const ref=useRef<HTMLDivElement>(null)
  const [share,setShare]=useState(()=>{
    try{const saved=Number(localStorage.getItem(SPLIT_KEY));return saved>0&&saved<1?saved:SPLIT_DEFAULT}catch{return SPLIT_DEFAULT}
  })
  const [width,setWidth]=useState(0)
  useEffect(()=>{
    const box=ref.current?.parentElement
    if(!box||typeof ResizeObserver==='undefined')return
    const observer=new ResizeObserver(()=>setWidth(box.clientWidth-HANDLE_PX))
    observer.observe(box)
    return ()=>observer.disconnect()
  },[])
  const min=width>0?Math.min(.5,PANE_MIN_PX/width):0
  const clamp=(v:number)=>Math.min(1-min,Math.max(min,v))
  const shown=clamp(share)
  useEffect(()=>{ref.current?.parentElement?.style.setProperty('--map-share',String(share))},[share])
  function save(v:number){
    const next=clamp(v)
    setShare(next)
    try{localStorage.setItem(SPLIT_KEY,String(next))}catch{/* storage blocked: keep it for this visit */}
  }
  return <div ref={ref} className="city-pane-splitter" role="separator" tabIndex={0} aria-orientation="vertical" aria-label="調整地圖與實驗欄寬度"
    aria-valuemin={Math.round(min*100)} aria-valuemax={Math.round((1-min)*100)} aria-valuenow={Math.round(shown*100)} aria-valuetext={'地圖 '+Math.round(shown*100)+'%'}
    title="拖曳調整寬度，雙擊復原"
    onPointerDown={e=>{if(e.button!==0)return;e.preventDefault();e.currentTarget.focus();e.currentTarget.setPointerCapture(e.pointerId)}}
    onPointerMove={e=>{
      if(!e.currentTarget.hasPointerCapture(e.pointerId)||width<=0)return
      save((e.clientX-e.currentTarget.parentElement!.getBoundingClientRect().left-HANDLE_PX/2)/width)
    }}
    onDoubleClick={()=>save(SPLIT_DEFAULT)}
    onKeyDown={e=>{
      const next=e.key==='ArrowLeft'?shown-.02:e.key==='ArrowRight'?shown+.02:e.key==='Home'?min:e.key==='End'?1-min:null
      if(next===null)return
      e.preventDefault()
      save(next)
    }}/>
}
export function formalJourneyStep(_stage: string | undefined, operationStatus?: string, submitting = false): number {
  if (operationStatus === 'needs_definition') return 2;
  return operationStatus ? 3 : submitting ? 2 : 1;
}
export function LearningLab() {
  return <CityMonitorProvider><ScenarioFlowProvider><LearningWorkspace/></ScenarioFlowProvider></CityMonitorProvider>;
}
const emptyConnection:ConnectionPollState={progress:null,logs:[],receivedAt:0,fetching:false,error:false,more:false}
function LearningWorkspace(){
  const city=useCityDemand()!, catalog=city.caps?.cityAccessCatalog
  const intro = useCityIntro(Boolean(catalog), Boolean(city.catalogError))
  const lastCatalog=useRef(catalog)
  if(catalog)lastCatalog.current=catalog
  const {model,state}=useDemandWorkspace({cityId:lastCatalog.current?.cityId??'',revision:lastCatalog.current?.configRevision??''})
  const flow=useScenarioFlow(),adapter=useOnpremScenario()!,formal=useFormalIntent()!
  const bootstrap=useBootstrapReason()
  const [step,setStep]=useState(formal.submission?3:1)
  const [setupTab,setSetupTab]=useState<'demand'|'goals'>('demand')
  const [liveTab,setLiveTab]=useState<'network'|'decisions'>('network')
  const [resultTab,setResultTab]=useState<'ask'|'report'>('report')
  const [selection,setSelection]=useState<DemandSelection>(null)
  useEffect(()=>setSelection(null),[model,step])
  const [host,setHost]=useState<HTMLDivElement|null>(null)
  const native=state.nativeDraft, sub=native?.nativeExecution.submission
  const roundId=sub?.status==='active'?sub.roundId:null
  const [nativeConnection,setConnection]=useState(emptyConnection)
  useEffect(()=>{
    setConnection(emptyConnection)
    if(roundId && roundId!==flow.reference?.roundId)return watchConnectionProgress(roundId,setConnection)
  },[roundId,flow.reference?.roundId])
  const round=sub?roundId:flow.reference?.roundId
  const observed=roundId && roundId!==flow.reference?.roundId?nativeConnection:flow.connection
  const connection=round && observed.progress?.roundId===round ? observed : emptyConnection
  const fresh=!connection.error && adapter.now-connection.receivedAt<=20000
  const scope=native?.scenarioRunId??flow.reference?.roundId
  const currentRound=!!adapter.snapshot && (sub ? sub.roundId===adapter.snapshot.roundId && sub.requestId===adapter.snapshot.requestId : flow.sameRound || Boolean(formal.submission && formal.submission.traffic_request_id===adapter.snapshot.requestId))
  const scoped=currentRound?adapter:{...adapter,snapshot:null,observation:undefined,fresh:false}
  const network=scoped.observation?.data
  const stale=!scoped.fresh || Boolean(scoped.observation?.error)
  const stopping=state.nativeStopRequested || scoped.snapshot?.stage==='cleaning' || connection.progress?.stage==='cleaning'
  const showStartup=sub?.status!=='active' || (!stopping && connection.progress?.status!=='stopped')
  const showConnection=Boolean(sub && !['completed','cancelled','blocked','interrupted'].includes(sub.status))
  // Both badges use this round's connection progress after the first poll, preserving execution failures.
  const execution=showStartup && showConnection && native ? executionStatus(native.nativeExecution) : undefined
  const observation=describeConnection(connection,adapter.now,stopping)
  // The managed round's own progress can arrive before the shared dashboard snapshot.
  const running=round && !stopping && (scoped.snapshot?.stage==='running' ||
    (sub?.status==='active' && observation.status==='running' && !observation.stale && connection.progress?.stage==='running'))
  const startupStatus=execution && execution!=='error' && connection.progress ? observation.status : execution
  // The receiver summary shares the progress panel's count and freshness; ended rounds keep their saved samples.
  const receiverProgress=showConnection ? {verified:observation.stale ? null : observation.data?.counts.receiverVerified??null,
    requested:observation.data?.requestedUes??0} : undefined
  // Round evidence for the header: the server snapshot, else this draft's active submission.
  const snapshot=adapter.snapshot
  const released=snapshot && (['idle','completed'].includes(snapshot.stage) || snapshot.stage==='failed' && snapshot.cleanupStatus==='verified')
  const roundInUse=Boolean(adapter.fresh && snapshot?.roundId && !released
    || roundId && connection.progress?.status!=='stopped' && !(released && snapshot.roundId===roundId))
  const intent=native && formal.active?.scenario_binding?.roundId!==scope ? null:formal.active
  const sameDraft=state.draft?.scenarioRunId===native?.scenarioRunId
  const discussion=native?.orchestration??(sameDraft?state.admission?.orchestration:undefined)??scoped.snapshot?.orchestration??intent?.latest_operation?.orchestration
  const final=native?.managementReport?.final
  const summary=final ? finalReceivers(final) : summarizeReceivers(native?.nativeExecution.demands)
  const assessed=final?.status
  const measuredMet=final?.demands.filter(row=>row.status==='met').length ?? 0
  const violated=final?.demands.filter(row=>row.status==='violated').length ?? 0
  // 本機顯示策略（非 3GPP）：定案沒有任何達標／未達標判定時顯示「未判定」，不顯示「達標 0」。
  const undecided=Boolean(final) && measuredMet+violated===0
  // 本機顯示策略（非 3GPP）：沒有任何調整紀錄時，不把量測差異歸因於 AI。
  const report=native?.managementReport
  const unattributed=Boolean(report && !report.initialUpf && !report.qosPolicy?.applied && !report.qosPolicy?.uncertain && !report.qosPolicyInvalid
    && !report.sessionAmbr && !report.sessionAmbrInvalid
    && !report.decisions.some(row=>row.change||row.movedUes||row.rollbackPending||row.compensation==='unknown'))
  // 本機顯示策略（非 3GPP）：AI 管理回合只由定案量測判定目標成功，沒有定案量測不預設成功。
  const managed=Boolean(native?.managementGoals)
  // 本機顯示策略（非 3GPP）：本回合執行失敗（含僅部分需求完成）時，任何量測來源都不顯示為目標成功。
  const executionFailed=scoped.snapshot?.executionOutcome==='failed'
  const withheld=executionFailed ? '回合執行失敗或未全部完成' : managed&&final ? goalWithheld(native?.managementReport) : null
  const met=!withheld && (managed ? assessed==='met' : assessed ? assessed==='met' : discussion?.observedFulfilment==='met'||(!native && intent && intentEvidence(intent,adapter.now/1000).satisfied))
  const failed=assessed ? assessed==='violated' : discussion?.observedFulfilment==='not_met'
  const stopNative=Boolean(sub && !['completed','cancelled'].includes(sub.status))
  const stopBusy=stopNative?state.nativeStopRequested:flow.stopping
  const retryRelease=stopNative?Boolean(native?.nativeExecution.resumeEndCommandKey || state.nativeStopRequested && state.uncertain || state.stopFailed):flow.cleanupRetryable
  const oldStop=mayStopCurrentRound(flow.reference,adapter.snapshot,adapter.fresh&&!adapter.error&&!adapter.blockingError&&!adapter.uncertain) ||
    !flow.reference && mayCancelQueuedSubmission(flow.queued)
  const draft=state.draft
  const legacyLive=Boolean(flow.reference||flow.queued||flow.pending||flow.uncertain)
  const live=stopNative||legacyLive
  const ranLegacy=useRef(false)
  if(legacyLive)ranLegacy.current=true
  const finished=!live&&Boolean(sub||formal.submission||ranLegacy.current)
  const phase=live?'live':finished?'finished':'idle'
  const stepOpen=[true,live||finished,finished]
  useEffect(()=>{
    setStep(phase==='live'?2:phase==='finished'?3:1)
    if(phase==='finished')setResultTab('report')
  },[phase])
  useEffect(()=>{if(draft?.status==='frozen'&&!draft.nativeExecution.submission)setSetupTab('goals')},[draft?.scenarioRunId,draft?.status])
  useEffect(()=>{if(formal.editDemandRevision){setStep(1);setSetupTab('demand')}},[formal.editDemandRevision])
  function nextExperiment(goals?:ManagementGoalsValue){
    if(!model.startNextExperiment(goals))return
    setSetupTab(goals?'goals':'demand')
    setStep(1)
  }
  const completed = [Boolean(draft?.status==='frozen'), Boolean(sub?.status==='completed' || (fresh && connection.progress?.status==='ready')), Boolean(met || failed)]
  const completedBefore = useRef(completed)
  const celebrated = useRef(new Set<string>())
  const stepTabs = useRef<HTMLElement>(null)
  const content = useRef<HTMLDivElement>(null)
  useEffect(()=>{content.current?.scrollTo(0,0)},[step,setupTab,liveTab,resultTab])
  useEffect(() => {
    completed.forEach((done,i) => {
      const key = (scope ?? draft?.scenarioRunId ?? '')+'/'+i
      if (done && !completedBefore.current[i] && !celebrated.current.has(key)) {
        celebrated.current.add(key)
        stepTabs.current?.children[i]?.classList.add('celebrate')
      }
    })
    completedBefore.current = completed
  })
  const entries=useEventEntries([
    {source:terms.save,level:'success',scope:draft?.scenarioRunId,message:draft?.status==='frozen'?terms.locked:terms.saved,
      detail:draft && {revision:draft.revision,status:draft.status}},

    {source:terms.bootstrap,detail:bootstrap},
    {source:terms.failed,level:'error',scope,detail:state.error||formal.error||flow.error},
    {source:terms.admission,message:state.admission?terms.admission+" · "+statusMeta[operationStatus(state.admission.status)].label:undefined,scope:state.draft?.scenarioRunId,detail:state.admission},
    {source:terms.startup,scope,message:native?terms.startup+' · '+statusMeta[native.nativeExecution.status==='running'?'running':operationStatus(native.nativeExecution.status)].label:undefined,detail:native?.nativeExecution??flow.queued},
    {source:terms.connection,scope:round,detail:connection.progress && {progress:connection.progress,logs:connection.logs}},
    {source:terms.formal,scope:intent?.intent_id,detail:intent?.latest_operation},
    {source:terms.stopLog,scope:sub?scope:flow.stopLog?.roundId,detail:sub?(state.nativeStopRequested?{requested:true}:null):flow.stopLog},
  ])
  return <DrawerProvider value={host}><div className="city-lab-shell bg-slate-50 text-slate-900"><main className="city-layout-main">
    <div data-testid="learning-workspace" className="city-experiment-workspace" data-intro={intro.phase}>
      {intro.phase!=='done' && <div className="city-intro-loader" aria-hidden="true"><i/></div>}
      <CityNetworkMap planning={step===1&&!legacyLive} model={model} state={state} selection={selection} onSelectDemand={setSelection} introStart={intro.start} round={state.nativeStopRequested || flow.stopping || connection.progress?.status==='stopped' ? null : round ?? null} progress={fresh?connection.progress:null}/>
      <PaneSplitter/>
      <section className="city-flow-panel flex min-h-0 min-w-0 flex-col overflow-hidden rounded-2xl border border-slate-200 bg-white" aria-label="三階段城市實驗">
        <header className="city-flow-heading"><h2>城市服務實驗</h2><CityBootstrapBadge roundInUse={roundInUse}/></header>
        <nav ref={stepTabs} className="city-flow-steps" aria-label="實驗步驟">{STEPS.map((label,i)=><button key={label} onAnimationEnd={e=>{if(e.animationName==='celebrate') e.currentTarget.classList.remove('celebrate')}} type="button" disabled={!stepOpen[i]&&step!==i+1} onClick={()=>setStep(i+1)} aria-current={step===i+1?'step':undefined}><span className="city-flow-step-number">{i+1}</span>{label}</button>)}</nav>
        {step===1 && <PanelTabs label="實驗設定" tabs={[['demand','流量設定'],['goals','AI 管理目標']]} value={setupTab} onChange={setSetupTab}/>}
        {step===2 && <PanelTabs label="實驗進行中" tabs={[['network','網路狀態'],['decisions','AI 決策']]} value={liveTab} onChange={setLiveTab}/>}
        {step===3 && <PanelTabs label="實驗結果" tabs={[['ask','詢問 AI'],['report','實驗報告']]} value={resultTab} onChange={setResultTab}/>}
        <div ref={content} className="city-flow-content min-h-0 flex-1 space-y-3 overflow-y-auto">
          {step===1 && setupTab==='goals' && !live && (state.demands.length>0||state.draft) && <AgentGovernance running={false}/>}
          {step===1 && (catalog ? <CityDemandWorkspaceView onSelectDemand={setSelection} placing={selection?.kind==='place'} model={model} state={state} onStarted={()=>setStep(2)}
            tab={setupTab} onGoals={()=>setSetupTab('goals')} locked={live}/>:
            <CatalogState failed={Boolean(city.catalogError)} refresh={city.refreshCatalog}/>)}
          {step===2 && <>
            {live&&network?.city?.policy==='negotiate'&&network.iterationControl&&(liveTab==='decisions'||network.humanHandoff)&&
              <IterationControl key={network.roundId+':'+network.iterationControl.revision+':'+(network.humanHandoff?.operationId??'')} data={network} stale={stale||stopping}/>}
            {live&&native?.managementReport&&<NfRestore report={native.managementReport}/>}
            {running&&live&&(native?.managementGoals
              ? <LiveManagement roundId={round} draft={native} decisions={liveTab==='decisions'}/>
              : <><AgentGovernance running/><AgentAssurance roundId={round}/></>)}
            <div role="tabpanel" id="learn-network-panel" aria-labelledby="learn-network-tab" hidden={liveTab!=='network'} className="space-y-3">
            <CityDashboard key={network?.roundId} data={network} stale={stale} ended={finished}/>
            {sub ? <>{showStartup && <CityStartupView progressShown={showConnection && observation.status!=='running'} state={state} status={startupStatus} receiverProgress={receiverProgress} refresh={model.refreshNative}
              resumeApplication={model.hasPendingApplication()?()=>void model.resumePendingStartup():undefined}
              readReceiver={model.hasRetainedReceiver()?()=>void model.readRetainedReceiver():undefined}
              recoverWorkload={model.hasRetainedWorkload()?()=>void model.readRetainedReceiver(true):undefined}
              retryProbe={native?.managementGoals?undefined:id=>void model.resumePendingStartup(id)}
              runDiscussion={native?.managementGoals?undefined:model.runDiscussion} canRunDiscussion={model.canRunDiscussion()}/>}
              {showConnection && <ScenarioLaunchProgress connection={connection} stopRequested={stopping} status={startupStatus}/>}</> : <ScenarioLaunchProgress/>}
            {!sub&&!flow.reference&&!flow.queued&&!flow.pending && <p>{terms.noScenario}</p>}
            <FormalIntentProgress submission={native&&!intent?null:formal.submission} intent={intent} observedAt={formal.activeObservedAt} now={adapter.now} error={formal.error}/>
            </div>
            <div role="tabpanel" id="learn-decisions-panel" aria-labelledby="learn-decisions-tab" hidden={liveTab!=='decisions'} className="space-y-3">
              {finished && native ? <ExperimentReview draft={native}/> : managed && live ? <>
                {!running && <AiDecisionCard views={[{id:'transition', tab:'', tone:'idle', stages:[],
                  headline:stopping || final ? '正在彙整實驗結果' : '等待情境連線',
                  pill:stopping || final ? '結束中' : '準備中'}]}/>}
                {discussion && (discussion.toolTrace.length > 0 || discussion.operations?.length || discussion.discussionState === 'running' || discussion.placementOutcome === 'preflight-failed') ?
                  <details open={discussion.placementOutcome==='preflight-failed'||discussion.operations?.some(row=>row.state==='failed'||row.state==='unknown')||undefined}>
                    <summary>意圖協商與操作</summary><CityDiscussionView view={discussion}/>
                  </details> : null}
              </> : round && discussion ? <CityDiscussionView view={discussion}/> :
                <p role="status" className="text-sm">{round ? '尚無 AI 決策紀錄。' : '回合啟動後顯示 AI 決策。'}</p>}
            </div>
          </>}
          {step===3 && finished && <>
            <div role="tabpanel" id="learn-ask-panel" aria-labelledby="learn-ask-tab" hidden={resultTab!=='ask'} className="space-y-3">
              {native ? <ExperimentReview draft={native} onNext={nextExperiment}/> : <p role="status" className="text-sm">此紀錄沒有可詢問的實驗資料。</p>}
            </div>
            <div role="tabpanel" id="learn-report-panel" aria-labelledby="learn-report-tab" hidden={resultTab!=='report'} className="space-y-3">
            <section className="result-card" data-testid="result-card"><header><h3>{terms.result}</h3>
              <StatusBadge status={met?'running':failed?'error':'unknown'} label={verdictMeta[met?'met':failed?'notMet':'undecided'].label}/></header>
              {withheld && assessed==='met' && <p className="text-xs text-amber-700">量測雖達標，但{withheld}，不判定為目標成功。</p>}
              {unfinishedNote(native?.managementReport) && <p className="text-xs text-amber-700">{unfinishedNote(native?.managementReport)}</p>}
              <dl><div><dt>{final?'QoS 量測達標需求':terms.measured}</dt>
                <dd>{native && summary.total ? undecided ? '未判定' : (final ? measuredMet : summary.measured)+' / '+summary.total : '—'}</dd></div>
                <div><dt>{final?'定案合計接收速率':terms.rate}</dt><dd><PulseValue value={summary.measured?summary.mbps:undefined}>{summary.measured?summary.mbps.toFixed(2):'—'} <small>Mbps</small></PulseValue></dd></div></dl>
              {final && <p className="mt-2 text-xs text-slate-600">
                未達標 {violated} · 未判定 {summary.total-measuredMet-violated} · 有定案速率的需求 {summary.measured} / {summary.total}
              </p>}
              {native?.managementReport?.initialUpf && <details className="mt-2 text-sm"><summary>啟動前 UPF 紀錄</summary><p>{noDecisionText(native.managementReport)}</p></details>}
            </section>
            {unattributed && <p className="text-xs text-slate-600">{holdText(report) ? '' : report?.qosPolicy?.status==='pending'?'尚未觸發限速；':'無 AI 網路調整；'}量測差異不歸因於 AI。</p>}
            {native && resultTab==='report' && <ExperimentReview draft={native} samples={scoped.observation?.samples} noted={unattributed}/>}
            <details><summary className="min-h-9 cursor-pointer py-2 text-sm font-semibold">{terms.timeline}</summary>
              <ExecutionTimeline activity={scope ? entries.filter(e=>e.scope===scope && e.source!==terms.failed) : []} intent={intent} observedAt={formal.activeObservedAt} now={adapter.now} disconnected={Boolean(formal.error)}/>
            </details>
            {native ? <details><summary className="min-h-9 cursor-pointer py-2 text-sm font-semibold">查詢其他服務意圖</summary><IntentWorkspace/></details> : <IntentWorkspace/>}
            <details><summary className="min-h-9 cursor-pointer py-2 text-sm font-semibold">完整 QoS 量測比較</summary>
              <QosTimeline adapter={scoped} report={native?.managementReport}/>
            </details>
            </div>
          </>}
        </div>
        {(live || step!==1&&state.error) && <div className="learning-actions">
          {state.error && step!==1 && <p role="alert">{workspaceMessage(state.error)}</p>}
          {(stopNative||flow.queued||flow.reference) && <button className="stop-control" data-testid="scenario-stop"
            disabled={stopNative?state.pending || !(model.canStopNative()||state.nativeStopRequested&&state.uncertain):!oldStop||flow.submitting||flow.stopping||flow.uncertain||(flow.cleanupFailed&&!flow.cleanupRetryable)}
            onClick={()=>void (stopNative ? state.uncertain?model.retry():model.stopNative() : flow.stop())}>
            {retryRelease?terms.retryRelease:stopBusy?terms.stopping:terms.stop}</button>}
        </div>}
        {step===3 && finished && (native||state.draft?.status==='frozen') && <div className="learning-actions">
          {sub?.status==='completed' && <button type="button" className="experiment-primary-action" disabled={state.pending||state.uncertain} onClick={()=>nextExperiment()}>沿用需求開始下一次實驗</button>}
          <button type="button" className="min-h-9 rounded border px-3 text-sm" disabled={state.pending||state.uncertain} onClick={()=>{model.newScenario();setSetupTab('demand');setStep(1)}}>{terms.nextDemand}</button>
        </div>}
        <EventLogDrawer entries={entries} setHost={setHost}>
          <div>本頁僅保留最近 100 筆動態 · <a target="_blank" rel="noreferrer"
            href={'/observability/events?range=all'+(scope?'&roundId='+encodeURIComponent(scope):'')}>
            {scope?'查看本回合完整事件':'查看完整事件'} ↗</a></div>
          <details><summary>{terms.technical}</summary>
            {step!==2 && <CityDiscussionView view={discussion}/>}
            <pre>{JSON.stringify({readiness:state.nativeReadiness,blocker:state.discussionBlocker},null,2)}</pre>
            {intent && <><IntentVerificationSummary intent={intent} now={adapter.now}/><ResourceChangeSummary intent={intent} now={adapter.now}/></>}
            <NetworkDiagnostics adapter={scoped}/>
          </details>
          {state.uncertain && !state.launchStage && !state.nativeStopRequested && state.draft?.status==='frozen' && <button disabled={state.pending} onClick={model.retry}>{terms.reconcile}</button>}
          {flow.uncertain && <button disabled={flow.pending} onClick={()=>void flow.retry()}>{terms.reconcile}</button>}
        </EventLogDrawer>
      </section>
    </div>
  </main></div></DrawerProvider>
}
