import {AgentHistory,AgentPanel,decidingStage,decisionStatus} from '../../city-map/components/scenario/AgentPanel'
import {policies} from '../../services/intent/cityDemandWorkspace'
import {lazy,Suspense,useEffect,useMemo,useRef,useState} from 'react'
import {resultEnded} from './resultEnded'
import {FormalIntentProgress} from './FormalIntentProgress'
import type {DemandSelection} from '../../city-map/components/demand/DemandEditor'
import {CityNetworkMap,type TwinInput} from '../../city-map/CityNetworkMap'
import {aiActivity,liveRates,perUeSeries,type UeSample} from '../../onprem/services/evidence/twinData'
import {actionLabels} from '../../i18n/terms'
import {CityDemandWorkspaceView,CityStartupView,useDemandWorkspace} from '../../city-map/components/demand/CityDemandWorkspace'
import {ScenarioLaunchProgress} from '../../city-map/components/scenario/ScenarioLaunchProgress'
import {VerdictSummary} from '../../city-map/components/scenario/VerdictSummary'
import {ObservationPages,useEventEntries,type Panel} from '../../city-map/components/scenario/ObservationPages'
import {useCityDemand} from '../../city-map/context/CityDemandContext'
import {useFormalIntent} from '../../city-map/context/FormalIntentContext'
import {CityMonitorProvider} from '../../city-map/context/CityMonitorContext'
import {CatalogState} from '../../city-map/components/demand/CatalogState'
import {operationStatus,statusMeta,verdictMeta} from '../../theme/status'
import {StatusBadge} from '../../theme/StatusBadge'
import {terms,workspaceMessage,systemTerms} from '../../i18n/terms'
import {draftCopySource} from '../../city-map/domain/draftCopyPolicy'
import {mustLoadNamedDraft,namedDraftKey} from '../../city-map/domain/namedDraftPolicy'
import {useSystemState} from '../../city-map/context/useSystemState'
import {effectiveAllowed,editLockReason,unlockedStep,recoveryRound} from '../../services/systemState'
import {SystemStateBanner,DraftDiffView,useDraftDiff} from '../../city-map/components/demand/SystemStatePanel'
import {useOnpremScenario} from '../../onprem/components/OnpremRuntime/ScenarioContext'
import {ScenarioFlowProvider,useScenarioFlow} from '../../onprem/components/OnpremRuntime/ScenarioFlowContext'
import {CityBootstrapBadge,useBootstrapReason} from '../../onprem/components/OnpremRuntime/CityBootstrapGate'
import {useRoundEvents} from '../../onprem/components/OnpremRuntime/results/useRoundEvents'
import {milestones,cleanupRetryState} from '../../onprem/services/evidence/roundEvents'
import {ExecutionTimeline} from '../../onprem/components/OnpremRuntime/results/ExecutionTimeline'
import type {ChartDemand} from '../../onprem/components/OnpremRuntime/results/ResultCharts'
import {watchConnectionProgress,currentConnection,type ConnectionPollState} from '../../onprem/services/progress/ueConnectionProgress'
import {actualGnbByUe} from '../../city-map/domain/actualGnb'
import {summarizeReceivers} from '../../city-map/domain/startupDisplay'
import {mayCancelQueuedSubmission,mayStopCurrentRound} from '../../onprem/services/scenarioStop'
import {intentEvidence} from '../../onprem/components/IntentWorkspace/intentPresentation'
import '../../city-map/styles/city-workspace.css'
import '../../city-map/styles/city-observability.css'
import { PulseValue, useCityIntro } from '../../city-map/components/CityMotion'
import '../../city-map/styles/city-motion.css'
const ResultCharts = lazy(() => import('../../onprem/components/OnpremRuntime/results/ResultCharts')
  .then(({ResultCharts})=>({default:ResultCharts})).catch(()=>({
    default: () => <p role="alert">結果圖表載入失敗。請先儲存編輯內容，再重新整理頁面。</p>,
  })))
const CityDashboard = lazy(() => import('../../city-map/components/scenario/CityDashboard')
  .then(({CityDashboard})=>({default:CityDashboard})).catch(()=>({
    default: () => <p role="alert">城市觀測載入失敗。請先儲存編輯內容，再重新整理頁面。</p>,
  })))
const EventDiagnostics = lazy(() => import('./EventDiagnostics').catch(() => ({
  default: () => <p role="alert">技術詳情載入失敗。請先儲存編輯內容，再重新整理頁面。</p>,
})))
const STEPS = ['全城需求', '情境進度', 'Agent 決策', '結果'] as const;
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
  const sys=useSystemState()
  const allowed=effectiveAllowed(sys), sysState=sys.state?.scenario.state, sysRound=sys.state?.scenario.roundId
  const roundSeq=sys.state?.scenario.roundSeq??0
  const lockReason=editLockReason(sys,{unknown:systemTerms.unknown,notEditing:systemTerms.notEditing})
  // The backend decides whether the operator may edit; the model and the map only read this reason.
  useEffect(()=>model.setEditLock(lockReason),[model,lockReason])
  // A null selection follows the live round. Earlier steps remain available for review.
  const [selectedStep,setStep]=useState<number|null>(null)
  const [nextDraft,setNextDraft]=useState(false)
  useEffect(()=>{if(sysState!=='EDITING')setNextDraft(false)},[sysState])
  const editingRound=sys.connectivity==='live'&&sysState==='EDITING'&&roundSeq>=1?sysRound:null
  // After a refresh (or in another browser) the backend names the draft to continue; the editor reads it back.
  // A local editable draft is never replaced. The attempt is remembered per run so a failed read does not loop.
  // A scenario started straight through the API names its draft too: the editor follows the named run and its revision in any state.
  const namedDraft=sys.connectivity==='live'?sys.state?.scenario.draft??null:null
  const namedKey=namedDraftKey(namedDraft)
  const attempted=useRef<string|null>(null)
  const attemptedModel=useRef(model)
  if(attemptedModel.current!==model){attemptedModel.current=model;attempted.current=null}
  const mustLoad=mustLoadNamedDraft({systemState:sysState,named:namedDraft,local:state.draft})
  useEffect(()=>{
    if(!mustLoad||!namedDraft?.runId||!namedKey||!model.cityRef.cityId||state.pending||state.uncertain||attempted.current===namedKey)return
    const runId=namedDraft.runId,key=namedKey
    void model.loadDraft(runId,namedDraft.revision??undefined).then(ran=>{if(ran)attempted.current=key})
  },[mustLoad,namedKey,state.pending,state.uncertain,model])
  // After a refresh the backend names the round (system state `scenario.roundId`); steps 2–4 read it back from there.
  const recovery=recoveryRound(sys)
  const restoreTarget=sys.connectivity==='live'&&sysState!=='NO_CITY'?sysRound??null:null
  const restored=useRef<string|null>(null)
  const restoredModel=useRef(model)
  if(restoredModel.current!==model){restoredModel.current=model;restored.current=null}
  useEffect(()=>{
    if(!restoreTarget||restored.current===restoreTarget||state.pending||model.getSnapshot().pending||state.uncertain||state.roundDraft?.scenarioRunId===restoreTarget||!model.cityRef.cityId)return
    restored.current=restoreTarget
    void model.restoreRound(restoreTarget)
  },[restoreTarget,state.pending,state.uncertain,state.roundDraft?.scenarioRunId,model])
  const copiedFrom=useRef<string|null>(null)
  // Settings survive the freeze: once the system is editable again, the next draft starts from the
  // last frozen draft (the round that ran, or a submission whose start failed), else from the round.
  // While the submit flow is still running, or its start was just accepted, the frozen draft is the one being sent: no copy.
  const editable=sys.connectivity==='live'&&sysState==='EDITING'
  const copySource=state.draft?.status==='frozen'?state.draft.scenarioRunId:editingRound
  const startPending=useRef<{started:string|undefined;waiting:string|null}>({started:undefined,waiting:null})
  if(state.startedRunId!==startPending.current.started)startPending.current={started:state.startedRunId,waiting:state.startedRunId??null}
  if(startPending.current.waiting && sysState && (sysState!=='EDITING'||editingRound===startPending.current.waiting)){
    startPending.current.waiting=null
  }
  const startPendingFor=startPending.current.waiting
  const nextSource=draftCopySource({editable,source:copySource,copiedFrom:copiedFrom.current,catalogReady:Boolean(state.catalog),pending:state.pending,
    uncertain:state.uncertain,launching:state.launching,startPendingFor,hasEditableDraft:Boolean(state.draft?.editable),mustLoad})
  useEffect(()=>{
    if(!nextSource)return
    copiedFrom.current=nextSource
    void model.draftFromRound(nextSource,{keepError:true})
  },[nextSource,model])
  const diff=useDraftDiff(state.catalog,state.draft?.scenarioRunId,state.draft?.revision,editingRound,Boolean(state.draft&&!model.hasUnsavedChanges()))
  const [selection,setSelection]=useState<DemandSelection>(null)
  const liveDraft=state.roundDraft, sub=liveDraft?.nativeExecution.submission
  const directions = useMemo(() => {
    const byResident = new Map<string,string>()
    for (const demand of liveDraft?.serviceDemands ?? []) {
      const profile = state.catalog?.catalog.services[demand.serviceId]?.trafficProfiles[demand.traffic.profileId]
      if (!profile) continue
      const direction = profile.direction.toLowerCase()
      const id = 'resident/'+demand.ueId, previous = byResident.get(id)
      byResident.set(id, previous && previous!==direction ? 'bidirectional' : direction)
    }
    return byResident
  }, [liveDraft?.serviceDemands,state.catalog])
  const chartDemands=useMemo<ChartDemand[]>(()=>(liveDraft?.serviceDemands??[]).map(d=>({demandId:d.demandId,ueId:d.ueId,level:d.qualityLevel,
    sendBps:d.traffic.loadParameters.targetSendRateBps??state.catalog?.catalog.services[d.serviceId]?.trafficProfiles[d.traffic.profileId]?.defaultBps})),[liveDraft?.serviceDemands,state.catalog])
  const ueName=(ueId:string)=>ueId
  const roundId=sub?.status==='active'?sub.roundId:null
  const [draftConnection,setConnection]=useState(emptyConnection)
  useEffect(()=>{
    setConnection(emptyConnection)
    if(roundId && roundId!==flow.reference?.roundId)return watchConnectionProgress(roundId,setConnection)
  },[roundId,flow.reference?.roundId])
  const round=sub?roundId:flow.reference?.roundId
  const observed=roundId && roundId!==flow.reference?.roundId?draftConnection:flow.connection
  // Only an answer inside the backend's own freshness window, while the system state itself is live, counts as current.
  const sysLive=sys.connectivity==='live'
  const connection=currentConnection(round && observed.progress?.roundId===round ? observed : emptyConnection,adapter.now,sysLive)
  const fresh=connection.progress!==null
  const roundLive=allowed.stop&&Boolean(sysRound)&&sys.connectivity==='live'
  const actualGnb=useMemo(()=>roundLive?actualGnbByUe(city.population,connection.progress?.ues):new Map<string,string>(),[roundLive,city.population,connection.progress])
  const scope=liveDraft?.scenarioRunId??flow.reference?.roundId
  // The round the screen belongs to: the submission's own round, else the one the system state names (the backend is the authority
  // once the AI loop ended and the screen is editable again). The round id is unique, so no second key is needed.
  const ownRound=sub?.roundId??(liveDraft?sysRound:undefined)
  const currentRound=!!adapter.snapshot && (liveDraft ? Boolean(ownRound) && ownRound===adapter.snapshot.roundId
    : flow.sameRound || Boolean(formal.submission && formal.submission.traffic_request_id===adapter.snapshot.requestId))
  const live=currentRound?adapter:{...adapter,snapshot:null,observation:undefined,fresh:false}
  // The last good observation of a round outlives the moments the live feed is empty (AI loop end, stop, release), so the results
  // never fall back to "no verdict" until a reload. It is dropped only when another round takes over.
  const keptObservation=useRef<{round:string;value:NonNullable<typeof adapter.observation>}|null>(null)
  const observedRound=adapter.snapshot?.roundId
  if(currentRound&&observedRound&&live.observation?.data)keptObservation.current={round:observedRound,value:live.observation}
  else if(keptObservation.current&&keptObservation.current.round!==(ownRound??scope))keptObservation.current=null
  const kept=!live.observation?.data&&keptObservation.current&&keptObservation.current.round===(ownRound??scope)?keptObservation.current.value:undefined
  const scoped=kept?{...live,observation:kept}:live
  const actor=policies.negotiate
  const stage=decidingStage(scoped.observation?.data?.decisions.slice(-1)[0])??'決策中'
  const observedVerdict=scoped.observation?.data?.verdict
  const observedSamples=scoped.observation?.samples,observedEvents=scoped.observation?.events
  const twin=useMemo<TwinInput>(()=>{
    const ueOf=(id:string)=>chartDemands.find(d=>d.demandId===id)?.ueId
    const ai=aiActivity(observedEvents??[],adapter.now,ueOf,a=>actionLabels[a??'']??a??'調整')
    const cycle=sys.state?.ai,aiState=sys.state?.scenario.state
    const round=cycle?.maxCycles?` · 第 ${cycle.cycle}/${cycle.maxCycles} 輪`:''
    const banner=aiState==='AI_APPLYING'||ai.applying?actor+' 調整中'+(ai.label?' · '+ai.label:'')+round
      :aiState==='AI_DECIDING'||ai.thinking?actor+' · '+stage+round:aiState==='AI_MEASURING'?'量測調整效果'+round:null
    const demandIds=new Map<string,string[]>()
    for(const d of chartDemands)demandIds.set(d.ueId,[...(demandIds.get(d.ueId)??[]),d.demandId])
    const verdicts=new Map<string,'met'|'not_met'|'undecided'>()
    for(const p of observedVerdict?.perUe??[]){
      const before=verdicts.get(p.ueId)
      verdicts.set(p.ueId,before==='not_met'||p.verdict==='not_met'?'not_met':before==='undecided'||p.verdict==='undecided'?'undecided':'met')
    }
    return {rates:liveRates(perUeSeries((observedSamples??[]) as UeSample[]),adapter.now),demandIds,ai,banner,verdicts}
  },[actor,stage,observedSamples,observedEvents,observedVerdict,adapter.now,chartDemands,sys.state])
  const intent=liveDraft && formal.active?.scenario_binding?.roundId!==scope ? null:formal.active
  const sameDraft=state.draft?.scenarioRunId===liveDraft?.scenarioRunId
  const discussion=liveDraft?.orchestration??(sameDraft?state.admission?.orchestration:undefined)??scoped.snapshot?.orchestration??intent?.latest_operation?.orchestration
  const summary=summarizeReceivers(liveDraft?.nativeExecution.demands)
  // One verdict source for a round: the backend verdict of the observation view, the same one the achievement summary counts.
  const verdict=scoped.observation?.data?.verdict
  const met=liveDraft?verdict?.overall==='met':(discussion?.observedFulfilment==='met'||(intent && intentEvidence(intent,adapter.now/1000).satisfied))
  const failed=liveDraft?verdict?.overall==='not_met':discussion?.observedFulfilment==='not_met'
  const progressStep=unlockedStep(sys.state,connection.progress?.status==='ready' && round===sysRound)
  // Only a round that reached results may be reviewed after stop, never an interrupted run.
  const finishedRound=useRef<string|null>(null)
  if(startPendingFor || sysState==='SUBMITTING' || sysState==='STARTING' || progressStep===3)finishedRound.current=null
  else if(progressStep===4)finishedRound.current=sysRound??null
  const lastRound=useRef<{round:string;observation:NonNullable<typeof adapter.observation>;demands:ChartDemand[];summary:ReturnType<typeof summarizeReceivers>}|null>(null)
  if(currentRound&&observedRound&&scoped.observation?.data)lastRound.current={round:observedRound,observation:scoped.observation,demands:chartDemands,summary}
  const starting=state.launching||!!startPendingFor||sysState==='SUBMITTING'||sysState==='STARTING'
  const ended=resultEnded({retained:!starting&&lastRound.current!==null&&(!sysRound||sysRound===lastRound.current.round),systemLive:sys.connectivity==='live',systemRoundId:sysRound,hasObservation:Boolean(scoped.observation?.data)})
  const reviewResult=ended && !sysRound && sysState==='EDITING' && finishedRound.current===lastRound.current?.round
  const maxStep=startPendingFor ? 2
    : sysState==='EDITING' && (nextDraft || state.launching) ? 1
    : reviewResult ? 4 : progressStep
  const step=Math.min(selectedStep??maxStep,maxStep)
  useEffect(()=>setSelection(null),[model,step])
  const shownObs=ended?lastRound.current!.observation:scoped.observation
  const shownVerdict=ended?lastRound.current!.observation.data?.verdict:verdict
  const shownMet=ended?shownVerdict?.overall==='met':met, shownFailed=ended?shownVerdict?.overall==='not_met':failed
  const shownSummary=ended?lastRound.current!.summary:summary
  const shownDemands=ended?lastRound.current!.demands:chartDemands
  const stopRound=Boolean(sub && !['completed','cancelled'].includes(sub.status))
  const stopBusy=stopRound?state.stopRequested:flow.stopping
  const retryRelease=stopRound?Boolean(liveDraft?.nativeExecution.resumeEndCommandKey || state.stopRequested && state.uncertain || state.stopFailed):flow.cleanupRetryable
  const oldStop=mayStopCurrentRound(flow.reference,adapter.snapshot,adapter.fresh&&!adapter.error&&!adapter.blockingError&&!adapter.uncertain) ||
    !flow.reference && mayCancelQueuedSubmission(flow.queued)
  // The one stop action. It is offered on the progress step and, while a round is active, in the bar above every step.
  const stopControl=(testId:string)=>{
    if(recovery)return <button className="stop-control" data-testid={testId} data-recovery={recovery.state} disabled={state.pending}
      onClick={()=>void model.endRound(recovery.roundId)}>{state.pending?terms.stopping:recovery.state==='CLEANUP_BLOCKED'?terms.retryRelease:terms.stop}</button>
    if(sub?stopRound:flow.queued||flow.reference)return <button className="stop-control" data-testid={testId}
      disabled={stopRound?state.pending || !(model.canStopRound()||state.stopRequested&&state.uncertain):!oldStop||flow.submitting||flow.stopping||flow.uncertain||(flow.cleanupFailed&&!flow.cleanupRetryable)}
      onClick={()=>void (stopRound ? state.uncertain?model.retry():model.stopRound() : flow.stop())}>
      {retryRelease?terms.retryRelease:stopBusy?terms.stopping:terms.stop}</button>
    // The submission is gone from the screen (AI loop ended, editable draft shown) but the backend still names a stoppable round.
    if(allowed.stop&&sysRound)return <button className="stop-control" data-testid={testId} disabled={state.pending}
      onClick={()=>void model.endRound(sysRound)}>{state.pending?terms.stopping:terms.stop}</button>
    return null
  }
  const roundActive=allowed.stop&&Boolean(sysRound)&&sys.connectivity==='live'
  const activeNote=sysState==='EDITING'?'情境進行中（決策已結束，流量持續）':sysState&&['OBSERVING','AI_DECIDING','AI_APPLYING','AI_MEASURING'].includes(sysState)?'情境進行中（'+actor+'運作中）':'情境進行中'
  useEffect(()=>{if(formal.editDemandRevision)setStep(1)},[formal.editDemandRevision])
  const draft=state.draft
  const completed = [maxStep>=2,maxStep>=3,maxStep===4,maxStep===4 && Boolean(shownMet || shownFailed)]
  const completedBefore = useRef(completed)
  const celebrated = useRef(new Set<string>())
  const stepTabs = useRef<HTMLElement>(null)
  // One scroll container serves all steps: each step opens at its top, not where the previous one was scrolled to.
  const content = useRef<HTMLDivElement>(null)
  useEffect(()=>{content.current?.scrollTo?.({top:0})},[step])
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
  // The backend event journal: the timeline shows its milestones, the events page lists all of it.
  // With no round named (after a stop and a reload) the latest round's events are read, so the timeline is not blank.
  const eventState=useRoundEvents(scope??sysRound??null)
  const timeline=useMemo(()=>milestones(eventState.events),[eventState.events])
  const cleanupRetry=useMemo(()=>cleanupRetryState(eventState.events),[eventState.events])
  const ueOfDemand=(id:string)=>chartDemands.find(d=>d.demandId===id)?.ueId
  const [panel,setPanel]=useState<Panel>('map')
  const rawEntries=useEventEntries([
    {source:terms.save,level:'success',scope:draft?.scenarioRunId,message:draft?.status==='frozen'?terms.locked:terms.saved,
      detail:draft && {revision:draft.revision,status:draft.status}},

    {source:terms.bootstrap,detail:bootstrap},
    {source:terms.failed,level:'error',scope,detail:state.error||formal.error||flow.error},
    {source:terms.admission,message:state.admission?terms.admission+" · "+statusMeta[operationStatus(state.admission.status)].label:undefined,scope:state.draft?.scenarioRunId,detail:state.admission},
    {source:terms.startup,scope,message:liveDraft?terms.startup+' · '+statusMeta[liveDraft.nativeExecution.status==='running'?'running':operationStatus(liveDraft.nativeExecution.status)].label:undefined,detail:liveDraft?.nativeExecution??flow.queued},
    {source:terms.connection,scope:round,detail:connection.progress && {progress:connection.progress,logs:connection.logs}},
    {source:terms.formal,scope:intent?.intent_id,detail:intent?.latest_operation},
    {source:terms.stopLog,scope:sub?scope:flow.stopLog?.roundId,detail:sub?(state.stopRequested?{requested:true}:null):flow.stopLog},
  ])
  const agentHistory=<AgentHistory data={shownObs?.data} stale={!!shownObs?.error||!!kept} active={roundActive||!!starting}/>
  return <div className="city-lab-shell bg-slate-50 text-slate-900"><main className="city-layout-main">
        <ObservationPages current={eventState} active={roundActive} rawEntries={rawEntries} stop={stopControl('scenario-stop-page')} panel={panel} onPanel={setPanel}
          agents={agentHistory}
          dashboard={<Suspense fallback={<p role="status">{terms.loading}</p>}>
            <CityDashboard data={shownObs?.data} stale={!!shownObs?.error||!!kept} ended={!!ended}/>
          </Suspense>}>
          <details><summary>{terms.technical}</summary>
            <Suspense fallback={<p role="status">{terms.loading}</p>}>
              <EventDiagnostics adapter={scoped} intent={intent} discussion={discussion} state={state}/>
            </Suspense>
          </details>
          {state.uncertain && !state.launchStage && !state.stopRequested && state.draft?.status==='frozen' && <button disabled={state.pending} onClick={model.retry}>{terms.reconcile}</button>}
          {flow.uncertain && <button disabled={flow.pending} onClick={()=>void flow.retry()}>{terms.reconcile}</button>}
        </ObservationPages>
    <div aria-hidden={panel!=='map'} data-testid="learning-workspace" className="city-experiment-workspace" data-intro={intro.phase}>
      {intro.phase!=='done' && <div className="city-intro-loader" aria-hidden="true"><i/></div>}
      <CityNetworkMap twin={twin} planning={step===1} model={model} state={state} selection={selection} onSelectDemand={setSelection} directions={directions} introStart={intro.start} round={state.stopRequested || flow.stopping || connection.progress?.status==='stopped' ? null : round ?? null} progress={fresh?connection.progress:null}/>
      <section className="city-flow-panel flex min-h-0 min-w-0 flex-col overflow-hidden rounded-2xl border border-slate-200 bg-white" aria-label="四階段城市實驗">
        <header className="city-flow-heading"><h2>城市服務實驗</h2><CityBootstrapBadge/></header>
        <SystemStateBanner snapshot={sys}/>
        {roundActive && step!==2 && <div className="round-active-bar" data-testid="round-active-bar" role="status"><span><i aria-hidden="true"/>{activeNote}</span>{stopControl('scenario-stop-bar')}</div>}
        <nav ref={stepTabs} className="city-flow-steps" aria-label="實驗步驟">{STEPS.map((label,i)=>{
          const locked=i+1>maxStep
          const hint=locked?'請先完成「'+STEPS[i-1]+'」':undefined
          return <button key={label} type="button" disabled={locked} title={hint} aria-description={hint}
            aria-current={step===i+1?'step':undefined} onClick={()=>setStep(i+1===maxStep?null:i+1)}
            onAnimationEnd={e=>{if(e.animationName==='celebrate')e.currentTarget.classList.remove('celebrate')}}>
            <span className="city-flow-step-number">{i+1}{locked && <svg aria-hidden="true" viewBox="0 0 16 16" fill="none" stroke="currentColor" strokeWidth="1.6">
              <rect x="3" y="7" width="10" height="8" rx="2"/><path d="M5 7V5a3 3 0 0 1 6 0v2"/>
            </svg>}</span>{label}
          </button>
        })}</nav>
        <div ref={content} className="city-flow-content min-h-0 flex-1 space-y-3 overflow-y-auto">
          {step===1 && editingRound && <DraftDiffView diff={diff}/>}
          {step===1 && (catalog ? <CityDemandWorkspaceView actualGnb={actualGnb} onSelectDemand={setSelection} model={model} state={state} onStarted={()=>{setNextDraft(false);setStep(null)}}/>:
            <CatalogState failed={Boolean(city.catalogError)} refresh={city.refreshCatalog}/>)}
          {step===2 && <>
            {maxStep>=3 && shownObs?.data?.decisions.length ? <button type="button" className="board-open" onClick={()=>setStep(maxStep===3?null:3)}>
              Agent 決策 · {decisionStatus(shownObs.data.decisions[shownObs.data.decisions.length-1])}　查看協商 ›</button> : null}
            {sub ? <><CityStartupView state={state} refresh={model.refreshRound}
              resumeApplication={model.hasPendingApplication()?()=>void model.resumePendingStartup():undefined}
              readReceiver={model.hasRetainedReceiver()?()=>void model.readRetainedReceiver():undefined}
              recoverWorkload={model.hasRetainedWorkload()?()=>void model.readRetainedReceiver(true):undefined}
              retryProbe={id=>void model.resumePendingStartup(id)} runDiscussion={model.runDiscussion} canRunDiscussion={model.canRunDiscussion()&&allowed.retryAi}/>
              {!['completed','cancelled','blocked','interrupted'].includes(sub.status) && <ScenarioLaunchProgress connection={connection}/>}</> : <ScenarioLaunchProgress/>}
            {!sub&&!flow.reference&&!flow.queued&&!flow.pending&&!recovery && <p>{terms.noScenario}</p>}
            {cleanupRetry?.retrying && <p className="cleanup-retrying" data-testid="cleanup-retrying" role="status">{terms.cleanupRetrying(cleanupRetry.attempt)}</p>}
            {shownVerdict&&<button type="button" className="board-open" onClick={()=>setPanel('city')}>
              <VerdictSummary verdict={shownVerdict}/> ›</button>}
            <ExecutionTimeline milestones={timeline} ueOfDemand={ueOfDemand} onOpenAll={()=>setPanel('events')} intent={intent} observedAt={formal.activeObservedAt} now={adapter.now} disconnected={Boolean(formal.error)}/>
            <FormalIntentProgress submission={liveDraft&&!intent?null:formal.submission} intent={intent} observedAt={formal.activeObservedAt} now={adapter.now} error={formal.error}/>
            {sysState&&sysState!=='EDITING'&&sysState!=='NO_CITY'&&<p data-testid="ai-auto-progress" className="text-xs text-slate-600">{terms.aiAutoNote(sys.state?.ai.maxCycles??null,sys.state?.ai.cycle||undefined)}</p>}
            {stopControl('scenario-stop')}
            {state.error && <p role="alert">{workspaceMessage(state.error)}</p>}
          </>}
          {step===3 && (starting||sysRound||shownObs?.data
            ? <AgentPanel data={shownObs?.data} stale={!!shownObs?.error||!!kept} ended={!!ended} expand={()=>setPanel('agents')}/>
            : panel==='map'&&agentHistory)}
          {step===4 && <>
            <section className="result-card" data-testid="result-card"><header><h3>{terms.result}</h3>{ended&&<span className="result-ended" data-testid="result-ended" title={terms.resultEndedHint}>{terms.resultEnded}</span>}
              <StatusBadge status={shownMet?'running':shownFailed?'error':'unknown'} label={verdictMeta[shownMet?'met':shownFailed?'notMet':'undecided'].label}/></header>
              <dl><div><dt>{terms.measured}</dt><dd>{liveDraft||ended?shownSummary.measured+' / '+shownSummary.total:'—'}</dd></div>
                <div><dt>{terms.rate}</dt><dd><PulseValue value={shownSummary.measured?shownSummary.mbps:undefined}>{shownSummary.measured?shownSummary.mbps.toFixed(2):'—'} <small>Mbps</small></PulseValue></dd></div></dl></section>
            <Suspense fallback={<p role="status">{terms.loading}</p>}>
              <ResultCharts samples={shownObs?.samples??[]} decisions={shownObs?.data?.decisions??[]} events={shownObs?.events??[]}
                demands={shownDemands} ueName={ueName} verdict={shownVerdict}/>
            </Suspense>
            <button type="button" className="next-demand-action" data-testid="next-demand" disabled={state.pending||state.uncertain||!editable}
              title={editable?undefined:terms.nextDemandWait} onClick={()=>{
                if(state.draft?.status==='frozen')void model.draftFromRound(state.draft.scenarioRunId)
                setNextDraft(true);setStep(null)}}>{terms.nextDemand}</button>
          </>}
        </div>

      </section>
    </div>
  </main></div>
}
