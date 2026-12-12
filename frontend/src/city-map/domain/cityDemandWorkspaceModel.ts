import type {CityDemandRequest} from '../../services/intent/cityDemand'
import {resolveDemandLimit} from '../../domain/scenarioLimits'
import {stopCityScenario,cancelScenarioSubmission,parseScenarioSubmission,retryCityDiscussion,reconcileReceiver} from '../../onprem/services/scenarioFlow'
import {mayCancelQueuedSubmission,cancelledSubmissionMatches} from '../../onprem/services/scenarioStop'
import {policies,draftFromRound,readDemandCatalog,createDemandDraft,readDemandDraft,saveDemandDraft,freezeDemandDraft,startDemandDraft,readDemandReadiness,submitStructuredCityDemand,readCityAdmission,
  requestDemands,validateDemandPositions,validateServiceDemands,WorkspaceError,type DecisionPolicy,type DemandCatalog,type DemandDraft,type ServiceDemand,type CityAdmission} from '../../services/intent/cityDemandWorkspace'

export interface WorkspaceState {
  policy:DecisionPolicy; catalog: DemandCatalog|null; catalogLoadFailed: boolean; draft: DemandDraft|null; demands:ServiceDemand[]
  stopFailed?:boolean; launchStage?: 'freeze'|'submit'|'start'; pending: boolean; uncertain: boolean; error:string; admission:CityAdmission|null
  operationRef:{intentId:string;operationId:string}|null
  roundDraft:DemandDraft|null; executionReadiness:Awaited<ReturnType<typeof readDemandReadiness>>|null; readinessObservedAt:number
  stopRequested:boolean; readinessPending:boolean
  discussionBlocker:string|null
  /** Why editing is closed by the system state (AI lock, running round...); null when open. Set by the UI from GET system state. */
  editLock:string|null
  /** True for the whole submit flow (freeze, submit, start): a frozen draft is then in flight, never a finished one. */
  launching:boolean
  /** The draft whose start was accepted; it is not a copy source until the backend reports the round (or its end). */
  startedRunId?:string
  /** Local edits survived a removed or superseded draft, even if the operator deleted every row. */
  detached?:boolean
}
interface ActionOptions {
  mutation?: boolean
  retry?: () => Promise<void>
  preserveCatalogOnConflict?: boolean
  runId?: string
}
export interface WorkspacePort {
  catalog:typeof readDemandCatalog; create:typeof createDemandDraft; read:typeof readDemandDraft
  save:typeof saveDemandDraft; freeze:typeof freezeDemandDraft; submit:typeof submitStructuredCityDemand; operation:typeof readCityAdmission
  start:typeof startDemandDraft; readiness:typeof readDemandReadiness
  draftFromRound?:typeof draftFromRound
  stop:typeof stopCityScenario; cancel:typeof cancelScenarioSubmission; runDiscussion:typeof retryCityDiscussion; reconcileReceiver?:typeof reconcileReceiver
}
const production:WorkspacePort={catalog:readDemandCatalog,create:createDemandDraft,read:readDemandDraft,save:saveDemandDraft,freeze:freezeDemandDraft,start:startDemandDraft,readiness:readDemandReadiness,stop:stopCityScenario,cancel:cancelScenarioSubmission,submit:submitStructuredCityDemand,operation:readCityAdmission,runDiscussion:retryCityDiscussion,reconcileReceiver,draftFromRound}
const initial=():WorkspaceState=>({policy:'negotiate',catalog:null,catalogLoadFailed:false,draft:null,demands:[],pending:false,uncertain:false,error:'',admission:null,operationRef:null,roundDraft:null,executionReadiness:null,readinessObservedAt:0,stopRequested:false,readinessPending:false,discussionBlocker:null,editLock:null,launching:false})
function isMissingDraft(error:unknown) {
  return error instanceof WorkspaceError && (error.code==='draft.not_found'||error.code==='draft.revision_not_found')
}
/** A view model with a single in-flight action and exact mutation reconciliation. */
export class CityDemandWorkspaceModel {
  private value=initial()
  setPolicy(policy:DecisionPolicy) {
    if(this.editable() && !this.value.launching)this.publish({policy})
  }
  private listeners=new Set<()=>void>()
  private abort:AbortController|null=null
  private readinessAbort:AbortController|null=null
  private epoch=0
  private retryAction:(()=>Promise<void>)|null=null
  private startupCatalog:DemandCatalog|null=null
  private roundCommandKeys=new Map<string,string>()
  constructor(readonly cityRef:CityDemandRequest['cityDefinitionRef'],private port:WorkspacePort=production,
    private spatialCatalog:()=>Pick<DemandCatalog,'bounds'>=()=>({})){
  }
  /** Re-attach the active round's draft (and its startup view). The run id comes from the backend, never from the browser. */
  restoreStart=async(activeScenarioId?:string)=>{
    const runId=activeScenarioId??null
    if(typeof runId!=='string'||!runId){
      if(!this.value.catalog)await this.refresh()
      return
    }
    if(this.value.uncertain||this.value.roundDraft?.scenarioRunId===runId)return
    if(this.hasLocalEdits())return this.restoreRound(runId)
    const saved=runId
    await this.action(async signal=>{
      const catalog=await this.loadCatalog(signal)
      let draft:DemandDraft
      try{draft=await this.port.read(catalog,saved,signal)}
      catch(error){
        signal.throwIfAborted()
        if(isMissingDraft(error))return this.forgetDraft(saved,catalog)
        throw error
      }
      this.startupCatalog=catalog
      return {catalog,draft,roundDraft:draft,discussionBlocker:null,demands:this.localDemands(draft,catalog,this.value.draft?.scenarioRunId===saved?this.value.demands:[])}
    })
  }
  /**
   * Read the draft the backend names (system state `scenario.draft`) into the editor, e.g. after a refresh or in another
   * browser. A local draft with unsaved edits is never replaced, and a draft that is already shown is left alone.
   */
  loadDraft=async(runId:string,revision?:string):Promise<boolean>=>{
    const {draft,pending,uncertain}=this.value
    if(pending||uncertain)return false      // not attempted: the caller tries again when the model is idle
    if((draft?.scenarioRunId===runId&&(!revision||draft.revision===revision))||this.hasLocalEdits())return true
    await this.action(async signal=>{
      const catalog=this.value.catalog??await this.loadCatalog(signal)
      const result=await this.port.read(catalog,runId,signal)
      return {catalog,draft:result,demands:this.localDemands(result,catalog,[]),admission:null,operationRef:null,launchStage:undefined}
    },{runId})
    return true
  }
  getSnapshot=()=>this.value
  subscribe=(listener:()=>void)=>{this.listeners.add(listener);return()=>{this.listeners.delete(listener)}}
  private publish(patch:Partial<WorkspaceState>){
    const next={...this.value,...patch},draft=next.draft
    // Policy is a launch option, absent from draft readback. Keep it for this exact draft in this tab.
    if(draft && (patch.policy||draft.scenarioRunId!==this.value.draft?.scenarioRunId||draft.revision!==this.value.draft?.revision)){
      const key=JSON.stringify([this.cityRef.cityId,this.cityRef.revision,draft.scenarioRunId,draft.revision])
      try{
        const saved=history.state?.cityDemandPolicy
        if(!patch.policy&&saved?.key===key&&typeof saved.policy==='string'&&Object.prototype.hasOwnProperty.call(policies,saved.policy))
          next.policy=saved.policy
        else if(patch.policy)
          history.replaceState({...history.state,cityDemandPolicy:{key,policy:next.policy}},'')
      }catch{/* Keep the in-memory choice when browser history is unavailable. */}
    }
    this.value=next
    for(const listener of this.listeners)listener()
  }
  dispose(){this.epoch++;this.abort?.abort();this.abort=null;this.stopReadiness();this.value={...this.value,pending:false,readinessPending:false};this.listeners.clear()}
  private stopReadiness(){
    this.readinessAbort?.abort()
    this.readinessAbort=null
  }
  private async loadCatalog(signal:AbortSignal){
    try {
      const catalog=await this.port.catalog(this.cityRef,signal)
      return {...catalog,bounds:catalog.bounds??this.spatialCatalog().bounds}
    }
    catch(error){
      if(!signal.aborted)this.publish({catalogLoadFailed:true})
      throw error
    }
  }
  private forgetDraft(runId:string|undefined,catalog:DemandCatalog|null):Partial<WorkspaceState> {
    const patch:Partial<WorkspaceState>={catalog,error:'',uncertain:false}
    if(this.value.draft?.scenarioRunId===runId){
      Object.assign(patch,{draft:null,admission:null,operationRef:null,launchStage:undefined},
        this.hasLocalEdits(catalog)?{detached:true,error:'draft_detached'}:{demands:[]})
    }
    if(this.value.roundDraft?.scenarioRunId===runId){
      this.stopReadiness()
      this.startupCatalog=null
      Object.assign(patch,{roundDraft:null,executionReadiness:null,readinessObservedAt:0,
        readinessPending:false,stopRequested:false,discussionBlocker:null})
    }
    return patch
  }
  private async action(run:(signal:AbortSignal)=>Promise<Partial<WorkspaceState>>, options:ActionOptions={}){
    const {mutation,retry,preserveCatalogOnConflict,runId=this.value.draft?.scenarioRunId}=options
    if(this.value.pending)return
    const epoch=++this.epoch,abort=new AbortController();this.abort=abort
    this.publish({pending:true,error:'',catalogLoadFailed:false})
    try{
      const result=await run(abort.signal)
      if(epoch===this.epoch&&!abort.signal.aborted){this.retryAction=null;this.publish({...result,uncertain:false})}
    }catch(error){
      if(epoch!==this.epoch||abort.signal.aborted)return
      const definitive=error instanceof WorkspaceError && [400,401,403,404,409,410,422,503].includes(error.status)

      // Unknown write outcomes retain the exact request and prohibit editing.
      if(mutation)this.retryAction=!definitive?retry??null:null
      if(isMissingDraft(error)){
        this.retryAction=null
        this.publish(this.forgetDraft(runId,this.value.catalog))
        return
      }
      this.publish({error:error instanceof WorkspaceError?error.code:'workspace_request_failed',
        ...(mutation?{uncertain:!definitive}:{}),...(!preserveCatalogOnConflict&&definitive&&error instanceof WorkspaceError&&error.status===409?{catalog:null}:{})})
    }finally{
      if(epoch===this.epoch){this.abort=null;this.publish({pending:false})}
    }
  }
  refresh=async()=>{
    if(this.value.pending)return
    if(this.value.uncertain&&this.retryAction){this.publish({error:'unknown_outcome_retry_exact_request'});return}
    const previous=this.value.draft
    this.publish({catalog:null})
    await this.action(async signal=>{
      const catalog=await this.loadCatalog(signal)
      let draft:DemandDraft|null=null
      if(previous){
        try{draft=await this.port.read(catalog,previous.scenarioRunId,signal)}
        catch(error){
          signal.throwIfAborted()
          if(isMissingDraft(error))return this.forgetDraft(previous.scenarioRunId,catalog)
          throw error
        }
        if(this.hasLocalEdits(catalog)&&this.hasUnsavedChanges(catalog,draft)){
          // Do not silently rebase a local edit onto another writer's version.
          if(draft.editable&&draft.revision===previous.revision)return {catalog}
          return this.forgetDraft(previous.scenarioRunId,catalog)
        }
      }
      return {catalog,...(draft?{draft,demands:this.localDemands(draft,catalog,this.value.demands)}:{})}
    })
  }
  private localDemands(draft:DemandDraft, catalog:DemandCatalog, previous:ServiceDemand[]) {
    const local=new Map(previous.map(row=>[row.ueId,row.position]))
    return draft.serviceDemands.map(row=>{
      const position=catalog.positionedDemands ? row.position : local.get(row.ueId)??row.position
      return structuredClone(position ? {...row,position} : row)
    })
  }
  private hasLocalEdits(catalog=this.value.catalog){
    const {draft,detached,demands}=this.value
    return draft ? draft.editable&&this.hasUnsavedChanges(catalog) : detached||demands.length>0
  }
  hasUnsavedChanges=(catalog=this.value.catalog,draft=this.value.draft)=>{
    if(!draft || !catalog)return true
    return JSON.stringify(requestDemands(this.value.demands,catalog))!==JSON.stringify(requestDemands(draft.serviceDemands,catalog))
  }
  editable=()=>Boolean(this.value.catalog?.actionAvailability.create && !this.value.pending && !this.value.uncertain && !this.value.editLock
    && (!this.value.draft || (this.value.draft.status==='draft'&&this.value.draft.editable)))
  /** One demand takes one receiver slot; the backend catalog states how many exist. */
  demandLimit=()=>resolveDemandLimit(this.value.catalog?.limits)
  overDemandLimit=()=>{const {max}=this.demandLimit();return max!==null&&this.value.demands.length>max}
  replaceDemands=(demands:ServiceDemand[])=>{
    if(!this.editable()){this.publish({error:'scenario_demands_not_editable'});return}
    if(demands.length>1024){this.publish({error:'service_demands_limit'});return}
    // Removing demands stays possible while a restored draft is over the limit.
    if(demands.length>this.value.demands.length&&(this.demandLimit().max??Infinity)<demands.length){this.publish({error:'service_demands_over_limit'});return}
    try {
      validateDemandPositions(demands,this.value.catalog?.bounds)
    } catch (error) {this.publish({error:error instanceof Error ? error.message : 'draft.position_invalid'});return}
    this.publish({demands:structuredClone(demands),error:''})
  }
  setEditLock=(reason:string|null)=>{if(this.value.editLock!==reason)this.publish({editLock:reason})}
  /** The operator edits a copy of a frozen draft (a round that ran, or a submission whose start failed); the frozen draft stays frozen. */
  draftFromRound=async(roundId:string,options:{keepError?:boolean}={})=>{
    const {catalog,draft,error}=this.value,copy=this.port.draftFromRound
    if(!catalog||!copy||this.value.pending||this.value.uncertain||this.value.editLock||this.value.launching)return
    if(this.hasLocalEdits()||draft?.status==='draft'&&draft.scenarioRunId!==roundId)return
    await this.action(async signal=>{
      const result=await copy(catalog,roundId,signal)
      // The automatic copy after a failed launch must not hide why the launch failed.
      return {draft:result,policy:this.value.policy,demands:this.localDemands(result,catalog,[]),admission:null,operationRef:null,launchStage:undefined,
        ...(options.keepError&&error?{error}:{})}
    },{runId:roundId})
  }
  /** End a round by its backend id (design T26/T28). Never the queued-withdrawal route: that answers 409 once the start began. */
  endRound=async(roundId:string)=>{
    if(this.value.pending||this.value.uncertain)return
    // A fresh key per click: a retry of a blocked cleanup must run again, not replay the stored failure.
    await this.action(async()=>{await this.port.stop(roundId,crypto.randomUUID());return {}},{runId:roundId})
  }
  /** Attach the round the backend names (system state `scenario.roundId`) for the progress and result steps after a refresh. */
  restoreRound=async(roundId:string)=>{
    const {pending,uncertain,roundDraft}=this.value
    if(pending||uncertain||roundDraft?.scenarioRunId===roundId)return
    await this.action(async signal=>{
      const catalog=this.value.catalog??await this.loadCatalog(signal)
      let round:DemandDraft
      try{round=await this.port.read(catalog,roundId,signal)}
      catch(error){signal.throwIfAborted();if(isMissingDraft(error))return {};throw error}
      this.startupCatalog=catalog
      const draft=this.value.draft
      // An editable draft of the operator is never replaced by the round it was copied from.
      const progress={catalog,roundDraft:round,discussionBlocker:null}
      if(draft&&draft.scenarioRunId!==roundId)return progress
      if(this.hasLocalEdits(catalog))return draft?{...this.forgetDraft(roundId,catalog),...progress}:progress
      return {...progress,draft:round,demands:this.localDemands(round,catalog,this.value.demands)}
    },{runId:roundId})
  }
  newScenario=()=>{
    if(this.value.pending||this.value.uncertain)return
    this.retryAction=null;this.publish({draft:null,detached:false,demands:[],admission:null,operationRef:null,launchStage:undefined,error:''})
  }
  save=async()=>{
    const {catalog,draft,demands}=this.value
    if(!catalog||!this.editable()){this.publish({error:'scenario_demands_not_editable'});return}
    if(this.overDemandLimit()){this.publish({error:'service_demands_over_limit'});return}
    try{validateServiceDemands(demands,catalog)}catch(error){this.publish({error:error instanceof Error?error.message:'invalid_service_demands'});return}
    if(this.value.launchStage)this.publish({launchStage:undefined})
    const frozen=structuredClone(demands),requestId=crypto.randomUUID()
    const payload=requestDemands(frozen,catalog)
    const commit=async()=>this.action(async signal=>{
      const result=draft?await this.port.save(catalog,draft,payload,signal)
        :await this.port.create(catalog,payload,requestId,signal)
      return {draft:result,policy:this.value.policy,detached:false,demands:this.localDemands(result,catalog,demands)}
    },{mutation:true,retry:commit})
    await commit()
  }
  freeze=async()=>{
    const {catalog,draft,demands}=this.value
    if(!catalog||!draft||!this.editable()||this.hasUnsavedChanges()){
      this.publish({error:'save_demands_before_freeze'});return
    }
    if(this.overDemandLimit()){this.publish({error:'service_demands_over_limit'});return}
    // Never continue a launch with a revision another editor saved during reconciliation.
    const observed=(result:DemandDraft):Partial<WorkspaceState>=>result.revision===draft.revision
      ? {draft:result,demands:this.localDemands(result,catalog,demands)}
      : {catalog:null,error:'draft.version_conflict',launchStage:undefined}
    // A navigation can interrupt the response after the server has frozen this draft; the backend still names it.
    const reconcile=async()=>this.action(async signal=>observed(await this.port.read(catalog,draft.scenarioRunId,signal)))
    await this.action(async signal=>{
      const result=await this.port.freeze(catalog,draft,signal)
      if(result.status!=='frozen'||result.editable)throw Error('freeze_not_confirmed')
      return observed(result)
    },{mutation:true,retry:reconcile})
  }
  submit=async()=>{
    const {draft,catalog}=this.value
    if(!catalog||!draft||draft.status!=='frozen'||this.value.pending||this.value.uncertain||this.value.operationRef){this.publish({error:'frozen_demands_required'});return}
    if(this.overDemandLimit()){this.publish({error:'service_demands_over_limit'});return}
    const requestId=this.roundCommandKey(JSON.stringify([draft.scenarioRunId,draft.revision]),'city-demand-admission')
    const payload:CityDemandRequest={schemaVersion:'cityverse.city-demand/v1',requestId,cityDefinitionRef:{...draft.cityDefinitionRef},scenarioDemandRef:{...draft.scenarioDemandRef}}
    const commit=async()=>this.action(async signal=>{
      const admission=await this.port.submit(payload,requestId,signal)
      return {admission,operationRef:{intentId:admission.intent_id,operationId:admission.operation_id}}
    },{mutation:true,retry:commit})
    await commit()
  }
  private currentExecution(){
    const {draft,roundDraft}=this.value
    return roundDraft&&roundDraft.scenarioRunId===draft?.scenarioRunId&&roundDraft.revision===draft.revision
      ?roundDraft.nativeExecution:draft?.nativeExecution
  }
  hasRetainedReceiver=()=>{
    const draft=this.value.roundDraft, sub=draft?.nativeExecution.submission, rows=draft?.nativeExecution.demands
    return Boolean(this.port.reconcileReceiver && sub?.status==='active' && sub.roundId===draft?.scenarioRunId
      && rows?.length && rows.every(row=>(row.reason==='application-or-workload-readback-required'||row.state==='traffic-active')
        && row.pduSessionId && row.trafficRunIds?.length && !row.receiverMeasurement))
  }
  hasRetainedWorkload=()=>{
    const draft=this.value.roundDraft, sub=draft?.nativeExecution.submission
    return Boolean(this.port.reconcileReceiver && sub?.status==='active' && sub.roundId===draft?.scenarioRunId
      && draft.nativeExecution.workloadRecoveryAvailable===true)
  }
  readRetainedReceiver=async(recoverWorkload=false)=>{
    const draft=this.value.roundDraft, reconcile=this.port.reconcileReceiver
    if(!draft||!reconcile||this.value.pending||this.value.uncertain||this.value.stopRequested)return
    if(!(recoverWorkload?this.hasRetainedWorkload():this.hasRetainedReceiver()))return
    const key=crypto.randomUUID()
    await this.action(async signal=>{
      await reconcile(draft.scenarioRunId,key,signal,recoverWorkload)
      return {}
    },{mutation:true,retry:this.readRoundProgress,runId:draft.scenarioRunId})
    if(!this.value.error)await this.readRoundProgress()
  }
  canRetryStart=()=>Boolean(this.value.catalog&&this.value.draft?.status==='frozen'&&!this.value.pending&&!this.value.uncertain
    && this.currentExecution()?.submission?.status==='cancelled')
  hasPendingApplication=()=>{
    const draft=this.value.roundDraft, sub=draft?.nativeExecution.submission
    return Boolean(draft?.status==='frozen' && sub?.status==='active' && sub.roundId===draft.scenarioRunId
      && (draft.nativeExecution.preRouteRecoveryAvailable||draft.nativeExecution.demands?.some(row=>row.state==='unknown'
        && row.reason==='prepare-requires-readback'&& row.pduSessionId && row.applicationReady!==true && !row.trafficRunIds?.length)))
  }
  resumePendingStartup=async(retryProbe?:string)=>{
    const draft=this.value.roundDraft, catalog=this.startupCatalog, sub=draft?.nativeExecution.submission
    if(!draft||!catalog||sub?.status!=='active'||sub.roundId!==draft.scenarioRunId||this.value.pending||this.value.uncertain||this.value.stopRequested)return
    const allowed=retryProbe===undefined?this.hasPendingApplication():draft.nativeExecution.demands?.some(row=>
      row.probeRetryAvailable===true && row.retryableProbeCommandId===retryProbe)
    if(!allowed)return
    await this.action(async signal=>{
      const result=await this.port.start(catalog,draft,signal,undefined,retryProbe)
      const current=result.nativeExecution.submission
      if(!current || current.queueId!==sub.queueId || current.requestId!==sub.requestId || current.roundId!==sub.roundId)
        throw Error('startup_recovery_identity_changed')
      return {roundDraft:result,...(this.value.draft?.scenarioRunId===result.scenarioRunId?{draft:result}:{})}
    },{mutation:true,retry:this.readRoundProgress,runId:draft.scenarioRunId})
  }
  private launching = false
  launch=async():Promise<boolean>=>{
    if(this.launching||this.value.pending||!this.value.draft)return false
    this.launching=true
    this.publish({launching:true,startedRunId:undefined})
    try {
      if(this.value.uncertain){
        const stage=this.value.launchStage
        if(!stage)return false
        await this.retry()
        if(this.value.error||this.value.uncertain)return false
        if(stage==='start'&&!this.currentExecution()?.submission){
          this.publish({error:'startup_not_confirmed'})
          return false
        }
      }
      if(this.value.draft?.status==='draft'){
        this.publish({launchStage:'freeze'})
        await this.freeze()
        if(this.value.error||this.getSnapshot().draft?.status!=='frozen')return false
      }
      if(!this.currentExecution()?.submission && !this.value.operationRef){
        this.publish({launchStage:'submit'})
        await this.submit()
        if(this.value.error||!this.value.operationRef)return false
      }
      if(this.value.operationRef && (!this.value.admission || !['accepted','active'].includes(this.value.admission.status))){
        this.publish({launchStage:'submit'})
        await this.refreshOperation()
        if(!this.value.admission || !['accepted','active'].includes(this.value.admission.status)){
          this.publish({error:'admission_not_ready'})
          return false
        }
      }
      if(!this.currentExecution()?.submission || this.canRetryStart()){
        this.publish({launchStage:'start'})
        await this.start(this.canRetryStart())
      }
      const completed = !this.value.error && !this.value.uncertain &&
        ['queued','active','dispatching','completed'].includes(this.currentExecution()?.submission?.status??'')
      if(completed)this.publish({launchStage:undefined,startedRunId:this.value.draft?.scenarioRunId})
      else if(!this.value.error)this.publish({error:'startup_not_confirmed'})
      return completed
    } finally { this.launching=false;this.publish({launching:false}) }
  }
  canStart=()=>Boolean(this.value.catalog&&this.value.draft?.status==='frozen'&&!this.value.pending&&!this.value.uncertain&&!this.overDemandLimit()
    && !this.currentExecution()?.operationRef&&!this.currentExecution()?.submission)
  start=async(retry=false)=>{
    const {catalog,draft}=this.value
    if(!catalog||!draft||!(retry?this.canRetryStart():this.canStart()))return
    const previousQueue=retry?this.currentExecution()?.submission?.queueId:undefined
    this.startupCatalog=catalog
    this.stopReadiness()
    this.publish({stopFailed:false,roundDraft:draft,executionReadiness:null,readinessObservedAt:0,stopRequested:false,readinessPending:false,discussionBlocker:null})
    await this.action(async signal=>{
      const result=await this.port.start(catalog,draft,signal,previousQueue,undefined,this.value.policy)
      return {draft:result,roundDraft:result}
    },{mutation:true,retry:this.readRoundProgress})
  }
  private readRoundProgress=async()=>{
    const previous=this.value.roundDraft,catalog=this.startupCatalog
    if(!previous||!catalog)return
    await this.action(async signal=>{
      const roundDraft=await this.port.read(catalog,previous.scenarioRunId,signal)
      signal.throwIfAborted()
      if(roundDraft.revision!==previous.revision)throw Error('frozen_revision_changed')
      const submission=roundDraft.nativeExecution.submission
      const sameActiveAttempt=submission?.status==='active'&&submission.queueId===previous.nativeExecution.submission?.queueId
      if(!sameActiveAttempt)this.stopReadiness()
      return {roundDraft,...(sameActiveAttempt?{}:{executionReadiness:null,readinessObservedAt:0,readinessPending:false}),
        ...(['cancelled','completed'].includes(submission?.status??'')?{stopRequested:false,stopFailed:false}:{}),
        ...(this.value.draft?.scenarioRunId===roundDraft.scenarioRunId?{draft:roundDraft}:{})}
    },{runId:previous.scenarioRunId})
  }
  pollRound=async()=>{
    if(!this.value.uncertain)await this.readRoundProgress()
  }
  refreshRound=async()=>{
    if(this.value.pending||this.value.uncertain)return
    const progressEpoch=this.epoch+1
    await this.readRoundProgress()
    const draft=this.value.roundDraft,submission=draft?.nativeExecution.submission
    if(progressEpoch!==this.epoch||this.value.error||this.value.stopRequested||this.readinessAbort
      ||!submission?.roundId||submission.status!=='active')return
    const abort=new AbortController()
    this.readinessAbort=abort
    this.publish({readinessPending:true})
    try{
      const executionReadiness=await this.port.readiness(submission,abort.signal)
      if(this.readinessAbort===abort)this.publish({executionReadiness,readinessObservedAt:Date.now()})
    }catch(error){
      if(this.readinessAbort===abort)this.publish({executionReadiness:null,readinessObservedAt:0,
        ...(error instanceof WorkspaceError&&[401,403].includes(error.status)?{error:error.code}:{})})
    }finally{
      if(this.readinessAbort===abort){
        this.readinessAbort=null
        this.publish({readinessPending:false})
      }
    }
  }
  canRunDiscussion=()=>{
    const {roundDraft,pending,uncertain,stopRequested}=this.value
    if(!roundDraft)return false
    const submission=roundDraft.nativeExecution.submission
    const discussion=roundDraft.orchestration
    return Boolean(!pending&&!uncertain&&!stopRequested&&submission?.status==='active'
      &&submission.roundId===roundDraft.scenarioRunId&&discussion?.scenarioRunId===submission.roundId
      &&roundDraft.nativeExecution.demands?.some(row=>row.receiverTrafficObserved&&row.receiverMeasurement)
      &&(discussion.discussionState==='not_started'||(roundDraft.nativeExecution.discussionRetryAvailable
        &&discussion.discussionState==='completed'&&discussion.decisionState==='unknown'&&discussion.decisionRoundId))
      &&discussion.executionState==='not_started')
  }
  private roundCommandKey(runId:string,kind='city-demand-ai-command'){
    const historyKey=JSON.stringify([kind,this.cityRef.cityId,this.cityRef.revision,runId])
    const cacheKey=this.roundCommandKeys.get(historyKey)
    if(cacheKey)return cacheKey
    let key:string=crypto.randomUUID()
    try{
      const stored=history.state?.[historyKey]
      if(typeof stored==='string'&&/^[a-f0-9-]{36}$/.test(stored))key=stored
      else history.replaceState({...history.state,[historyKey]:key},'')
    }catch{/* The model retains the key for the lifetime of the current tab. */}
    this.roundCommandKeys.set(historyKey,key)
    return key
  }
  runDiscussion=async()=>{
    const draft=this.value.roundDraft
    if(!draft||!this.canRunDiscussion())return
    const runId=draft.scenarioRunId
    const commandScope=draft.nativeExecution.discussionRetryAvailable
      ? JSON.stringify([runId,'retry',draft.orchestration?.decisionRoundId]) : runId
    const key=this.roundCommandKey(commandScope)
    const send=async()=>{
      let acknowledged=false
      await this.action(async signal=>{
        const result=await this.port.runDiscussion(runId,key,signal)
        const {orchestration}=result
        if(orchestration.scenarioRunId!==runId)throw Error('discussion_operation_invalid')
        acknowledged=true
        const roundDraft={...draft,orchestration,nativeExecution:{...draft.nativeExecution}}
        delete roundDraft.nativeExecution.discussionRetryAvailable
        return {roundDraft,discussionBlocker:result.status==='blocked'?result.reason:null,
          ...(this.value.draft?.scenarioRunId===runId?{draft:roundDraft}:{})}
      },{mutation:true,retry:send,preserveCatalogOnConflict:true,runId})
      if(acknowledged&&!this.value.error&&!this.value.uncertain)await this.readRoundProgress()
    }
    await send()
  }
  canStopRound=()=>{
    const draft=this.value.roundDraft
    const submission=draft?.nativeExecution.submission
    const discussion=draft?.orchestration
    const resumeKey=draft?.nativeExecution.resumeEndCommandKey
    if(discussion?.phase==='decision-paused'&&discussion.discussionState==='completed'&&discussion.decisionState==='unknown'
      &&discussion.executionState==='not_started'&&!draft?.nativeExecution.manualEndAvailable&&!resumeKey)return false
    return Boolean(submission&&!this.value.pending&&!this.value.uncertain&&(!this.value.stopRequested||resumeKey)
      && (mayCancelQueuedSubmission(submission)||submission.roundId&&submission.status==='active'))
  }
  stopRound=async()=>{
    const submission=this.value.roundDraft?.nativeExecution.submission
    if(!submission||!this.canStopRound())return
    const commandKey=this.value.roundDraft?.nativeExecution.resumeEndCommandKey
      ??this.roundCommandKey(submission.roundId??submission.queueId,'city-demand-stop-command')
    this.stopReadiness()
    this.publish({stopFailed:false,stopRequested:true,executionReadiness:null,readinessObservedAt:0,readinessPending:false})
    await this.action(async()=>{
      // A reserved round ID is not an active round: withdrawal owns queued work.
      if(mayCancelQueuedSubmission(submission)){
        const receipt=parseScenarioSubmission(await this.port.cancel(submission.queueId))
        if(!cancelledSubmissionMatches(submission,receipt))throw Error('submission_cancellation_unconfirmed')
      }
      else await this.port.stop(submission.roundId!,commandKey)
      return {stopRequested:true}
    },{mutation:true,retry:this.readRoundProgress,runId:this.value.roundDraft?.scenarioRunId})
    // A definitive rejection has no effect to reconcile; an unknown outcome must never be re-dispatched.
    if(this.value.error&&!this.value.uncertain)this.publish({stopRequested:false,stopFailed:true})
    if(!this.value.error)await this.readRoundProgress()
  }
  refreshOperation=async()=>{
    const result=this.value.operationRef
    if(!result)return
    this.publish({admission:null})
    await this.action(async signal=>({admission:await this.port.operation(result.intentId,result.operationId,signal)}))
  }
  retry=async()=>{if(this.retryAction&&!this.value.pending)await this.retryAction()}
}
