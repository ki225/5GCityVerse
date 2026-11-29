import type {CityDemandRequest} from '../../services/intent/cityDemand'
import {resolveDemandLimit} from '../../domain/scenarioLimits'
import {stopCityScenario,cancelScenarioSubmission,parseScenarioSubmission,retryCityDiscussion,reconcileReceiver} from '../../onprem/services/scenarioFlow'
import {mayCancelQueuedSubmission,cancelledSubmissionMatches} from '../../onprem/services/scenarioStop'
import {readDemandCatalog,createDemandDraft,readDemandDraft,saveDemandDraft,freezeDemandDraft,startDemandDraft,readDemandReadiness,submitStructuredCityDemand,readCityAdmission,
  validateServiceDemands,WorkspaceError,type DemandCatalog,type DemandDraft,type ServiceDemand,type CityAdmission} from '../../services/intent/cityDemandWorkspace'

export interface WorkspaceState {
  catalog: DemandCatalog|null; draft: DemandDraft|null; demands:ServiceDemand[]
  pending: boolean; uncertain: boolean; error:string; admission:CityAdmission|null
  operationRef:{intentId:string;operationId:string}|null
  nativeDraft:DemandDraft|null; nativeReadiness:Awaited<ReturnType<typeof readDemandReadiness>>|null; nativeObservedAt:number
  nativeStopRequested:boolean; nativeReadinessPending:boolean
  discussionBlocker:string|null
}
export interface WorkspacePort {
  catalog:typeof readDemandCatalog; create:typeof createDemandDraft; read:typeof readDemandDraft
  save:typeof saveDemandDraft; freeze:typeof freezeDemandDraft; submit:typeof submitStructuredCityDemand; operation:typeof readCityAdmission
  start:typeof startDemandDraft; readiness:typeof readDemandReadiness
  stop:typeof stopCityScenario; cancel:typeof cancelScenarioSubmission; runDiscussion:typeof retryCityDiscussion; reconcileReceiver?:typeof reconcileReceiver
}
const production:WorkspacePort={catalog:readDemandCatalog,create:createDemandDraft,read:readDemandDraft,save:saveDemandDraft,freeze:freezeDemandDraft,start:startDemandDraft,readiness:readDemandReadiness,stop:stopCityScenario,cancel:cancelScenarioSubmission,submit:submitStructuredCityDemand,operation:readCityAdmission,runDiscussion:retryCityDiscussion,reconcileReceiver}
const initial=():WorkspaceState=>({catalog:null,draft:null,demands:[],pending:false,uncertain:false,error:'',admission:null,operationRef:null,nativeDraft:null,nativeReadiness:null,nativeObservedAt:0,nativeStopRequested:false,nativeReadinessPending:false,discussionBlocker:null})
/** A view model with a single in-flight action and exact mutation reconciliation. */
export class CityDemandWorkspaceModel {
  private value=initial()
  private listeners=new Set<()=>void>()
  private abort:AbortController|null=null
  private readinessAbort:AbortController|null=null
  private epoch=0
  private retryAction:(()=>Promise<void>)|null=null
  private startupCatalog:DemandCatalog|null=null
  private roundCommandKeys=new Map<string,string>()
  constructor(readonly cityRef:CityDemandRequest['cityDefinitionRef'],private port:WorkspacePort=production){
  }
  private get storageKey(){return JSON.stringify(['city-demand-start',this.cityRef.cityId,this.cityRef.revision])}
  private rememberRun(runId:string|null){
    try{
      const state={...history.state}
      if(runId)state[this.storageKey]=runId
      else delete state[this.storageKey]
      history.replaceState(state,'')
    }catch{/* Browser storage can be disabled. The in-memory operation still polls. */}
  }
  restoreStart=async(activeScenarioId?:string)=>{
    let runId=activeScenarioId??null
    if(!runId){try{runId=history.state?.[this.storageKey]??null}catch{return}}
    if(typeof runId!=='string'||!runId||this.value.nativeDraft?.scenarioRunId===runId)return
    const saved=runId
    await this.action(async signal=>{
      const catalog=await this.port.catalog(this.cityRef,signal)
      let draft:DemandDraft
      try{draft=await this.port.read(catalog,saved,signal)}
      catch(error){
        if(error instanceof WorkspaceError&&[403,404,410].includes(error.status))this.rememberRun(null)
        throw error
      }
      this.startupCatalog=catalog
      this.rememberRun(saved)
      return {catalog,draft,nativeDraft:draft,discussionBlocker:null,demands:structuredClone(draft.serviceDemands)}
    })
  }
  getSnapshot=()=>this.value
  subscribe=(listener:()=>void)=>{this.listeners.add(listener);return()=>this.listeners.delete(listener)}
  private publish(patch:Partial<WorkspaceState>){this.value={...this.value,...patch};for(const listener of this.listeners)listener()}
  dispose(){this.epoch++;this.abort?.abort();this.abort=null;this.stopReadiness();this.value={...this.value,pending:false,nativeReadinessPending:false};this.listeners.clear()}
  private stopReadiness(){
    this.readinessAbort?.abort()
    this.readinessAbort=null
  }
  private async action(run:(signal:AbortSignal)=>Promise<Partial<WorkspaceState>>,mutation=false,retry?:(()=>Promise<void>),preserveCatalogOnConflict=false){
    if(this.value.pending)return
    const epoch=++this.epoch,abort=new AbortController();this.abort=abort
    this.publish({pending:true,error:''})
    try{
      const result=await run(abort.signal)
      if(epoch===this.epoch&&!abort.signal.aborted){this.retryAction=null;this.publish({...result,uncertain:false})}
    }catch(error){
      if(epoch!==this.epoch||abort.signal.aborted)return
      const definitive=error instanceof WorkspaceError && [400,401,403,404,409,410,422,503].includes(error.status)

      // Unknown write outcomes retain the exact request and prohibit editing.
      if(mutation)this.retryAction=!definitive?retry??null:null
      this.publish({error:error instanceof WorkspaceError?error.code:'workspace_request_failed',
        ...(mutation?{uncertain:!definitive}:{}),...(!preserveCatalogOnConflict&&definitive&&error instanceof WorkspaceError&&error.status===409?{catalog:null}:{})})
    }finally{
      if(epoch===this.epoch){this.abort=null;this.publish({pending:false})}
    }
  }
  refresh=async()=>{
    if(this.value.uncertain&&this.retryAction){this.publish({error:'unknown_outcome_retry_exact_request'});return}
    const previous=this.value.draft
    this.publish({catalog:null})
    await this.action(async signal=>{
      const catalog=await this.port.catalog(this.cityRef,signal)
      const draft=previous?await this.port.read(catalog,previous.scenarioRunId,signal):null
      return {catalog,...(draft?{draft,demands:structuredClone(draft.serviceDemands)}:{})}
    })
  }
  editable=()=>Boolean(this.value.catalog?.actionAvailability.create && !this.value.pending && !this.value.uncertain
    && (!this.value.draft || (this.value.draft.status==='draft'&&this.value.draft.editable)))
  /** One demand takes one receiver slot; the backend catalog states how many exist. */
  demandLimit=()=>resolveDemandLimit(this.value.catalog?.limits)
  overDemandLimit=()=>this.value.demands.length>this.demandLimit().max
  replaceDemands=(demands:ServiceDemand[])=>{
    if(!this.editable()){this.publish({error:'scenario_demands_not_editable'});return}
    if(demands.length>1024){this.publish({error:'service_demands_limit'});return}
    // Removing demands stays possible while a restored draft is over the limit.
    if(demands.length>this.value.demands.length&&demands.length>this.demandLimit().max){this.publish({error:'service_demands_over_limit'});return}
    this.publish({demands:structuredClone(demands),error:''})
  }
  newScenario=()=>{
    if(this.value.pending||this.value.uncertain)return
    this.rememberRun(null)
    this.retryAction=null;this.publish({draft:null,demands:[],admission:null,operationRef:null,error:''})
  }
  save=async()=>{
    const {catalog,draft,demands}=this.value
    if(!catalog||!this.editable()){this.publish({error:'scenario_demands_not_editable'});return}
    if(this.overDemandLimit()){this.publish({error:'service_demands_over_limit'});return}
    try{validateServiceDemands(demands,catalog)}catch(error){this.publish({error:error instanceof Error?error.message:'invalid_service_demands'});return}
    const frozen=structuredClone(demands),requestId=crypto.randomUUID()
    const commit=async()=>this.action(async signal=>{
      const result=draft?await this.port.save(catalog,draft,frozen,signal)
        :await this.port.create(catalog,frozen,requestId,signal)
      return {draft:result,demands:structuredClone(result.serviceDemands)}
    },true,commit)
    await commit()
  }
  freeze=async()=>{
    const {catalog,draft,demands}=this.value
    if(!catalog||!draft||!this.editable()||JSON.stringify(demands)!==JSON.stringify(draft.serviceDemands)){
      this.publish({error:'save_demands_before_freeze'});return
    }
    if(this.overDemandLimit()){this.publish({error:'service_demands_over_limit'});return}
    // A navigation can interrupt the response after the server has frozen this draft.
    this.rememberRun(draft.scenarioRunId)
    const reconcile=async()=>this.action(async signal=>{
      const result=await this.port.read(catalog,draft.scenarioRunId,signal)
      return {draft:result,demands:structuredClone(result.serviceDemands)}
    })
    await this.action(async signal=>{
      const result=await this.port.freeze(catalog,draft,signal)
      if(result.status!=='frozen'||result.editable)throw Error('freeze_not_confirmed')
      return {draft:result,demands:structuredClone(result.serviceDemands)}
    },true,reconcile)
  }
  submit=async()=>{
    const {draft,catalog}=this.value
    if(!catalog||!draft||draft.status!=='frozen'||this.value.pending||this.value.uncertain||this.value.operationRef){this.publish({error:'frozen_demands_required'});return}
    if(this.overDemandLimit()){this.publish({error:'service_demands_over_limit'});return}
    const requestId=crypto.randomUUID()
    const payload:CityDemandRequest={schemaVersion:'cityverse.city-demand/v1',requestId,cityDefinitionRef:{...draft.cityDefinitionRef},scenarioDemandRef:{...draft.scenarioDemandRef}}
    const commit=async()=>this.action(async signal=>{
      const admission=await this.port.submit(payload,requestId,signal)
      return {admission,operationRef:{intentId:admission.intent_id,operationId:admission.operation_id}}
    },true,commit)
    await commit()
  }
  private currentExecution(){
    const {draft,nativeDraft}=this.value
    return nativeDraft&&nativeDraft.scenarioRunId===draft?.scenarioRunId&&nativeDraft.revision===draft.revision
      ?nativeDraft.nativeExecution:draft?.nativeExecution
  }
  hasRetainedReceiver=()=>{
    const draft=this.value.nativeDraft, sub=draft?.nativeExecution.submission, rows=draft?.nativeExecution.demands
    return Boolean(this.port.reconcileReceiver && sub?.status==='active' && sub.roundId===draft?.scenarioRunId
      && rows?.length && rows.every(row=>(row.reason==='application-or-workload-readback-required'||row.state==='traffic-active')
        && row.pduSessionId && row.trafficRunIds?.length && !row.receiverMeasurement))
  }
  hasRetainedWorkload=()=>{
    const draft=this.value.nativeDraft, sub=draft?.nativeExecution.submission
    return Boolean(this.port.reconcileReceiver && sub?.status==='active' && sub.roundId===draft?.scenarioRunId
      && draft.nativeExecution.workloadRecoveryAvailable===true)
  }
  readRetainedReceiver=async(recoverWorkload=false)=>{
    const draft=this.value.nativeDraft, reconcile=this.port.reconcileReceiver
    if(!draft||!reconcile||this.value.pending||this.value.uncertain||this.value.nativeStopRequested)return
    if(!(recoverWorkload?this.hasRetainedWorkload():this.hasRetainedReceiver()))return
    const key=crypto.randomUUID()
    await this.action(async signal=>{
      await reconcile(draft.scenarioRunId,key,signal,recoverWorkload)
      return {}
    },true,this.readNativeProgress)
    if(!this.value.error)await this.readNativeProgress()
  }
  canRetryStart=()=>Boolean(this.value.catalog&&this.value.draft?.status==='frozen'&&!this.value.pending&&!this.value.uncertain
    && this.currentExecution()?.submission?.status==='cancelled')
  hasPendingApplication=()=>{
    const draft=this.value.nativeDraft, sub=draft?.nativeExecution.submission
    return Boolean(draft?.status==='frozen' && sub?.status==='active' && sub.roundId===draft.scenarioRunId
      && (draft.nativeExecution.preRouteRecoveryAvailable||draft.nativeExecution.demands?.some(row=>row.state==='unknown'
        && row.reason==='prepare-requires-readback'&& row.pduSessionId && row.applicationReady!==true && !row.trafficRunIds?.length)))
  }
  resumePendingStartup=async(retryProbe?:string)=>{
    const draft=this.value.nativeDraft, catalog=this.startupCatalog, sub=draft?.nativeExecution.submission
    if(!draft||!catalog||sub?.status!=='active'||sub.roundId!==draft.scenarioRunId||this.value.pending||this.value.uncertain||this.value.nativeStopRequested)return
    const allowed=retryProbe===undefined?this.hasPendingApplication():draft.nativeExecution.demands?.some(row=>
      row.probeRetryAvailable===true && row.retryableProbeCommandId===retryProbe)
    if(!allowed)return
    await this.action(async signal=>{
      const result=await this.port.start(catalog,draft,signal,undefined,retryProbe)
      const current=result.nativeExecution.submission
      if(!current || current.queueId!==sub.queueId || current.requestId!==sub.requestId || current.roundId!==sub.roundId)
        throw Error('startup_recovery_identity_changed')
      return {nativeDraft:result,...(this.value.draft?.scenarioRunId===result.scenarioRunId?{draft:result}:{})}
    },true,this.readNativeProgress)
  }
  canStart=()=>Boolean(this.value.catalog&&this.value.draft?.status==='frozen'&&!this.value.pending&&!this.value.uncertain&&!this.overDemandLimit()
    && !this.currentExecution()?.operationRef&&!this.currentExecution()?.submission)
  start=async(retry=false)=>{
    const {catalog,draft}=this.value
    if(!catalog||!draft||!(retry?this.canRetryStart():this.canStart()))return
    const previousQueue=retry?this.currentExecution()?.submission?.queueId:undefined
    this.rememberRun(draft.scenarioRunId)
    this.startupCatalog=catalog
    this.stopReadiness()
    this.publish({nativeDraft:draft,nativeReadiness:null,nativeObservedAt:0,nativeStopRequested:false,nativeReadinessPending:false,discussionBlocker:null})
    await this.action(async signal=>{
      const result=await this.port.start(catalog,draft,signal,previousQueue)
      return {draft:result,nativeDraft:result}
    },true,this.readNativeProgress)
  }
  private readNativeProgress=async()=>{
    const previous=this.value.nativeDraft,catalog=this.startupCatalog
    if(!previous||!catalog)return
    await this.action(async signal=>{
      const nativeDraft=await this.port.read(catalog,previous.scenarioRunId,signal)
      signal.throwIfAborted()
      if(nativeDraft.revision!==previous.revision)throw Error('frozen_revision_changed')
      const submission=nativeDraft.nativeExecution.submission
      const sameActiveAttempt=submission?.status==='active'&&submission.queueId===previous.nativeExecution.submission?.queueId
      if(!sameActiveAttempt)this.stopReadiness()
      return {nativeDraft,...(sameActiveAttempt?{}:{nativeReadiness:null,nativeObservedAt:0,nativeReadinessPending:false}),
        ...(submission?.status==='cancelled'?{nativeStopRequested:false}:{}),
        ...(this.value.draft?.scenarioRunId===nativeDraft.scenarioRunId?{draft:nativeDraft}:{})}
    })
  }
  pollNative=async()=>{
    if(!this.value.uncertain)await this.readNativeProgress()
  }
  refreshNative=async()=>{
    if(this.value.pending||this.value.uncertain)return
    const progressEpoch=this.epoch+1
    await this.readNativeProgress()
    const draft=this.value.nativeDraft,submission=draft?.nativeExecution.submission
    if(progressEpoch!==this.epoch||this.value.error||this.value.nativeStopRequested||this.readinessAbort
      ||!submission?.roundId||submission.status!=='active')return
    const abort=new AbortController()
    this.readinessAbort=abort
    this.publish({nativeReadinessPending:true})
    try{
      const nativeReadiness=await this.port.readiness(submission,abort.signal)
      if(this.readinessAbort===abort)this.publish({nativeReadiness,nativeObservedAt:Date.now()})
    }catch(error){
      if(this.readinessAbort===abort)this.publish({nativeReadiness:null,nativeObservedAt:0,
        ...(error instanceof WorkspaceError&&[401,403].includes(error.status)?{error:error.code}:{})})
    }finally{
      if(this.readinessAbort===abort){
        this.readinessAbort=null
        this.publish({nativeReadinessPending:false})
      }
    }
  }
  canRunDiscussion=()=>{
    const {nativeDraft,pending,uncertain,nativeStopRequested}=this.value
    if(!nativeDraft)return false
    const submission=nativeDraft.nativeExecution.submission
    const discussion=nativeDraft.orchestration
    return Boolean(!pending&&!uncertain&&!nativeStopRequested&&submission?.status==='active'
      &&submission.roundId===nativeDraft.scenarioRunId&&discussion?.scenarioRunId===submission.roundId
      &&nativeDraft.nativeExecution.demands?.some(row=>row.receiverTrafficObserved&&row.receiverMeasurement)
      &&(discussion.discussionState==='not_started'||(nativeDraft.nativeExecution.discussionRetryAvailable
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
    const draft=this.value.nativeDraft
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
        const nativeDraft={...draft,orchestration,nativeExecution:{...draft.nativeExecution}}
        delete nativeDraft.nativeExecution.discussionRetryAvailable
        return {nativeDraft,discussionBlocker:result.status==='blocked'?result.reason:null,
          ...(this.value.draft?.scenarioRunId===runId?{draft:nativeDraft}:{})}
      },true,send,true)
      if(acknowledged&&!this.value.error&&!this.value.uncertain)await this.readNativeProgress()
    }
    await send()
  }
  canStopNative=()=>{
    const draft=this.value.nativeDraft
    const submission=draft?.nativeExecution.submission
    const discussion=draft?.orchestration
    const resumeKey=draft?.nativeExecution.resumeEndCommandKey
    if(discussion?.phase==='decision-paused'&&discussion.discussionState==='completed'&&discussion.decisionState==='unknown'
      &&discussion.executionState==='not_started'&&!draft?.nativeExecution.manualEndAvailable&&!resumeKey)return false
    return Boolean(submission&&!this.value.pending&&!this.value.uncertain&&(!this.value.nativeStopRequested||resumeKey)
      && (mayCancelQueuedSubmission(submission)||submission.roundId&&submission.status==='active'))
  }
  stopNative=async()=>{
    const submission=this.value.nativeDraft?.nativeExecution.submission
    if(!submission||!this.canStopNative())return
    const commandKey=this.value.nativeDraft?.nativeExecution.resumeEndCommandKey
      ??this.roundCommandKey(submission.roundId??submission.queueId,'city-demand-stop-command')
    this.stopReadiness()
    this.publish({nativeStopRequested:true,nativeReadiness:null,nativeObservedAt:0,nativeReadinessPending:false})
    await this.action(async()=>{
      // A reserved round ID is not an active round: withdrawal owns queued work.
      if(mayCancelQueuedSubmission(submission)){
        const receipt=parseScenarioSubmission(await this.port.cancel(submission.queueId))
        if(!cancelledSubmissionMatches(submission,receipt))throw Error('submission_cancellation_unconfirmed')
      }
      else await this.port.stop(submission.roundId!,commandKey)
      return {nativeStopRequested:true}
    },true,this.readNativeProgress)
    // A definitive rejection has no effect to reconcile; an unknown outcome must never be re-dispatched.
    if(this.value.error&&!this.value.uncertain)this.publish({nativeStopRequested:false})
    if(!this.value.error)await this.readNativeProgress()
  }
  refreshOperation=async()=>{
    const result=this.value.operationRef
    if(!result)return
    this.publish({admission:null})
    await this.action(async signal=>({admission:await this.port.operation(result.intentId,result.operationId,signal)}))
  }
  retry=async()=>{if(this.retryAction&&!this.value.pending)await this.retryAction()}
}
