import type {CityDemandRequest} from '../../services/intent/cityDemand'
import {resolveDemandLimit} from '../../domain/scenarioLimits'
import {stopCityScenario,cancelScenarioSubmission,parseScenarioSubmission,retryCityDiscussion,reconcileReceiver} from '../../onprem/services/scenarioFlow'
import {mayCancelQueuedSubmission,cancelledSubmissionMatches} from '../../onprem/services/scenarioStop'
import {readDemandCatalog,createDemandDraft,readDemandDraft,saveDemandDraft,freezeDemandDraft,startDemandDraft,readDemandReadiness,submitStructuredCityDemand,readCityAdmission,
  requestDemands,validateDemandPositions,validateServiceDemands,validateManagementGoals,requestManagementGoals,WorkspaceError,type DemandCatalog,type DemandDraft,type ServiceDemand,type CityAdmission} from '../../services/intent/cityDemandWorkspace'
import {withoutLegacyRate,type ManagementGoalsValue} from './managementGoals'

export interface WorkspaceState {
  catalog: DemandCatalog|null; catalogLoadFailed: boolean; draft: DemandDraft|null; demands:ServiceDemand[]; negotiableIds?:string[]
  managementGoals?:ManagementGoalsValue
  stopFailed?:boolean; launchStage?: 'freeze'|'submit'|'start'; pending: boolean; uncertain: boolean; error:string; admission:CityAdmission|null
  operationRef:{intentId:string;operationId:string}|null
  nativeDraft:DemandDraft|null; nativeReadiness:Awaited<ReturnType<typeof readDemandReadiness>>|null; nativeObservedAt:number
  nativeStopRequested:boolean; nativeReadinessPending:boolean
  discussionBlocker:string|null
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
  stop:typeof stopCityScenario; cancel:typeof cancelScenarioSubmission; runDiscussion:typeof retryCityDiscussion; reconcileReceiver?:typeof reconcileReceiver
}
const production:WorkspacePort={catalog:readDemandCatalog,create:createDemandDraft,read:readDemandDraft,save:saveDemandDraft,freeze:freezeDemandDraft,start:startDemandDraft,readiness:readDemandReadiness,stop:stopCityScenario,cancel:cancelScenarioSubmission,submit:submitStructuredCityDemand,operation:readCityAdmission,runDiscussion:retryCityDiscussion,reconcileReceiver}
const initial=():WorkspaceState=>({catalog:null,catalogLoadFailed:false,draft:null,demands:[],pending:false,uncertain:false,error:'',admission:null,operationRef:null,nativeDraft:null,nativeReadiness:null,nativeObservedAt:0,nativeStopRequested:false,nativeReadinessPending:false,discussionBlocker:null})
function isMissingDraft(error:unknown) {
  return error instanceof WorkspaceError && (error.code==='draft.not_found'||error.code==='draft.revision_not_found')
}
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
  constructor(readonly cityRef:CityDemandRequest['cityDefinitionRef'],private port:WorkspacePort=production,
    private spatialCatalog:()=>Pick<DemandCatalog,'bounds'>=()=>({})){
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
    if(!runId){try{runId=history.state?.[this.storageKey]??null}catch{/* History may be unavailable. */}}
    if(typeof runId!=='string'||!runId){
      if(!this.value.catalog)await this.refresh()
      return
    }
    if(this.value.nativeDraft?.scenarioRunId===runId)return
    const saved=runId
    await this.action(async signal=>{
      const catalog=await this.loadCatalog(signal)
      let draft:DemandDraft
      try{draft=await this.port.read(catalog,saved,signal)}
      catch(error){
        signal.throwIfAborted()
        if(isMissingDraft(error))return this.forgetDraft(saved,catalog)
        if(error instanceof WorkspaceError&&[403,404,410].includes(error.status))this.rememberRun(null)
        throw error
      }
      this.startupCatalog=catalog
      this.rememberRun(saved)
      return {catalog,draft,nativeDraft:draft,discussionBlocker:null,managementGoals:draft.managementGoals,demands:this.localDemands(draft,catalog,this.value.draft?.scenarioRunId===saved?this.value.demands:[])}
    })
  }
  getSnapshot=()=>this.value
  subscribe=(listener:()=>void)=>{this.listeners.add(listener);return()=>{this.listeners.delete(listener)}}
  private publish(patch:Partial<WorkspaceState>){this.value={...this.value,...patch};for(const listener of this.listeners)listener()}
  dispose(){this.epoch++;this.abort?.abort();this.abort=null;this.stopReadiness();this.value={...this.value,pending:false,nativeReadinessPending:false};this.listeners.clear()}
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
      Object.assign(patch,{draft:null,demands:[],managementGoals:undefined,admission:null,operationRef:null})
    }
    if(this.value.nativeDraft?.scenarioRunId===runId){
      this.stopReadiness()
      this.startupCatalog=null
      Object.assign(patch,{nativeDraft:null,nativeReadiness:null,nativeObservedAt:0,
        nativeReadinessPending:false,nativeStopRequested:false,discussionBlocker:null})
    }
    try{if(history.state?.[this.storageKey]===runId)this.rememberRun(null)}catch{/* No browser history. */}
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
        ...(mutation?{uncertain:!definitive}:{}),...(!preserveCatalogOnConflict&&definitive&&error instanceof WorkspaceError&&error.status===409
          // Local UI policy: the user fixes these by editing the draft, so keep the editor on screen.
          &&!['negotiation.pending','capacity_exceeded','empty_demands','no_coverage','scenario.demand_exceeds_application_slots',
            'throughput_exceeds_offered','rtt_exceeded','rate_exceeded','loss_exceeded','intent.admission_mismatch',
            'intent.admission_required','intent.already_admitted','intent.run_owned'].includes(error.code)?{catalog:null}:{})})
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
      }
      return {catalog,...(draft?{draft,managementGoals:draft.managementGoals,demands:this.localDemands(draft,catalog,this.value.demands)}:{})}
    })
  }
  private localDemands(draft:DemandDraft, catalog:DemandCatalog, previous:ServiceDemand[]) {
    const local=new Map(previous.map(row=>[row.ueId,row.position]))
    return draft.serviceDemands.map(row=>{
      const position=catalog.positionedDemands ? row.position : local.get(row.ueId)??row.position
      return structuredClone(position ? {...row,position} : row)
    })
  }
  hasUnsavedChanges=()=>{
    const {draft,catalog,demands,managementGoals}=this.value
    if(!draft || !catalog)return true
    const goals=(value?:ManagementGoalsValue)=>{
      if(!value)return ''
      const wire=requestManagementGoals(value)
      wire.targets.sort((a,b)=>JSON.stringify([a.demandId,a.metric]).localeCompare(JSON.stringify([b.demandId,b.metric])))
      return JSON.stringify(wire)
    }
    return JSON.stringify(requestDemands(demands,catalog))!==JSON.stringify(requestDemands(draft.serviceDemands,catalog))
      || goals(managementGoals)!==goals(draft.managementGoals)
  }
  private live=()=>['queued','dispatching','active'].includes(this.value.nativeDraft?.nativeExecution.submission?.status??'')
  editable=()=>Boolean(!this.live() && this.value.catalog?.actionAvailability.create && !this.value.pending && !this.value.uncertain
    && (!this.value.draft || (this.value.draft.status==='draft'&&this.value.draft.editable)))
  /** One demand takes one receiver slot; the backend catalog states how many exist. */
  demandLimit=()=>resolveDemandLimit(this.value.catalog?.limits)
  overDemandLimit=()=>{const {max}=this.demandLimit();return max!==null&&this.value.demands.length>max}
  replaceDemands=(demands:ServiceDemand[], addedNegotiable:string[]=[])=>{
    if(!this.editable()){this.publish({error:'scenario_demands_not_editable'});return}
    if(demands.length>1024){this.publish({error:'service_demands_limit'});return}
    // Removing demands stays possible while a restored draft is over the limit.
    if(demands.length>this.value.demands.length&&(this.demandLimit().max??Infinity)<demands.length){this.publish({error:'service_demands_over_limit'});return}
    try {
      validateDemandPositions(demands,this.value.catalog?.bounds)
    } catch (error) {this.publish({error:error instanceof Error ? error.message : 'draft.position_invalid'});return}
    const negotiableIds=[...(this.value.negotiableIds??[]),...addedNegotiable].filter(id=>demands.some(row=>row.demandId===id))
    const managementGoals=this.carriedGoals(demands)
    this.publish({demands:structuredClone(demands),negotiableIds,...(managementGoals?{managementGoals}:{}),error:''})
  }
  private carriedGoals(demands:ServiceDemand[]):ManagementGoalsValue|undefined {
    const {managementGoals:goals,catalog,demands:previous}=this.value
    if(!goals||!catalog)return goals
    if(JSON.stringify(requestDemands(demands,catalog))===JSON.stringify(requestDemands(previous,catalog)))return goals
    const identity=(rows:ServiceDemand[],id:string)=>{
      const row=rows.find(item=>item.demandId===id)
      return row&&JSON.stringify([row.ueId,row.serviceId,row.traffic.profileId])
    }
    return {...goals,allowScaling:false,allowReconnect:false,sessionAmbrKbps:undefined,qosPolicy:undefined,initialUpfSelection:undefined,allowStartupUpf:undefined,
      targets:goals.targets.filter(target=>identity(demands,target.demandId)===identity(previous,target.demandId))}
  }
  setManagementGoals=(value:ManagementGoalsValue)=>{
    if(!this.editable()){this.publish({error:'scenario_demands_not_editable'});return}
    try{validateManagementGoals(value,this.value.demands)}
    catch{this.publish({error:'management_goals_invalid'});return}
    this.publish({managementGoals:requestManagementGoals(withoutLegacyRate(value)),error:''})
  }
  startNextExperiment=(goals?:ManagementGoalsValue):boolean=>{
    const previous=this.value.nativeDraft
    if(previous?.nativeExecution.submission?.status!=='completed')return false
    return this.copyExperiment(previous,goals)
  }
  copyUnstarted=()=>{
    const current=this.value.draft
    if(current?.status==='frozen'&&!this.currentExecution()?.submission)this.copyExperiment(current)
  }
  private copyExperiment(previous:DemandDraft,goals?:ManagementGoalsValue){
    const {catalog,draft,demands:local,pending,uncertain}=this.value
    if(this.live()||pending||uncertain||!catalog?.actionAvailability.create)return false
    const demands=this.localDemands(previous,catalog,draft?.scenarioRunId===previous.scenarioRunId?local:[])
    const source=goals??previous.managementGoals
    // 本機策略：授權、速率上限實驗與 PCF 政策不隨需求沿用，下一輪須重新勾選。
    const managementGoals=source&&{...source,allowScaling:false,allowReconnect:false,sessionAmbrKbps:undefined,qosPolicy:undefined,initialUpfSelection:undefined,allowStartupUpf:undefined}
    try{
      validateServiceDemands(demands,catalog)
      if(managementGoals)validateManagementGoals(managementGoals,demands)
    }catch(error){this.publish({error:error instanceof Error?error.message:'invalid_service_demands'});return false}
    this.rememberRun(null)
    this.retryAction=null
    this.publish({draft:null,demands,managementGoals:managementGoals&&requestManagementGoals(managementGoals),
      admission:null,operationRef:null,launchStage:undefined,error:''})
    return true
  }
  newScenario=()=>{
    if(this.live()||this.value.pending||this.value.uncertain)return
    this.rememberRun(null)
    this.retryAction=null;this.publish({draft:null,demands:[],managementGoals:undefined,negotiableIds:[],admission:null,operationRef:null,launchStage:undefined,error:''})
  }
  save=async()=>{
    const {catalog,draft,demands}=this.value
    const managementGoals=this.value.managementGoals&&withoutLegacyRate(this.value.managementGoals)
    if(!catalog||!this.editable()){this.publish({error:'scenario_demands_not_editable'});return}
    if(this.overDemandLimit()){this.publish({error:'service_demands_over_limit'});return}
    try{
      validateServiceDemands(demands,catalog)
      if(managementGoals)validateManagementGoals(managementGoals,demands)
    }catch(error){this.publish({error:error instanceof Error?error.message:'invalid_service_demands'});return}
    const frozen=structuredClone(demands),requestId=crypto.randomUUID()
    const payload=requestDemands(frozen,catalog)
    const extra:[ManagementGoalsValue?]=managementGoals?[requestManagementGoals(managementGoals)]:[]
    const commit=async()=>this.action(async signal=>{
      const result=draft?await this.port.save(catalog,draft,payload,signal,...extra)
        :await this.port.create(catalog,payload,requestId,signal,...extra)
      return {draft:result,managementGoals:result.managementGoals,demands:this.localDemands(result,catalog,demands)}
    },{mutation:true,retry:commit})
    await commit()
  }
  freeze=async()=>{
    const {catalog,draft,demands}=this.value
    if(!catalog||!draft||!this.editable()||this.hasUnsavedChanges()){
      this.publish({error:'save_demands_before_freeze'});return
    }
    if(this.overDemandLimit()){this.publish({error:'service_demands_over_limit'});return}
    // A navigation can interrupt the response after the server has frozen this draft.
    this.rememberRun(draft.scenarioRunId)
    const reconcile=async()=>this.action(async signal=>{
      const result=await this.port.read(catalog,draft.scenarioRunId,signal)
      return {draft:result,managementGoals:result.managementGoals,demands:this.localDemands(result,catalog,demands)}
    })
    await this.action(async signal=>{
      const result=await this.port.freeze(catalog,draft,signal)
      if(result.status!=='frozen'||result.editable)throw Error('freeze_not_confirmed')
      return {draft:result,managementGoals:result.managementGoals,demands:this.localDemands(result,catalog,demands)}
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
    const {draft,nativeDraft}=this.value
    return nativeDraft&&nativeDraft.scenarioRunId===draft?.scenarioRunId&&nativeDraft.revision===draft.revision
      ?nativeDraft.nativeExecution:draft?.nativeExecution
  }
  private managed=()=>Boolean(this.value.nativeDraft?.managementGoals)
  hasRetainedReceiver=()=>{
    if(this.managed())return false
    const draft=this.value.nativeDraft, sub=draft?.nativeExecution.submission, rows=draft?.nativeExecution.demands
    return Boolean(this.port.reconcileReceiver && sub?.status==='active' && sub.roundId===draft?.scenarioRunId
      && rows?.length && rows.every(row=>(row.reason==='application-or-workload-readback-required'||row.state==='traffic-active')
        && row.pduSessionId && row.trafficRunIds?.length && !row.receiverMeasurement))
  }
  hasRetainedWorkload=()=>{
    if(this.managed())return false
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
    },{mutation:true,retry:this.readNativeProgress,runId:draft.scenarioRunId})
    if(!this.value.error)await this.readNativeProgress()
  }
  canRetryStart=()=>Boolean(this.value.catalog&&this.value.draft?.status==='frozen'&&!this.value.pending&&!this.value.uncertain
    && this.currentExecution()?.submission?.status==='cancelled')
  hasPendingApplication=()=>{
    if(this.managed())return false
    const draft=this.value.nativeDraft, sub=draft?.nativeExecution.submission
    return Boolean(draft?.status==='frozen' && sub?.status==='active' && sub.roundId===draft.scenarioRunId
      && (draft.nativeExecution.preRouteRecoveryAvailable||draft.nativeExecution.demands?.some(row=>row.state==='unknown'
        && row.reason==='prepare-requires-readback'&& row.pduSessionId && row.applicationReady!==true && !row.trafficRunIds?.length)))
  }
  private managedIntentId(draft:DemandDraft){
    return draft.managementGoals?this.value.operationRef?.intentId??draft.managementReport?.intentId:undefined
  }
  resumePendingStartup=async(retryProbe?:string)=>{
    const draft=this.value.nativeDraft, catalog=this.startupCatalog, sub=draft?.nativeExecution.submission
    if(!draft||!catalog||this.managed()||sub?.status!=='active'||sub.roundId!==draft.scenarioRunId||this.value.pending||this.value.uncertain||this.value.nativeStopRequested)return
    const allowed=retryProbe===undefined?this.hasPendingApplication():draft.nativeExecution.demands?.some(row=>
      row.probeRetryAvailable===true && row.retryableProbeCommandId===retryProbe)
    if(!allowed)return
    await this.action(async signal=>{
      const result=await this.port.start(catalog,draft,signal,undefined,retryProbe,this.managedIntentId(draft))
      const current=result.nativeExecution.submission
      if(!current || current.queueId!==sub.queueId || current.requestId!==sub.requestId || current.roundId!==sub.roundId)
        throw Error('startup_recovery_identity_changed')
      return {nativeDraft:result,...(this.value.draft?.scenarioRunId===result.scenarioRunId?{draft:result}:{})}
    },{mutation:true,retry:this.readNativeProgress,runId:draft.scenarioRunId})
  }
  private launching = false
  launch=async():Promise<boolean>=>{
    if(this.launching||this.value.pending||!this.value.draft)return false
    this.launching=true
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
        if(this.value.error||this.getSnapshot().draft?.status!=='frozen'){
          if(!this.value.uncertain)this.publish({launchStage:undefined})
          return false
        }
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
        if(['intent.admission_mismatch','intent.admission_required'].includes(this.value.error)){
          this.publish({admission:null,operationRef:null,launchStage:undefined})
          return false
        }
      }
      const completed = !this.value.error && !this.value.uncertain &&
        ['queued','active','dispatching','completed'].includes(this.currentExecution()?.submission?.status??'')
      if(completed)this.publish({launchStage:undefined})
      else if(!this.value.error)this.publish({error:'startup_not_confirmed'})
      return completed
    } finally { this.launching=false }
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
    this.publish({stopFailed:false,nativeDraft:draft,nativeReadiness:null,nativeObservedAt:0,nativeStopRequested:false,nativeReadinessPending:false,discussionBlocker:null})
    await this.action(async signal=>{
      const result=await this.port.start(catalog,draft,signal,previousQueue,undefined,this.managedIntentId(draft))
      return {draft:result,nativeDraft:result}
    },{mutation:true,retry:this.readNativeProgress})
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
      return {nativeDraft,...(submission?{launchStage:undefined}:{}),...(sameActiveAttempt?{}:{nativeReadiness:null,nativeObservedAt:0,nativeReadinessPending:false}),
        ...(['cancelled','completed'].includes(submission?.status??'')?{nativeStopRequested:false,stopFailed:false}:{}),
        ...(this.value.draft?.scenarioRunId===nativeDraft.scenarioRunId?{draft:nativeDraft}:{})}
    },{runId:previous.scenarioRunId})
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
    if(!nativeDraft||this.managed())return false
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
      },{mutation:true,retry:send,preserveCatalogOnConflict:true,runId})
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
    this.publish({stopFailed:false,nativeStopRequested:true,nativeReadiness:null,nativeObservedAt:0,nativeReadinessPending:false})
    const draft=this.value.nativeDraft!,catalog=this.startupCatalog
    await this.action(async signal=>{
      // The shown status can lag the server: re-read the same submission before choosing withdraw or end.
      const reread=async()=>{
        if(!catalog)return
        try{
          const {nativeExecution}=await this.port.read(catalog,draft.scenarioRunId,signal)
          const fresh=nativeExecution.submission
          if(fresh&&fresh.queueId===submission.queueId&&fresh.requestId===submission.requestId
            &&(submission.roundId===null||fresh.roundId===submission.roundId))
            return {fresh,key:nativeExecution.resumeEndCommandKey??commandKey}
        }catch{signal.throwIfAborted()}
      }
      // True when the matched round was ended or is already terminal.
      const settle=async(current:Awaited<ReturnType<typeof reread>>)=>{
        const status=current?.fresh.status
        if(status==='completed'||status==='cancelled')return true
        if(status!=='active'||!current!.fresh.roundId)return false
        await this.port.stop(current!.fresh.roundId,current!.key)
        return true
      }
      // A reserved round ID is not an active round: withdrawal owns queued work.
      if(!mayCancelQueuedSubmission(submission))await this.port.stop(submission.roundId!,commandKey)
      else if(!await settle(await reread())){
        try{
          const receipt=parseScenarioSubmission(await this.port.cancel(submission.queueId))
          if(!cancelledSubmissionMatches(submission,receipt))throw Error('submission_cancellation_unconfirmed')
        }catch(error){
          // The round started between the read and the withdrawal: one re-read, no further retries.
          if(!(error instanceof WorkspaceError&&error.code==='SUBMISSION_ALREADY_STARTED')||!await settle(await reread()))throw error
        }
      }
      return {nativeStopRequested:true}
    },{mutation:true,retry:this.readNativeProgress,runId:draft.scenarioRunId})
    // A definitive rejection has no effect to reconcile; an unknown outcome must never be re-dispatched.
    if(this.value.error&&!this.value.uncertain)this.publish({nativeStopRequested:false,stopFailed:true})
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
