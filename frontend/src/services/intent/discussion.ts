/** City demand discussion progress is independent of execution and service assurance. */
export type Feasibility = 'feasible' | 'infeasible' | 'unknown'
export const DOMAIN_ROLES = ['capacity_deployment','qos_policy','session_continuity'] as const
export type DomainRole = typeof DOMAIN_ROLES[number]
const MODEL_ROLES = [...DOMAIN_ROLES, 'service', 'ran', 'core'] as const
export type ExecutionState = 'not_started' | 'prepared' | 'authorized' | 'applying' | 'verifying' | 'succeeded' | 'partially_applied' | 'failed' | 'unknown'
export type ObservedFulfilment = 'not_measured' | 'met' | 'not_met' | 'unknown'
type RatesKbps = {ul:number;dl:number}
export interface DiscussionQosReadback {
  operationId:string; pduSessionId:number; readbackAt:number
  beforeAmbrKbps:RatesKbps; afterAmbrKbps:RatesKbps
  receiverComparison: {
    observationId:string; baselineClosedAt:number; observedAt:number; basis:'same_native_job'
    rates:Array<{metric:'ul_throughput'|'dl_throughput';beforeBps:number;afterBps:number}>
  } | null
}
/** A gNB a failed deploy_gnb left behind; the system refuses to remove it automatically. */
export interface OrphanedGnb { facilityId: string; workload: string; createdKinds: string[]; manualRemovalRequired: true }
export interface UeProgress {
  direction?: 'UL' | 'DL'
  ueRef: string | null; status: 'improved' | 'worse' | 'unchanged' | 'incomparable'
  targetBps: number | null; beforeBps: number | null; afterBps: number | null; deltaBps: number | null
  metBefore: boolean | null; metAfter: boolean | null
}
export interface GnbPlacement {
  facilityId: string; serviceState: 'deployed-serving' | 'deployed-not-serving' | 'not-deployed' | 'unknown'
  servingUeCount: number | null
}
export interface DiscussionView {
  schemaVersion: 'cityverse.discussion-view/v1'
  scenarioRunId: string | null; decisionRoundId: string | null; attempt: number | null
  authorityRevision: number | null
  discussionState: 'not_started' | 'running' | 'completed'
  decisionState: Feasibility | 'awaiting_observation'; phase: string
  structuralResourceFeasibility: Feasibility; predictedServiceFeasibility: Feasibility
  observedFulfilment: ObservedFulfilment; executionState: ExecutionState; executionAllowed: boolean
  operationApplied: boolean | null
  placementOutcome?: 'no-op'|'preflight-failed'
  managedPlan?: {proposalId:string;operationId:string}
  systemAuthorization?: {state:'not_evaluated'|'allowed'|'denied';proposalId:string|null;operationId:string|null;reasonCodes:string[]}
  operations: Array<{operationId:string;state:'pending'|'in-flight'|'succeeded'|'failed'|'unknown'|'not-executed';orphanedGnb?:OrphanedGnb}>
  perUeProgress?: UeProgress[]
  placements?: GnbPlacement[]
  attentionRequired: boolean; reasonCodes: string[]; pauseReason: string | null
  binding: Record<string, string | number | null>
  messages: Array<{messageId: string | null; senderRole: DomainRole; phase: string | null;
    roundId: string | null; assessment: Feasibility; reasonCodes: string[]; requestedEvidenceRefs: string[];
    observationId:string|null;contextDigest:string|null;inputDigest:string|null;modelResponseId:string|null;
    findings: Record<string, unknown>[]; objections: Record<string, unknown>[]; responses: Record<string, unknown>[]}>
  candidates: Array<{proposalId: string | null; actionCount: number; actionKinds: string[]}>
  guards: Array<{proposalId: string | null; feasibility: Feasibility;
    structuralResourceFeasibility: Feasibility; predictedServiceFeasibility: Feasibility; reasonCodes: string[]}>
  attempts: Array<{attempt: number | null; decisionState: Feasibility; reasonCodes: string[]}>
  roleDefinitions: {roleContractVersion?:string|null;toolContractVersion?:string|null;
    agents:Array<{name:string|null;key:DomainRole;allow_delegation:false;tools:string[]}>}
  toolTrace: Array<{role:DomainRole;phase:string|null;callId:string|null;tool:string|null;modelResponseId:string|null;
    observationId:string|null;inputDigest:string|null;contextDigest:string|null;status:'available'|'unknown';
    evidenceRefs:string[];reasonCodes:string[];sourcePaths:string[]}>
  usage: Record<string, number | boolean | string | null>
  modelProvenance?: Array<{responseId:string;role:typeof MODEL_ROLES[number];phase:string;requestedModel:string|null;reportedModel:string|null}>
  qosReadbacks?: DiscussionQosReadback[]
  nfImpact?: {
    deployment: string; reason: string; rollback: 'success' | 'failed' | null; rollbackRequired: boolean
    beforeCost: number | null; afterCost: number | null; beforeMetRatio: number | null; afterMetRatio: number | null
  }
}
const object = (value: unknown): value is Record<string, any> => value !== null && typeof value === 'object' && !Array.isArray(value)
const id = (value: unknown): value is string => typeof value === 'string' && /^[A-Za-z0-9_.:/-]{1,256}$/.test(value)
const nullableId = (value: unknown) => value === null || id(value)
const verdict = (value: unknown): value is Feasibility => ['feasible','infeasible','unknown'].includes(value as string)
const codes = (value: unknown): value is string[] => Array.isArray(value) && value.length <= 128 && value.every(id)
const rows = (value: unknown, max: number): value is Record<string, any>[] => Array.isArray(value) && value.length <= max && value.every(object)
function fail(): never {throw Error('discussion_response_invalid')}
const bounded = (value:unknown,maximum:number):value is number => typeof value==='number'&&Number.isFinite(value)&&value>=0&&value<=maximum

function parseQosReadbacks(value:unknown,operations:DiscussionView['operations']):DiscussionQosReadback[] {
  if (!rows(value,64)) fail()
  const succeeded = new Set(operations.filter(row=>row.state==='succeeded').map(row=>row.operationId))
  const ambr = (raw:unknown):RatesKbps => {
    if(!object(raw)||!['ul','dl'].every(key=>Number.isSafeInteger(raw[key])&&raw[key]>=1&&raw[key]<=500000))fail()
    return {ul:raw.ul,dl:raw.dl}
  }
  return value.map(row=>{
    if(!id(row.operationId)||!succeeded.delete(row.operationId)||!Number.isSafeInteger(row.pduSessionId)
      ||row.pduSessionId<1||row.pduSessionId>15||!bounded(row.readbackAt,1e12))fail()
    let comparison:DiscussionQosReadback['receiverComparison']=null
    const observed=row.receiverComparison
    if(observed!==null){
      if(!object(observed)||!id(observed.observationId)||!bounded(observed.observedAt,1e12)
        ||!bounded(observed.baselineClosedAt,row.readbackAt)
        ||observed.observedAt<row.readbackAt||observed.basis!=='same_native_job'||!rows(observed.rates,2)||!observed.rates.length)fail()
      const directions=new Set(['ul_throughput','dl_throughput'])
      const rates=observed.rates.map(rate=>{
        if(!directions.delete(rate.metric)||!bounded(rate.beforeBps,1e12)||!bounded(rate.afterBps,1e12))fail()
        return {metric:rate.metric,beforeBps:rate.beforeBps,afterBps:rate.afterBps}
      })
      comparison={basis:observed.basis,observationId:observed.observationId,baselineClosedAt:observed.baselineClosedAt,
        observedAt:observed.observedAt,rates}
    }
    return {operationId:row.operationId,pduSessionId:row.pduSessionId,readbackAt:row.readbackAt,
      beforeAmbrKbps:ambr(row.beforeAmbrKbps),afterAmbrKbps:ambr(row.afterAmbrKbps),receiverComparison:comparison}
  })
}

function parseExecution(value: Record<string, any>): Pick<DiscussionView,
  'executionAllowed'|'executionState'|'observedFulfilment'|'operationApplied'|'systemAuthorization'|'managedPlan'|'placementOutcome'|'operations'> {
  if(typeof value.executionAllowed!=='boolean'
    ||!['not_started','prepared','authorized','applying','verifying','succeeded','partially_applied','failed','unknown'].includes(value.executionState)
    ||!['not_measured','met','not_met','unknown'].includes(value.observedFulfilment))fail()
  const authorization=value.systemAuthorization??{state:'not_evaluated',proposalId:null,operationId:null,reasonCodes:[]}
  const outcome=value.placementOutcome
  if(outcome!==undefined&&(!['no-op','preflight-failed'].includes(outcome)
    ||value.executionAllowed||value.managedPlan!==undefined||authorization.state!=='not_evaluated'))fail()
  const plan=value.managedPlan
  if(plan!==undefined&&(!object(plan)||!id(plan.proposalId)||!id(plan.operationId)
    ||!value.executionAllowed||authorization.state!=='not_evaluated'))fail()
  const operations=value.operations??[]
  const applied=value.operationApplied??null
  if(!object(authorization)||!['not_evaluated','allowed','denied'].includes(authorization.state)
    ||!nullableId(authorization.proposalId)||!nullableId(authorization.operationId)||!codes(authorization.reasonCodes)
    ||!(applied===null||typeof applied==='boolean')||!rows(operations,64))fail()
  const parsed=operations.map(row=>{
    if(!id(row.operationId)||!['pending','in-flight','succeeded','failed','unknown','not-executed'].includes(row.state))fail()
    const orphan=row.orphanedGnb
    if(orphan!==undefined&&(!object(orphan)||!id(orphan.facilityId)||!id(orphan.workload)||!codes(orphan.createdKinds)
      ||orphan.manualRemovalRequired!==true))fail()
    return {operationId:row.operationId,state:row.state as DiscussionView['operations'][number]['state'],
      ...(orphan?{orphanedGnb:{facilityId:orphan.facilityId,workload:orphan.workload,createdKinds:[...orphan.createdKinds],manualRemovalRequired:true as const}}:{})}
  })
  if(new Set(parsed.map(row=>row.operationId)).size!==parsed.length)fail()
  if(value.executionAllowed){
    if((!plan&&(authorization.state!=='allowed'||!id(authorization.proposalId)||!id(authorization.operationId)))
      ||(value.executionState==='prepared'&&!plan)||(value.executionState==='authorized'&&plan)
      ||!parsed.length||value.executionState==='not_started'||value.discussionState!=='completed')fail()
    const states=parsed.map(row=>row.state)
    if(['authorized','prepared'].includes(value.executionState)&&states.some(state=>state!=='pending'))fail()
    if(['verifying','succeeded'].includes(value.executionState)&&states.some(state=>state!=='succeeded'))fail()
    if(value.executionState==='failed'&&!states.includes('failed')&&applied!==false)fail()
    if(value.executionState==='partially_applied'&&(!states.includes('succeeded')||states.every(state=>state==='succeeded')||states.some(state=>!['succeeded','failed','not-executed'].includes(state))))fail()
    if(value.executionState==='succeeded'&&applied!==true)fail()
  }else if(authorization.state==='allowed'||value.executionState!=='not_started'||parsed.length||applied!==null)fail()
  if(value.observedFulfilment!=='not_measured'&&!['succeeded','partially_applied','failed','unknown'].includes(value.executionState))fail()
  if(value.observedFulfilment==='met'&&(!['succeeded','partially_applied'].includes(value.executionState)||applied!==true))fail()
  return {...(outcome?{placementOutcome:outcome}:{}),...(plan?{managedPlan:{proposalId:plan.proposalId,operationId:plan.operationId}}:{}),
    executionAllowed:value.executionAllowed,executionState:value.executionState,
    observedFulfilment:value.observedFulfilment,operationApplied:applied,
    ...(value.systemAuthorization ? {systemAuthorization:{state:authorization.state,proposalId:authorization.proposalId,
      operationId:authorization.operationId,reasonCodes:[...authorization.reasonCodes]}} : {}),operations:parsed}
}

const nullableRate = (value: unknown) => value === null || bounded(value, 1e13)
const nullableFlag = (value: unknown) => value === null || typeof value === 'boolean'
function parseUeProgress(value: unknown): UeProgress[] {
  if (!rows(value,512)) fail()
  return value.map(row => {
    if (!(row.ueRef === null || id(row.ueRef)) || !['improved','worse','unchanged','incomparable'].includes(row.status)
      || !nullableRate(row.targetBps) || !nullableRate(row.beforeBps) || !nullableRate(row.afterBps)
      || !(row.deltaBps === null || (typeof row.deltaBps === 'number' && Number.isFinite(row.deltaBps)))
      || !nullableFlag(row.metBefore) || !nullableFlag(row.metAfter)) fail()
    if(row.direction!==undefined && row.direction!=='UL' && row.direction!=='DL')fail()
    return {ueRef:row.ueRef,direction:row.direction,status:row.status as UeProgress['status'],targetBps:row.targetBps,beforeBps:row.beforeBps,
      afterBps:row.afterBps,deltaBps:row.deltaBps,metBefore:row.metBefore,metAfter:row.metAfter}
  })
}
function parsePlacements(value: unknown): GnbPlacement[] {
  if (!rows(value,64)) fail()
  return value.map(row => {
    if (!id(row.facilityId) || !['deployed-serving','deployed-not-serving','not-deployed','unknown'].includes(row.serviceState)
      || !(row.servingUeCount === null || (Number.isSafeInteger(row.servingUeCount) && row.servingUeCount >= 0))) fail()
    return {facilityId:row.facilityId,serviceState:row.serviceState as GnbPlacement['serviceState'],servingUeCount:row.servingUeCount}
  })
}

export function parseDiscussion(value: unknown): DiscussionView {
  if (!object(value) || value.schemaVersion !== 'cityverse.discussion-view/v1'
      || !nullableId(value.scenarioRunId) || !nullableId(value.decisionRoundId)
      || !(value.attempt === null || Number.isSafeInteger(value.attempt) && value.attempt > 0)
      || !(value.authorityRevision === null || Number.isSafeInteger(value.authorityRevision) && value.authorityRevision >= 0)
      || !['not_started','running','completed'].includes(value.discussionState)
      || !(verdict(value.decisionState) || value.decisionState === 'awaiting_observation') || !id(value.phase)
      || !verdict(value.structuralResourceFeasibility) || !verdict(value.predictedServiceFeasibility)
      || typeof value.attentionRequired !== 'boolean' || !codes(value.reasonCodes) || !nullableId(value.pauseReason)
      || !object(value.binding) || !rows(value.messages,36) || !rows(value.candidates,64) || !rows(value.guards,64)
      || !rows(value.attempts,64) || !object(value.usage) || !object(value.roleDefinitions)
      || !rows(value.roleDefinitions.agents,3) || !rows(value.toolTrace,256)) fail()
  const execution=parseExecution(value)
  const effect=value.nfImpact
  if(effect!==undefined && (!object(effect) || !id(effect.deployment) || !id(effect.reason)
    || ![null,'success','failed'].includes(effect.rollback) || typeof effect.rollbackRequired!=='boolean'
    || ![effect.beforeCost,effect.afterCost].every(n=>n===null||bounded(n,Number.MAX_SAFE_INTEGER))
    || ![effect.beforeMetRatio,effect.afterMetRatio].every(n=>n===null||bounded(n,1)))) fail()
  const messages = value.messages.map((row: Record<string, any>) => {
    if (!['capacity_deployment','qos_policy','session_continuity'].includes(row.senderRole)
        || !nullableId(row.messageId) || !nullableId(row.phase) || !nullableId(row.roundId)
        || !verdict(row.assessment) || !codes(row.reasonCodes) || !codes(row.requestedEvidenceRefs)
        || !rows(row.findings,64) || !rows(row.objections,64) || !rows(row.responses,64)) fail()
    const select = (values: Record<string, any>[], fields: string[]) => values.map(item => {
      if (!codes(item.evidenceRefs) || fields.some(key => !nullableId(item[key]))) fail()
      return Object.fromEntries([...fields.map(key => [key,item[key]]),['evidenceRefs',[...item.evidenceRefs]]])
    })
    return {messageId:row.messageId,senderRole:row.senderRole as DomainRole,phase:row.phase,roundId:row.roundId,
      ...Object.fromEntries(['observationId','contextDigest','inputDigest','modelResponseId'].map(key=>{
        if(row[key]!==undefined&&!nullableId(row[key]))fail()
        return [key,row[key]??null]
      })) as Pick<DiscussionView['messages'][number],'observationId'|'contextDigest'|'inputDigest'|'modelResponseId'>,
      assessment:row.assessment as Feasibility,reasonCodes:[...row.reasonCodes],requestedEvidenceRefs:[...row.requestedEvidenceRefs],
      findings:select(row.findings,['findingId','domain','kind','reasonCode','proposalRef']),
      objections:select(row.objections,['objectionId','findingId','proposalRef','reasonCode']),
      responses:select(row.responses,['objectionId','resolution'])}
  })
  const candidates = value.candidates.map((row: Record<string, any>) => {
    if (!nullableId(row.proposalId) || !Number.isSafeInteger(row.actionCount) || row.actionCount < 0 || row.actionCount > 64 || !codes(row.actionKinds)) fail()
    return {proposalId:row.proposalId,actionCount:row.actionCount,actionKinds:[...row.actionKinds]}
  })
  const guards = value.guards.map((row: Record<string, any>) => {
    if (!nullableId(row.proposalId) || !verdict(row.feasibility) || !verdict(row.structuralResourceFeasibility)
      || !verdict(row.predictedServiceFeasibility) || !codes(row.reasonCodes)) fail()
    return {proposalId:row.proposalId,feasibility:row.feasibility as Feasibility,
      structuralResourceFeasibility:row.structuralResourceFeasibility as Feasibility,
      predictedServiceFeasibility:row.predictedServiceFeasibility as Feasibility,reasonCodes:[...row.reasonCodes]}
  })
  const attempts = value.attempts.map((row: Record<string, any>) => {
    if (!(row.attempt === null || Number.isSafeInteger(row.attempt) && row.attempt > 0) || !verdict(row.decisionState) || !codes(row.reasonCodes)) fail()
    return {attempt:row.attempt,decisionState:row.decisionState as Feasibility,reasonCodes:[...row.reasonCodes]}
  })
  const binding: DiscussionView['binding'] = {}
  for (const key of ['roundId','intentId','observationId','contextDigest','profileVersion','intentRevision']) {
    if (value.binding[key] === undefined) continue
    const item=value.binding[key]
    if (!(nullableId(item) || key === 'intentRevision' && Number.isSafeInteger(item) && item > 0)) fail()
    binding[key]=item
  }
  const agents = value.roleDefinitions.agents.map((row:Record<string,any>) => {
    if(!nullableId(row.name)||!['capacity_deployment','qos_policy','session_continuity'].includes(row.key)
      ||row.allow_delegation!==false||!codes(row.tools))fail()
    return {name:row.name,key:row.key as DomainRole,allow_delegation:false as const,tools:[...row.tools]}
  })
  const roleDefinitions:DiscussionView['roleDefinitions']={agents}
  for(const key of ['roleContractVersion','toolContractVersion'] as const){
    if(value.roleDefinitions[key]===undefined)continue
    if(!nullableId(value.roleDefinitions[key]))fail()
    roleDefinitions[key]=value.roleDefinitions[key]
  }
  const toolTrace=value.toolTrace.map((row:Record<string,any>)=>{
    if(!['capacity_deployment','qos_policy','session_continuity'].includes(row.role)
      ||!['available','unknown'].includes(row.status)||!codes(row.evidenceRefs)||!codes(row.reasonCodes)
      ||!Array.isArray(row.sourcePaths)||row.sourcePaths.length>32
      ||row.sourcePaths.some((path:unknown)=>typeof path!=='string'||!/^\$\.[A-Za-z0-9_.]{1,160}$/.test(path))
      ||['phase','callId','tool','modelResponseId','observationId','inputDigest','contextDigest'].some(key=>!nullableId(row[key])))fail()
    return {role:row.role as DomainRole,phase:row.phase,callId:row.callId,tool:row.tool,modelResponseId:row.modelResponseId,
      observationId:row.observationId,inputDigest:row.inputDigest,contextDigest:row.contextDigest,status:row.status as 'available'|'unknown',
      evidenceRefs:[...row.evidenceRefs],reasonCodes:[...row.reasonCodes],sourcePaths:[...row.sourcePaths]}
  })
  const usage:DiscussionView['usage'] = {}
  for (const key of ['calls','modelCalls','toolReads','totalTokens','inputTokens','outputTokens','elapsedSeconds','messages','candidates']) {
    if (value.usage[key] === undefined) continue
    if (['inputTokens','outputTokens','totalTokens'].includes(key) && value.usage[key]===null){usage[key]=null;continue}
    if (typeof value.usage[key] !== 'number' || !Number.isFinite(value.usage[key]) || value.usage[key] < 0) fail()
    usage[key]=value.usage[key]
  }
  if(value.usage.usageKnown!==undefined){if(typeof value.usage.usageKnown!=='boolean')fail();usage.usageKnown=value.usage.usageKnown}
  if(value.usage.inputDigest!==undefined){if(!nullableId(value.usage.inputDigest))fail();usage.inputDigest=value.usage.inputDigest}
  let modelProvenance:DiscussionView['modelProvenance']
  if(value.modelProvenance!==undefined){
    if(!rows(value.modelProvenance,64))fail()
    modelProvenance=value.modelProvenance.map(row=>{
      if(!MODEL_ROLES.includes(row.role)||!id(row.responseId)||!id(row.phase)
        ||!nullableId(row.requestedModel)||!nullableId(row.reportedModel))fail()
      return {role:row.role,responseId:row.responseId,phase:row.phase,requestedModel:row.requestedModel,reportedModel:row.reportedModel}
    })
  }
  return {schemaVersion:value.schemaVersion,scenarioRunId:value.scenarioRunId,decisionRoundId:value.decisionRoundId,
    attempt:value.attempt,authorityRevision:value.authorityRevision,discussionState:value.discussionState,decisionState:value.decisionState,phase:value.phase,
    structuralResourceFeasibility:value.structuralResourceFeasibility,predictedServiceFeasibility:value.predictedServiceFeasibility,
    ...execution,attentionRequired:value.attentionRequired,
    ...(effect?{nfImpact:effect}:{}),
    reasonCodes:[...value.reasonCodes],pauseReason:value.pauseReason,binding,messages,candidates,guards,attempts,roleDefinitions,toolTrace,usage,
    ...(value.perUeProgress===undefined?{}:{perUeProgress:parseUeProgress(value.perUeProgress)}),
    ...(value.placements===undefined?{}:{placements:parsePlacements(value.placements)}),
    ...(modelProvenance?{modelProvenance}:{}),...(value.qosReadbacks===undefined?{}:{qosReadbacks:parseQosReadbacks(value.qosReadbacks,execution.operations)})}
}
