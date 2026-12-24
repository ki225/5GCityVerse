import { api, withQuery } from '../apiPaths'
/** Local workspace transport. Operation identity is assigned by the server. */
import {pointWithinBounds, type MetreBounds} from '../../onprem/services/city/cityCatalog'
import { apiBaseUrl } from '../runtimeConfig'
import { validateCityDemandRequest, type CityDemandRequest } from './cityDemand'
import {parseScenarioSubmission,parseScenarioReadiness,type ScenarioSubmission} from '../../onprem/services/scenarioFlow'
import {parseDiscussion,type DiscussionView,type Feasibility} from './discussion'
import {latestStateRevision} from '../systemState'
import type {DemandLimits} from '../../domain/scenarioLimits'

/** Display names of recorded rounds. New rounds always use negotiate. */
export const policies = {negotiate:'多代理協商', hybrid:'混合控制', ai:'單一模型', greedy:'貪婪評分', proactive:'預測分流', rule:'規則決策', hold:'只觀測'}
export type DecisionPolicy = keyof typeof policies
export const policyName=(policy:DecisionPolicy)=>(policies[policy]??policy)+(policy==='negotiate'?'':'（舊策略，唯讀）')
export type QualityLevel = '基本' | '高品質'
export type DemandPriority = 'high' | 'normal' | 'low'
export const DEMAND_PRIORITIES: DemandPriority[] = ['high','normal','low']
export type ContinuityRequirement = '嚴格連線保持' | '僅觀測連線狀態'
export const useCases = {
  web: {name:'一般上網', bps:1_200_000, qualityLevel:'基本', priority:'normal'},
  video: {name:'影音串流', bps:8_000_000, qualityLevel:'高品質', priority:'normal'},
  emergency: {name:'緊急通訊', bps:4_000_000, qualityLevel:'高品質', priority:'high'},
} as const
export interface ServiceDemand {
  useCase?: keyof typeof useCases
  position?: {x:number; y:number}
  /** Operator-chosen serving gNB; absent means the access mode decides. Chosen only while editing a draft. */
  servingGnbId?: string
  /** Absent means normal; the wire form omits 'normal'. */
  priority?: DemandPriority
  demandId: string; ueId: string; serviceId: string
  traffic: { profileId: string; loadParameters: { targetSendRateBps?: number } }
  qualityLevel: QualityLevel; continuityRequirement: ContinuityRequirement
}
export interface TrafficChoice { supportsTargetSendRate: boolean; minBps?: number; maxBps?: number; defaultBps?: number; protocol: string; direction: string }
export interface IntentOrigin {text:string; fieldSources:Record<string,string>}
interface ExpectationTarget {
  targetId:string; metric:string; unit:string; comparator:'lte'|'gte'; threshold:number
  statistic:string; direction:string; measurementDefinitionRef:string; windowMs:number
}
export interface IntentOptions {
  context?:{ueIds?:string[]; area?:MetreBounds; admitFrom?:string; admitUntil?:string}
  preferences?:['targetSendRateBps']
}
interface IntentExpectation {
  expectationId:string; expectationObject:Pick<ServiceDemand,'demandId'|'ueId'|'serviceId'>
  expectationTargets:ExpectationTarget[]
}
interface IntentProposal {
  demands:ServiceDemand[]; expectations:IntentExpectation[]
  feasibility:{status:Feasibility;checkedAt:string;reasons:string[]}
}
export interface IntentPreview extends IntentProposal {
  requestId:string; origin:IntentOrigin; ready:boolean
  recommendation?:IntentProposal&{id:string}
  acceptRecommendation?:string
  clarifications:Array<{field:string;question:string}>
  options:IntentOptions
}
interface IntentCapabilities {
  maxTextLength:number; textExample:string|null
  suggestRate:boolean
  profiles:Array<{service:string; qualities:string[]; profile:string; range:{minBps:number;maxBps:number;stepBps:number}|null}>
}
export interface DemandCatalog {
  ihfCapabilities?:IntentCapabilities
  positionedDemands?: boolean
  accessMode?: 'fixed-logical-association' | 'nearest-deployed-gnb'
  fixedGnbId?: string
  /** Deployed gNBs an operator may pick for a UE, with the services each serves. */
  servingGnbs?: Array<{id: string; serviceIds: string[]}>
  bounds?: MetreBounds
  schemaVersion: 'cityverse.demand-catalog/v1'
  cityDefinitionRef: CityDemandRequest['cityDefinitionRef']
  catalogRef: {version: string; digest: string}
  cityDefinition: {cityId: string; ueRoster: Array<{ueId: string; serviceIds: string[]}>}
  catalog: {version: string; digest: string; services: Record<string, {trafficProfiles: Record<string, TrafficChoice>}>}
  actionAvailability: {create: boolean; execute: boolean}
  continuityRequirements?: ContinuityRequirement[]
  limits?: DemandLimits
  reasonCodes: string[]
}
export interface DemandDraft {
  intentOrigin?:IntentOrigin
  schemaVersion: 'cityverse.scenario-demands/v1'; scenarioRunId: string; revision: string
  cityDefinitionRef: CityDemandRequest['cityDefinitionRef']
  scenarioDemandRef: CityDemandRequest['scenarioDemandRef']
  catalogRef: {version: string; digest: string}
  status: 'draft' | 'frozen'; editable: boolean; serviceDemands: ServiceDemand[]
  reasonCodes: string[]; nativeExecution: RoundExecution
  orchestration?: DiscussionView
}
export interface RoundExecution {
  workloadRecoveryAvailable?:true
  preRouteRecoveryAvailable?:true
  discussionRetryAvailable?:true
  manualEndAvailable?:true
  resumeEndCommandKey?:string
  status: 'not_started'|'queued'|'running'|'partial'|'failed'|'completed'|'unknown'|'cancelled'|'blocked'
  operationRef?: {kind:'scenario_startup';operationId:string}|null
  submission?: ScenarioSubmission|null
  demands?: Array<{demandId:string;ueId:string;position?:ServiceDemand['position'];positionSource?:'demand'|'bootstrap';state:string;reason?:string;registrationObserved?:true;pduSessionId?:number;applicationReady?:boolean;probeRetryAvailable?:true;retryableProbeCommandId?:string;trafficRunIds?:string[];receiverTrafficObserved?:boolean;receiverMeasurementInvalid?:true;receiverMeasurement?:{nativeJobId:string;receivedBytes:number;receivedMbps:number;packets:number;lostPackets:number;seconds:number}}>
  qualityVerified?: false
}
export interface CityAdmission {
  schemaVersion: 'cityverse.intent-admission/v1'; intent_id: string; operation_id: string; revision: number
  requestId: string; status: string; decision: string; execution: {status: string}; fulfilment: string
  attentionRequired: boolean; reasonCodes: string[]
  orchestration?: DiscussionView
}
const object = (v: unknown): v is Record<string, any> => v !== null && typeof v === 'object' && !Array.isArray(v)
const string = (v: unknown): v is string => typeof v === 'string' && v.length > 0 && [...v].length <= 256
const strings = (v: unknown): v is string[] => Array.isArray(v) && v.length <= 4096 && v.every(string)
const number = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v) && v > 0 && v <= Number.MAX_SAFE_INTEGER
const keys = (v: unknown, allowed: string[]) => object(v) && Object.keys(v).every(key => allowed.includes(key))
const pin = (v: unknown): v is Record<string, any> & {version:string;digest:string} => object(v) && string(v.version) && string(v.digest)
const samePin = (a: {version:string;digest:string}, b: {version:string;digest:string}) => a.version === b.version && a.digest === b.digest
export const sameCityReference = (a: CityDemandRequest['cityDefinitionRef'], b: CityDemandRequest['cityDefinitionRef']) => a.cityId === b.cityId && a.revision === b.revision
function cityRef(v: unknown): asserts v is CityDemandRequest['cityDefinitionRef'] {
  validateCityDemandRequest({schemaVersion:'cityverse.city-demand/v1',requestId:'validation',cityDefinitionRef:v,scenarioDemandRef:{scenarioRunId:'validation',revision:'validation'}})
}
function invalid(reason='workspace_response_invalid'): never { throw new Error(reason) }

const count=(v:unknown):v is number=>typeof v==='number'&&Number.isSafeInteger(v)&&v>=0&&v<=Number.MAX_SAFE_INTEGER
function parseLimits(value:unknown):DemandLimits|undefined {
  if (value===undefined||value===null) return undefined
  const slots=(value as any)?.applicationSlotsByProfile
  if (!object(value)||!(slots===null||object(slots))||!(value.maxDemands===null||count(value.maxDemands))
    ||!(value.aiManagedMaxDemands===null||count(value.aiManagedMaxDemands))
    ||(slots!==null&&(Object.keys(slots).length>1024||!Object.entries(slots).every(([key,n])=>string(key)&&count(n))))) invalid()
  const source=value.slotSource, reason=value.slotReasonCode
  if(!(source===undefined||source===null||source==='commissioned'||source==='city-definition')
    ||!(reason===undefined||reason===null||(typeof reason==='string'&&/^[a-z_]{1,64}$/.test(reason)))) invalid()
  return {applicationSlotsByProfile:slots===null?null:{...slots},maxDemands:value.maxDemands,aiManagedMaxDemands:value.aiManagedMaxDemands,
    ...(source?{slotSource:source}:{}),...(reason?{slotReasonCode:reason}:{})}
}
/** The deployment advertises only the continuity requirements it can honour, in this order. */
const continuityChoices=[['嚴格連線保持'],['僅觀測連線狀態'],['嚴格連線保持','僅觀測連線狀態']]
function readCapabilities(value:unknown,services:DemandCatalog['catalog']['services']):IntentCapabilities|undefined {
  if(!object(value)||value.expectationObject!=='serviceDemand'||!object(value.services)
    ||!count(value.maxTextLength)||value.maxTextLength<1||value.maxTextLength>256
    ||!(value.textExample===null||string(value.textExample)))return
  const profiles:IntentCapabilities['profiles']=[]
  for(const [service,row] of Object.entries(value.services)){
    if(!services[service]||!object(row)||!object(row.targetsAtDefaultRate)||!object(row.trafficProfiles))return
    const qualities=Object.keys(row.targetsAtDefaultRate)
    if(!qualities.every(q=>q==='基本'||q==='高品質'))return
    for(const [profile,choice] of Object.entries(row.trafficProfiles)){
      if(!services[service].trafficProfiles[profile]||!object(choice))return
      const range=choice.editableRange
      if(range!==null&&(!object(range)||!number(range.minBps)||!number(range.maxBps)||!number(range.stepBps)||range.minBps>range.maxBps))return
      profiles.push({service,profile,qualities,range})
    }
  }
  const suggestRate=strings(value.negotiableFields)&&value.negotiableFields.includes('targetSendRateBps')
  return {maxTextLength:value.maxTextLength,textExample:value.textExample,profiles,suggestRate}
}
export function parseDemandCatalog(value: unknown, expected: CityDemandRequest['cityDefinitionRef']): DemandCatalog {
  if (!object(value) || value.schemaVersion !== 'cityverse.demand-catalog/v1') invalid()
  cityRef(value.cityDefinitionRef)
  if (!sameCityReference(value.cityDefinitionRef,expected)) invalid('city_definition_changed')
  const city=value.cityDefinition, catalog=value.catalog
  if (!pin(value.catalogRef) || !pin(catalog) || !samePin(value.catalogRef,catalog)
    || !object(city) || city.cityId !== expected.cityId || !Array.isArray(city.ueRoster) || city.ueRoster.length>4096
    || !object(catalog.services) || Object.keys(catalog.services).length>1024
    || JSON.stringify(value.qualityLevels)!==JSON.stringify(['基本','高品質']) || value.defaultQualityLevel!=='基本'
    || !continuityChoices.some(c=>JSON.stringify(value.continuityRequirements)===JSON.stringify(c))
    || !object(value.actionAvailability) || typeof value.actionAvailability.create!=='boolean' || typeof value.actionAvailability.execute!=='boolean'
    || !strings(value.reasonCodes)) invalid()
  if(value.positionedDemands!==undefined && typeof value.positionedDemands!=='boolean') invalid()
  if(value.accessMode!==undefined && value.accessMode!=='fixed-logical-association' && value.accessMode!=='nearest-deployed-gnb') invalid()
  if(value.fixedGnbId!==undefined && (value.accessMode!=='fixed-logical-association' || !string(value.fixedGnbId))) invalid()
  if(value.servingGnbs!==undefined && (!Array.isArray(value.servingGnbs) || value.servingGnbs.length>256
    || !value.servingGnbs.every((g:any)=>object(g) && string(g.id) && strings(g.serviceIds)))) invalid()
  const coordinates=city.coordinates
  const bounds=coordinates?.bounds
  if(coordinates!==undefined && (coordinates?.system!=='local-cartesian' || coordinates.unit!=='m' || !bounds
    || ![bounds.xMin,bounds.xMax,bounds.yMin,bounds.yMax].every(Number.isFinite)
    || bounds.xMin>=bounds.xMax || bounds.yMin>=bounds.yMax)) invalid()
  const limits=parseLimits(value.limits)
  const ids=new Set<string>()
  for (const ue of city.ueRoster) {
    if (!object(ue) || !string(ue.ueId) || ids.has(ue.ueId) || !strings(ue.serviceIds) || new Set(ue.serviceIds).size!==ue.serviceIds.length) invalid()
    ids.add(ue.ueId)
  }
  const services: DemandCatalog['catalog']['services']=Object.create(null)
  for (const [id,service] of Object.entries(catalog.services)) {
    if (!string(id) || !object(service) || !object(service.trafficProfiles) || Object.keys(service.trafficProfiles).length>128) invalid()
    const trafficProfiles: Record<string,TrafficChoice>=Object.create(null)
    for (const [profileId,raw] of Object.entries(service.trafficProfiles)) {
      if (!string(profileId) || !object(raw) || typeof raw.supportsTargetSendRate!=='boolean' || !string(raw.protocol) || !string(raw.direction)
        || (raw.defaultBps!==undefined && !number(raw.defaultBps))
        || (raw.supportsTargetSendRate && (!number(raw.minBps) || !number(raw.maxBps) || raw.minBps>raw.maxBps))
        || (raw.supportsTargetSendRate && raw.defaultBps!==undefined && (raw.defaultBps<raw.minBps || raw.defaultBps>raw.maxBps))) invalid()
      trafficProfiles[profileId]={supportsTargetSendRate:raw.supportsTargetSendRate,protocol:raw.protocol,direction:raw.direction,
        ...(raw.minBps===undefined?{}:{minBps:raw.minBps}),...(raw.maxBps===undefined?{}:{maxBps:raw.maxBps}),...(raw.defaultBps===undefined?{}:{defaultBps:raw.defaultBps})}
    }
    services[id]={trafficProfiles}
  }
  const ihfCapabilities=readCapabilities(value.ihfCapabilities,services)
  return {schemaVersion:value.schemaVersion,cityDefinitionRef:{...value.cityDefinitionRef},catalogRef:{...value.catalogRef},
    ...(ihfCapabilities?{ihfCapabilities}:{}),
    cityDefinition:{cityId:city.cityId,ueRoster:city.ueRoster.map((ue:any)=>({ueId:ue.ueId,serviceIds:[...ue.serviceIds]}))},
    ...(bounds?{bounds:{...bounds}}:{}),
    ...(value.positionedDemands===undefined?{}:{positionedDemands:value.positionedDemands}),
    ...(value.accessMode===undefined?{}:{accessMode:value.accessMode}),...(value.fixedGnbId===undefined?{}:{fixedGnbId:value.fixedGnbId}),
    ...(value.servingGnbs===undefined?{}:{servingGnbs:value.servingGnbs.map((g:any)=>({id:g.id,serviceIds:[...g.serviceIds]}))}),
    catalog:{version:catalog.version,digest:catalog.digest,services},
    actionAvailability:{create:value.actionAvailability.create,execute:value.actionAvailability.execute},
    continuityRequirements:[...value.continuityRequirements],...(limits?{limits}:{}),reasonCodes:[...value.reasonCodes]}
}
export function validatePosition(point:unknown, bounds?:MetreBounds) {
  if (!object(point) || !keys(point,['x','y']) || !Number.isFinite(point.x) || !Number.isFinite(point.y)) invalid('draft.position_invalid')
  if(bounds && !pointWithinBounds({x:point.x,y:point.y},bounds)) invalid('draft.position_out_of_bounds')
}
export function validateDemandPositions(rows: ServiceDemand[], bounds?: MetreBounds) {
  const positions=new Map<string,ServiceDemand['position']>()
  for(const row of rows) {
    if(!object(row)) invalid('invalid_service_demands')
    const point=row.position
    if(point!==undefined)validatePosition(point,bounds)
    const previous=positions.get(row.ueId)
    if(positions.has(row.ueId) && (previous?.x!==point?.x || previous?.y!==point?.y))invalid('draft.position_conflict')
    positions.set(row.ueId,point)
  }
}
export function requestDemands(demands:ServiceDemand[], catalog:DemandCatalog) {
  // Project both sides of the dirty check into wire order, independent of JSON key order on readback.
  return demands.map(({demandId,ueId,serviceId,qualityLevel,continuityRequirement,traffic,position,servingGnbId,priority,useCase})=>({
    demandId,ueId,serviceId,qualityLevel,continuityRequirement,
    traffic:{profileId:traffic.profileId,loadParameters:{...traffic.loadParameters}},
    ...(useCase ? {useCase} : {}),
    ...(servingGnbId ? {servingGnbId} : {}),
    ...(priority && priority!=='normal' ? {priority} : {}),
    ...(catalog.positionedDemands===true && position ? {position:{x:position.x,y:position.y}} : {})
  }))
}
export function validateServiceDemands(value: unknown, catalog: DemandCatalog): asserts value is ServiceDemand[] {
  if (!Array.isArray(value) || value.length>1024) invalid('invalid_service_demands')
  validateDemandPositions(value,catalog.bounds)
  const ids=new Set<string>()
  for(const d of value) {
    if (!keys(d,['position','servingGnbId','priority','useCase','demandId','ueId','serviceId','traffic','qualityLevel','continuityRequirement']) || !string(d.demandId)
      || (d.servingGnbId!==undefined && !string(d.servingGnbId))
      || (d.useCase!==undefined && (!string(d.useCase) || !Object.hasOwnProperty.call(useCases,d.useCase)))
      || (d.priority!==undefined && !DEMAND_PRIORITIES.includes(d.priority))
      || ids.has(d.demandId) || !string(d.ueId) || !string(d.serviceId)
      || !['基本','高品質'].includes(d.qualityLevel)
      || !(catalog.continuityRequirements??['嚴格連線保持']).includes(d.continuityRequirement)
      || !keys(d.traffic,['profileId','loadParameters']) || !string(d.traffic.profileId)
      || !keys(d.traffic.loadParameters,['targetSendRateBps'])) invalid('invalid_service_demands')
    ids.add(d.demandId)
    const ue=catalog.cityDefinition.ueRoster.find(row=>row.ueId===d.ueId)
    if (!ue?.serviceIds.includes(d.serviceId)) invalid('service_not_entitled')
    const profile=catalog.catalog.services[d.serviceId]?.trafficProfiles[d.traffic.profileId]
    if (!profile) invalid('unknown_traffic_profile')
    const selected=d.traffic.loadParameters.targetSendRateBps, rate=selected??profile.defaultBps
    if (selected!==undefined && !profile.supportsTargetSendRate) invalid('traffic_rate_not_editable')
    if (!number(rate) || (profile.supportsTargetSendRate && (rate<profile.minBps! || rate>profile.maxBps!))) invalid('traffic_rate_out_of_catalog_range')
  }
}
function intentOrigin(value:unknown):IntentOrigin {
  if(!object(value)||!string(value.text)||!object(value.fieldSources)
    ||!Object.entries(value.fieldSources).every(([field,source])=>string(field)&&string(source)))invalid()
  return {text:value.text,fieldSources:{...value.fieldSources}}
}
function readFeasibility(value:unknown,catalog:DemandCatalog):IntentPreview['feasibility'] {
  if(!object(value)||!['unknown','feasible','infeasible'].includes(value.status)||!strings(value.reasons)
    ||!string(value.checkedAt)||!Number.isFinite(Date.parse(value.checkedAt))
    ||(value.cityId!==undefined&&value.cityId!==catalog.cityDefinitionRef.cityId)
    ||(value.cityRevision!==undefined&&value.cityRevision!==catalog.cityDefinitionRef.revision)
    ||(value.catalogDigest!==undefined&&value.catalogDigest!==catalog.catalogRef.digest))invalid()
  return {status:value.status,checkedAt:value.checkedAt,reasons:value.reasons}
}
function readExpectations(value:unknown,demands:ServiceDemand[]):IntentExpectation[] {
  if(!Array.isArray(value)||value.length!==demands.length)invalid()
  const pending=new Map(demands.map(d=>[d.demandId,d]))
  for(const row of value){
    if(!object(row)||!string(row.expectationId)||!object(row.expectationObject))invalid()
    const {demandId,ueId,serviceId}=row.expectationObject, demand=pending.get(demandId)
    if(!demand||demand.ueId!==ueId||demand.serviceId!==serviceId)invalid()
    pending.delete(demandId)
    const targets=row.expectationTargets
    if(!Array.isArray(targets)||!targets.length||!targets.every(t=>object(t)
      &&[t.targetId,t.metric,t.unit,t.statistic,t.direction,t.measurementDefinitionRef].every(string)
      &&['gte','lte'].includes(t.comparator)&&Number.isFinite(t.threshold)&&t.threshold>=0&&number(t.windowMs)))invalid()
  }
  return value
}
export function parseDemandDraft(value: unknown, catalog: DemandCatalog, expectedRun?:string): DemandDraft {
  if (!object(value) || value.schemaVersion!=='cityverse.scenario-demands/v1') invalid()
  cityRef(value.cityDefinitionRef)
  if (!sameCityReference(value.cityDefinitionRef,catalog.cityDefinitionRef)) invalid('city_definition_changed')
  if (!string(value.scenarioRunId) || (expectedRun!==undefined && value.scenarioRunId!==expectedRun) || !string(value.revision)
    || !object(value.scenarioDemandRef) || value.scenarioDemandRef.scenarioRunId!==value.scenarioRunId || value.scenarioDemandRef.revision!==value.revision
    || !pin(value.catalogRef) || !samePin(value.catalogRef,catalog.catalogRef) || !['draft','frozen'].includes(value.status)
    || typeof value.editable!=='boolean' || (value.status==='frozen' && value.editable) || !strings(value.reasonCodes)
    || !object(value.nativeExecution) || !string(value.nativeExecution.status)) invalid()
  // Read only editable fields. Future server annotations must not enter the next update.
  if(!Array.isArray(value.serviceDemands) || value.serviceDemands.length>1024)invalid('invalid_service_demands')
  const rows=value.serviceDemands.map(row=>{
    if(!object(row) || !object(row.traffic) || !object(row.traffic.loadParameters))invalid('invalid_service_demands')
    const {demandId,ueId,serviceId,qualityLevel,continuityRequirement,position,servingGnbId,priority,useCase}=row
    const {profileId,loadParameters:{targetSendRateBps}}=row.traffic
    return {demandId,ueId,serviceId,qualityLevel,continuityRequirement,
      traffic:{profileId,loadParameters:targetSendRateBps===undefined?{}:{targetSendRateBps}},
      ...(useCase===undefined?{}:{useCase}),...(position===undefined?{}:{position}),...(servingGnbId===undefined?{}:{servingGnbId}),...(priority===undefined||priority==='normal'?{}:{priority})}
  })
  validateServiceDemands(rows,catalog)
  return {schemaVersion:value.schemaVersion,scenarioRunId:value.scenarioRunId,revision:value.revision,
    cityDefinitionRef:{...value.cityDefinitionRef},scenarioDemandRef:{scenarioRunId:value.scenarioRunId,revision:value.revision},catalogRef:{...value.catalogRef},
    status:value.status,editable:value.editable,serviceDemands:structuredClone(rows),
    ...(value.intentOrigin?.text!==undefined?{intentOrigin:intentOrigin(value.intentOrigin)}:{}),
    reasonCodes:[...value.reasonCodes],nativeExecution:parseRoundExecution(value.nativeExecution,catalog.bounds),
    ...(value.orchestration===undefined?{}:{orchestration:parseDiscussion(value.orchestration)})}
}
function parseRoundExecution(value:Record<string,any>, bounds?:MetreBounds):RoundExecution {
  if(!['not_started','queued','running','partial','failed','completed','unknown','cancelled','blocked'].includes(value.status))invalid()
  const result:RoundExecution={status:value.status}
  if(value.resumeEndCommandKey!==undefined){
    if(typeof value.resumeEndCommandKey!=='string'||!/^[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/i.test(value.resumeEndCommandKey))invalid()
    result.resumeEndCommandKey=value.resumeEndCommandKey
  }
  for(const flag of ['workloadRecoveryAvailable','preRouteRecoveryAvailable','discussionRetryAvailable','manualEndAvailable'] as const){
    if(value[flag]===undefined)continue
    if(value[flag]!==true)invalid()
    result[flag]=true
  }
  if(value.operationRef!==undefined){
    if(value.operationRef!==null&&(!object(value.operationRef)||value.operationRef.kind!=='scenario_startup'||!string(value.operationRef.operationId)))invalid()
    result.operationRef=value.operationRef===null?null:{kind:'scenario_startup',operationId:value.operationRef.operationId}
  }
  if(value.submission!==undefined){
    if(value.submission===null)result.submission=null
    else{
      const submission=parseScenarioSubmission(value.submission)
      if(!result.operationRef||submission.requestId!==result.operationRef.operationId)invalid()
      result.submission={schemaVersion:submission.schemaVersion,queueId:submission.queueId,requestId:submission.requestId,
        status:submission.status,roundId:submission.roundId,errorCode:submission.errorCode}
    }
  }
  if(value.demands!==undefined){
    if(!Array.isArray(value.demands)||value.demands.length>1024)invalid()
    result.demands=value.demands.map((row:any)=>{
      if(!object(row)||!string(row.demandId)||!string(row.ueId)||!string(row.state)||(row.reason!==undefined&&!string(row.reason)))invalid()
      if((row.registrationObserved!==undefined&&row.registrationObserved!==true)
        ||(row.pduSessionId!==undefined&&(!Number.isInteger(row.pduSessionId)||row.pduSessionId<1||row.pduSessionId>15))
        ||(row.applicationReady!==undefined&&typeof row.applicationReady!=='boolean')
        ||(row.receiverTrafficObserved!==undefined&&typeof row.receiverTrafficObserved!=='boolean')
        ||(row.trafficRunIds!==undefined&&(!Array.isArray(row.trafficRunIds)||!row.trafficRunIds.every(string))))invalid()
      const sample=row.receiverMeasurement
      if(row.probeRetryAvailable!==undefined || row.retryableProbeCommandId!==undefined){
        if(row.probeRetryAvailable!==true || typeof row.retryableProbeCommandId!=='string'
          || !/^probe-[a-f0-9]{64}$/.test(row.retryableProbeCommandId))invalid()
      }
      let receiverMeasurement: NonNullable<RoundExecution['demands']>[number]['receiverMeasurement']
      let receiverMeasurementInvalid:true|undefined
      if(sample!==undefined){
        // One malformed or zero-rate row must not void the other UEs' measurements.
        if(!object(sample)||row.receiverTrafficObserved!==true||!string(sample.nativeJobId)
          ||!row.trafficRunIds?.includes(sample.nativeJobId)||!number(sample.receivedMbps)||sample.receivedMbps<=0
          ||!number(sample.seconds)||sample.seconds<=0||!number(sample.receivedBytes)||!Number.isSafeInteger(sample.receivedBytes)||sample.receivedBytes<=0
          ||!number(sample.packets)||!Number.isSafeInteger(sample.packets)||!Number.isSafeInteger(sample.lostPackets)
          ||sample.lostPackets<0||sample.lostPackets>=sample.packets)receiverMeasurementInvalid=true
        else receiverMeasurement={nativeJobId:sample.nativeJobId,receivedBytes:sample.receivedBytes,receivedMbps:sample.receivedMbps,
          packets:sample.packets,lostPackets:sample.lostPackets,seconds:sample.seconds}
      }
      if(row.positionSource!==undefined && !['demand','bootstrap'].includes(row.positionSource))invalid()
      if(row.position!==undefined)validatePosition(row.position,bounds)
      return {...(row.positionSource===undefined?{}:{positionSource:row.positionSource}),...(row.position===undefined?{}:{position:{...row.position}}),demandId:row.demandId,ueId:row.ueId,state:row.state,reason:row.reason,
        probeRetryAvailable:row.probeRetryAvailable,retryableProbeCommandId:row.retryableProbeCommandId,
        registrationObserved:row.registrationObserved,pduSessionId:row.pduSessionId,applicationReady:row.applicationReady,trafficRunIds:row.trafficRunIds,
        receiverTrafficObserved:row.receiverTrafficObserved,receiverMeasurement,...(receiverMeasurementInvalid?{receiverMeasurementInvalid}:{})}
    })
  }
  if(value.qualityVerified!==undefined){if(value.qualityVerified!==false)invalid();result.qualityVerified=false}
  return result
}
export function parseCityAdmission(value: unknown, expected?: {requestId?:string;intentId?:string;operationId?:string}): CityAdmission {
  if (!object(value) || value.schemaVersion!=='cityverse.intent-admission/v1' || !string(value.intent_id) || !value.intent_id.startsWith('cdi-')
    || !string(value.operation_id) || !value.operation_id.startsWith('cdo-') || !Number.isSafeInteger(value.revision) || value.revision<1
    || !string(value.requestId) || !['accepted','needs_definition','active','expired','cancelled'].includes(value.status)
    || !['awaiting_observation','planning','reviewing','feasible','infeasible','unknown'].includes(value.decision)
    || !object(value.execution) || !['not_started','authorized','running','partial','succeeded','failed','recovery_required'].includes(value.execution.status)
    || !['not_evaluated','fulfilled','not_fulfilled','unknown','not_applicable'].includes(value.fulfilment)
    || typeof value.attentionRequired!=='boolean' || !strings(value.reasonCodes)
    || (expected?.requestId && value.requestId!==expected.requestId) || (expected?.intentId && value.intent_id!==expected.intentId)
    || (expected?.operationId && value.operation_id!==expected.operationId)) invalid()
  return {schemaVersion:value.schemaVersion,intent_id:value.intent_id,operation_id:value.operation_id,revision:value.revision,
    requestId:value.requestId,status:value.status,decision:value.decision,execution:{status:value.execution.status},
    fulfilment:value.fulfilment,attentionRequired:value.attentionRequired,reasonCodes:[...value.reasonCodes],
    ...(value.orchestration===undefined?{}:{orchestration:parseDiscussion(value.orchestration)})}
}
export class WorkspaceError extends Error {
  constructor(readonly status:number,readonly code:string){super(code)}
}
const publicErrorCodes=new Set([
  'control_not_steady','authentication_required','EVIDENCE_UNAVAILABLE','EVIDENCE_CONFLICT','MANUAL_INTERVENTION_REQUIRED',
  'draft.position_invalid','draft.position_out_of_bounds','draft.position_conflict','principal_owner_mismatch','scenario_revision_conflict',
  'draft.not_found','draft.revision_not_found','draft.stored_definition_invalid','draft.catalog_version_conflict',
  'draft.profile_version_conflict','draft.request_conflict','draft.not_frozen','draft.version_conflict','draft.frozen',
  'draft.city_version_conflict','draft.startup_mapping_not_commissioned','scenario.demand_exceeds_application_slots','scenario.ai_receiver_demand_required',
  'draft.definition_incomplete','draft.startup_commission_not_configured','draft.startup_mapping_not_configured',
  'draft.startup_mapping_invalid','draft.startup_city_conflict','draft.startup_source_changed','draft.startup_owner_conflict',
  'draft.startup_scenario_invalid','draft.startup_position_missing','draft.startup_rate_not_representable',
  'draft.startup_traffic_profile_conflict','draft.startup_traffic_unsupported','draft.startup_application_incomplete',
  'draft.startup_definition_invalid','draft.startup_application_unsupported',
  'draft.startup_application_sources_not_configured','draft.startup_application_configuration_invalid','draft.startup_application_binding_missing',
  'draft.startup_application_controller_not_configured','draft.startup_application_controller_conflict',
  'system.locked_by_ai','system.not_editing','system.state_changed','system.mode_unsupported',
  'draft.serving_gnb_conflict','draft.serving_gnb_not_deployed','draft.serving_gnb_service_unsupported','draft.serving_gnb_unavailable',
  'draft.invalid_probe_reference','draft.probe_retry_unavailable','draft.startup_recovery_conflict',
  'draft.source_manifest_unavailable','draft.startup_source_conflict','draft.startup_identity_conflict','scenario.runtime_unavailable',
  'scenario.policy_removed',
  'scenario.operator_denied','scenario.operator_unavailable','scenario.secure_control_required',
  'scenario.unconfirmed_write','scenario.evidence_not_ready','scenario.control_changed',
  'intent.incomplete','intent.invalid_rate','intent.unsupported_clause','intent.duplicate_field',
  'intent.group_mismatch','intent.outside_area','intent.outside_admission_window',
  'intent.contract_changed',
  'intent.receiver_exceeds_sender','execution_pipeline_not_commissioned',
  'intent.recommendation_pending','intent.stale_recommendation',
])
export async function workspaceRequest(path:string, options:RequestInit={}, timeoutMs:number|null=15000):Promise<unknown> {
  const base=apiBaseUrl(), endpoint=base+path

  const abort=new AbortController(), relay=()=>abort.abort()
  options.signal?.addEventListener('abort',relay,{once:true})
  if(options.signal?.aborted) abort.abort()
  const timer=timeoutMs===null?undefined:setTimeout(relay,timeoutMs)
  try {
    const response=await fetch(endpoint,{...options,signal:abort.signal,cache:'no-store',
      credentials:path===api.iterationControl?'same-origin':'omit',redirect:'error',
      headers:{'Content-Type':'application/json',...options.headers}})
    const reader=response.body?.getReader()
    if(!reader) invalid()
    const chunks:Uint8Array[]=[]; let total=0
    try {while(true){const {done,value}=await reader.read();if(done)break;total+=value.length;if(total>2*1024*1024){await reader.cancel();invalid('workspace_response_too_large')}chunks.push(value)}}
    finally {reader.releaseLock()}
    const bytes=new Uint8Array(total);let offset=0;for(const chunk of chunks){bytes.set(chunk,offset);offset+=chunk.length}
    let value:any
    try{value=JSON.parse(new TextDecoder('utf-8',{fatal:true}).decode(bytes))}
    catch{if(response.ok)invalid();value=null}
    if(!response.ok) {
      const candidate=value?.error?.code??value?.error??value?.code
      // Error bodies are untrusted: an identifier-shaped string could still be a credential.
      const code=typeof candidate==='string' && publicErrorCodes.has(candidate)?candidate:'workspace_http_error'
      throw new WorkspaceError(response.status,code)
    }
    return value
  } finally {clearTimeout(timer);options.signal?.removeEventListener('abort',relay)}
}
export const readDemandCatalog=async(ref:CityDemandRequest['cityDefinitionRef'],signal?:AbortSignal)=>
  parseDemandCatalog(await workspaceRequest(withQuery(api.demandCatalog,{cityId:ref.cityId}),{signal}),ref)
function intentRequest(catalog:DemandCatalog,text:string,requestId:string,options:IntentOptions,signal?:AbortSignal,acceptRecommendation?:string) {
  return {method:'POST',signal,body:JSON.stringify({cityId:catalog.cityDefinitionRef.cityId,cityDefinitionRef:catalog.cityDefinitionRef,
    schemaVersion:'cityverse.scenario-demands/v1',requestId,intent:{text},context:options.context,preferences:options.preferences,acceptRecommendation})}
}
function readProposal(value:Record<string,any>,catalog:DemandCatalog):IntentProposal {
  validateServiceDemands(value.serviceDemands,catalog)
  const expectations=readExpectations(value.intentExpectations,value.serviceDemands)
  return {demands:value.serviceDemands,expectations,feasibility:readFeasibility(value.feasibility,catalog)}
}
export async function previewIntentDraft(catalog:DemandCatalog,text:string,signal?:AbortSignal,options:IntentOptions={}):Promise<IntentPreview> {
  const requestId=crypto.randomUUID()
  const value=await workspaceRequest(api.intentDraft,intentRequest(catalog,text,requestId,options,signal))
  if(!object(value)||value.schemaVersion!=='cityverse.intent-draft/v1'||value.executable!==false)invalid()
  cityRef(value.cityDefinitionRef)
  if(!sameCityReference(value.cityDefinitionRef,catalog.cityDefinitionRef))invalid('city_definition_changed')
  const origin=value.resolutionStatus==='rejected'?{text,fieldSources:{}}:intentOrigin(value.intentOrigin)
  if(origin.text!==text)invalid()
  const proposal=readProposal(value,catalog)
  const clarifications=value.clarifications
  if(!Array.isArray(clarifications)||!clarifications.every(q=>object(q)&&string(q.field)&&string(q.question)))invalid()
  const offer=value.recommendation
  let recommendation:IntentPreview['recommendation']
  if(offer!=null){
    if(options.preferences?.[0]!=='targetSendRateBps'||!object(offer)||!string(offer.id)
      ||offer.reason!=='rate_outside_supported_range_or_step'||value.resolutionStatus!=='rejected'||clarifications.length)invalid()
    recommendation={id:offer.id,...readProposal(offer,catalog)}
    if(!recommendation.demands.length||recommendation.feasibility.status!=='feasible')invalid()
  }
  return {origin,requestId,options,...proposal,clarifications,recommendation,
    ready:value.resolutionStatus==='ready'&&proposal.demands.length>0&&!clarifications.length}
}
export async function createIntentDraft(catalog:DemandCatalog,preview:IntentPreview,signal?:AbortSignal) {
  if(!preview.ready)invalid('intent.incomplete')
  if(preview.recommendation?.id!==preview.acceptRecommendation)invalid('intent.recommendation_pending')
  const {requestId,origin}=preview
  return parseDemandDraft(await workspaceRequest(api.createDraft,{
    ...intentRequest(catalog,origin.text,requestId,preview.options,signal,preview.acceptRecommendation),headers:{'Idempotency-Key':requestId}}),catalog)
}
export const createDemandDraft=async(catalog:DemandCatalog,demands:ServiceDemand[],requestId:string,signal?:AbortSignal)=>{
  validateServiceDemands(demands,catalog)
  return parseDemandDraft(await workspaceRequest(api.createDraft,{method:'POST',signal,
    headers:{'Idempotency-Key':requestId},body:JSON.stringify({cityId:catalog.cityDefinitionRef.cityId,schemaVersion:'cityverse.scenario-demands/v1',requestId,cityDefinitionRef:catalog.cityDefinitionRef,serviceDemands:requestDemands(demands,catalog)})}),catalog)
}
export const readDemandDraft=async(catalog:DemandCatalog,runId:string,signal?:AbortSignal)=>
  parseDemandDraft(await workspaceRequest(withQuery(api.draft,{cityId:catalog.cityDefinitionRef.cityId,runId}),{signal}),catalog,runId)
export const saveDemandDraft=async(catalog:DemandCatalog,draft:DemandDraft,demands:ServiceDemand[],signal?:AbortSignal)=>{
  if(!draft.editable || draft.status!=='draft') invalid('scenario_demands_frozen')
  validateServiceDemands(demands,catalog)
  return parseDemandDraft(await workspaceRequest(api.updateDraft,{method:'POST',signal,
    body:JSON.stringify({cityId:catalog.cityDefinitionRef.cityId,runId:draft.scenarioRunId,schemaVersion:'cityverse.scenario-demands/v1',expectedRevision:draft.revision,serviceDemands:requestDemands(demands,catalog)})}),catalog,draft.scenarioRunId)
}
export const freezeDemandDraft=async(catalog:DemandCatalog,draft:DemandDraft,signal?:AbortSignal)=>{
  try {
    const result=await workspaceRequest(api.freeze,{
      method:'POST',signal,body:JSON.stringify({cityId:catalog.cityDefinitionRef.cityId,runId:draft.scenarioRunId,schemaVersion:'cityverse.scenario-demands/v1',expectedRevision:draft.revision}),
    })
    return parseDemandDraft(result,catalog,draft.scenarioRunId)
  } catch(error) {
    if(signal?.aborted || (error instanceof WorkspaceError && ![502,504].includes(error.status))) throw error
    // Recover a lost acknowledgement by reading the exact saved revision once.
    const observed=await readDemandDraft(catalog,draft.scenarioRunId,signal)
    if(observed.status!=='frozen' || observed.revision!==draft.revision) throw error
    return observed
  }
}
/** Which endpoint and body start a frozen draft. A fresh submission replaces the whole round and carries the state revision the operator saw. */
export function startRequest(base:Record<string,unknown>,options:{retryCancelledQueueId?:string;retryProbe?:string;stateRevision?:number}) {
  const {retryCancelledQueueId,retryProbe,stateRevision}=options
  if(retryCancelledQueueId||retryProbe||stateRevision===undefined)
    return {path:api.start,body:{...base,...(retryCancelledQueueId?{retryCancelledQueueId}:{}),...(retryProbe?{retryProbe}:{})}}
  return {path:api.submitScenario,body:{...base,expectedStateRevision:stateRevision,mode:'replace'}}
}
export const startDemandDraft=async(catalog:DemandCatalog,draft:DemandDraft,signal?:AbortSignal,retryCancelledQueueId?:string,retryProbe?:string)=>{
  if(draft.status!=='frozen')invalid('frozen_demands_required')
  const base={cityId:catalog.cityDefinitionRef.cityId,runId:draft.scenarioRunId,schemaVersion:'cityverse.scenario-demands/v1',expectedRevision:draft.revision}
  const request=startRequest(retryProbe?base:{...base,decisionPolicy:'negotiate'},{retryCancelledQueueId,retryProbe,stateRevision:latestStateRevision()})
  const result=parseDemandDraft(await workspaceRequest(request.path,{method:'POST',signal,body:JSON.stringify(request.body)},null),catalog,draft.scenarioRunId)
  if(result.status!=='frozen'||result.revision!==draft.revision||!result.nativeExecution.submission)invalid()
  return result
}
export const readDemandReadiness=async(submission:ScenarioSubmission,signal?:AbortSignal)=>{
  if(!submission.roundId)invalid('scenario_round_not_started')
  const value=parseScenarioReadiness(await workspaceRequest(withQuery(api.readiness,{roundId:submission.roundId}),{signal},190000),submission.roundId)
  if(value.requestId!==submission.requestId||value.binding?.requestId!==submission.requestId||value.binding?.roundId!==submission.roundId)invalid()
  return value
}
export const submitStructuredCityDemand=async(payload:CityDemandRequest,key:string,signal?:AbortSignal)=>{
  validateCityDemandRequest(payload)
  if (!/^[A-Za-z0-9:-]{1,256}$/.test(key)) invalid('invalid_idempotency_key')
  return parseCityAdmission(await workspaceRequest(api.submit,{method:'POST',signal,headers:{'Idempotency-Key':key},body:JSON.stringify(payload)}),{requestId:payload.requestId})
}
export const readCityAdmission=async(intentId:string,operationId:string,signal?:AbortSignal)=>
  parseCityAdmission(await workspaceRequest(withQuery(api.operation,{operationId}),{signal}),{intentId,operationId})

/** Copy a frozen draft (a round that ran, or a failed start) into a new editable draft. Only while the system is EDITING. */
export const draftFromRound=async(catalog:DemandCatalog,roundId:string,signal?:AbortSignal)=>
  parseDemandDraft(await workspaceRequest(api.draftFromRound,{method:'POST',signal,
    body:JSON.stringify({cityId:catalog.cityDefinitionRef.cityId,roundId})}),catalog)
export type DiffKind='added'|'removed'|'modified'|'unchanged'|'reattach'|'baseline_unknown'
export interface DraftDiffItem {kind:DiffKind;demandId?:string;ueId:string;fields?:string[];baseGnbId?:string;targetGnbId?:string|null;interrupts?:boolean}
export interface DraftDiff {runId:string;baseRoundId:string;baseKnown:boolean;restartsAllUes:true;items:DraftDiffItem[];counts:Record<string,number>}
const diffKinds=['added','removed','modified','unchanged','reattach','baseline_unknown']
export function parseDraftDiff(value:unknown):DraftDiff {
  if(!object(value)||value.schemaVersion!=='cityverse.draft-diff/v1'||value.mode!=='replace'||!Array.isArray(value.items)||value.items.length>4096
    ||!string(value.runId)||!string(value.baseRoundId)) invalid()
  const items=value.items.map((row:any)=>{
    if(!object(row)||!diffKinds.includes(row.kind)||!string(row.ueId)||(row.demandId!==undefined&&!string(row.demandId))
      ||(row.fields!==undefined&&!strings(row.fields))||(row.baseGnbId!==undefined&&!string(row.baseGnbId))
      ||(row.targetGnbId!==undefined&&row.targetGnbId!==null&&!string(row.targetGnbId))) invalid()
    return {kind:row.kind as DiffKind,ueId:row.ueId,...(row.demandId?{demandId:row.demandId}:{}),...(row.fields?{fields:[...row.fields]}:{}),
      ...(row.baseGnbId?{baseGnbId:row.baseGnbId}:{}),...(row.targetGnbId===undefined?{}:{targetGnbId:row.targetGnbId}),
      ...(row.interrupts===true?{interrupts:true as const}:{})}
  })
  return {runId:value.runId,baseRoundId:value.baseRoundId,baseKnown:value.baseKnown===true,restartsAllUes:true,items,
    counts:object(value.counts)?{...value.counts}:{}}
}
export const readDraftDiff=async(catalog:DemandCatalog,runId:string,baseRoundId:string,signal?:AbortSignal)=>
  parseDraftDiff(await workspaceRequest(withQuery(api.draftDiff,{cityId:catalog.cityDefinitionRef.cityId,runId,baseRoundId}),{signal}))
