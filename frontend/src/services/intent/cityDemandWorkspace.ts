import { api, withQuery } from '../apiPaths'
/** Local workspace transport. Operation identity is assigned by the server. */
import {pointWithinBounds, type MetreBounds} from '../../onprem/services/city/cityCatalog'
import { apiBaseUrl } from '../runtimeConfig'
import { validateCityDemandRequest, type CityDemandRequest } from './cityDemand'
import {parseScenarioSubmission,parseScenarioReadiness,type ScenarioSubmission} from '../../onprem/services/scenarioFlow'
import {parseDiscussion,type DiscussionView} from './discussion'
import type {DemandLimits} from '../../domain/scenarioLimits'
import {parseManagementReport, type ManagementReport} from './managementReport'
import {qosPolicyErrors,sessionAmbrAllowed,startupWithProtection,validSessionAmbrRate,withoutLegacyRate,type ManagementGoalsValue} from '../../city-map/domain/managementGoals'

export type QualityLevel = '基本' | '高品質'
export type ContinuityRequirement = '嚴格連線保持' | '僅觀測連線狀態'
export interface ServiceDemand {
  position?: {x:number; y:number}
  demandId: string; ueId: string; serviceId: string
  traffic: { profileId: string; loadParameters: { targetSendRateBps?: number } }
  qualityLevel: QualityLevel; continuityRequirement: ContinuityRequirement
}
interface Target { metric:string; threshold:number; direction:string }
export interface TrafficChoice { supportsTargetSendRate: boolean; minBps?: number; maxBps?: number; defaultBps?: number; protocol: string; direction: string; targets?:Partial<Record<QualityLevel,Target[]>> }
export interface DemandCatalog {
  positionedDemands?: boolean
  accessMode?: 'fixed-logical-association' | 'nearest-deployed-gnb'
  fixedGnbId?: string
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
  schemaVersion: 'cityverse.scenario-demands/v1'; scenarioRunId: string; revision: string
  cityDefinitionRef: CityDemandRequest['cityDefinitionRef']
  scenarioDemandRef: CityDemandRequest['scenarioDemandRef']
  catalogRef: {version: string; digest: string}
  status: 'draft' | 'frozen'; editable: boolean; serviceDemands: ServiceDemand[]
  managementReport?: ManagementReport
  managementGoals?: ManagementGoalsValue
  automaticOperations?: 'scaling' | 'scaling-with-reconnect' | 'pcc'
  reasonCodes: string[]; nativeExecution: NativeExecution
  orchestration?: DiscussionView
}
interface Receiver {
  nativeJobId:string; receivedBytes:number; receivedMbps:number; packets:number; lostPackets:number; seconds:number
}
export interface NativeExecution {
  workloadRecoveryAvailable?:true
  preRouteRecoveryAvailable?:true
  discussionRetryAvailable?:true
  manualEndAvailable?:true
  resumeEndCommandKey?:string
  status: 'not_started'|'queued'|'running'|'partial'|'failed'|'completed'|'unknown'|'cancelled'|'blocked'
  operationRef?: {kind:'scenario_startup';operationId:string}|null
  submission?: ScenarioSubmission|null
  demands?: Array<{demandId:string;ueId:string;subIntentTasks?:Record<string,{outcome:string;dependsOn:string[]}>;position?:ServiceDemand['position'];positionSource?:'demand'|'bootstrap';previousGnbId?:string;expectedGnbId?:string;actualGnbId?:string;reattachStarted?:true;state:string;reason?:string;registrationObserved?:true;pduSessionId?:number;applicationReady?:boolean;probeRetryAvailable?:true;retryableProbeCommandId?:string;trafficRunIds?:string[];receiverTrafficObserved?:boolean;receiverMeasurementInvalid?:true;receiverMeasurement?:Receiver & {downlink?:Receiver}}>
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
  if(!(value.dynamicPcc===undefined||typeof value.dynamicPcc==='boolean')) invalid()
  const mode=value.automaticOperations, cap=value.automaticPccKbps
  return {applicationSlotsByProfile:slots===null?null:{...slots},maxDemands:value.maxDemands,aiManagedMaxDemands:value.aiManagedMaxDemands,
    ...(mode==='scaling'||mode==='scaling-with-reconnect'?{automaticOperations:mode}:{}),
    ...(value.dynamicPcc===true && count(cap) && cap>0 && cap<=100000?{automaticPccKbps:cap}:{}),
    ...(source?{slotSource:source}:{}),...(reason?{slotReasonCode:reason}:{}),...(value.dynamicPcc===undefined?{}:{dynamicPcc:value.dynamicPcc})}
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
    || !(JSON.stringify(value.continuityRequirements)===JSON.stringify(['嚴格連線保持'])
      || JSON.stringify(value.continuityRequirements)===JSON.stringify(['僅觀測連線狀態'])
      || JSON.stringify(value.continuityRequirements)===JSON.stringify(['嚴格連線保持','僅觀測連線狀態']))
    || !object(value.actionAvailability) || typeof value.actionAvailability.create!=='boolean' || typeof value.actionAvailability.execute!=='boolean'
    || !strings(value.reasonCodes)) invalid()
  if(value.positionedDemands!==undefined && typeof value.positionedDemands!=='boolean') invalid()
  if(value.accessMode!==undefined && value.accessMode!=='fixed-logical-association' && value.accessMode!=='nearest-deployed-gnb') invalid()
  if(value.fixedGnbId!==undefined && (value.accessMode!=='fixed-logical-association' || !string(value.fixedGnbId))) invalid()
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
      const targets:TrafficChoice['targets']={}
      for (const level of ['基本','高品質'] as const) {
        const rows=(raw.qualityProfiles??service.qualityProfiles)?.[level]?.targets
        if (Array.isArray(rows)) targets[level]=rows.filter(t=>string(t?.metric)&&string(t.direction)&&Number.isFinite(t.threshold))
      }
      trafficProfiles[profileId]={supportsTargetSendRate:raw.supportsTargetSendRate,protocol:raw.protocol,direction:raw.direction,targets,
        ...(raw.minBps===undefined?{}:{minBps:raw.minBps}),...(raw.maxBps===undefined?{}:{maxBps:raw.maxBps}),...(raw.defaultBps===undefined?{}:{defaultBps:raw.defaultBps})}
    }
    services[id]={trafficProfiles}
  }
  return {schemaVersion:value.schemaVersion,cityDefinitionRef:{...value.cityDefinitionRef},catalogRef:{...value.catalogRef},
    cityDefinition:{cityId:city.cityId,ueRoster:city.ueRoster.map((ue:any)=>({ueId:ue.ueId,serviceIds:[...ue.serviceIds]}))},
    ...(bounds?{bounds:{...bounds}}:{}),
    ...(value.positionedDemands===undefined?{}:{positionedDemands:value.positionedDemands}),
    ...(value.accessMode===undefined?{}:{accessMode:value.accessMode}),...(value.fixedGnbId===undefined?{}:{fixedGnbId:value.fixedGnbId}),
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
  return demands.map(({demandId,ueId,serviceId,qualityLevel,continuityRequirement,traffic,position})=>({
    demandId,ueId,serviceId,qualityLevel,continuityRequirement,
    traffic:{profileId:traffic.profileId,loadParameters:{...traffic.loadParameters}},
    ...(catalog.positionedDemands===true && position ? {position:{x:position.x,y:position.y}} : {})
  }))
}
export function validateServiceDemands(value: unknown, catalog: DemandCatalog): asserts value is ServiceDemand[] {
  if (!Array.isArray(value) || value.length>1024) invalid('invalid_service_demands')
  validateDemandPositions(value,catalog.bounds)
  const ids=new Set<string>()
  for(const d of value) {
    if (!keys(d,['position','demandId','ueId','serviceId','traffic','qualityLevel','continuityRequirement']) || !string(d.demandId)
      || ids.has(d.demandId) || !string(d.ueId) || !string(d.serviceId)
      || !['基本','高品質'].includes(d.qualityLevel)
      || (d.continuityRequirement!=='嚴格連線保持' && !catalog.continuityRequirements?.includes(d.continuityRequirement))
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
export function validateManagementGoals(value:unknown, demands:ServiceDemand[]): asserts value is ManagementGoalsValue {
  if(!keys(value,['targets','objective','allowScaling','allowReconnect','maxDecisions','sessionAmbrKbps','qosPolicy','initialUpfSelection','allowStartupUpf'])) invalid('management_goals_invalid')
  const goals=value as Record<string,any>
  // TS 23.503 §6.3.1、§6.4: 政策授權欄位；封閉鍵值與組合限制是本機策略。
  if(goals.initialUpfSelection!==undefined && (!['fixed','agent'].includes(goals.initialUpfSelection)
    || goals.allowScaling || (goals.qosPolicy && !startupWithProtection(goals as ManagementGoalsValue,demands)) || goals.sessionAmbrKbps)) invalid('management_goals_invalid')
  // 本機策略：啟動前增開的同意只接受 true，且不含執行中的調整授權。
  if(goals.allowStartupUpf!==undefined && (goals.allowStartupUpf!==true || goals.initialUpfSelection===undefined
    || goals.allowScaling!==false || goals.allowReconnect!==false)) invalid('management_goals_invalid')
  const policy=goals.qosPolicy
  if(policy!==undefined && (!keys(policy,['profile','maxKbps','allowGbr','gbrKbps','trigger','targetDemandId','protectedDemandId','controller','retryMaxKbps','allowDirectRetryCap','allowPathTrial','agentAlternative']) || typeof policy.profile!=='string'
    || (policy.retryMaxKbps!==undefined && !keys(policy.retryMaxKbps,['ul','dl']))
    || typeof policy.trigger!=='string' || (policy.controller!==undefined && typeof policy.controller!=='string') ||!keys(policy.maxKbps,['ul','dl']) || (policy.gbrKbps!==undefined && !keys(policy.gbrKbps,['ul','dl']))
    || qosPolicyErrors(goals as ManagementGoalsValue,demands).length)) invalid('management_goals_invalid')
  // TS 23.501 §5.7.2.6 (Aggregate Bit Rates): 上下行 Session-AMBR 分別指定；範圍與單一需求限制為本機策略。
  const ambr=goals.sessionAmbrKbps
  if(ambr!==undefined && (!keys(ambr,['uplink','downlink']) || !validSessionAmbrRate(ambr.uplink) || !validSessionAmbrRate(ambr.downlink)
    || !sessionAmbrAllowed(goals as ManagementGoalsValue,demands.length))) invalid('management_goals_invalid')
  if(!Array.isArray(goals.targets) || !['quality','cost','balanced'].includes(goals.objective)
    || typeof goals.allowScaling!=='boolean' || typeof goals.allowReconnect!=='boolean' || (goals.allowReconnect && !goals.allowScaling)
    || !Number.isInteger(goals.maxDecisions) || goals.maxDecisions<1 || goals.maxDecisions>20) invalid('management_goals_invalid')
  const ids=new Set(demands.map(row=>row.demandId)), seen=new Set<string>()
  for(const target of goals.targets) {
    if(!keys(target,['demandId','metric','threshold','limit','priority']) || !ids.has(target.demandId)
      || !['rtt','loss','throughput'].includes(target.metric)
      || !Number.isInteger(target.priority) || target.priority<1 || target.priority>5) invalid('management_goals_invalid')
    const {demandId,metric,threshold,limit}=target
    const valid=(n:unknown)=>metric==='throughput' ? number(n) && Number.isInteger(n)
      : metric==='loss' ? typeof n==='number' && n>=0 && n<=1 : number(n)
    const key=JSON.stringify([demandId,metric])
    if(seen.has(key) || !valid(threshold)
      || (limit!==undefined && (!valid(limit) || (metric==='throughput' ? limit>threshold : limit<threshold)))) invalid('management_goals_invalid')
    seen.add(key)
  }
}
export function requestManagementGoals({targets,objective,allowScaling,allowReconnect,maxDecisions,sessionAmbrKbps,qosPolicy,initialUpfSelection,allowStartupUpf}:ManagementGoalsValue):ManagementGoalsValue {
  return {...(initialUpfSelection?{initialUpfSelection}:{}),...(allowStartupUpf?{allowStartupUpf}:{}),...(qosPolicy?{qosPolicy:{profile:qosPolicy.profile,maxKbps:{ul:qosPolicy.maxKbps.ul,dl:qosPolicy.maxKbps.dl},allowGbr:qosPolicy.allowGbr,
    ...(qosPolicy.gbrKbps?{gbrKbps:{ul:qosPolicy.gbrKbps.ul,dl:qosPolicy.gbrKbps.dl}}:{}),trigger:qosPolicy.trigger,
    ...(qosPolicy.agentAlternative?{agentAlternative:qosPolicy.agentAlternative}:{}),
    ...(qosPolicy.trigger==='onContention'?{targetDemandId:qosPolicy.targetDemandId,protectedDemandId:qosPolicy.protectedDemandId,controller:qosPolicy.controller}:{}),
    ...(qosPolicy.allowPathTrial?{allowPathTrial:true as const}:{}),
    ...(qosPolicy.retryMaxKbps?{retryMaxKbps:{ul:qosPolicy.retryMaxKbps.ul,dl:qosPolicy.retryMaxKbps.dl}}:{}),
    ...(qosPolicy.allowDirectRetryCap?{allowDirectRetryCap:true as const}:{})}}:{}),...(sessionAmbrKbps?{sessionAmbrKbps:{uplink:sessionAmbrKbps.uplink,downlink:sessionAmbrKbps.downlink}}:{}),targets:targets.map(({demandId,metric,threshold,limit,priority})=>
    ({demandId,metric,threshold,...(limit===undefined?{}:{limit}),priority})),objective,allowScaling,allowReconnect,maxDecisions}
}
function parseManagementGoals(value:unknown, demands:ServiceDemand[]):ManagementGoalsValue|undefined {
  if(value===undefined||value===null) return undefined
  const goals=object(value) && Array.isArray(value.targets) ? {...value,sessionAmbrKbps:value.sessionAmbrKbps??undefined,
    qosPolicy:object(value.qosPolicy)?{...value.qosPolicy,gbrKbps:value.qosPolicy.gbrKbps??undefined,retryMaxKbps:value.qosPolicy.retryMaxKbps??undefined,allowDirectRetryCap:value.qosPolicy.allowDirectRetryCap??undefined,agentAlternative:value.qosPolicy.agentAlternative??undefined}:value.qosPolicy??undefined,targets:value.targets.map((target:unknown)=>{
    if(!object(target) || target.limit!==null) return target
    const {limit:_,...rest}=target
    return rest
  })} : value
  validateManagementGoals(goals,demands)
  return requestManagementGoals(goals)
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
    const {demandId,ueId,serviceId,qualityLevel,continuityRequirement,position}=row
    const {profileId,loadParameters:{targetSendRateBps}}=row.traffic
    return {demandId,ueId,serviceId,qualityLevel,continuityRequirement,
      traffic:{profileId,loadParameters:targetSendRateBps===undefined?{}:{targetSendRateBps}},
      ...(position===undefined?{}:{position})}
  })
  validateServiceDemands(rows,catalog)
  const managementGoals=parseManagementGoals(value.managementGoals,rows)
  const mode=value.automaticOperations
  const report=parseManagementReport(value.managementReport)
  const matching=report?.roundId===value.scenarioRunId&&report?.revision===value.revision
  return {...(matching?{managementReport:report}:{}),...(managementGoals?{managementGoals}:{}),schemaVersion:value.schemaVersion,scenarioRunId:value.scenarioRunId,revision:value.revision,
    cityDefinitionRef:{...value.cityDefinitionRef},scenarioDemandRef:{scenarioRunId:value.scenarioRunId,revision:value.revision},catalogRef:{...value.catalogRef},
    status:value.status,editable:value.editable,serviceDemands:structuredClone(rows),
    ...(mode==='scaling'||mode==='scaling-with-reconnect'||mode==='pcc'?{automaticOperations:mode}:{}),
    reasonCodes:[...value.reasonCodes],nativeExecution:parseNativeExecution(value.nativeExecution,catalog.bounds),
    ...(value.orchestration===undefined?{}:{orchestration:parseDiscussion(value.orchestration)})}
}
function receiver(sample:unknown, jobs:string[]|undefined):Receiver|undefined {
  if(!object(sample)||!string(sample.nativeJobId)||!jobs?.includes(sample.nativeJobId)
    ||!number(sample.seconds)||!count(sample.receivedBytes)||!count(sample.packets)||!count(sample.lostPackets)
    ||!(sample.receivedMbps===0||number(sample.receivedMbps))
    ||(sample.receivedBytes>0)!==(sample.receivedMbps>0)||sample.lostPackets>sample.packets
    ||(sample.receivedBytes>0)!==(sample.lostPackets<sample.packets))return undefined
  return {nativeJobId:sample.nativeJobId,receivedBytes:sample.receivedBytes,receivedMbps:sample.receivedMbps,
    packets:sample.packets,lostPackets:sample.lostPackets,seconds:sample.seconds}
}

function parseNativeExecution(value:Record<string,any>, bounds?:MetreBounds):NativeExecution {
  if(!['not_started','queued','running','partial','failed','completed','unknown','cancelled','blocked'].includes(value.status))invalid()
  const result:NativeExecution={status:value.status}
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
      if(row.subIntentTasks!==undefined&&(!object(row.subIntentTasks)||Object.values(row.subIntentTasks).some(task=>
        !object(task)||!string(task.outcome)||!Array.isArray(task.dependsOn)||!task.dependsOn.every(string))))invalid()
      if(row.probeRetryAvailable!==undefined || row.retryableProbeCommandId!==undefined){
        if(row.probeRetryAvailable!==true || typeof row.retryableProbeCommandId!=='string'
          || !/^probe-[a-f0-9]{64}$/.test(row.retryableProbeCommandId))invalid()
      }
      let receiverMeasurement: NonNullable<NativeExecution['demands']>[number]['receiverMeasurement']
      let receiverMeasurementInvalid:true|undefined
      if(sample!==undefined){
        const primary=receiver(sample,row.trafficRunIds)
        const both=sample?.direction==='bidirectional'
        const downlink=both?receiver(sample.downlink,row.trafficRunIds):undefined
        if(!primary || (both && (!downlink || downlink.nativeJobId!==primary.nativeJobId+'-dl'))
          || (primary.receivedBytes>0 && (!downlink||downlink.receivedBytes>0) && row.receiverTrafficObserved!==true))
          receiverMeasurementInvalid=true
        else receiverMeasurement=downlink?{...primary,downlink}:primary
      }
      if(row.positionSource!==undefined && !['demand','bootstrap'].includes(row.positionSource))invalid()
      if(row.position!==undefined)validatePosition(row.position,bounds)
      if([row.previousGnbId,row.expectedGnbId,row.actualGnbId].some(id=>id!==undefined&&!string(id))
        ||(row.reattachStarted!==undefined&&row.reattachStarted!==true))invalid()
      return {previousGnbId:row.previousGnbId,expectedGnbId:row.expectedGnbId,actualGnbId:row.actualGnbId,reattachStarted:row.reattachStarted,...(row.positionSource===undefined?{}:{positionSource:row.positionSource}),...(row.position===undefined?{}:{position:{...row.position}}),demandId:row.demandId,ueId:row.ueId,state:row.state,reason:row.reason,
        subIntentTasks:row.subIntentTasks,probeRetryAvailable:row.probeRetryAvailable,retryableProbeCommandId:row.retryableProbeCommandId,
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
    || !string(value.requestId) || !['accepted','needs_definition','active','expired','cancelled','released'].includes(value.status)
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
  'agent.not_running',
  'intent.admission_required','intent.admission_mismatch','intent.already_admitted','intent.run_owned','intent.stop_required',
  'negotiation.pending','negotiation.expired','management_goals_invalid','unsupported_measurement',
  'scenario.preauthorization_required','throughput_exceeds_offered','rtt_exceeded','rate_exceeded','loss_exceeded','capacity_exceeded','empty_demands','no_coverage',
  'SUBMISSION_ALREADY_STARTED','control_not_steady','authentication_required','EVIDENCE_UNAVAILABLE','EVIDENCE_CONFLICT','MANUAL_INTERVENTION_REQUIRED',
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
  'draft.invalid_probe_reference','draft.probe_retry_unavailable','draft.startup_recovery_conflict',
  'draft.source_manifest_unavailable','draft.startup_source_conflict','draft.startup_identity_conflict','scenario.runtime_unavailable',
])
export async function workspaceRequest(path:string, options:RequestInit={}, timeoutMs:number|null=15000):Promise<unknown> {
  const base=apiBaseUrl(), endpoint=base+path

  const abort=new AbortController(), relay=()=>abort.abort()
  options.signal?.addEventListener('abort',relay,{once:true})
  if(options.signal?.aborted) abort.abort()
  const timer=timeoutMs===null?undefined:setTimeout(relay,timeoutMs)
  try {
    const response=await fetch(endpoint,{...options,signal:abort.signal,cache:'no-store',credentials:'omit',redirect:'error',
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
const goalsBody=(goals:ManagementGoalsValue|undefined,demands:ServiceDemand[],limits?:DemandLimits)=>{
  if(!goals) return {}
  // 本機策略：已停用的直接 QER 欄位只供讀取歷史，新寫入不送出，也不轉為 PCF 授權。
  const current=withoutLegacyRate(goals)
  validateManagementGoals(current,demands)
  const automaticOperations = current.qosPolicy?.trigger==='onContention' && limits?.automaticPccKbps ? 'pcc'
    : current.allowScaling && limits?.automaticOperations ? (current.allowReconnect?'scaling-with-reconnect':'scaling') : undefined
  return {managementGoals:requestManagementGoals(current),automaticOperations}
}
export const createDemandDraft=async(catalog:DemandCatalog,demands:ServiceDemand[],requestId:string,signal?:AbortSignal,managementGoals?:ManagementGoalsValue)=>{
  validateServiceDemands(demands,catalog)
  return parseDemandDraft(await workspaceRequest(api.createDraft,{method:'POST',signal,
    headers:{'Idempotency-Key':requestId},body:JSON.stringify({cityId:catalog.cityDefinitionRef.cityId,schemaVersion:'cityverse.scenario-demands/v1',requestId,cityDefinitionRef:catalog.cityDefinitionRef,serviceDemands:requestDemands(demands,catalog),...goalsBody(managementGoals,demands,catalog.limits)})}),catalog)
}
export const readDemandDraft=async(catalog:DemandCatalog,runId:string,signal?:AbortSignal)=>
  parseDemandDraft(await workspaceRequest(withQuery(api.draft,{cityId:catalog.cityDefinitionRef.cityId,runId}),{signal}),catalog,runId)
export const saveDemandDraft=async(catalog:DemandCatalog,draft:DemandDraft,demands:ServiceDemand[],signal?:AbortSignal,managementGoals?:ManagementGoalsValue)=>{
  if(!draft.editable || draft.status!=='draft') invalid('scenario_demands_frozen')
  validateServiceDemands(demands,catalog)
  return parseDemandDraft(await workspaceRequest(api.updateDraft,{method:'POST',signal,
    body:JSON.stringify({cityId:catalog.cityDefinitionRef.cityId,runId:draft.scenarioRunId,schemaVersion:'cityverse.scenario-demands/v1',expectedRevision:draft.revision,serviceDemands:requestDemands(demands,catalog),...goalsBody(managementGoals,demands,catalog.limits)})}),catalog,draft.scenarioRunId)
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
export const startDemandDraft=async(catalog:DemandCatalog,draft:DemandDraft,signal?:AbortSignal,retryCancelledQueueId?:string,retryProbe?:string,intentId?:string)=>{
  if(draft.status!=='frozen')invalid('frozen_demands_required')
  const result=parseDemandDraft(await workspaceRequest(api.start,{method:'POST',signal,
    body:JSON.stringify({cityId:catalog.cityDefinitionRef.cityId,runId:draft.scenarioRunId,schemaVersion:'cityverse.scenario-demands/v1',expectedRevision:draft.revision,
      ...(intentId?{intentId}:{}),...(retryCancelledQueueId?{retryCancelledQueueId}:{}),...(retryProbe?{retryProbe}:{})})},null),catalog,draft.scenarioRunId)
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
