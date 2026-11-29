import { apiBaseUrl } from '../../services/runtimeConfig'
import { sessionHeaders } from '../../services/browserSession'
import { ScenarioHttpError } from './onpremScenarios'
import { workspaceRequest } from '../../services/intent/cityDemandWorkspace'
import { parseOperationProgress, resolveOperationProgress, type OperationProgress } from './progress/progressState'
import {parseDiscussion,type DiscussionView} from '../../services/intent/discussion'
export interface ScenarioBinding { roundId: string; generation: number; requestId: string; scenarioId: string }
export type ScenarioReference = Omit<ScenarioBinding, 'generation'> & {generation: number | null}
export interface ScenarioSubmission { schemaVersion: 'cityverse.scenario-submission/v1'; queueId: string; requestId: string; status: 'queued' | 'dispatching' | 'active' | 'completed' | 'cancelled' | 'blocked' | 'interrupted'; roundId: string | null; errorCode: string | null;orchestration?:DiscussionView }
export type DiscussionOperation =
 | {schemaVersion:'cityverse.discussion-operation/v1';scenarioRunId:string;orchestration:DiscussionView;status?:never}
 | {status:'blocked';scenarioRunId:string;orchestration:DiscussionView;reason:string}
const decisionBlockers=new Set([
 'scenario.ai_execution_or_evidence_unavailable', 'scenario.ai_managed_policy_not_configured',
 'scenario.ai_actual_receiver_source_required', 'scenario.ai_managed_run_not_current',
])
export function parseDiscussionOperation(value:unknown,scenarioRunId:string):DiscussionOperation {
 const row=value as {schemaVersion?:unknown;scenarioRunId?:unknown;orchestration?:unknown;status?:unknown;reason?:unknown;userActionEligible?:unknown}
 if(!row||row.scenarioRunId!==scenarioRunId)throw Error('discussion_operation_invalid')
 if(row.status==='blocked'&&row.userActionEligible===false){
  const reason=typeof row.reason==='string'&&decisionBlockers.has(row.reason)?row.reason:'scenario.ai_blocked'
  return {status:'blocked',scenarioRunId,reason,orchestration:parseDiscussion(row.orchestration)}
 }
 if(row.schemaVersion!=='cityverse.discussion-operation/v1')throw Error('discussion_operation_invalid')
 return {schemaVersion:row.schemaVersion,scenarioRunId,orchestration:parseDiscussion(row.orchestration)}
}
export const retryCityDiscussion = async (id:string,commandKey:string,signal?:AbortSignal):Promise<DiscussionOperation> =>
 parseDiscussionOperation(await workspaceRequest('/api/onprem/scenario-rounds/'+encodeURIComponent(id)+'/ai/retry',{
  method:'POST',body:'{}',signal,headers:{'Idempotency-Key':commandKey},
 },null),id)
export async function reconcileReceiver(id:string,commandKey:string,signal?:AbortSignal,recoverWorkload=false):Promise<void>{
 const receipt=await workspaceRequest('/api/onprem/scenario-rounds/'+encodeURIComponent(id)+'/startup/reconcile',{
  method:'POST',body:JSON.stringify(recoverWorkload?{recoverWorkload:true}:{}),signal,headers:{'Idempotency-Key':commandKey},
 },recoverWorkload?15*60*1000:190000) as {commandKey?:unknown;result?:{scenarioRunId?:unknown}}|null
 if(receipt?.commandKey!==commandKey || receipt.result?.scenarioRunId!==id)throw Error('receiver_reconciliation_unconfirmed')
}
export function parseScenarioSubmission(value: unknown): ScenarioSubmission {
 const s = value as ScenarioSubmission
 if (!s || s.schemaVersion !== 'cityverse.scenario-submission/v1' || typeof s.queueId !== 'string' || !s.queueId || typeof s.requestId !== 'string' || !s.requestId || !['queued','dispatching','active','completed','cancelled','blocked','interrupted'].includes(s.status) || !(s.roundId === null || typeof s.roundId === 'string' && s.roundId.length > 0) || (['active','completed'].includes(s.status) && !s.roundId) || !(s.errorCode === null || typeof s.errorCode === 'string')) throw Error('scenario_submission_invalid')
 if(s.orchestration!==undefined)return {...s,orchestration:parseDiscussion(s.orchestration)}
 return s
}
export interface ScenarioReadiness { operationProgress?: unknown; schemaVersion: 'cityverse.scenario-readiness/v1'; roundId: string; generation: number | null; requestId: string; scenarioId: string; populationRevision: number; ready: boolean; status: string; requestedUes: number; observedUes: number; checks: { nativeFresh: boolean; registered: boolean; pduEstablished: boolean; approvedGnb: boolean; trafficJobsStarted: boolean; receiverWindowFresh: boolean }; blockers: Array<{code: string; detail: string}>; binding: ScenarioReference }
const checks = ['nativeFresh', 'registered', 'pduEstablished', 'approvedGnb', 'trafficJobsStarted', 'receiverWindowFresh'] as const
export function provedScenarioReady(value: ScenarioReadiness | null, binding: ScenarioBinding | null, observedAt: number, now: number): boolean {
 // Display progress neither grants nor vetoes independently verified readiness.
 return Boolean(value && binding && value.schemaVersion === 'cityverse.scenario-readiness/v1' && value.ready === true && value.status === 'ready' && value.requestedUes > 0 && value.observedUes === value.requestedUes && Number.isFinite(observedAt) && observedAt > 0 && now >= observedAt - 1000 && now - observedAt <= 10000 && Object.keys(binding).every(key => value[key as keyof ScenarioBinding] === binding[key as keyof ScenarioBinding] && value.binding?.[key as keyof ScenarioBinding] === binding[key as keyof ScenarioBinding]) && checks.every(key => value.checks?.[key] === true) && Array.isArray(value.blockers) && value.blockers.length === 0)
}
async function request(path: string, body?: unknown, signal?: AbortSignal) {
 if(body!==undefined)return workspaceRequest('/api/onprem/scenario-rounds'+path,{method:'POST',body:JSON.stringify(body),signal})
 const controller = new AbortController(), cancel = () => controller.abort()
 if (signal?.aborted) controller.abort()
 signal?.addEventListener('abort',cancel,{once:true})
 const timeout = setTimeout(cancel,30000)
 try {
 const response = await fetch(apiBaseUrl() + '/api/onprem/scenario-rounds' + path, { method: body ? 'POST' : 'GET', cache: 'no-store', headers: { ...sessionHeaders(), ...(body ? {'Content-Type':'application/json'} : {}) }, ...(body ? { body: JSON.stringify(body) } : {}), signal:controller.signal })
 if (!response.ok) { const value = await response.json().catch(() => ({})); throw new ScenarioHttpError(response.status, value) }
 return await response.json()
 } finally { clearTimeout(timeout); signal?.removeEventListener('abort',cancel) }
}
export const getScenarioSubmission = async (id: string, signal?: AbortSignal) => {
 const value = parseScenarioSubmission(await request('/queue?requestId=' + encodeURIComponent(id), undefined, signal))
 if (value.requestId !== id) throw Error('scenario_submission_identity_changed')
 return value
}
export const cancelScenarioSubmission = (id: string) => request('/queue/' + encodeURIComponent(id) + '/cancel', {})
export function parseScenarioReadiness(input: unknown, id: string): ScenarioReadiness {
 const value = input as ScenarioReadiness
 if (!value || value.schemaVersion !== 'cityverse.scenario-readiness/v1' || value.roundId !== id || typeof value.ready !== 'boolean' || !['ready','not_ready','traffic_generator_limited'].includes(value.status) || !Array.isArray(value.blockers) || value.blockers.length > 32 || value.blockers.some(row => !row || typeof row.code !== 'string' || !/^[A-Za-z0-9_:.\-]{1,128}$/.test(row.code)) || !checks.every(key => typeof value.checks?.[key] === 'boolean') || (value.generation !== null && (!Number.isSafeInteger(value.generation) || value.generation < 0))) throw Error('scenario_readiness_invalid')
 return value
}
export const getScenarioReadiness = async (id: string, signal?: AbortSignal): Promise<ScenarioReadiness> =>
 parseScenarioReadiness(await request('/' + encodeURIComponent(id) + '/readiness', undefined, signal), id)
export const stopCityScenario = (id: string, commandKey:string) =>
 workspaceRequest('/api/onprem/scenario-rounds/'+encodeURIComponent(id)+'/cancel',{
  method:'POST',body:'{}',headers:{'Idempotency-Key':commandKey},
 },null)
/** Presentation follows server progress; ready remains guarded by exact fresh evidence. */
export function scenarioFlowProgress(value: ScenarioReadiness | null, pending: boolean, uncertain: boolean): OperationProgress {
 if (uncertain) return resolveOperationProgress(null, 'waiting_evidence', 'submission_confirmation')
 if (pending) return resolveOperationProgress(null, 'accepted', 'submission')
 if (value?.operationProgress !== undefined) return parseOperationProgress(value.operationProgress) ?? resolveOperationProgress(null, 'waiting_evidence', 'scenario_readiness')
 return resolveOperationProgress(value?.operationProgress, value?.ready === true ? 'ready' : 'waiting_evidence', 'scenario_readiness')
}
