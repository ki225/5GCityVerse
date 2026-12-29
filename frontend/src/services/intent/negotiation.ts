import { api, withQuery } from '../apiPaths'
import { validateManagementGoals, validateServiceDemands, workspaceRequest, type DemandCatalog, type DemandDraft, type ServiceDemand } from './cityDemandWorkspace'
import type { GoalMetric, ManagementGoalsValue } from '../../city-map/domain/managementGoals'

interface QualityTarget {
  targetId: string; metric: string; statistic: string; comparator: 'gte' | 'lte'; threshold: number; unit: string
  direction: string; windowMs: number; measurementDefinitionRef: string
}
export interface Conflict {
  demandId: string; metric: GoalMetric; reason: string; required: number; available: number | null; unit: 'bps' | 'ms' | 'ratio'
}
export interface Impact {
  demandId: string; metric: GoalMetric; from: number; to: number; limit: number; priority: number; unit: Conflict['unit']
}
export interface Alternative {
  serviceDemands: ServiceDemand[]; totalBps: number; costBps: number; utility: number; reason: string
  targets: Record<string, QualityTarget[]>
  managementGoals?: ManagementGoalsValue; impact?: Impact[]
}
export interface Assessment {
  paths?: Record<string, {
    status: 'maintain' | 'adjust' | 'negotiate' | 'unknown'; reasons:string[]
    gnbId:string|null; applicationSite:string|null
    minimumRttMs:number|null; selectedRttMs:number|null; echoLossRatio:number|null
    measuredP95RttMs?:number|null
  }>
  status: 'feasible' | 'infeasible' | 'unknown'; reasons: string[]; requestedBps: number | null; capacityBps: number | null
  shortfallBps: number | null; demandCount: number; slotLimit: number | null; alternatives: Alternative[]
  conflicts?: Conflict[]
}
export interface Offer {
  offerId: string; revision: string; status: 'pending' | 'accepted' | 'rejected' | 'superseded' | 'expired'; choice: number | null; createdAt: string
  expiresAt?: string | null
  terms: Assessment & { negotiableIds: string[]; budgetBps: number | null; expiresAt?: string }
}

const object = (v: unknown): v is Record<string, any> => v !== null && typeof v === 'object' && !Array.isArray(v)
const text = (v: unknown): v is string => typeof v === 'string' && v.length > 0 && v.length <= 1024
const texts = (v: unknown): v is string[] => Array.isArray(v) && v.length <= 1024 && v.every(text)
const amount = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v) && v >= 0
const optional = (v: unknown) => v === null || amount(v)
const target = (v: unknown) => object(v) && [v.targetId, v.metric, v.statistic, v.unit].every(text)
  && (v.comparator === 'gte' || v.comparator === 'lte') && Number.isFinite(v.threshold)
const units: Record<string, Conflict['unit']> = { rtt: 'ms', loss: 'ratio', throughput: 'bps' }
const goalRow = (v: unknown): v is Record<string, any> => object(v) && text(v.demandId)
  && ['rtt', 'loss', 'throughput'].includes(v.metric) && v.unit === units[v.metric]
const utc = (v: unknown) => text(v) && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|\+00:00)$/.test(v) && Number.isFinite(Date.parse(v))
function invalid(): never { throw new Error('workspace_response_invalid') }

function parseRelaxation(option: Record<string, any>) {
  const relaxed = option.reason === 'relaxed_targets'
  if (!relaxed) {
    if (option.managementGoals !== undefined || option.impact !== undefined) invalid()
    return
  }
  validateManagementGoals(option.managementGoals, option.serviceDemands)
  const goals = option.managementGoals
  if (!Array.isArray(option.impact) || !option.impact.length || option.impact.length > 3072 || !option.impact.every((row: unknown) => {
    if (!goalRow(row) || ![row.from, row.to, row.limit].every(amount)) return false
    const goal = goals.targets.find(item => item.demandId === row.demandId && item.metric === row.metric)
    if (!goal || goal.threshold !== row.to || goal.limit !== row.limit || goal.priority !== row.priority) return false
    return row.metric === 'throughput' ? row.limit <= row.to && row.to < row.from : row.from < row.to && row.to <= row.limit
  })) invalid()
}

function parseAssessment(value: unknown, catalog: DemandCatalog): Assessment {
  if (!object(value) || !['feasible', 'infeasible', 'unknown'].includes(value.status) || !texts(value.reasons)
    || ![value.requestedBps, value.capacityBps, value.shortfallBps, value.slotLimit].every(optional)
    || !amount(value.demandCount) || !Array.isArray(value.alternatives) || value.alternatives.length > 16) invalid()
  if (value.paths !== undefined && (!object(value.paths) || !Object.values(value.paths).every(p =>
    object(p) && ['maintain','adjust','negotiate','unknown'].includes(p.status) && texts(p.reasons)
    && (p.gnbId===null || text(p.gnbId)) && (p.applicationSite===null || text(p.applicationSite))
    && [p.minimumRttMs,p.selectedRttMs,p.echoLossRatio,p.measuredP95RttMs ?? null].every(optional)))) invalid()
  if (value.conflicts !== undefined && (!Array.isArray(value.conflicts) || value.conflicts.length > 3072 || !value.conflicts.every(row =>
    goalRow(row) && text(row.reason) && amount(row.required) && optional(row.available)))) invalid()
  for (const option of value.alternatives) {
    if (!object(option) || ![option.totalBps, option.costBps, option.utility].every(amount) || !text(option.reason)
      || !object(option.targets)
      || !Object.values(option.targets).every(list => Array.isArray(list) && list.length <= 64 && list.every(target))) invalid()
    validateServiceDemands(option.serviceDemands, catalog)
    parseRelaxation(option)
  }
  return value as Assessment
}

function parseOffer(value: unknown, catalog: DemandCatalog): Offer {
  if (!object(value) || !text(value.offerId) || !text(value.revision) || !text(value.createdAt)
    || !['pending', 'accepted', 'rejected', 'superseded', 'expired'].includes(value.status)
    || !(value.choice === null || amount(value.choice))
    || !object(value.terms) || !texts(value.terms.negotiableIds) || !optional(value.terms.budgetBps)) invalid()
  if (![value.expiresAt, value.terms.expiresAt].every(v => v === undefined || v === null || utc(v))) invalid()
  parseAssessment(value.terms, catalog)
  return value as Offer
}

const post = (path: string, catalog: DemandCatalog, draft: DemandDraft, extra: object) =>
  workspaceRequest(path, { method: 'POST', body: JSON.stringify({ cityId: catalog.cityDefinitionRef.cityId,
    runId: draft.scenarioRunId, expectedRevision: draft.revision, ...extra }) })

export const settleIntent = async (catalog: DemandCatalog, draft: DemandDraft, offerId: string, choice: number | null) => {
  await post(api.settleIntent, catalog, draft, { offerId, choice })
}

/** Rejects the offer left on an older draft: demands stay unchanged and nothing is re-evaluated. */
export const keepOriginalDemands = async (catalog: DemandCatalog, draft: DemandDraft) => {
  for (const offer of await readNegotiations(catalog, draft))
    if (offer.status === 'pending' && offer.revision === draft.revision) await settleIntent(catalog, draft, offer.offerId, null)
}

export const readNegotiations =async (catalog: DemandCatalog, draft: DemandDraft, signal?: AbortSignal) => {
  const value = await workspaceRequest(withQuery(api.negotiations,
    { cityId: catalog.cityDefinitionRef.cityId, runId: draft.scenarioRunId }), { signal })
  if (!object(value) || !Array.isArray(value.items) || value.items.length > 50) invalid()
  return value.items.map(item => parseOffer(item, catalog))
}
