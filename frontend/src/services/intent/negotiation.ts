import { api, withQuery } from '../apiPaths'
import { validateServiceDemands, workspaceRequest, type DemandCatalog, type DemandDraft, type ServiceDemand } from './cityDemandWorkspace'
import type { QualityTarget } from './understanding'

export interface Alternative {
  serviceDemands: ServiceDemand[]; totalBps: number; costBps: number; utility: number; reason: string
  targets: Record<string, QualityTarget[]>
}
export interface Assessment {
  paths?: Record<string, {
    status: 'maintain' | 'adjust' | 'negotiate' | 'unknown'; reasons:string[]
    gnbId:string|null; applicationSite:string|null; deploy:boolean
    minimumRttMs:number|null; bestRttMs:number|null; echoLossRatio:number|null
  }>
  status: 'feasible' | 'infeasible' | 'unknown'; reasons: string[]; requestedBps: number | null; capacityBps: number | null
  shortfallBps: number | null; demandCount: number; slotLimit: number | null; alternatives: Alternative[]
}
export interface Offer {
  offerId: string; revision: string; status: 'pending' | 'accepted' | 'rejected' | 'superseded'; choice: number | null; createdAt: string
  terms: Assessment & { negotiableIds: string[]; budgetBps: number | null }
}
export interface Terms { negotiableIds: string[]; budgetBps: number | null }

const object = (v: unknown): v is Record<string, any> => v !== null && typeof v === 'object' && !Array.isArray(v)
const text = (v: unknown): v is string => typeof v === 'string' && v.length > 0 && v.length <= 1024
const texts = (v: unknown): v is string[] => Array.isArray(v) && v.length <= 1024 && v.every(text)
const amount = (v: unknown): v is number => typeof v === 'number' && Number.isFinite(v) && v >= 0
const optional = (v: unknown) => v === null || amount(v)
const target = (v: unknown) => object(v) && [v.targetId, v.metric, v.statistic, v.unit].every(text)
  && (v.comparator === 'gte' || v.comparator === 'lte') && Number.isFinite(v.threshold)
function invalid(): never { throw new Error('workspace_response_invalid') }

function parseAssessment(value: unknown, catalog: DemandCatalog): Assessment {
  if (!object(value) || !['feasible', 'infeasible', 'unknown'].includes(value.status) || !texts(value.reasons)
    || ![value.requestedBps, value.capacityBps, value.shortfallBps, value.slotLimit].every(optional)
    || !amount(value.demandCount) || !Array.isArray(value.alternatives) || value.alternatives.length > 16) invalid()
  if (value.paths !== undefined && (!object(value.paths) || !Object.values(value.paths).every(p =>
    object(p) && ['maintain','adjust','negotiate','unknown'].includes(p.status) && texts(p.reasons)
    && (p.gnbId===null || text(p.gnbId)) && (p.applicationSite===null || text(p.applicationSite))
    && typeof p.deploy==='boolean' && [p.minimumRttMs,p.bestRttMs,p.echoLossRatio].every(optional)))) invalid()
  for (const option of value.alternatives) {
    if (!object(option) || ![option.totalBps, option.costBps, option.utility].every(amount) || !text(option.reason)
      || !object(option.targets)
      || !Object.values(option.targets).every(list => Array.isArray(list) && list.length <= 64 && list.every(target))) invalid()
    validateServiceDemands(option.serviceDemands, catalog)
  }
  return value as Assessment
}

function parseOffer(value: unknown, catalog: DemandCatalog): Offer {
  if (!object(value) || !text(value.offerId) || !text(value.revision) || !text(value.createdAt)
    || !['pending', 'accepted', 'rejected', 'superseded'].includes(value.status)
    || !(value.choice === null || amount(value.choice))
    || !object(value.terms) || !texts(value.terms.negotiableIds) || !optional(value.terms.budgetBps)) invalid()
  parseAssessment(value.terms, catalog)
  return value as Offer
}

const post = (path: string, catalog: DemandCatalog, draft: DemandDraft, extra: object) =>
  workspaceRequest(path, { method: 'POST', body: JSON.stringify({ cityId: catalog.cityDefinitionRef.cityId,
    runId: draft.scenarioRunId, expectedRevision: draft.revision, ...extra }) })

export const evaluateIntent = async (catalog: DemandCatalog, draft: DemandDraft, terms: Terms) =>
  parseAssessment(await post(api.evaluateIntent, catalog, draft, terms), catalog)

export const negotiateIntent = async (catalog: DemandCatalog, draft: DemandDraft, terms: Terms) => {
  await post(api.negotiateIntent, catalog, draft, terms)
}

export const settleIntent = async (catalog: DemandCatalog, draft: DemandDraft, offerId: string, choice: number | null) => {
  await post(api.settleIntent, catalog, draft, { offerId, choice })
}

export const readNegotiations = async (catalog: DemandCatalog, draft: DemandDraft, signal?: AbortSignal) => {
  const value = await workspaceRequest(withQuery(api.negotiations,
    { cityId: catalog.cityDefinitionRef.cityId, runId: draft.scenarioRunId }), { signal })
  if (!object(value) || !Array.isArray(value.items) || value.items.length > 50) invalid()
  return value.items.map(item => parseOffer(item, catalog))
}
