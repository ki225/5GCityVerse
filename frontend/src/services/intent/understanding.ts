import { api } from '../apiPaths'
import { validateServiceDemands, workspaceRequest, type DemandCatalog, type ServiceDemand } from './cityDemandWorkspace'

export interface QualityTarget {
  targetId: string; metric: string; statistic: string; comparator: 'gte' | 'lte'; threshold: number; unit: string
  direction: string; windowMs: number; measurementDefinitionRef: string
}
export interface Understanding {
  status: 'ready' | 'clarify'
  serviceDemands: ServiceDemand[]
  questions: string[]
  assumptions: string[]
  constraints: Array<{ demandId: string; preference: 'hard' | 'negotiable' }>
  targets: Record<string, QualityTarget[]>
}

const object = (v: unknown): v is Record<string, any> => v !== null && typeof v === 'object' && !Array.isArray(v)
const text = (v: unknown): v is string => typeof v === 'string' && v.length > 0 && v.length <= 1024
const texts = (v: unknown): v is string[] => Array.isArray(v) && v.length <= 1024 && v.every(text)
const target = (v: unknown): v is QualityTarget => object(v)
  && [v.targetId, v.metric, v.statistic, v.unit, v.direction, v.measurementDefinitionRef].every(text)
  && (v.comparator === 'gte' || v.comparator === 'lte') && Number.isFinite(v.threshold) && Number.isFinite(v.windowMs) && v.windowMs > 0
function invalid(): never { throw new Error('workspace_response_invalid') }

function parseUnderstanding(value: unknown, catalog: DemandCatalog): Understanding {
  if (!object(value) || !texts(value.questions) || !texts(value.assumptions)) invalid()
  const { status, questions, assumptions, serviceDemands, constraints, targets } = value
  if (status === 'clarify') {
    if (!questions.length) invalid()
    return { status, questions, assumptions, serviceDemands: [], constraints: [], targets: {} }
  }
  if (status !== 'ready' || questions.length) invalid()
  validateServiceDemands(serviceDemands, catalog)
  if (!serviceDemands.length || !Array.isArray(constraints) || constraints.length !== serviceDemands.length || !object(targets)) invalid()
  for (const { demandId } of serviceDemands) {
    const matches = constraints.filter(c => object(c) && c.demandId === demandId)
    if (matches.length !== 1 || !['hard', 'negotiable'].includes(matches[0].preference)) invalid()
    const list: unknown = Object.prototype.hasOwnProperty.call(targets, demandId) ? targets[demandId] : undefined
    if (!Array.isArray(list) || list.length > 64 || !list.every(target)) invalid()
  }
  return { status, questions, assumptions, serviceDemands, constraints, targets }
}

export const understandIntent = async (catalog: DemandCatalog, input: string, signal?: AbortSignal) =>
  parseUnderstanding(await workspaceRequest(api.understandIntent, { method: 'POST', signal,
    body: JSON.stringify({ cityId: catalog.cityDefinitionRef.cityId, cityDefinitionRef: catalog.cityDefinitionRef, text: input }) }), catalog)
