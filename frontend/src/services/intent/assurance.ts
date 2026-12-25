import { api, withQuery } from '../apiPaths'
import { workspaceRequest } from './cityDemandWorkspace'

export type Mode = 'automatic' | 'manual'

const statuses = ['met', 'violated', 'unknown', 'pending'] as const
const assessments = ['feasible', 'infeasible', 'unknown'] as const
const freshness = ['fresh', 'stale', 'unknown'] as const
const modes = ['automatic', 'manual'] as const

function invalid(): never { throw new Error('assurance_response_invalid') }
const object = (v: unknown): Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v) ? v as Record<string, unknown> : invalid()
const array = (v: unknown): unknown[] => Array.isArray(v) ? v : invalid()
const text = (v: unknown) => typeof v === 'string' && v.length > 0 && v.length <= 256 ? v : invalid()
const texts = (v: unknown) => array(v).map(text)
const flag = (v: unknown) => typeof v === 'boolean' ? v : invalid()
const count = (v: unknown) => typeof v === 'number' && Number.isSafeInteger(v) && v >= 0 ? v : invalid()
const nullable = <T>(v: unknown, read: (value: unknown) => T) => v === null || v === undefined ? null : read(v)
const nonnegative = (v: unknown) => typeof v === 'number' && Number.isFinite(v) && v >= 0 ? v : invalid()
const one = <T extends string>(v: unknown, values: readonly T[]) => values.includes(v as T) ? v as T : invalid()
const entries = <T>(v: unknown, read: (row: Record<string, unknown>) => T) =>
  Object.entries(object(v)).map(([id, row]) => ({ id: text(id), ...read(object(row)) }))

export async function readAssurance(roundId: string, signal?: AbortSignal) {
  const value = object(await workspaceRequest(withQuery(api.networkState, { roundId }), { signal }))
  if (value.roundId !== roundId) invalid()
  const assurance = object(value.assurance), metadata = object(value.metadata), capacity = object(metadata.capacity)
  return {
    mode: one(value.mode, modes),
    status: one(assurance.status, statuses),
    needsRenegotiation: flag(assurance.needsRenegotiation),
    demands: entries(assurance.demands, row => ({
      status: one(row.status, statuses),
      reasons: texts(row.reasons),
      breaches: count(row.consecutiveBreaches),
      ageSeconds: nullable(row.evidence, evidence => nonnegative(object(evidence).ageSeconds)),
      values: row.evidence === null ? [] : array(object(row.evidence).values).map(entry => {
        const metric = object(entry)
        return {
          id: text(metric.targetId), metric: text(metric.metric), unit: text(metric.unit),
          threshold: nonnegative(metric.threshold), comparator: one(metric.comparator, ['lte', 'gte']),
          value: nullable(metric.value, nonnegative), met: nullable(metric.met, flag),
        }
      }),
    })),
    metrics: entries(metadata.metrics, row => ({ status: one(row.status, freshness), ageSeconds: nullable(row.ageSeconds, nonnegative) })),
    resources: Object.entries(object(metadata.resources)).map(([kind, status]) => ({ kind: text(kind), status: one(status, freshness) })),
    nodeStatus: one(capacity.status, freshness),
    nodesTruncated: flag(capacity.truncated),
    nodes: array(capacity.items).map(item => {
      const node = object(item), allocatable = object(node.allocatable)
      return { name: text(node.name), ready: nullable(node.ready, flag), cpu: nullable(allocatable.cpu, text), memory: nullable(allocatable.memory, text) }
    }),
    reviews: array(value.agentReviews).map(item => {
      const review = object(item), evidence = object(review.evidence)
      return {
        sender: text(review.sender),
        assessment: one(review.assessment, assessments),
        reasons: texts(review.reasons),
        total: count(evidence.total),
        items: array(evidence.items).map(entry => {
          const row = object(entry)
          return { id: nullable(row.id, text), assessment: one(row.assessment, assessments), reasons: texts(row.reasons) }
        }),
      }
    }),
    memory: array(value.memory).map(item => {
      const row = object(item)
      return { action: text(row.action), samples: count(row.samples), improved: count(row.improved), regressed: count(row.regressed), met: count(row.met) }
    }),
  }
}

export type Assurance = Awaited<ReturnType<typeof readAssurance>>

export async function setAgentMode(roundId: string, mode: Mode) {
  const value = object(await workspaceRequest(api.agentControl, { method: 'POST', body: JSON.stringify({ roundId, mode }) }))
  if (value.roundId !== roundId || value.mode !== mode) invalid()
}
