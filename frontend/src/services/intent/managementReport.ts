const statuses = ['met', 'violated', 'unknown', 'pending'] as const

function invalid(): never { throw new Error('assurance_response_invalid') }
const object = (v: unknown): Record<string, unknown> => v !== null && typeof v === 'object' && !Array.isArray(v) ? v as Record<string, unknown> : invalid()
const array = (v: unknown): unknown[] => Array.isArray(v) ? v : invalid()
const text = (v: unknown) => typeof v === 'string' && v.length > 0 && v.length <= 256 ? v : invalid()
const texts = (v: unknown) => array(v).map(text)
const count = (v: unknown) => typeof v === 'number' && Number.isSafeInteger(v) && v >= 0 ? v : invalid()
const nullable = <T>(v: unknown, read: (value: unknown) => T) => v === null || v === undefined ? null : read(v)
const nonnegative = (v: unknown) => typeof v === 'number' && Number.isFinite(v) && v >= 0 ? v : invalid()
const flag = (v: unknown) => typeof v === 'boolean' ? v : invalid()
const one = <T extends string>(v: unknown, values: readonly T[]) => values.includes(v as T) ? v as T : invalid()
const prose = (v: unknown) => typeof v === 'string' && v.length > 0 ? v.slice(0, 2000) : undefined

function parseDiagnosis(value: unknown) {
  const item = object(value)
  return {
    code: text(item.code), summary: text(item.summary), targetIds: texts(item.targetIds),
    evidence: Object.entries(object(item.evidence)).flatMap(([key, raw]) =>
      typeof raw === 'number' && Number.isFinite(raw) || typeof raw === 'string' ? [{ key, value: raw }]
        : Array.isArray(raw) ? [{ key, value: raw.filter(row => typeof row === 'string').join(',') }] : []),
  }
}

export function parseAssuranceDemands(value: unknown) {
  return Object.entries(object(value)).map(([id, raw]) => {
    const row = object(raw)
    return {
      id: text(id),
      status: one(row.status, statuses),
      reasons: texts(row.reasons),
      breaches: count(row.consecutiveBreaches),
      ageSeconds: nullable(row.evidence, evidence => nonnegative(object(evidence).ageSeconds)),
      values: row.evidence === null ? [] : array(object(row.evidence).values).map(entry => {
        const metric = object(entry)
        return {
          id: text(metric.targetId), metric: text(metric.metric), unit: text(metric.unit),
          direction: nullable(metric.direction, text),
          threshold: nonnegative(metric.threshold), comparator: one(metric.comparator, ['lte', 'gte']),
          value: nullable(metric.value, nonnegative), met: nullable(metric.met, flag),
        }
      }),
      targets: array(row.targets ?? []).map(entry => {
        const target = object(entry)
        return { id: text(target.targetId), metric: text(target.metric), incident: nullable(target.incident, text),
          direction: nullable(target.direction, text), breaches: count(target.consecutiveBreaches ?? 0),
          passes: count(target.consecutiveMet ?? 0) }
      }),
      diagnosis: array(row.diagnosis ?? []).map(parseDiagnosis),
    }
  })
}

export type AssuranceDemand = ReturnType<typeof parseAssuranceDemands>[number]
export interface AssuranceSnapshot { status: typeof statuses[number]; needsRenegotiation: boolean; demands: AssuranceDemand[] }

function parseSnapshot(value: unknown): AssuranceSnapshot {
  const row = object(value)
  return { status: one(row.status, statuses), needsRenegotiation: flag(row.needsRenegotiation), demands: parseAssuranceDemands(row.demands) }
}

function parseTaskPlan(value: unknown) {
  const plan = object(value)
  return {
    status: text(plan.status), summary: prose(plan.summary),
    blockedBy: texts(object(plan.action).blockedBy),
    replanned: texts(object(plan.replan).demandIds),
    subintents: array(plan.subintents).map(entry => {
      const row = object(entry)
      return { id: String(row.id), demandId: text(row.demandId), serviceId: nullable(row.serviceId, text),
        priority: nullable(row.priority, count), evidenceStatus: text(row.evidenceStatus), violations: texts(row.violations), taskIds: array(row.taskIds).map(id => String(id)) }
    }),
    tasks: Object.entries(object(plan.tasks)).map(([id, entry]) => {
      const task = object(entry)
      return { id, kind: text(task.kind), demandId: nullable(task.demandId, text), agentId: nullable(task.agentId, text),
        capability: nullable(task.capability, text), dependsOn: array(task.dependsOn).map(key => String(key)),
        status: text(task.status), reason: nullable(task.reason, text), assessment: nullable(task.assessment, text), reused: task.reused === true }
    }),
  }
}

export type TaskPlan = ReturnType<typeof parseTaskPlan>

function parseChange(value: unknown) {
  const row = object(value)
  const amount = (v: unknown) => typeof v === 'number' && Number.isFinite(v) ? v : null
  return {
    deployment: text(row.deployment), nfType: nullable(row.nfType, text), siteId: nullable(row.siteId, text),
    previousReplicas: count(row.previousReplicas), replicas: count(row.replicas),
    estimatedCostDelta: amount(row.estimatedCostDelta), costBefore: amount(row.costBefore), costAfter: amount(row.costAfter),
  }
}

function parseImpact(value: unknown) {
  const row = object(value)
  return { beforeMetRatio: nullable(row.beforeMetRatio, nonnegative), afterMetRatio: nullable(row.afterMetRatio, nonnegative),
    reason: nullable(row.reason, text) }
}

export interface ManagementDecision {
  id: string; phase: string; action?: string; reason?: string; outcome?: string; rollback?: string; taskPlan?: TaskPlan
  errorCode?: string; failedPhase?: string; compensation?: string; demandIds?: string[]
  change?: ReturnType<typeof parseChange>; impact?: ReturnType<typeof parseImpact>
}

export interface ManagementReport {
  roundId: string; revision: string; intentId?: string
  baseline: AssuranceSnapshot | null; final: AssuranceSnapshot | null
  decisions: ManagementDecision[]
  status: string; needsRenegotiation: boolean; stopReason?: string
}

function parseDecision(value: unknown): ManagementDecision {
  const row = object(value)
  let taskPlan: TaskPlan | undefined
  try { if (row.taskPlan) taskPlan = parseTaskPlan(row.taskPlan) } catch { taskPlan = undefined }
  const optional = <T>(v: unknown, read: (value: unknown) => T) => { try { return nullable(v, read) ?? undefined } catch { return undefined } }
  const action = prose(row.action), reason = prose(row.reason), outcome = prose(row.outcome), rollback = prose(row.rollback)
  const errorCode = prose(row.errorCode), failedPhase = prose(row.failedPhase), compensation = prose(row.compensation)
  const demandIds = optional(row.demandIds, texts), change = optional(row.change, parseChange), impact = optional(row.impact, parseImpact)
  return { id: text(row.id), phase: text(row.phase), ...(action && { action }), ...(reason && { reason }),
    ...(outcome && { outcome }), ...(rollback && { rollback }), ...(taskPlan && { taskPlan }),
    ...(errorCode && { errorCode }), ...(failedPhase && { failedPhase }), ...(compensation && { compensation }),
    ...(demandIds && { demandIds }), ...(change && { change }), ...(impact && { impact }) }
}

export function parseManagementReport(value: unknown): ManagementReport | undefined {
  if (value === undefined || value === null) return undefined
  try {
    const row = object(value)
    const stopReason = prose(row.stopReason)
    return {
      ...(stopReason && { stopReason }),
      roundId: text(row.roundId), revision: text(row.revision), intentId: nullable(row.intentId, text) ?? undefined,
      baseline: nullable(row.baseline, parseSnapshot), final: nullable(row.final, parseSnapshot),
      decisions: array(row.decisions).slice(-100).map(parseDecision),
      status: text(row.status), needsRenegotiation: flag(row.needsRenegotiation),
    }
  } catch { return undefined }
}
