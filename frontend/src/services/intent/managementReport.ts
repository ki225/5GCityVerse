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

function parseValue(entry: unknown) {
  const metric = object(entry)
  return {
    id: text(metric.targetId), metric: text(metric.metric), unit: text(metric.unit),
    direction: nullable(metric.direction, text),
    threshold: nonnegative(metric.threshold), comparator: one(metric.comparator, ['lte', 'gte']),
    value: nullable(metric.value, nonnegative), met: nullable(metric.met, flag),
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
      sequence: nullable(row.evidence, evidence => nullable(object(evidence).sequence, count)),
      observedAt: nullable(row.evidence, evidence => nullable(object(evidence).observedAt, nonnegative)),
      values: row.evidence === null ? [] : array(object(row.evidence).values).map(parseValue),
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

// 本機回報契約（非 3GPP 資料型別）：回合內的決策前後量測。
function parseMeasured(value: unknown) {
  return array(value).map(entry => {
    const row = object(entry)
    return { demandId: text(row.demandId), comparable: flag(row.comparable), metrics: array(row.metrics).map(item => {
      const metric = object(item)
      return { metric: text(metric.metric), direction: nullable(metric.direction, text), target: nonnegative(metric.target),
        before: nullable(metric.before, nonnegative), after: nullable(metric.after, nonnegative),
        metBefore: nullable(metric.metBefore, flag), metAfter: nullable(metric.metAfter, flag) }
    }) }
  })
}

// 本機回報契約（非 3GPP 資料型別）：實驗清理時的 NF 副本還原結果。
const parseRestores = (value: unknown) => array(value).map(entry => {
  const row = object(entry)
  return { deployment: text(row.deployment), replicas: count(row.replicas),
    status: one(row.status, ['restored', 'blocked'] as const), reason: prose(row.reason) }
})

// 本機回報契約（非 3GPP 資料型別）：回復失敗的固定分類代碼，不含原始錯誤訊息。
function parseRollbackFailure(value: unknown) {
  const row = object(value)
  return { step: text(row.step), category: text(row.category),
    routesRestored: row.routesRestored === true, retried: row.retried === true }
}

// 本機回報契約（非 3GPP 資料型別）：決策時間線的白名單欄位。
const parseSeconds = (value: unknown) => Object.fromEntries(Object.entries(object(value)).map(([phase, v]) => [phase, nonnegative(v)])) as Record<string, number | undefined>
const parseRoles = (value: unknown) => array(value).map(entry => {
  const row = object(entry)
  return { role: text(row.role), reason: prose(row.reason), assessment: one(row.assessment, ['feasible', 'infeasible', 'unknown'] as const) }
})
function parseDelegation(value: unknown) {
  const row = object(value)
  return { agent: text(row.agent), action: text(row.action),
    state: one(row.state, ['sent', 'accepted', 'completed', 'rejected', 'escalated', 'cancelled'] as const) }
}
function parseCommand(value: unknown) {
  const row = object(value)
  return { kind: text(row.kind), deployment: text(row.deployment), replicas: count(row.replicas), readyReplicas: nullable(row.readyReplicas, count) }
}

// 本機回報契約（非 3GPP 資料型別）：各 RTT 未達標需求的延遲線索；缺值保持 null。
function parseDelay(value: unknown) {
  return Object.entries(object(value)).map(([demandId, entry]) => {
    const row = object(entry), peers = object(row.peers)
    const signed = (v: unknown) => typeof v === 'number' && Number.isFinite(v) ? v : invalid()
    return { demandId: text(demandId), observedP95Ms: nonnegative(row.observedP95Ms), thresholdMs: nonnegative(row.thresholdMs),
      modeledRttMs: nullable(row.modeledRttMs, nonnegative), excessOverModelMs: nullable(row.excessOverModelMs, signed),
      modeledHeadroomMs: nullable(row.modeledHeadroomMs, signed), modeledBestPathGainMs: nullable(row.modeledBestPathGainMs, signed),
      scope: one(row.scope, ['shared_across_upfs', 'shared_same_upf', 'no_other_ue_missing', 'unknown'] as const),
      peers: { same: count(peers.sameUpfViolated ?? 0), other: count(peers.otherUpfViolated ?? 0),
        unknown: count(peers.unknownUpfViolated ?? 0),
        met: count(peers.sameUpfMet ?? 0) + count(peers.otherUpfMet ?? 0) + count(peers.unknownUpfMet ?? 0) },
      dropDirections: nullable(row.dropDirections, v => array(v).map(d => one(d, ['ul', 'dl'] as const))),
      gnbDrops: nullable(row.gnbDrops, flag), host: one(row.host, ['contended', 'not_flagged', 'unobserved'] as const) }
  })
}

export interface ManagementDecision {
  delayAttribution?: ReturnType<typeof parseDelay>
  phaseSeconds?: ReturnType<typeof parseSeconds>; roles?: ReturnType<typeof parseRoles>
  delegation?: ReturnType<typeof parseDelegation>; command?: ReturnType<typeof parseCommand>
  rollbackFailure?: ReturnType<typeof parseRollbackFailure>
  source?: 'model' | 'guard' | 'unflagged'; manualApproval?: boolean; measured?: ReturnType<typeof parseMeasured>
  movedUes?: string[]; previousUpfs?: Record<string, string>; rollbackReplicas?: number; rollbackPending?: true; rollbackRetried?: true
  id: string; phase: string; action?: string; reason?: string; outcome?: string; rollback?: string; taskPlan?: TaskPlan
  errorCode?: string; failedPhase?: string; compensation?: string; demandIds?: string[]
  change?: ReturnType<typeof parseChange>; impact?: ReturnType<typeof parseImpact>
}

// TS 23.501 §5.7.2.6 (Aggregate Bit Rates); TS 28.312 §4.2.2、§4.2.3。狀態值與讀回欄位是本機回報契約。
function parseSessionAmbr(value: unknown) {
  const row = object(value)
  const rates = (v: unknown) => {
    const pair = object(v)
    return { uplink: nonnegative(pair.uplink), downlink: nonnegative(pair.downlink) }
  }
  return { status: one(row.status, ['pending', 'verified', 'restored', 'failed', 'blocked'] as const), requested: rates(row.requested),
    before: nullable(row.before, rates), readback: nullable(row.readback, rates), restored: nullable(row.restored, rates) }
}

// TS 23.501 §5.7.1、§5.7.2 (QoS Flow 與位元速率)。以下欄位是本機 SMF/UE/UPF 讀回的回報契約，非 3GPP 資料型別。
function parseQosReadback(value: unknown) {
  const row = object(value)
  const rates = (v: unknown) => { const pair = object(v); return { ul: nonnegative(pair.ul), dl: nonnegative(pair.dl) } }
  const ue = object(row.ue ?? {})
  return {
    reason: nullable(row.reason, text), verified: flag(row.verified), pcfConfirmed: nullable(row.pcfConfirmed, flag),
    state: nullable(row.state, text), revision: nullable(row.revision, count),
    n1Required: nullable(row.n1Required, flag), n1Confirmed: nullable(row.n1Confirmed, flag),
    n2Required: nullable(row.n2Required, flag), n2Confirmed: nullable(row.n2Confirmed, flag),
    n4Accepted: nullable(row.n4Accepted, flag), upfVerified: nullable(row.upfVerified, flag),
    sessionAmbr: nullable(row.sessionAmbrKbps, rates), upfAmbr: nullable(row.upfAmbrKbps, rates),
    rules: array(row.rules ?? []).map(entry => {
      const rule = object(entry)
      return { qfi: nullable(rule.qfi, count), fiveQi: nullable(rule.fiveQi, count), direction: nullable(rule.direction, text),
        arp: nullable(rule.arp, count), precedence: nullable(rule.precedence, count),
        maxKbps: nullable(rule.maxKbps, rates), gbrKbps: nullable(rule.gbrKbps, rates) }
    }),
    ueAmbr: nullable(ue.sessionAmbr, v => { const pair = object(v); return { ul: nonnegative(pair.uplinkKbps), dl: nonnegative(pair.downlinkKbps) } }),
    ueFlows: array(ue.flows ?? []).map(entry => { const f = object(entry); return { qfi: count(f.qfi), fiveQi: nullable(f.fiveQi, count) } }),
    uplinkPackets: nullable(ue.uplinkPackets, v => Object.entries(object(v)).map(([qfi, n]) => ({ qfi, packets: count(n) }))),
  }
}
export type QosReadback = ReturnType<typeof parseQosReadback>

function parseObservation(v: unknown) {
  const seen = object(v)
  const leg = (v: unknown) => { const s = object(v); return { receivedMbps: nullable(s.receivedMbps, nonnegative),
    seconds: nullable(s.seconds, nonnegative), targetSeconds: nullable(s.targetSeconds, nonnegative),
    packets: nullable(s.packets, count), lostPackets: nullable(s.lostPackets, count) } }
  return { status: text(seen.status), reason: nullable(seen.reason, text),
    evidenceSequence: nullable(seen.evidence, e => nullable(object(e).sequence, count)),
    values: nullable(seen.evidence, e => array(object(e).values).map(parseValue)) ?? [],
    consecutiveMet: nullable(seen.consecutiveMet, count),
    window: nullable(seen.window,v => { const w = object(v); return { sequence: count(w.sequence), ul: nullable(w.ul, leg), dl: nullable(w.dl, leg),
      rttP95Ms: nullable(w.rttP95Ms, nonnegative), probeLossRatio: nullable(w.probeLossRatio, nonnegative),
      probeSent: nullable(w.probeSent, count), probeLate: nullable(w.probeLate, count), probeUnseen: nullable(w.probeUnseen, count) } }),
    readback: nullable(seen.readback, entry => {
      const read = object(entry)
      return { state: nullable(read.state, text), upfVerified: nullable(read.upfVerified, flag),
        uplinkPackets: nullable(read.uplinkPackets, p => Object.entries(object(p)).map(([qfi, n]) => ({ qfi, packets: count(n) }))) }
    }) }
}

// 本機回報契約（非 3GPP 資料型別）：可比較的過往限速次數；格式或加總不一致即不採用任何數字。
function parseHistory(value: unknown) {
  try {
    const row = object(value)
    if (row.status === 'unavailable') return { status: 'unavailable' as const }
    one(row.status, ['observed'] as const)
    const trials = count(row.trials), measured = count(row.measured), uncertain = count(row.uncertain)
    const protectedMet = count(row.protectedMet), protectedSustained = count(row.protectedSustained)
    const protectedMetSingleWindow = count(row.protectedMetSingleWindow), backgroundMet = count(row.backgroundMet)
    if (measured + uncertain !== trials || protectedSustained + protectedMetSingleWindow !== protectedMet
      || protectedMet > measured || backgroundMet > measured) invalid()
    // 本機回報契約：可比較的第一上限回合中，其後第二上限及其量測皆經驗證者的次數。
    const followUp = nullable(row.followUp, value => {
      const item = object(value)
      const after = { measured: count(item.measured), protectedSustained: count(item.protectedSustained), backgroundMet: count(item.backgroundMet) }
      return after.measured > measured || after.protectedSustained > after.measured || after.backgroundMet > after.measured ? invalid() : after
    })
    return { status: 'observed' as const, ...(followUp && { followUp }), trials, measured, uncertain, protectedSustained, protectedMetSingleWindow,
      backgroundMet, pathTrialExcluded: count(row.pathTrialExcluded) }
  } catch { return { status: 'invalid' as const } }
}

// 本機回報契約（非 3GPP 資料型別）：多 UE 保護的套用或維持決定。
function parseSelection(value: unknown) {
  const row = object(value)
  const action = one(row.action, ['apply', 'hold'] as const)
  // 本機回報契約：cap 只在直接套用第二上限時出現。
  if (row.cap != null && (row.cap !== 'strict' || action !== 'apply')) invalid()
  return { action, ...(row.cap === 'strict' && { cap: 'strict' as const }), reason: text(row.reason),
    modelSeconds: nullable(row.modelSeconds, nonnegative), attempts: nullable(row.attempts, count),
    history: nullable(nullable(row.evidence, object)?.history, parseHistory),
    evidence: nullable(row.evidence, value => {
      const detail = object(value)
      const pressure = nullable(detail.matchingUpfDrops, object)
      const sent = nullable(detail.backgroundSenderBps, object)
      const exposure = object(object(detail.exposure).directions)
      return (['ul', 'dl'] as const).flatMap(direction => {
        const item = nullable(exposure[direction], object)
        if (!item) return []
        return [{ direction, senderBps: nullable(sent?.[direction], nonnegative),
          shortfallBps: nullable(item.protectedShortfallBps, nonnegative),
          ceiling: pressure?.direction === direction ? nullable(pressure.ipv4EgressCeilingBps, nonnegative) : null,
          egress: pressure?.direction === direction ? nullable(pressure.egressBps, nonnegative) : null,
          age: pressure?.direction === direction ? nullable(pressure.ageSeconds, nonnegative) : null }]
      })
    }) }
}

// 本機回報契約（非 3GPP 資料型別）：同一 AF 工作階段上至多一次的第二上限；maxKbps 只含作用中的方向。
function parseReplan(value: unknown) {
  const row = object(value), cap = object(row.maxKbps)
  return {
    selection: parseSelection(row.selection), status: one(row.status, ['skipped', 'applying', 'applied', 'failed'] as const),
    maxKbps: { ul: nullable(cap.ul, nonnegative), dl: nullable(cap.dl, nonnegative) }, reason: nullable(row.reason, text),
    applied: nullable(row.applied, parseQosReadback), observation: nullable(row.observation, parseObservation),
    protectedObservation: nullable(row.protectedObservation, parseObservation),
  }
}

// 本機回報契約（非 3GPP 資料型別）：單次設定檔選擇；套用只能是使用者授權的主要或替代設定檔。
function parseProfileChoice(value: unknown, allowed: string[]) {
  const row = object(value), action = one(row.action, ['apply', 'hold'] as const)
  if (action === 'hold' && row.profile !== undefined && row.profile !== null) invalid()
  return { action, ...(action === 'apply' && { profile: one(row.profile, allowed) }),
    reason: one(row.reason, ['primary_match', 'alternative_match', 'no_benefit', 'unavailable', 'stale', 'insufficient_evidence'] as const),
    modelSeconds: nullable(row.modelSeconds, nonnegative) }
}

function parseQosPolicy(value: unknown) {
  const row = object(value), requested = object(row.requested)
  const rates = (v: unknown) => { const pair = object(v); return { ul: nonnegative(pair.ul), dl: nonnegative(pair.dl) } }
  const contention = requested.trigger === 'onContention'
  // 本機策略：替代設定檔僅限單一需求（非 onContention）、主要設定檔非 session，且須與主要不同。
  const alternative = requested.agentAlternative == null ? undefined : one(requested.agentAlternative, ['data', 'interactive'] as const)
  if (alternative && (contention || requested.profile === 'session' || requested.profile === alternative)) invalid()
  if (!alternative && row.profileChoice != null) invalid()
  // 本機策略：直接選第二上限須有完整授權；直接套用後不再重新規劃。
  const direct = requested.allowDirectRetryCap
  if (direct != null && (direct !== true || !contention || requested.controller !== 'agent' || requested.retryMaxKbps == null)) invalid()
  const selection = contention ? nullable(row.selection, parseSelection) : null
  const replan = contention ? nullable(row.replan, parseReplan) : null
  if (replan?.selection.cap || selection?.cap && (direct !== true || replan)) invalid()
  return {
    ...(alternative && row.profileChoice != null && { profileChoice: parseProfileChoice(row.profileChoice, [text(requested.profile), alternative]) }),
    status: one(row.status, ['pending', 'skipped', 'applying', 'applied', 'failed', 'restored', 'terminated', 'restore_failed'] as const),
    direction: nullable(row.direction, text),
    requested: { profile: text(requested.profile), trigger: text(requested.trigger), allowGbr: flag(requested.allowGbr),
      allowPathTrial: requested.allowPathTrial === true, maxKbps: rates(requested.maxKbps), gbrKbps: nullable(requested.gbrKbps, rates),
      ...(alternative && { agentAlternative: alternative }),
      ...(contention && { targetDemandId: text(requested.targetDemandId), protectedDemandId: text(requested.protectedDemandId),
        controller: one(requested.controller, ['fixed', 'agent'] as const), retryMaxKbps: nullable(requested.retryMaxKbps, rates), ...(direct === true && { allowDirectRetryCap: true as const }) }) },
    reason: nullable(row.reason, text), uncertain: row.uncertain === true,
    applied: nullable(row.applied, parseQosReadback), restored: nullable(row.restored, parseQosReadback),
    failure: nullable(row.failure, parseQosReadback), restoreFailure: nullable(row.restoreFailure, parseQosReadback),
    observation: nullable(row.observation, parseObservation),
    releaseObservation: nullable(row.releaseObservation, value => {
      const item = object(value)
      return { background: one(item.background, statuses), protected: one(item.protected, statuses),
        consecutiveMet: count(item.consecutiveMet) }
    }),
    ...(contention && { pathTrialReady: row.pathTrialReady === true, selection,
      protectedObservation: nullable(row.protectedObservation, parseObservation), replan }),
  }
}

// 本機回報契約（非 3GPP 資料型別）：啟動前增開 UPF 的摘要。
function parseStartup(value: unknown) {
  const row = object(value)
  const legs = (v: unknown) => { const pair = object(v); return { ul: nullable(pair.ul, nonnegative), dl: nullable(pair.dl, nonnegative) } }
  return {
    strategy: one(row.strategy, ['fixed', 'model'] as const),
    status: one(row.status, ['not_activated', 'pending', 'applied', 'skipped', 'failed', 'unknown'] as const),
    reason: nullable(row.reason, text), projectedBps: nullable(row.projectedBps, legs), limitBps: nullable(row.limitBps, legs),
    assigned: nullable(row.assigned, count), costBefore: nullable(row.costBefore, nonnegative), costAfter: nullable(row.costAfter, nonnegative),
    cleanup: nullable(row.cleanup, v => one(v, ['restored', 'blocked', 'unknown'] as const)),
  }
}

// TS 29.244 §6.2.2 (Heartbeat)、§6.2.6 (PFCP Association Setup)。欄位與狀態值是本機回報契約，非 3GPP 資料型別。
function parseUpfHealth(value: unknown) {
  const row = object(value)
  // 本機策略：欄位缺漏不等於回報 null，整列不採用。
  const known = <T>(v: unknown, read: (value: unknown) => T) => v === null ? null : read(v)
  return {
    upf: text(row.upf), source: one(row.source, ['native-smf'] as const), observedAt: known(row.observedAt, nonnegative),
    status: one(row.status, ['associated', 'suspect', 'association_lost', 'recovering', 'unknown'] as const),
    samples: count(row.samples), sessionCount: known(row.sessionCount, count), accepting: known(row.accepting, flag),
    lossObserved: flag(row.lossObserved),
  }
}

// 本機回報契約（非 3GPP 資料型別）：回合結束時仍保留的量測窗口判定次數；重複需求會重複加總，整份不採用。
function parseWindowOutcomes(value: unknown) {
  const rows = array(value).map(entry => {
    const row = object(entry)
    return { demandId: text(row.demandId), met: count(row.met), violated: count(row.violated),
      unknown: count(row.unknown), unprobed: count(row.unprobed) }
  })
  return new Set(rows.map(row => row.demandId)).size === rows.length ? rows : invalid()
}

// 本機回報契約（非 3GPP 資料型別）：回合結束時的資料面快取樣本，時間為 epoch 秒。任一欄缺漏或格式錯誤即整段不採用。
// QFI 依 TS 23.501 §5.7.1，5QI 依 §5.7.4；取樣、原因代碼與封包計數欄位是本機契約。
function parsePlaneObservation(value: unknown) {
  // null 表示沒有證據；欄位缺漏（undefined）仍視為格式錯誤，不補零。
  const known = <T>(v: unknown, read: (value: unknown) => T) => v === null ? null : read(v)
  const code = (v: unknown) => typeof v === 'string' && /^[a-z][a-z0-9_]{0,63}$/.test(v) ? v : invalid()
  const row = object(value)
  return {
    capturedAt: nonnegative(row.capturedAt),
    upfs: array(row.upfs).map(entry => {
      const upf = object(entry)
      return { upf: text(upf.upf), observedAt: known(upf.observedAt, nonnegative), reason: known(upf.reason, code),
        seconds: known(upf.seconds, nonnegative), cpuM: known(upf.cpuM, nonnegative), memoryBytes: known(upf.memoryBytes, nonnegative),
        resourceAt: known(upf.resourceAt, nonnegative), resourceReason: known(upf.resourceReason, code),
        interfaces: array(upf.interfaces).map(item => {
          const port = object(item)
          return { name: one(port.name, ['n3', 'n6'] as const), rxBps: nonnegative(port.rxBps), txBps: nonnegative(port.txBps),
            drops: count(port.drops), errors: count(port.errors), policeDrops: known(port.policeDrops, count),
            ceilingBps: known(port.ceilingBps, nonnegative) }
        }) }
    }),
    demands: array(row.demands).map(entry => {
      const demand = object(entry)
      return { demandId: text(demand.demandId), upf: text(demand.upf), sessionId: known(demand.sessionId, count),
        flowAt: known(demand.flowAt, nonnegative), flowReason: known(demand.flowReason, code),
        flows: array(demand.flows).map(item => {
          const flow = object(item)
          return { qfi: count(flow.qfi), fiveQi: known(flow.fiveQi, count), uplinkPackets: known(flow.uplinkPackets, count) }
        }),
        rulesAt: known(demand.rulesAt, nonnegative), rulesReason: known(demand.rulesReason, code),
        installedQfis: array(demand.installedQfis).map(count) }
    }),
  }
}

export interface ManagementReport {
  observeOnly?: boolean
  planeObservation?: ReturnType<typeof parsePlaneObservation>; planeObservationInvalid?: true
  windowOutcomes?: ReturnType<typeof parseWindowOutcomes>; windowOutcomesInvalid?: true
  upfHealth?: ReturnType<typeof parseUpfHealth>[]; upfHealthInvalid?: true
  initialUpf?: { startup?: ReturnType<typeof parseStartup>; startupInvalid?: true
    strategy: string; reason: string; reused: number; assignments: { upf: string; count: number; ul?: number | null; dl?: number | null
      ceilingUl?: number | null; ceilingDl?: number | null }[] }
  qosPolicy?: ReturnType<typeof parseQosPolicy>; qosPolicyInvalid?: true
  sessionAmbr?: ReturnType<typeof parseSessionAmbr>; sessionAmbrInvalid?: true
  roundId: string; revision: string; intentId?: string
  baseline: AssuranceSnapshot | null; final: AssuranceSnapshot | null
  decisions: ManagementDecision[]
  nfRestore?: ReturnType<typeof parseRestores>; nfRestoreInvalid?: true
  cleanup?: 'pending' | 'blocked' | 'ended'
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
  const source = optional(row.source, v => one(v, ['model', 'guard', 'unflagged'] as const)), measured = optional(row.measured, parseMeasured)
  const movedUes = optional(row.movedUes, texts), rollbackReplicas = optional(row.rollbackReplicas, count)
  const rollbackFailure = optional(row.rollbackFailure, parseRollbackFailure)
  const previousUpfs = optional(row.previousUpfs, v => Object.fromEntries(Object.entries(object(v)).map(([ue, upf]) => [ue, text(upf)])))
  const phaseSeconds = optional(row.phaseSeconds, parseSeconds), roles = optional(row.roles, parseRoles)
  const delegation = optional(row.delegation, parseDelegation), command = optional(row.command, parseCommand)
  const delayAttribution = optional(row.delayAttribution, parseDelay)
  return { ...(delayAttribution && { delayAttribution }), ...(phaseSeconds && { phaseSeconds }),...(roles && { roles }), ...(delegation && { delegation }), ...(command && { command }),
    ...(rollbackFailure && { rollbackFailure }), ...(source && { source }), ...(row.manualApproval === true && { manualApproval: true }), ...(measured && { measured }),
    ...(row.rollbackPending === true && { rollbackPending: true as const }),
    // 本機回報契約（非 3GPP 資料型別）：回復在暫時性錯誤後重試一次才成功。
    ...(row.rollbackRetried === true && { rollbackRetried: true as const }),
    ...(movedUes && { movedUes }), ...(previousUpfs && { previousUpfs }), ...(rollbackReplicas !== undefined && { rollbackReplicas }),
    id: text(row.id), phase: text(row.phase), ...(action && { action }),...(reason && { reason }),
    ...(outcome && { outcome }), ...(rollback && { rollback }), ...(taskPlan && { taskPlan }),
    ...(errorCode && { errorCode }), ...(failedPhase && { failedPhase }), ...(compensation && { compensation }),
    ...(demandIds && { demandIds }), ...(change && { change }), ...(impact && { impact }) }
}

export function parseManagementReport(value: unknown): ManagementReport | undefined {
  if (value === undefined || value === null) return undefined
  try {
    const row = object(value)
    const stopReason = prose(row.stopReason)
    let ambr: Pick<ManagementReport, 'sessionAmbr' | 'sessionAmbrInvalid'> = {}
    try { if (row.sessionAmbr != null) ambr = { sessionAmbr: parseSessionAmbr(row.sessionAmbr) } } catch { ambr = { sessionAmbrInvalid: true } }
    const initial = row.initialUpf == null ? null : object(row.initialUpf)
    let startup: Pick<NonNullable<ManagementReport['initialUpf']>, 'startup' | 'startupInvalid'> = {}
    try { if (initial?.startup != null) startup = { startup: parseStartup(initial.startup) } } catch { startup = { startupInvalid: true } }
    let qos: Pick<ManagementReport, 'qosPolicy' | 'qosPolicyInvalid'> = {}
    try { if (row.qosPolicy != null) qos = { qosPolicy: parseQosPolicy(row.qosPolicy) } } catch { qos = { qosPolicyInvalid: true } }
    let restore: Pick<ManagementReport, 'nfRestore' | 'nfRestoreInvalid'> = {}
    try { if (row.nfRestore != null) restore = { nfRestore: parseRestores(row.nfRestore) } } catch { restore = { nfRestoreInvalid: true } }
    let windows: Pick<ManagementReport, 'windowOutcomes' | 'windowOutcomesInvalid'> = {}
    try { if (row.windowOutcomes != null) windows = { windowOutcomes: parseWindowOutcomes(row.windowOutcomes) } } catch { windows = { windowOutcomesInvalid: true } }
    let plane: Pick<ManagementReport, 'planeObservation' | 'planeObservationInvalid'> = {}
    try { if (row.planeObservation != null) plane = { planeObservation: parsePlaneObservation(row.planeObservation) } } catch { plane = { planeObservationInvalid: true } }
    // 本機策略：逐列解析，壞列不採用並註記，不影響其他列與整份報告。
    let health: Pick<ManagementReport, 'upfHealth' | 'upfHealthInvalid'> = {}
    if (row.upfHealth != null) {
      const rows = Array.isArray(row.upfHealth) ? row.upfHealth : [null]
      const upfHealth = rows.flatMap(item => { try { return [parseUpfHealth(item)] } catch { return [] } })
      health = { upfHealth, ...(upfHealth.length < rows.length && { upfHealthInvalid: true as const }) }
    }
    return {
      ...ambr, ...qos, ...restore, ...health, ...windows, ...plane,
      ...(row.mode === 'observe_only' && { observeOnly: true }),
      cleanup: (['pending', 'blocked', 'ended'] as const).find(v => v === row.cleanup),
      ...(stopReason && { stopReason }),
      roundId: text(row.roundId), revision: text(row.revision), intentId: nullable(row.intentId, text) ?? undefined,
      baseline: nullable(row.baseline, parseSnapshot), final: nullable(row.final, parseSnapshot),
      ...(initial && { initialUpf: { ...startup, strategy: text(initial.strategy), reason: text(initial.reason), reused: count(initial.reused),
        assignments: array(initial.assignments).map(item => {
          const { upf, count: sessions, ul, dl } = object(item)
          const path = nullable(initial.pathLoads, object)?.[text(upf)]
          const ceiling = nullable(nullable(path, object)?.ceilingBps, array)
          return { upf: text(upf), count: count(sessions), ul: nullable(ul, nonnegative), dl: nullable(dl, nonnegative),
            ceilingUl: nullable(ceiling?.[0], nonnegative), ceilingDl: nullable(ceiling?.[1], nonnegative) }
        }) } }),
      decisions: array(row.decisions).slice(-100).map(parseDecision),
      status: text(row.status), needsRenegotiation: flag(row.needsRenegotiation),
    }
  } catch { return undefined }
}
