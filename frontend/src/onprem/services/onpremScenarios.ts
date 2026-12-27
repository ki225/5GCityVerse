import { api, withQuery } from '../../services/apiPaths'
import { apiBaseUrl } from '../../services/runtimeConfig';
import { sessionHeaders } from '../../services/browserSession';
import { interruptedObservationMessage } from '../../services/observation/observationError';
import { type SpatialDemand } from './city/spatialDemand';
import { SCENARIO_SLICES, SCENARIO_EVENTS, type ScenarioEvent, type ScenarioGroup } from '../../domain/scenarios';
import { nativeReceiverDirections, validatedNativeBindings, type NativeSessionBindings } from './evidence/nativeSessionBindings';
import { populationErrorMessage, PopulationHttpError } from './city/cityPopulation';
import {parseDiscussion,type DiscussionView} from '../../services/intent/discussion';
export { SCENARIO_EVENTS, type ScenarioEvent, type ScenarioGroup } from '../../domain/scenarios';
export type ScenarioStrategy = 'none';
// Fixed diagnostic fields from the full/summary receipt; never render raw errors or tokens.
const DIAGNOSTIC_CODES = new Set([
    'ue.registration_rejected', 'runtime.guard_rejected', 'runtime.unexpected_failure', 'policy.blocked',
    ...['native_upf_epoch_invalid', 'aggregate_budget_invalid', 'per_ue_budget_invalid', 'binding_malformed',
        'native_identity_mismatch', 'native_binding_unavailable', 'intent_not_reserved', 'receiver_readiness_failed',
        'receiver_readiness_timeout', 'worker_output_invalid', 'worker_record_invalid', 'worker_result_incomplete',
        'native_binding_changed', 'cleanup_unverified', 'windows_not_jointly_fresh', 'window_stale_or_incomplete',
        'receiver_socket_identity_mismatch', 'client_socket_identity_mismatch', 'iperf_cookie_mismatch', 'worker_failed',
        'worker_result_invalid', 'worker_timestamp_invalid', 'receiver_timestamp_invalid', 'window_unverified',
        'offered_load_mismatch', 'failure_persistence_failed'].map((code) => `batch.${code}`),
]);
const DIAGNOSTIC_STAGES = new Set(['preflight', 'allocating', 'registering', 'establishing_pdu',
    'verifying_connectivity', 'measuring_baseline', 'measuring_result', 'results_ready', 'unknown',
    'native_preflight', 'receiver_prepare', 'client_measurement', 'native_postflight', 'evidence_reduce', 'cleanup', 'final_freshness']);
export type ScenarioAction = {
    id: string;
    kind?: string;
    requested: boolean;
    accepted: boolean;
    installed: boolean;
    effectVerified: boolean;
    code?: string;
    stage?: string;
    phase?: string;
    observedAt?: string;
    requestedAt?: string;
};
export function diagnosticFields(action: ScenarioAction) {
    const stage = action.kind === 'traffic_failure' ? action.phase : action.stage;
    const at = action.observedAt ?? action.requestedAt;
    return { code: typeof action.code === 'string' && DIAGNOSTIC_CODES.has(action.code) ? action.code : 'unknown',
        stage: typeof stage === 'string' && DIAGNOSTIC_STAGES.has(stage) ? stage : 'unknown',
        observedAt: typeof at === 'string' && /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?(?:Z|[+-]\d{2}:\d{2})$/.test(at) && Number.isFinite(Date.parse(at)) ? at : null };
}
export type EventCounts = Record<ScenarioEvent, number>;
export type ScenarioAllocation = {
    baselineUes: number;
    events: EventCounts;
    total: number;
};
export type ScenarioRequest = Omit<ScenarioAllocation, 'total'> & {
    requestId: string;
    strategy: ScenarioStrategy;
    topologyRevision?: string;
    populationRevision?: number;
    allocationRevision?: number;
    demandGroups?: SpatialDemand[];
};
export type UeBinding = {
    scenario: ScenarioGroup;
    supi: string;
    sessionId?: string | number;
    podUid: string;
    ueIp?: string;
    tun?: string;
    upf?: string;
    slice?: string;
    generation?: number;
};
export type ReceiverMeasurement = UeBinding & {
    roundId: string;
    generation: number;
    policyRevision: number;
    source: string;
    observedAt: string | null;
    receivedUplinkMbps: number | null;
    receivedDownlinkMbps: number | null;
    rttMs: number | null;
};
export type ScenarioSnapshot = {
    directExecution?: boolean;
    releaseProof?: {networkContinuity?: 'proven' | 'unproven'};
    orchestration?: DiscussionView;
    nativeSessionBindings?: NativeSessionBindings;
    populationRevision?: number;
    lifecycle?: ScenarioLifecycle;
    agentRuntime?: {
        roundId: string;
        generation: number;
        phase: string;
        status: string;
        updatedAt: number;
        role?: string;
        tool?: string;
        model?: string;
        response_id?: string;
        cycle?: number;
        code?: string;
    };
    viewSchema?: 'cityverse.round-summary/v1';
    roundId: string | null;
    requestId?: string | null;
    generation: number | null;
    policyRevision: number;
    sequence: number;
    observedAt: string | null;
    stage: string;
    executionOutcome: 'passed' | 'failed' | 'cancelled' | null;
    cleanupStatus: string;
    cleanupProgress?: unknown;
    allocation: ScenarioAllocation;
    trafficCounts?: {
        scope: 'selected-round-ues';
        requested: number;
        selected: number;
        registered: number | null;
        pduEstablished: number | null;
        connectivityVerified: number | null;
        observedTransmitting: number | null;
        measurementScope: 'last-receiver-window' | 'unavailable';
        observedAt: string | null;
    };
    counts: {
        allocated: number | null;
        registered: number | null;
        pduEstablished: number | null;
        trafficVerified: number | null;
    };
    capabilities: {
        start?: boolean;
        staticPolicy?: boolean;
        aiPolicy?: boolean;
        reason?: string;
    };
    actions: ScenarioAction[];
    perUe: UeBinding[];
    measurements: ReceiverMeasurement[];
    errors: string[];
};
export type ScenarioLifecycle = {
    schemaVersion: 'cityverse.scenario-lifecycle/v1';
    controlState?: 'idle' | 'preparing_scenario' | 'starting_traffic' | 'baseline_measuring'
        | 'planning' | 'applying' | 'measuring' | 'optimizing' | 'settling'
        | 'steady' | 'releasing_current' | 'recovery_required' | 'shutting_down';
    controlRevision?: number;
    canSubmit?: boolean;
    userActionEligible?: boolean;
    controlBlockReason?: string | null;
    scenarioState: string;
    revision: number;
    evaluationState: string;
    orchestrationState?: 'pending' | 'running' | 'completed' | 'failed' | 'recovery_required' | 'unavailable';
    resourceState: string;
    maximumCycles: 5;
    cyclesAttempted: number;
    cyclesCompleted: number;
    stopReason: string | null;
    canSubmitEvaluation: boolean;
    submissionMode: 'start' | 'queue' | 'blocked';
};
export function selectedActiveScenario(current: ScenarioGroup, allocation?: ScenarioAllocation): ScenarioGroup {
    if (!allocation)
        return current;
    const count = (group: ScenarioGroup) => group === 'web_browsing' ? allocation.baselineUes : allocation.events[group];
    return count(current) > 0 ? current : (['web_browsing', ...SCENARIO_EVENTS] as ScenarioGroup[]).find((group) => count(group) > 0) ?? current;
}
export function freshTimestamp(value: string | null | undefined, now = Date.now()): boolean {
    if (!value)
        return false;
    const age = now - Date.parse(value);
    return Number.isFinite(age) && age >= -1000 && age <= 15000;
}
export function acceptScenarioSnapshot(current: ScenarioSnapshot | null, incoming: ScenarioSnapshot): ScenarioSnapshot {
    // The serial /current poll selects the round. Sequences start over in each round.
    if (!current || incoming.roundId !== current.roundId)
        return incoming;
    // A queue preview and the first persisted snapshot can both use sequence 1.
    if (current.stage === 'queued' && incoming.stage !== 'queued' && incoming.sequence === current.sequence)
        return incoming;
    // The SMF census can change between polls without advancing the persisted round.
    if (incoming.directExecution && current.directExecution && incoming.sequence === current.sequence
        && incoming.generation === current.generation && incoming.policyRevision === current.policyRevision
        && incoming.counts.pduEstablished !== current.counts.pduEstablished) {
        current = { ...current, counts: incoming.counts, trafficCounts: incoming.trafficCounts, perUe: incoming.perUe };
    }
    const discussion = incoming.orchestration;
    const currentDiscussion = current?.orchestration;
    if (current && incoming.sequence === current.sequence && incoming.roundId === current.roundId
        && incoming.generation === current.generation && incoming.policyRevision === current.policyRevision
        && discussion && (discussion.authorityRevision !== null
            ? discussion.authorityRevision > (currentDiscussion?.authorityRevision ?? -1)
            : !currentDiscussion || (discussion.decisionRoundId === currentDiscussion.decisionRoundId
                && ((discussion.attempt ?? 0) > (currentDiscussion.attempt ?? 0)
                    || discussion.attempt === currentDiscussion.attempt && discussion.discussionState === 'completed'
                        && currentDiscussion.discussionState !== 'completed')))) {
        return {...current,...(incoming.lifecycle?{lifecycle:incoming.lifecycle}:{}),orchestration:discussion};
    }
    if (current && incoming.sequence === current.sequence && incoming.roundId === current.roundId
        && incoming.generation === current.generation && incoming.policyRevision === current.policyRevision
        && incoming.lifecycle && incoming.lifecycle.revision > (current.lifecycle?.revision ?? -1)) {
        const progress = incoming.agentRuntime && incoming.agentRuntime.updatedAt > (current.agentRuntime?.updatedAt ?? 0);
        return { ...current, lifecycle: incoming.lifecycle, ...(progress ? { agentRuntime: incoming.agentRuntime } : {}) };
    }
    if (current && incoming.sequence === current.sequence && current.roundId === incoming.roundId
        && current.generation === incoming.generation && current.policyRevision === incoming.policyRevision
        && incoming.agentRuntime && incoming.agentRuntime.updatedAt > (current.agentRuntime?.updatedAt ?? 0)) {
        // Agent progress has its own clock; it cannot renew native evidence or its sequence.
        return { ...current, agentRuntime: incoming.agentRuntime };
    }
    if (current && incoming.sequence <= current.sequence)
        return current;
    if (current?.roundId === incoming.roundId && current.generation !== null && (incoming.generation === null || incoming.generation < current.generation))
        return current;
    if (current?.roundId === incoming.roundId && incoming.policyRevision < current.policyRevision)
        return current;
    return incoming;
}
export function roundIsReleased(snapshot: ScenarioSnapshot | null): boolean {
    return snapshot?.stage === 'idle' || (snapshot?.stage === 'completed' && snapshot.cleanupStatus === 'verified');
}
const BINDING_KEYS = ['scenario', 'supi', 'sessionId', 'podUid', 'ueIp', 'tun', 'upf'] as const;
const SCENARIO_SLICE = SCENARIO_SLICES;
function deviceBinding(binding: UeBinding, generation: number | null): boolean {
    return Boolean(binding && ['web_browsing', ...SCENARIO_EVENTS].includes(binding.scenario)
        && /^imsi-[0-9]{15}$/.test(binding.supi) && typeof binding.podUid === 'string' && binding.podUid.length > 0
        && Number.isSafeInteger(binding.generation) && binding.generation === generation
        && binding.slice === SCENARIO_SLICE[binding.scenario]
        && ['sessionId', 'ueIp', 'tun', 'upf'].every(key => !(key in binding)));
}
function bindingKey(binding: UeBinding): string | null {
    const nativeSession = Number.isSafeInteger(binding.sessionId) && Number(binding.sessionId) >= 1 && Number(binding.sessionId) <= 255;
    return ['web_browsing', ...SCENARIO_EVENTS].includes(binding.scenario)
        && BINDING_KEYS.every(key => key === 'sessionId' ? nativeSession || (typeof binding[key] === 'string' && binding[key]!.length > 0)
            : typeof binding[key] === 'string' && binding[key]!.length > 0)
        ? JSON.stringify(BINDING_KEYS.map(key => key === 'sessionId' ? String(binding[key]) : binding[key])) : null;
}
export function hasV2SessionPublication(snapshot: ScenarioSnapshot | null): boolean {
    return Boolean(snapshot && ('nativeSessionBindings' in snapshot || 'perSession' in snapshot || 'devices' in snapshot
        || ('schemaVersion' in snapshot && snapshot.schemaVersion === 'cityverse.current-state/v2')));
}
/** Evidence coverage, not a throughput/SLA verdict. Missing rows retain the requested denominator. */
const recordedReceiverTimestamp = (value: string | null | undefined) =>
    typeof value === 'string' && Number.isFinite(Date.parse(value));
export function receiverEvidenceCoverage(snapshot: ScenarioSnapshot | null, now = Date.now()) {
    const expected = snapshot?.allocation.total ?? 0;
    const empty = { expected, sessionBindings: 0, uplink: 0, downlink: 0, duplex: 0,
        missingSessionBindings: expected, missingUplink: expected, missingDownlink: expected, status: 'unknown' as 'complete' | 'unknown' };
    // A V2 session view requires its own validated proof. Never downgrade an
    // incomplete/invalid V2 publication to legacy perUe ownership evidence.
    if (!snapshot?.roundId || !Number.isSafeInteger(expected) || expected < 1
        || !recordedReceiverTimestamp(snapshot.observedAt)
        || !['measuring_baseline', 'applying_policy', 'verifying_policy', 'measuring_result', 'results_ready'].includes(snapshot.stage)) return empty;
    const native = hasV2SessionPublication(snapshot) ? validatedNativeBindings(snapshot, now) : null;
    if (native === null) return empty;
    const bindings = native;
    const nativeOwners = new Map(native.map(row => [row.supi, row]));
    const owners = new Map<string, string>(), seenOwners = new Set<string>();
    for (const binding of bindings) {
        if (seenOwners.has(binding.supi)) return empty;
        seenOwners.add(binding.supi);
        const key = bindingKey(binding);
        if (key) owners.set(binding.supi, key);
    }
    if (owners.size > expected) return empty;
    const occurrences = new Map<string, number>();
    for (const row of snapshot.measurements) occurrences.set(row.supi, (occurrences.get(row.supi) ?? 0) + 1);
    let uplink = 0, downlink = 0, duplex = 0;
    for (const row of snapshot.measurements) {
        if (occurrences.get(row.supi) !== 1 || !owners.has(row.supi) || owners.get(row.supi) !== bindingKey(row)
            || row.roundId !== snapshot.roundId || row.generation !== snapshot.generation
            || row.policyRevision !== snapshot.policyRevision || row.source !== 'receiver' || !recordedReceiverTimestamp(row.observedAt)) continue;
        // Zero is a measured rate; null is missing. Coverage never claims SLA success.
        const { ul, dl } = nativeReceiverDirections(row, nativeOwners.get(row.supi)!, now);
        uplink += Number(ul); downlink += Number(dl); duplex += Number(ul && dl);
    }
    return { expected, sessionBindings: owners.size, uplink, downlink, duplex,
        missingSessionBindings: expected - owners.size, missingUplink: expected - uplink, missingDownlink: expected - downlink,
        status: duplex === expected && owners.size === expected ? 'complete' as const : 'unknown' as const };
}
export function verifiedReceiverMeasurements(snapshot: ScenarioSnapshot | null, now = Date.now()): ReceiverMeasurement[] {
    if (!snapshot?.roundId || !recordedReceiverTimestamp(snapshot.observedAt)
        || !['measuring_baseline', 'applying_policy', 'verifying_policy', 'measuring_result', 'results_ready'].includes(snapshot.stage))
        return [];
    const native = hasV2SessionPublication(snapshot) ? validatedNativeBindings(snapshot, now) : null;
    if (native === null) return [];
    const nativeOwners = new Map(native.map(row => [row.supi, row]));
    const owners = new Map<string, UeBinding>();
    for (const binding of native) {
        const key = bindingKey(binding);
        if (!key || owners.has(binding.supi))
            return []; // ambiguous ownership is not evidence
        owners.set(binding.supi, binding);
    }
    const seen = new Set<string>();
    const result: ReceiverMeasurement[] = [];
    for (const row of snapshot.measurements) {
        const owner = owners.get(row.supi);
        if (!owner || bindingKey(owner) !== bindingKey(row) || seen.has(row.supi))
            return [];
        seen.add(row.supi);
        if (row.roundId !== snapshot.roundId || row.generation !== snapshot.generation || row.policyRevision !== snapshot.policyRevision
            || row.source !== 'receiver' || !recordedReceiverTimestamp(row.observedAt))
            continue;
        const directions = nativeReceiverDirections(row, nativeOwners.get(row.supi)!, now);
        if (!directions.ul || !directions.dl) continue;
        const rates = [row.receivedUplinkMbps, row.receivedDownlinkMbps];
        if (rates.some((value) => value !== null && (typeof value !== 'number' || !Number.isFinite(value) || value < 0)))
            continue;
        if (!rates.some((value) => value !== null && value > 0))
            continue;
        result.push(row);
    }
    return result;
}
export function parseScenarioSnapshot(value: unknown): ScenarioSnapshot {
    let s = value as ScenarioSnapshot;
    if (s?.orchestration !== undefined) s = {...s,orchestration:parseDiscussion(s.orchestration)};
    if (s && typeof s === 'object' && Array.isArray(s.actions)) {
        // Older derived traffic aggregates omitted non-actuator classification
        // flags. Keep historical evidence immutable and never infer an ACK/effect.
        s = { ...s, actions: s.actions.map((action) => action?.kind === 'traffic_aggregate'
                ? { ...action, ...(action.requested === undefined ? { requested: false } : {}),
                    ...(action.installed === undefined ? { installed: false } : {}) }
                : action) };
    }
    if (!s || typeof s !== 'object' || !(s.roundId === null || typeof s.roundId === 'string')
        || (s.viewSchema !== undefined && s.viewSchema !== 'cityverse.round-summary/v1')
        || ![s.sequence, s.policyRevision].every((n) => Number.isSafeInteger(n) && n >= 0)
        || !(s.generation === null ? ['idle', 'preflight', 'allocating', 'cleaning', 'completed', 'verification_unavailable'].includes(s.stage) : Number.isSafeInteger(s.generation) && s.generation >= 0)
        || typeof s.stage !== 'string' || typeof s.cleanupStatus !== 'string'
        || !(s.observedAt === null || (typeof s.observedAt === 'string' && Number.isFinite(Date.parse(s.observedAt))))
        || !s.allocation || !s.allocation.events || !s.counts || !s.capabilities
        || ![null, 'passed', 'failed', 'cancelled'].includes(s.executionOutcome)
        || !Array.isArray(s.perUe) || !Array.isArray(s.measurements) || !Array.isArray(s.actions)
        || s.actions.some((action) => !action || typeof action.id !== 'string' || (action.kind !== undefined && typeof action.kind !== 'string') || ['requested', 'accepted', 'installed', 'effectVerified'].some((key) => typeof action[key as keyof typeof action] !== 'boolean'))
        || !Array.isArray(s.errors) || s.errors.some((error) => typeof error !== 'string'))
        throw new Error('Invalid scenario snapshot');
    const life = s.lifecycle;
    if (life && (life.schemaVersion !== 'cityverse.scenario-lifecycle/v1' || life.maximumCycles !== 5
        || !Number.isSafeInteger(life.revision) || life.revision < 0
        || (life.controlState !== undefined && !['idle', 'preparing_scenario', 'starting_traffic',
            'baseline_measuring', 'planning', 'applying', 'measuring', 'optimizing', 'settling',
            'steady', 'releasing_current', 'recovery_required', 'shutting_down'].includes(life.controlState))
        || (life.controlRevision !== undefined && (!Number.isSafeInteger(life.controlRevision) || life.controlRevision < 0))
        || (life.canSubmit !== undefined && typeof life.canSubmit !== 'boolean')
        || (life.userActionEligible !== undefined && typeof life.userActionEligible !== 'boolean')
        || (life.controlBlockReason !== undefined && life.controlBlockReason !== null && typeof life.controlBlockReason !== 'string')
        || ([life.controlState, life.controlRevision, life.canSubmit].filter(value => value !== undefined).length % 3 !== 0)
        || !['idle', 'preparing', 'running', 'stopping', 'stopped', 'failed'].includes(life.scenarioState)
        || !['pending', 'running', 'completed', 'failed', 'cancelled'].includes(life.evaluationState)
        || (life.orchestrationState !== undefined && !['pending','running','completed','failed','recovery_required','unavailable'].includes(life.orchestrationState))
        || !['reserved', 'held', 'releasing', 'released', 'unknown'].includes(life.resourceState)
        || ![life.cyclesAttempted, life.cyclesCompleted].every((n) => Number.isSafeInteger(n) && n >= 0 && n <= 5)
        || typeof life.canSubmitEvaluation !== 'boolean' || !['start', 'queue', 'blocked'].includes(life.submissionMode)))
        throw new Error('Invalid scenario lifecycle');
    const rawCounts = [s.allocation.baselineUes, ...SCENARIO_EVENTS.map((key) => s.allocation.events[key])];
    if (!rawCounts.every((n) => Number.isSafeInteger(n) && n >= 0)
        || rawCounts.reduce((sum, n) => sum + n, 0) !== s.allocation.total
        || ['allocated', 'registered', 'pduEstablished', 'trafficVerified'].some((key) => {
            const n = s.counts[key as keyof typeof s.counts];
            return n !== null && (!Number.isSafeInteger(n) || n < 0);
        }) || (s.generation === null && (s.perUe.length > 0 || s.measurements.length > 0))
        || s.perUe.some((row) => !row || (!bindingKey(row) && !deviceBinding(row, s.generation)))
        || s.measurements.some((row) => !row || !bindingKey(row)))
        throw new Error('Invalid scenario identities or counts');
    if (s.trafficCounts !== undefined) {
        const t = s.trafficCounts;
        if (!t || t.scope !== 'selected-round-ues' || t.requested !== s.allocation.total || t.selected !== s.perUe.length
            || !['last-receiver-window', 'unavailable'].includes(t.measurementScope)
            || [t.registered, t.pduEstablished, t.connectivityVerified, t.observedTransmitting].some((n) => n !== null && (!Number.isSafeInteger(n) || n < 0 || n > t.requested))
            || (t.measurementScope === 'unavailable' && (t.observedTransmitting !== null || t.observedAt !== null))
            || (t.measurementScope === 'last-receiver-window' && (t.observedTransmitting === null || !t.observedAt || !Number.isFinite(Date.parse(t.observedAt)))))
            throw new Error('Invalid traffic participation counts');
    }
    if (s.agentRuntime !== undefined) {
        const p = s.agentRuntime;
        if (!p || p.roundId !== s.roundId || p.generation !== s.generation
            || !['plan', 'precheck', 'apply', 'postcheck', 'restore', 'restoration', 'observe', 'learn', 'cleanup', 'completed', 'failed'].includes(p.phase)
            || !['started', 'completed', 'failed'].includes(p.status)
            || !Number.isFinite(p.updatedAt) || p.updatedAt <= 0
            || (p.role !== undefined && !['planner', 'executor', 'validator'].includes(p.role))
            || (p.cycle !== undefined && (!Number.isSafeInteger(p.cycle) || p.cycle < 0 || p.cycle > 10000))
            || [p.tool, p.model, p.response_id, p.code].some((v) => v !== undefined && (typeof v !== 'string' || !/^[A-Za-z0-9_.:-]{1,160}$/.test(v)))
            || Object.keys(p).some((k) => !['roundId', 'generation', 'phase', 'status', 'updatedAt', 'role', 'tool', 'model', 'response_id', 'cycle', 'code'].includes(k)))
            throw new Error('Invalid AI progress');
    }
    return s;
}
export class ScenarioHttpError extends Error {
    readonly definitive: boolean;
    readonly code: 'ROUND_CONFLICT' | 'POPULATION_NOT_INITIALIZED' | 'POPULATION_EXHAUSTED' | 'POPULATION_REVISION_CONFLICT' | 'POPULATION_DEVICE_UNAVAILABLE' | 'infrastructure.not_configured' | null;
    readonly baselineUnavailable: boolean;
    constructor(readonly status: number, body?: unknown) {
        super(`Scenario API unavailable: HTTP ${status}`);
        const data = body && typeof body === 'object' ? body as Record<string, unknown> : null;
        this.code = status === 409 && data?.error === 'ROUND_CONFLICT' ? 'ROUND_CONFLICT'
            : ['POPULATION_NOT_INITIALIZED', 'POPULATION_EXHAUSTED', 'POPULATION_REVISION_CONFLICT', 'POPULATION_DEVICE_UNAVAILABLE'].includes(String(data?.error)) ? data!.error as typeof this.code
            : status === 503 && data?.error === 'infrastructure.not_configured' ? 'infrastructure.not_configured' : null;
        this.baselineUnavailable = this.code === 'ROUND_CONFLICT' && data?.detail === 'Fresh known-scope resource baseline is unavailable';
        this.definitive = [400, 401, 403, 404, 409, 422, 503].includes(status);
    }
}
export function scenarioErrorText(cause: unknown): string {
    if (cause == null)
        return '';
    const interrupted = interruptedObservationMessage(cause);
    if (interrupted) return interrupted;
    if (!(cause instanceof ScenarioHttpError))
        return String(cause);
    if (cause.code?.startsWith('POPULATION_'))
        return populationErrorMessage(new PopulationHttpError(cause.status, { error: cause.code }));
    if (cause.baselineUnavailable)
        return '目前無法取得新的已知範圍資源基準，請求未被接受（HTTP 409）。';
    if (cause.code === 'ROUND_CONFLICT')
        return '輪次狀態衝突，請求未被接受（HTTP 409）。';
    return `情境 API 無法完成請求：HTTP ${cause.status}`;
}
export async function scenarioRead<T>(path: string, signal?: AbortSignal, cache?: RequestCache): Promise<T> {
    const response = await fetch(apiBaseUrl() + path, { headers: sessionHeaders(), signal, cache });
    if (!response.ok) {
        // Store only allowlisted classifications, never arbitrary server detail.
        let body: unknown;
        try {
            const raw = await response.text();
            if (raw.length <= 4096)
                body = JSON.parse(raw);
        }
        catch { /* HTTP classification still definitive */ }
        throw new ScenarioHttpError(response.status, body);
    }
    return response.json();
}
export const getScenarioRound = async (signal?: AbortSignal) =>
    parseScenarioSnapshot(await scenarioRead(withQuery(api.current,{view:'summary'}), signal, 'no-store'));
