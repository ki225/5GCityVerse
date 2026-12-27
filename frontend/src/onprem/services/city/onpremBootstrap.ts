import { api } from '../../../services/apiPaths'
import { sessionHeaders } from '../../../services/browserSession'
import { apiBaseUrl } from '../../../services/runtimeConfig'
import { parseCityCatalog, type CityAccessCatalog } from './cityCatalog'
import { readServiceCapabilities } from './serviceRequirements'

export type BootstrapStage = 'core' | 'gnb' | 'ue' | 'bootstrap'
export type BootstrapState = 'absent' | 'starting' | 'ready' | 'failed' | 'partial' | 'unknown' | 'pending' | 'blocked'
/** Actual CityBootstrap.summary/status wire. No invented native clocks. */
export interface BootstrapStatus {
  state: BootstrapState; stage: BootstrapStage | null; message?: string; retryable: boolean
  error?: { code: string; detail: string; retryable: boolean }
  scenarioAdmission?: { configured: boolean; reasonCode: string | null }
  cityId?: string; configRevision?: string; configDigest?: string; commissionDigest?: string; snapshotRevision?: string
  mode?: 'registration-only' | 'infrastructure-only'; registrationStage?: 'complete' | 'incomplete' | 'not-applicable'
  expectedUes?: number; registeredUes?: number; pendingUes?: number; unknownUes?: number; failedUes?: number; absentUes?: number
  pduSessionCount?: number | null; applicationJobCount?: number; applicationServerCount?: number
  residualPduSessions?: Array<{ueId:string; pduSessionId:string}> | null
  infrastructureReady?: boolean
  protocolEvidenceComplete?: boolean; evidenceScope?: 'infrastructure-only' | 'full-bootstrap'
  populationRevision?: number; allocationRevision?: number
  aiAdjustmentEligible?: false; applicationTrafficEligible?: false; gateReason?: string
  activeScenarioId?: string
  // releasingPduSessionId: local monitoring marker for a UE Pod being replaced; no 3GPP clause defines it,
  // and it is not evidence that the PDU Session was released.
  perUe?: Array<{ueId:string;state:string;position:null;evidenceRef:string;residualPduSessionsUnknown?:boolean;pendingPduSessionId?:string;releasingPduSessionId?:string}>
  targets?: Array<{targetId:string;state:string;evidenceRef:string}>; evidenceRefs?: string[]
}
export type BootstrapObservation = { status: BootstrapStatus; catalog: CityAccessCatalog; requestStartedAt: number; receivedAt: number; activeScenarioId?: string }
const text = (v: unknown): v is string => typeof v === 'string' && v.trim().length > 0
const count = (v: unknown): v is number => Number.isSafeInteger(v) && Number(v) >= 0
const digest = (v: unknown) => typeof v === 'string' && /^(sha256:)?[a-f0-9]{64}$/.test(v)
export class BootstrapRequestError extends Error {
  constructor(message: string, readonly status?: BootstrapStatus) { super(message); this.name = 'BootstrapRequestError' }
}
export function activeBootstrapScenario(status: BootstrapStatus | null): string | null {
  const id = status?.activeScenarioId
  return status?.state === 'blocked' && status.stage === 'bootstrap'
    && status.gateReason === 'scenario-owns-resources' && !status.retryable
    && status.aiAdjustmentEligible === false && status.applicationTrafficEligible === false
    && typeof id === 'string' && /^[A-Za-z0-9_.:-]{1,128}$/.test(id) ? id : null
}
export function parseBootstrapStatus(value: unknown): BootstrapStatus {
  const s = value as BootstrapStatus
  if (!s || !['absent','starting','ready','failed','partial','unknown','pending','blocked'].includes(s.state)
    || !(s.stage === null || ['core','gnb','ue','bootstrap'].includes(s.stage)) || typeof s.retryable !== 'boolean'
    || (s.message !== undefined && typeof s.message !== 'string')) throw new BootstrapRequestError('Bootstrap API: unsupported response')
  const result = structuredClone(s)
  // An unreadable SMF observation must not revoke an otherwise valid bootstrap.
  const sessions = result.residualPduSessions
  if (!Array.isArray(sessions) || !sessions.every(r => text(r?.ueId) && text(r.pduSessionId)
      && /^\d+$/.test(r.pduSessionId) && Array.isArray(s.perUe) && s.perUe.some(ue => ue?.ueId === r.ueId)))
    result.residualPduSessions = null
  return result
}
export async function requestBootstrapStatus(method: 'GET' | 'POST' = 'GET', signal?: AbortSignal, ueIds: string[] = []): Promise<BootstrapStatus> {
  // Fetch Standard §5.4 (new Request): a GET with a non-null body throws TypeError.
  const batch = method === 'POST' && ueIds.length > 0
  const response = await fetch(apiBaseUrl() + (method === 'POST' ? api.startBootstrap : api.bootstrapStatus), {
    // Local API contract: a city-wide start uses zero bytes. A JSON object selects batch registration.
    method, cache:'no-store', signal,
    headers:batch ? {...sessionHeaders(),'Content-Type':'application/json'} : sessionHeaders(),
    ...(batch ? {body:JSON.stringify({ueIds})} : {}),
  })
  const status = parseBootstrapStatus(await response.json().catch(()=>null))
  if (!response.ok) throw new BootstrapRequestError(status.error?.detail || status.message || 'HTTP ' + response.status,status)
  return status
}
export async function readBootstrapObservation(signal?: AbortSignal): Promise<BootstrapObservation> {
  const requestStartedAt = Date.now()
  const catalog = parseCityCatalog((await readServiceCapabilities(signal)).cityAccessCatalog)
  const status = await requestBootstrapStatus('GET',signal)
  const activeScenarioId = activeBootstrapScenario(status) ?? await readRetainedScenario(status,signal)
  signal?.throwIfAborted()
  return {status,catalog,requestStartedAt,receivedAt:Date.now(),...(activeScenarioId ? {activeScenarioId} : {})}
}
async function readRetainedScenario(status: BootstrapStatus, signal?: AbortSignal): Promise<string | null> {
  if (status.state !== 'blocked' || status.gateReason !== 'bootstrap-prerequisite-missing') return null
  try {
    const reply = await fetch(apiBaseUrl() + api.current, {
      signal, cache:'no-store', headers:sessionHeaders(),
    })
    if (!reply.ok) return null
    const current = await reply.json()
    return current?.schemaVersion === 'cityverse.city-scenario-runtime/v1' && text(current.requestId)
      && text(current.stage) && !['idle','completed','cleaning'].includes(current.stage)
      && typeof current.roundId === 'string' && /^[A-Za-z0-9_.:-]{1,128}$/.test(current.roundId)
      ? current.roundId : null
  } catch { return null }
}
/** Local policy: only an explicit user click registers these, and only once every
 * infrastructure target is ready. Pending and registered UEs are never resubmitted. */
export function resumableUeIds(status: BootstrapStatus): string[] {
  if (status.infrastructureReady !== true || !Array.isArray(status.perUe) || status.perUe.length !== status.expectedUes) return []
  return status.perUe.filter(r=>text(r?.ueId) && ['absent','failed','unknown'].includes(r.state)).map(r=>r.ueId)
}
/** Local policy: bootstrap status does not report a running scenario on this backend,
 * so the click path reads the scenario itself. An unreadable scenario throws. */
export async function scenarioHoldsResources(): Promise<boolean> {
  const reply = await fetch(apiBaseUrl() + api.current + '?view=summary', {cache:'no-store', headers:sessionHeaders()})
  if (!reply.ok) throw new BootstrapRequestError('HTTP ' + reply.status)
  const current = await reply.json()
  return !(['idle','completed'].includes(current?.stage)
    || (current?.stage === 'failed' && current.cleanupStatus === 'verified'))
}
/** Server status() validates the commissioned census. GET clocks record the
 * request ordering, not an expiration time for an accepted observation.
 * commissionDigest is a reference, NOT a client-created trust root. */
export function bootstrapFacts(observation: BootstrapObservation | null, now = Date.now()) {
  const blocked = (reason:string) => ({networkReady:false,canRequestScenario:false,infraOnly:false,canResume:false,reason})
  if (!observation) return blocked('not_configured:bootstrap-observation-missing')
  const {status:s,catalog:c,requestStartedAt,receivedAt} = observation
  if (![requestStartedAt,receivedAt,now].every(Number.isFinite) || requestStartedAt <= 0 || receivedAt < requestStartedAt
      || now < receivedAt - 1000) return blocked('bootstrap-observation-stale')
  try { parseCityCatalog(c) } catch { return blocked('not_configured:city-catalog') }
  if (!['cityId','configRevision','configDigest'].every(k=>s[k as keyof BootstrapStatus] === c[k as keyof CityAccessCatalog])
      || !digest(s.configDigest) || !digest(s.commissionDigest)) return blocked('bootstrap-scope-missing-or-changed')
  const needsBootstrap = s.state === 'absent' && s.gateReason === 'await-initial-bootstrap'
  const needsReadback = s.state === 'pending' && s.gateReason === 'await-owned-resource-readback'
  if ((needsBootstrap || needsReadback) && s.stage === 'bootstrap' && s.retryable && count(s.expectedUes)
      && s.applicationTrafficEligible === false && s.aiAdjustmentEligible === false)
    return {...blocked(s.gateReason!), canResume:true}
  if (!text(s.snapshotRevision)) return blocked('bootstrap-scope-missing-or-changed')
  const counts = [s.expectedUes,s.registeredUes,s.pendingUes,s.unknownUes,s.failedUes,s.absentUes]
  if (!counts.every(count) || counts.slice(1).reduce((sum,n)=>sum!+n!,0) !== s.expectedUes
      || ![s.populationRevision,s.allocationRevision].every(count) || !Array.isArray(s.perUe) || s.perUe.length !== s.expectedUes
      || !s.perUe.every(r=>r&&text(r.ueId)&&text(r.evidenceRef)&&r.position===null)
      || new Set(s.perUe.map(r=>r.ueId)).size !== s.expectedUes
      || !Array.isArray(s.targets) || !s.targets.length
      || !s.targets.every(r=>r&&text(r.targetId)&&text(r.evidenceRef)&&['ready','absent','pending','failed','unknown'].includes(r.state))
      || new Set(s.targets.map(r=>r.targetId)).size !== s.targets.length
      || !Array.isArray(s.evidenceRefs) || !s.evidenceRefs.length || !s.evidenceRefs.every(text)) return blocked('bootstrap-census-incomplete')
  for (const [state,key] of [['registered','registeredUes'],['pending','pendingUes'],['unknown','unknownUes'],['failed','failedUes'],['absent','absentUes']] as const)
    if (s.perUe.filter(r=>r.state===state).length !== s[key]) return blocked('bootstrap-census-count-mismatch')
  if (s.evidenceScope === 'infrastructure-only' && s.protocolEvidenceComplete === false
      && s.stage === 'bootstrap' && s.gateReason === 'bootstrap-incomplete' && s.retryable
      && ['partial','pending','unknown'].includes(s.state) && s.unknownUes === s.expectedUes
      && s.pduSessionCount === null && s.applicationJobCount === 0 && s.applicationServerCount === 0
      && s.applicationTrafficEligible === false && s.aiAdjustmentEligible === false)
    return {...blocked('infrastructure-observed'), canResume:true}
  if (s.pduSessionCount !== 0 || s.applicationJobCount !== 0 || s.applicationServerCount !== 0
      || s.aiAdjustmentEligible !== false || s.applicationTrafficEligible !== false) return blocked('bootstrap-is-not-registration-only')
  const infraOnly = s.expectedUes === 0
  if (s.mode !== (infraOnly?'infrastructure-only':'registration-only')
      || (infraOnly ? s.registrationStage !== 'not-applicable' : !['complete','incomplete'].includes(s.registrationStage ?? ''))) return blocked('bootstrap-mode-unsupported')
  const networkReady = s.state === 'ready' && s.stage === null && s.registeredUes === s.expectedUes
      && s.targets.every(r=>r.state==='ready') && (infraOnly || s.registrationStage==='complete')
  return {networkReady,infraOnly,canRequestScenario:networkReady && !infraOnly
      && s.scenarioAdmission?.configured===true && s.scenarioAdmission.reasonCode===null,
    canResume:!networkReady && s.retryable && ['partial','pending','unknown','failed'].includes(s.state),
    reason:infraOnly?'no-ues':networkReady?'await-scenario-demand':'bootstrap-incomplete'}
}
