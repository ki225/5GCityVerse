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
  protocolEvidenceComplete?: boolean; evidenceScope?: 'infrastructure-only' | 'full-bootstrap'
  populationRevision?: number; allocationRevision?: number
  aiAdjustmentEligible?: false; applicationTrafficEligible?: false; gateReason?: string
  activeScenarioId?: string
  perUe?: Array<{ueId:string;state:string;position:null;evidenceRef:string}>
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
  return structuredClone(s)
}
export async function requestBootstrapStatus(method: 'GET' | 'POST' = 'GET', signal?: AbortSignal): Promise<BootstrapStatus> {
  const response = await fetch(apiBaseUrl() + (method === 'POST' ? api.startBootstrap : api.bootstrapStatus), {
    // A city-wide start uses zero bytes. A JSON object selects batch registration.
    method, cache:'no-store', headers:sessionHeaders(), signal,
  })
  const status = parseBootstrapStatus(await response.json().catch(()=>null))
  if (!response.ok) throw new BootstrapRequestError(status.error?.detail || status.message || 'HTTP ' + response.status,status)
  return status
}
let cachedCatalog: { at: number; value: ReturnType<typeof parseCityCatalog> } | null = null
/** `catalogMaxAgeMs` lets the gate's slow keep-alive poll reuse the catalog instead of asking for it on every status read. */
export async function readBootstrapObservation(signal?: AbortSignal, catalogMaxAgeMs = 0): Promise<BootstrapObservation> {
  const requestStartedAt = Date.now()
  const reuse = catalogMaxAgeMs > 0 && cachedCatalog && requestStartedAt - cachedCatalog.at < catalogMaxAgeMs
  const catalog = reuse ? cachedCatalog!.value : parseCityCatalog((await readServiceCapabilities(signal)).cityAccessCatalog)
  if (!reuse) cachedCatalog = { at: requestStartedAt, value: catalog }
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
    canResume:!networkReady && s.retryable && ['partial','pending','unknown'].includes(s.state),
    reason:infraOnly?'no-ues':networkReady?'await-scenario-demand':'bootstrap-incomplete'}
}
