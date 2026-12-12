import { api, withQuery } from '../apiPaths'
import { validIntentPolicyCatalog, type IntentPolicyCatalog } from './intentPolicies'
import { sessionHeaders } from '../browserSession'
import { apiBaseUrl } from '../runtimeConfig'
import {type DiscussionView} from './discussion'

export class IntentRequestError extends Error {
  constructor(readonly status: number, readonly code: string) { super(code || `HTTP ${status}`) }
  get definitive() { return [400, 401, 403, 404, 409, 422].includes(this.status) || this.code === 'INTENT_WRITE_NOT_CONFIGURED' }
}

export interface IntentOperation {
  orchestration?: DiscussionView
  presentation_summary?: unknown
  public_actions?: unknown
  revision?: number
  kind?: string
  validator_feedback?: unknown
  control_result?: Record<string, unknown>
  created_at?: number
  updated_at?: number

  execution?: unknown
  operation_id: string
  intent_id: string
  status: string
  stage?: string
  error?: unknown
  receipts?: unknown[]
  plan?: Record<string, unknown>
  effect?: Record<string, unknown>
  before?: Record<string, unknown>
  after?: Record<string, unknown>
  compensation?: unknown[]
  released?: unknown[]
  model_provenance?: Record<string, unknown>
  installation_verdict?: string
  routing_verdict?: string
  sla_verdict?: string
  restore_status?: string
  pending?: boolean
  recovery_required?: boolean
  control?: {
    nodes?: string[]
    role?: string
    phase?: string
    comparison_eligible?: boolean
    restoration_verified?: boolean
  }
}

export interface ServiceIntentView {
  intent_id: string
  revision: number
  scenario_binding?: import('../../onprem/services/scenarioFlow').ScenarioBinding | null
  source_event_id?: string
  status?: string
  state?: string
  latest_operation?: IntentOperation | null
  definition_issues?: unknown[]
  report?: Record<string, unknown> | null
  [key: string]: unknown
}

async function boundedJson(response: Response, maximum: number, signal?: AbortSignal | null): Promise<unknown> {
  if (!response.body) throw new Error('operation_response_stream_missing')
  const declared = response.headers.get('content-length')
  if (declared && /^\d+$/.test(declared) && Number(declared) > maximum) {
    void response.body.cancel().catch(() => undefined)
    throw new Error('operation_response_too_large')
  }
  const reader = response.body.getReader(), chunks: Uint8Array[] = []
  let bytes = 0
  const cancel = () => { void reader.cancel().catch(() => undefined) }
  signal?.addEventListener('abort', cancel, { once: true })
  try {
    while (true) {
      if (signal?.aborted) throw new Error('operation_query_cancelled')
      const { done, value } = await reader.read()
      if (signal?.aborted) throw new Error('operation_query_cancelled')
      if (done) break
      bytes += value.byteLength
      if (bytes > maximum) { cancel(); throw new Error('operation_response_too_large') }
      chunks.push(value)
    }
    const body = new Uint8Array(bytes)
    let offset = 0
    for (const chunk of chunks) { body.set(chunk, offset); offset += chunk.byteLength }
    return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(body)) as unknown
  } finally { signal?.removeEventListener('abort', cancel); reader.releaseLock() }
}

async function request<T>(path: string, options: RequestInit = {}, responseLimit?: number): Promise<T> {
  if (options.signal?.aborted) throw new Error('operation_query_cancelled')
  const response = await fetch(`${apiBaseUrl()}${path}`, {
    ...options,
    headers: {
      'Content-Type': 'application/json', ...sessionHeaders(),
      ...options.headers,
    },
  })
  if (options.signal?.aborted) { void response.body?.cancel().catch(() => undefined); throw new Error('operation_query_cancelled') }
  if (!response.ok) {
    if (responseLimit !== undefined) {
      void response.body?.cancel().catch(() => undefined)
      throw new Error(`operation_http_${response.status}`)
    }
    const body = await response.json().catch(() => ({})) as Record<string, unknown>
    throw new IntentRequestError(response.status, intentDetail(body.error ?? body.detail ?? body.reason))
  }
  return responseLimit === undefined ? response.json() as Promise<T> : await boundedJson(response, responseLimit, options.signal) as T
}

function object(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value) ? value as Record<string, unknown> : {}
}

export function intentDetail(value: unknown): string {
  if (typeof value === 'string') return value
  if (value instanceof Error) return value.message
  if (Array.isArray(value)) return value.map(intentDetail).filter(Boolean).join('; ')
  if (value && typeof value === 'object') {
    const row = value as Record<string, unknown>
    return intentDetail(row.message ?? row.detail ?? row.reason ?? row.code)
  }
  return ''
}

export const getServiceIntent = (id: string, signal?: AbortSignal) =>
  request<ServiceIntentView>(withQuery(api.get,{intentId:id}), { signal })
/** A bounded background read; cancellation never retains a previous write grant. */
export async function getIntentCapabilities(signal?: AbortSignal): Promise<IntentCapabilities> {
  const controller = new AbortController()
  const relay = () => controller.abort()
  signal?.addEventListener('abort', relay, { once: true })
  let timeout = false, stop = () => undefined as void
  const cancelled = new Promise<never>((_resolve, reject) => {
    stop = () => reject(new Error(timeout ? 'capabilities_timeout' : 'capabilities_cancelled'))
    controller.signal.addEventListener('abort', stop, { once: true })
  })
  const timer = setTimeout(() => { timeout = true; controller.abort() }, 185000)
  if (signal?.aborted) relay()
  try {
    const read = async () => {
      const response = await fetch(apiBaseUrl() + api.capabilities, { signal: controller.signal, headers: sessionHeaders() })
      if (!response.ok) { void response.body?.cancel().catch(() => undefined); throw new Error(response.status === 504 ? 'capabilities_timeout' : response.status === 502 || response.status === 503 ? 'capabilities_connection' : 'capabilities_http') }
      let value: unknown
      try { value = await boundedJson(response, 256 * 1024, controller.signal) }
      catch { throw new Error('capabilities_invalid_response') }
      const row = object(value)
      if (typeof row.write_configured !== 'boolean' || typeof row.planner_available !== 'boolean'
        || typeof row.observation_available !== 'boolean' || !Array.isArray(row.actions) || ('policy_catalog' in row && !validIntentPolicyCatalog(row.policy_catalog))) throw new Error('capabilities_invalid_response')
      return value as IntentCapabilities
    }
    return await Promise.race([read(), cancelled])
  } catch (cause) {
    if (controller.signal.aborted) throw new Error(timeout ? 'capabilities_timeout' : 'capabilities_cancelled')
    if (cause instanceof Error && /^capabilities_/.test(cause.message)) throw cause
    throw new Error('capabilities_connection')
  } finally { clearTimeout(timer); signal?.removeEventListener('abort', relay); controller.signal.removeEventListener('abort', stop) }
}
export interface IntentCapabilities { resource_readiness?: unknown; policy_catalog?: IntentPolicyCatalog; actions: Array<{ action: string; status: string; reason: string }>; write_configured: boolean; planner_available: boolean; observation_available: boolean }
export interface IntentSubmission { intent_id: string; operation_id: string; status: string; traffic_start_mode?: string; traffic_request_id?: string; scenario_binding?: import('../../onprem/services/scenarioFlow').ScenarioBinding }
