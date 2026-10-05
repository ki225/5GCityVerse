import { notifyAuthorizationRequired } from '../../services/auth'
import { sessionHeaders } from '../../services/browserSession'
import { apiBaseUrl } from '../../services/runtimeConfig'

export type BootstrapStage = 'core' | 'gnb' | 'ue' | 'pdu'
export type BootstrapState = 'absent' | 'starting' | 'ready' | 'failed'

export interface BootstrapStatus {
  state: BootstrapState
  stage: BootstrapStage | null
  message: string
  retryable: boolean
  error?: { code: string; detail: string; retryable: boolean }
}

export class BootstrapRequestError extends Error {
  constructor(message: string, readonly status?: BootstrapStatus) {
    super(message)
    this.name = 'BootstrapRequestError'
  }
}

function isBootstrapStatus(value: unknown): value is BootstrapStatus {
  if (!value || typeof value !== 'object') return false
  const status = value as Record<string, unknown>
  return ['absent', 'starting', 'ready', 'failed'].includes(String(status.state))
    && (status.stage === null || ['core', 'gnb', 'ue', 'pdu'].includes(String(status.stage)))
    && typeof status.message === 'string' && typeof status.retryable === 'boolean'
}

export async function requestBootstrapStatus(method: 'GET' | 'POST' = 'GET', signal?: AbortSignal): Promise<BootstrapStatus> {
  const response = await fetch(`${apiBaseUrl()}/api/onprem/bootstrap${method === 'POST' ? '/start' : ''}`, {
    method,
    headers: sessionHeaders(),
    signal,
  })
  if (response.status === 401 || response.status === 403) notifyAuthorizationRequired()
  const payload: unknown = await response.json().catch(() => null)
  if (!isBootstrapStatus(payload)) throw new BootstrapRequestError(`Bootstrap API: invalid response (HTTP ${response.status})`)
  if (!response.ok) throw new BootstrapRequestError(payload.error?.detail || payload.message || `HTTP ${response.status}`, payload)
  return payload
}
