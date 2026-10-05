export type RuntimeProfile = 'cloud' | 'onprem'

export interface RuntimeCapabilityStatus {
  status?: string
  configured?: boolean
  verified?: boolean
  provider?: string
  model?: string
  reason?: string
  detail?: string
  error?: string
}

export interface RuntimeStatus {
  mode?: RuntimeProfile | string
  ai?: RuntimeCapabilityStatus
  kubernetes?: RuntimeCapabilityStatus
  free5gc?: RuntimeCapabilityStatus
  checkedAt?: string
}

const LOCAL_API_URL = 'http://127.0.0.1:8000'
const LOCAL_WS_URL = 'ws://127.0.0.1:8000/ws'

export function runtimeProfile(): RuntimeProfile {
  const configured = String(import.meta.env.VITE_RUNTIME_PROFILE || import.meta.env.VITE_DEPLOYMENT_PROFILE || '').trim().toLowerCase()
  if (configured === 'onprem' || configured === 'local') return 'onprem'
  if (configured === 'cloud' || configured === 'aws') return 'cloud'
  if (import.meta.env.MODE === 'test') return 'cloud'
  return import.meta.env.DEV ? 'onprem' : 'cloud'
}

export function apiAuthRequired(): boolean {
  const configured = String(import.meta.env.VITE_API_AUTH_REQUIRED || '').trim().toLowerCase()
  if (['true', '1', 'yes', 'required'].includes(configured)) return true
  if (['false', '0', 'no', 'optional'].includes(configured)) return false
  return runtimeProfile() === 'cloud'
}

export function apiBaseUrl(): string {
  const value = import.meta.env.VITE_API_URL
  if (value) return String(value).replace(/\/$/, '')
  if (runtimeProfile() === 'onprem') return LOCAL_API_URL
  if (import.meta.env.MODE === 'test') return ''
  throw new Error('VITE_API_URL is required for the cloud runtime profile. Set VITE_RUNTIME_PROFILE=onprem to use the local backend at http://127.0.0.1:8000.')
}

export function webSocketUrl(): string {
  const value = import.meta.env.VITE_WS_URL
  if (value) return String(value)
  if (runtimeProfile() === 'onprem') return LOCAL_WS_URL
  if (import.meta.env.MODE === 'test') return 'about:blank'
  throw new Error('VITE_WS_URL is required for the cloud runtime profile. Set VITE_RUNTIME_PROFILE=onprem to use ws://127.0.0.1:8000/ws.')
}

export function runtimeTargetLabel(status?: RuntimeStatus | null): string {
  const mode = status?.mode || runtimeProfile()
  return mode === 'onprem' ? 'On-prem local' : 'Cloud'
}

export function capabilityIsAvailable(capability: RuntimeCapabilityStatus | undefined): boolean {
  const status = capability?.status?.toLowerCase()
  return status === 'available' || status === 'connected' || status === 'ok' || capability?.verified === true
}

export function capabilityLabel(capability: RuntimeCapabilityStatus | undefined, fallback = 'unknown'): string {
  if (!capability) return fallback
  if (capability.status) return capability.status
  if (capability.configured === true) return 'configured'
  if (capability.configured === false) return 'not_configured'
  return fallback
}
