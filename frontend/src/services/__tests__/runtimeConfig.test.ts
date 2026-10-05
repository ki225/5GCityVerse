import { afterEach, describe, expect, it, vi } from 'vitest'
import { apiAuthRequired, apiBaseUrl, capabilityIsAvailable, capabilityLabel, runtimeProfile, webSocketUrl } from '../runtimeConfig'

afterEach(() => {
  vi.unstubAllEnvs()
})

describe('runtime profile configuration', () => {
  it('uses cloud semantics in test mode unless a profile is configured', () => {
    expect(runtimeProfile()).toBe('cloud')
    expect(apiBaseUrl()).toBe('')
    expect(webSocketUrl()).toBe('about:blank')
    expect(apiAuthRequired()).toBe(true)
  })

  it('uses local backend defaults for the on-prem profile', () => {
    vi.stubEnv('VITE_RUNTIME_PROFILE', 'onprem')
    expect(runtimeProfile()).toBe('onprem')
    expect(apiBaseUrl()).toBe('http://127.0.0.1:8000')
    expect(webSocketUrl()).toBe('ws://127.0.0.1:8000/ws')
    expect(apiAuthRequired()).toBe(false)
  })

  it('lets explicit URLs override the local defaults without exposing AI secrets', () => {
    vi.stubEnv('VITE_RUNTIME_PROFILE', 'onprem')
    vi.stubEnv('VITE_API_URL', 'http://localhost:9000/')
    vi.stubEnv('VITE_WS_URL', 'ws://localhost:9000/ws')
    expect(apiBaseUrl()).toBe('http://localhost:9000')
    expect(webSocketUrl()).toBe('ws://localhost:9000/ws')
  })
})

describe('runtime capability labels', () => {
  it('keeps unavailable and not_configured states distinct', () => {
    expect(capabilityIsAvailable({ status: 'not_configured', configured: false })).toBe(false)
    expect(capabilityLabel({ configured: false })).toBe('not_configured')
    expect(capabilityLabel({ status: 'unavailable', configured: true })).toBe('unavailable')
  })

  it('does not treat a merely configured credential as verified availability', () => {
    expect(capabilityIsAvailable({ status: 'unverified', configured: true, verified: false })).toBe(false)
    expect(capabilityLabel({ status: 'unverified', configured: true })).toBe('unverified')
    expect(capabilityIsAvailable({ status: 'available', configured: true, verified: true })).toBe(true)
  })
})
