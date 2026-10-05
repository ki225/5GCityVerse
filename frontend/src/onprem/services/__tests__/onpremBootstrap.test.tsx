import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { renderToStaticMarkup } from 'react-dom/server'
import { CityBootstrapGate, retryableFailureStartedAt } from '../../components/OnpremRuntime/CityBootstrapGate'
import { BootstrapRequestError, requestBootstrapStatus } from '../onpremBootstrap'

afterEach(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs() })
beforeEach(() => { vi.stubEnv('VITE_RUNTIME_PROFILE', 'onprem'); vi.stubEnv('VITE_API_URL', 'http://localhost:8000') })

const absent = { state: 'absent', stage: 'ue', message: 'Citizen baseline is absent', retryable: true }

describe('on-prem city bootstrap', () => {
  it('checks without mutating and starts only through the explicit POST', async () => {
    const fetchMock = vi.fn().mockResolvedValue({ ok: true, status: 200, json: async () => absent })
    vi.stubGlobal('fetch', fetchMock)
    expect(await requestBootstrapStatus()).toEqual(absent)
    expect(fetchMock).toHaveBeenNthCalledWith(1, 'http://localhost:8000/api/onprem/bootstrap', expect.objectContaining({ method: 'GET' }))
    await requestBootstrapStatus('POST')
    expect(fetchMock).toHaveBeenNthCalledWith(2, 'http://localhost:8000/api/onprem/bootstrap/start', expect.objectContaining({ method: 'POST' }))
  })

  it('preserves backend stage and recovery detail on non-2xx responses', async () => {
    const failed = { state: 'failed', stage: 'core', message: 'Core cannot be provisioned', retryable: false, error: { code: 'CORE_PROVISIONING_NOT_CONFIGURED', detail: 'Configure a pinned manifest first', retryable: false } }
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: false, status: 503, json: async () => failed }))
    await expect(requestBootstrapStatus('POST')).rejects.toMatchObject({ status: failed, message: failed.error.detail })
  })

  it('rejects malformed payloads instead of claiming the city is ready', async () => {
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: true, status: 200, json: async () => ({ state: 'ready' }) }))
    await expect(requestBootstrapStatus()).rejects.toBeInstanceOf(BootstrapRequestError)
  })

  it('initially reports a real status check rather than simulated progress', () => {
    const html = renderToStaticMarkup(<CityBootstrapGate locale="en"><p>City dashboard</p></CityBootstrapGate>)
    expect(html).toContain('Checking city status')
    expect(html).not.toContain('City dashboard')
    expect(html).not.toContain('In progress')
    const zhHtml = renderToStaticMarkup(<CityBootstrapGate locale="zh-TW"><p>City dashboard</p></CityBootstrapGate>)
    expect(zhHtml).toContain('啟動你的 5G 城市')
    expect(zhHtml).toContain('市民 UE 註冊')
  })

  it('continues polling a temporary failed bootstrap for a bounded window', () => {
    const transient = { state: 'failed', stage: 'ue', message: 'UE verification unavailable', retryable: true } as const
    const startedAt = retryableFailureStartedAt(transient, null, 1_000)
    expect(startedAt).toBe(1_000)
    expect(retryableFailureStartedAt(transient, startedAt, 180_999)).toBe(1_000)
    expect(retryableFailureStartedAt(transient, startedAt, 181_000)).toBeNull()
    expect(retryableFailureStartedAt({ ...transient, retryable: false }, null, 1_000)).toBeNull()
    expect(retryableFailureStartedAt({ ...transient, state: 'ready' }, null, 1_000)).toBeNull()
  })
})
