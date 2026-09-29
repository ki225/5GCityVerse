import { afterEach, describe, expect, it, vi } from 'vitest'
import { renderToStaticMarkup } from 'react-dom/server'
import { acceptUeStatus, parseUeCounts, requestUeStatus, subscribeUeStatus, type OnpremUeStatus } from '../onpremUe'
import { handleMessage } from '../websocket'
import { OnpremRuntime, UeEvidence } from '../../components/OnpremRuntime/OnpremRuntime'

function observation(generation = 1): OnpremUeStatus {
  const counters = { status: 'verifying_traffic', requested: 1000, allocated: 1000, registered: 997, pduEstablished: 990, trafficVerified: 900, failed: 3 }
  return { ...counters, generation, slices: { embb: counters, urllc: counters, mmtc: counters, v2x: counters }, observedAt: '2026-09-28T01:00:00Z', evidenceSources: ['amf', 'smf', 'n6-probe'], errors: [] }
}

afterEach(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs() })

describe('on-prem UE controls', () => {
  it('accepts all-zero teardown and 50 concentrated or distributed UEs', () => {
    expect(parseUeCounts({ embb: '0', urllc: '0', mmtc: '0', v2x: '0' })).toEqual({ embb: 0, urllc: 0, mmtc: 0, v2x: 0 })
    expect(parseUeCounts({ embb: '50', urllc: '0', mmtc: '0', v2x: '0' })?.embb).toBe(50)
    expect(parseUeCounts({ embb: '13', urllc: '13', mmtc: '12', v2x: '12' })?.mmtc).toBe(12)
  })
  it.each(['', '-1', '1.5', '1001', 'NaN', '1e3'])('rejects invalid slice input %s', (embb) => {
    expect(parseUeCounts({ embb, urllc: '0', mmtc: '0', v2x: '0' })).toBeNull()
  })
  it('rejects totals above 50 including the previous1000 contract', () => {
    expect(parseUeCounts({ embb: '50', urllc: '1', mmtc: '0', v2x: '0' })).toBeNull()
    expect(parseUeCounts({ embb: '1000', urllc: '0', mmtc: '0', v2x: '0' })).toBeNull()
  })
  it('ignores superseded generations and older evidence within a generation', () => {
    const current = observation(4)
    expect(acceptUeStatus(current, observation(3))).toBe(current)
    expect(acceptUeStatus(current, { ...current, observedAt: '2026-09-28T00:00:00Z' })).toBe(current)
    expect(acceptUeStatus(current, observation(5)).generation).toBe(5)
  })
  it('accepts websocket reconnect replay without rolling back a newer generation', () => {
    let current = observation(4)
    const unsubscribe = subscribeUeStatus((incoming) => { current = acceptUeStatus(current, incoming) })
    handleMessage({ type: 'ue_status', payload: observation(3) })
    expect(current.generation).toBe(4)
    handleMessage({ type: 'ue_status', payload: observation(5) })
    expect(current.generation).toBe(5)
    unsubscribe()
    handleMessage({ type: 'ue_status', payload: observation(6) })
    expect(current.generation).toBe(5)
  })
  it('sends exact four numeric counts including zero to the actual backend route', async () => {
    vi.stubEnv('VITE_API_URL', 'http://localhost:8000')
    vi.stubEnv('VITE_RUNTIME_PROFILE', 'onprem')
    const fetchMock = vi.fn().mockResolvedValue({ ok: true, json: async () => observation() })
    vi.stubGlobal('fetch', fetchMock)
    const counts = { embb: 0, urllc: 0, mmtc: 0, v2x: 0 }
    await requestUeStatus(counts)
    expect(fetchMock).toHaveBeenCalledWith('http://localhost:8000/api/onprem/ue', expect.objectContaining({ method: 'POST', body: JSON.stringify(counts) }))
  })
  it('renders all four real inputs and starts without inventing observations', () => {
    const html = renderToStaticMarkup(<OnpremRuntime locale="en" setLocale={() => undefined} />)
    for (const slice of ['embb', 'urllc', 'mmtc', 'v2x']) expect(html).toContain(`id="ue-${slice}"`)
    expect(html).toContain('verification_unavailable')
    expect(html).toContain('Apply UE counts')
  })
  it('renders partial results exactly and marks stale/unavailable evidence', () => {
    const html = renderToStaticMarkup(<UeEvidence status={observation()} zh={false} stale />)
    expect(html).toContain('997')
    expect(html).toContain('990')
    expect(html).toContain('900')
    expect(html).toContain('possibly stale')
    expect(html).toContain('verification_unavailable')
    const unavailable = renderToStaticMarkup(<UeEvidence status={{ ...observation(), status: 'verification_unavailable' }} zh={false} />)
    expect(unavailable).not.toContain('997')
    expect(unavailable).toContain('—')
  })
})
