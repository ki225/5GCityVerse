import { afterEach, describe, expect, it, vi } from 'vitest'
import { renderToStaticMarkup } from 'react-dom/server'
import { acceptUeStatus, parseUeCounts, requestUeStatus, subscribeUeStatus, type OnpremUeStatus } from '../onpremUe'
import { handleMessage } from '../../../services/websocket'
import { fleetStatusFresh, OnpremRuntime, roundAssignmentEvidence, UeEvidence } from '../../components/OnpremRuntime/OnpremRuntime'

function observation(generation = 1): OnpremUeStatus {
  const counters = { status: 'verifying_traffic', requested: 10, allocated: 10, registered: 9, pduEstablished: 8, trafficVerified: 7, failed: 1 }
  return { ...counters, generation, slices: { embb: counters, urllc: counters, mmtc: counters, v2x: counters }, observedAt: '2026-09-28T01:00:00Z', evidenceSources: ['amf', 'smf', 'n6-probe'], errors: [] }
}

afterEach(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs() })

describe('on-prem UE controls', () => {
  it('enforces the aggregate 0–100 input contract and preserves zero as stop', () => {
    expect(parseUeCounts({ embb: '0', urllc: '0', mmtc: '0', v2x: '0' })).toEqual({ embb: 0, urllc: 0, mmtc: 0, v2x: 0 })
    expect(parseUeCounts({ embb: '50', urllc: '0', mmtc: '0', v2x: '0' })?.embb).toBe(50)
    expect(parseUeCounts({ embb: '13', urllc: '13', mmtc: '12', v2x: '12' })?.mmtc).toBe(12)
    expect(parseUeCounts({ embb: '25', urllc: '25', mmtc: '25', v2x: '25' })).toEqual({ embb: 25, urllc: 25, mmtc: 25, v2x: 25 })
    expect(parseUeCounts({ embb: '100', urllc: '1', mmtc: '0', v2x: '0' })).toBeNull()
  })
  it.each(['', '-1', '1.5', '101', '1001', 'NaN', '1e3'])('rejects invalid slice input %s', (embb) => {
    expect(parseUeCounts({ embb, urllc: '0', mmtc: '0', v2x: '0' })).toBeNull()
  })
  it('ignores superseded generations and older evidence within a generation', () => {
    const current = observation(4)
    expect(acceptUeStatus(current, observation(3))).toBe(current)
    expect(acceptUeStatus(current, { ...current, observedAt: '2026-09-28T00:00:00Z' })).toBe(current)
    expect(acceptUeStatus(current, observation(5)).generation).toBe(5)
  })
  it('accepts websocket replay without rolling back a newer generation', () => {
    let current = observation(4)
    const unsubscribe = subscribeUeStatus((incoming) => { current = acceptUeStatus(current, incoming) })
    handleMessage({ type: 'ue_status', payload: observation(3) }); expect(current.generation).toBe(4)
    handleMessage({ type: 'ue_status', payload: observation(5) }); expect(current.generation).toBe(5)
    unsubscribe(); handleMessage({ type: 'ue_status', payload: observation(6) }); expect(current.generation).toBe(5)
  })
  it('sends exact four numeric counts to the persistent fleet endpoint', async () => {
    vi.stubEnv('VITE_API_URL', 'http://localhost:8000'); vi.stubEnv('VITE_RUNTIME_PROFILE', 'onprem')
    const fetchMock = vi.fn().mockResolvedValue({ ok: true, json: async () => observation() }); vi.stubGlobal('fetch', fetchMock)
    const counts = { embb: 0, urllc: 0, mmtc: 0, v2x: 0 }; await requestUeStatus(counts)
    expect(fetchMock).toHaveBeenCalledWith('http://localhost:8000/api/onprem/ue', expect.objectContaining({ method: 'POST', body: JSON.stringify(counts) }))
  })
  it('renders fleet inputs without inventing online evidence', () => {
    const html = renderToStaticMarkup(<OnpremRuntime locale="en" setLocale={() => undefined} />)
    for (const slice of ['embb', 'urllc', 'mmtc', 'v2x']) expect(html).toContain(`id="ue-${slice}"`)
    expect(html).toContain('verification_unavailable')
    expect(html).toContain('Apply persistent UE settings')
    expect(html).toContain('Desired values are not registration or traffic evidence')
  })
  it('never presents stale registration, PDU, or traffic counts as online evidence', () => {
    const html = renderToStaticMarkup(<UeEvidence status={observation()} zh={false} stale />)
    expect(html).not.toContain('>9<'); expect(html).not.toContain('>8<'); expect(html).not.toContain('>7<')
    expect(html).toContain('stale or unconfirmed'); expect(html).toContain('verification_unavailable')
  })
  it('uses observed time and backend availability for freshness', () => {
    const status = observation()
    expect(fleetStatusFresh(status, Date.parse('2026-09-28T01:00:15Z'))).toBe(true)
    expect(fleetStatusFresh(status, Date.parse('2026-09-28T01:00:15.001Z'))).toBe(false)
    expect(fleetStatusFresh({ ...status, status: 'verification_unavailable' }, Date.parse('2026-09-28T01:00:01Z'))).toBe(false)
  })
  it('shows assigned only for fresh active rounds whose generation and every leased identity match the fleet', () => {
    const now = Date.parse('2026-09-28T01:00:01Z')
    const leased = { supi: 'imsi-1', podUid: 'pod-1', sessionId: 'pdu-1' }
    const active = { roundId: 'round-1', generation: 1, stage: 'measuring_baseline', perUe: [leased] }
    const fleet = { ...observation(), perUe: [leased] }
    expect(roundAssignmentEvidence(fleet, active as never, true, now)).toEqual({ assigned: 1, remaining: null })
    expect(roundAssignmentEvidence(fleet, { ...active, stage: 'completed' } as never, true, now)).toEqual({ assigned: null, remaining: null })
    expect(roundAssignmentEvidence(fleet, { ...active, stage: 'cleaning' } as never, true, now)).toEqual({ assigned: null, remaining: null })
    expect(roundAssignmentEvidence(fleet, { ...active, generation: 2 } as never, true, now)).toEqual({ assigned: null, remaining: null })
    expect(roundAssignmentEvidence(fleet, { ...active, perUe: [{ ...leased, podUid: 'other-pod' }] } as never, true, now)).toEqual({ assigned: null, remaining: null })
    expect(roundAssignmentEvidence({ ...fleet, perUe: [{ ...leased, sessionId: '' }] }, active as never, true, now)).toEqual({ assigned: null, remaining: null })
    expect(roundAssignmentEvidence(fleet, active as never, true, now + 16_000)).toEqual({ assigned: null, remaining: null })
    expect(roundAssignmentEvidence(observation(), active as never, true, now)).toEqual({ assigned: null, remaining: null })
  })
})
