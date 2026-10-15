import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { setAccessToken, clearAccessToken } from '../../../services/auth'
import { allocationAdmitted, parseScenarioAllocation, SCENARIO_EVENTS, startScenarioRound,
  type ScenarioRequest } from '../onpremScenarios'

const empty = Object.fromEntries(SCENARIO_EVENTS.map((key) => [key, 0])) as ScenarioRequest['events']
const caps = { start: true, applicationMaxUes: 100, verifiedMaxUes: 0,
  verifiedMaxUesScope: 'scenario-offered-load-v1', commissioningEnabled: false,
  candidateMaxUes: 100, admissionMaxUes: 100, commissioningProfile: null,
  capacityStatus: 'unverified_ai_trial', staticPolicy: false, aiPolicy: true } as const
const request = (events = empty, baselineUes = 0): ScenarioRequest => ({ requestId: 'request', baselineUes, events, strategy: 'ai' })
const cases = SCENARIO_EVENTS.flatMap((key) => [1, 10, 50, 99, 100].map((n) => request({ ...empty, [key]: n })))
cases.push(request({ ...empty, concert: 10, typhoon: 5 }),
  request({ ...empty, concert: 99, typhoon: 1 }),
  request({ ...empty, concert: 30, typhoon: 20, accident: 10, iot_surge: 40 }),
  request({ ...empty, concert: 25, typhoon: 25, accident: 25, iot_surge: 25 }),
  request({ ...empty, concert: 30 }, 20), request(empty, 1), request(empty, 100))

beforeEach(() => { setAccessToken('offline-test-token') })
afterEach(() => { clearAccessToken(); vi.unstubAllGlobals(); vi.unstubAllEnvs() })

describe('1–100 traffic UE request contract', () => {
  it.each(cases)('keeps the exact allocation through parsing and POST: %j', async (body) => {
    const allocation = parseScenarioAllocation(String(body.baselineUes),
      Object.fromEntries(SCENARIO_EVENTS.map((key) => [key, String(body.events[key])])) as Record<typeof SCENARIO_EVENTS[number], string>)!
    expect(allocationAdmitted(caps, allocation)).toBe(true)
    const total = body.baselineUes + Object.values(body.events).reduce((a, b) => a + b, 0)
    expect(allocation.total).toBe(total)
    const fetch = vi.fn().mockResolvedValue({ ok: true, json: async () => ({
      roundId: 'round', requestId: body.requestId, generation: null, sequence: 1, policyRevision: 0,
      stage: 'preflight', cleanupStatus: 'pending', executionOutcome: null, observedAt: null,
      allocation, counts: { allocated: null, registered: null, pduEstablished: null, trafficVerified: null },
      capabilities: caps, perUe: [], measurements: [], actions: [], errors: [],
    }) })
    vi.stubGlobal('fetch', fetch)
    vi.stubEnv('VITE_API_URL', 'http://127.0.0.1:8000')
    const response = await startScenarioRound(body)
    expect(JSON.parse(fetch.mock.calls[0][1].body)).toEqual(body)
    expect(response.allocation.total).toBe(total)
    expect(response.allocation.events).toEqual(body.events)
    expect(response.counts.registered).toBeNull()
  })

  it.each([request(), request({ ...empty, concert: 101 }), request({ ...empty, concert: 99, typhoon: 2 }),
    { ...request({ ...empty, concert: 1 }), strategy: 'none' },
    { ...request({ ...empty, concert: 1 }), strategy: 'static' },
    ...[-1, 1.5, true, '1', null].map((n) => request({ ...empty, concert: n as number })),
    { ...request({ ...empty, concert: 1 }), total: 1 },
  ])('rejects invalid requests before fetch: %j', (body) => {
    const fetch = vi.fn(); vi.stubGlobal('fetch', fetch)
    expect(() => startScenarioRound(body as ScenarioRequest)).toThrow()
    expect(fetch).not.toHaveBeenCalled()
  })

  it('allows an empty editing draft but never admits it', () => {
    const allocation = parseScenarioAllocation('0', Object.fromEntries(SCENARIO_EVENTS.map((k) => [k, '0'])) as Record<typeof SCENARIO_EVENTS[number], string>)!
    expect(allocation.total).toBe(0)
    expect(allocationAdmitted(caps, allocation)).toBe(false)
    expect(allocationAdmitted(caps, { ...allocation, total: 15 })).toBe(false)
  })
})
