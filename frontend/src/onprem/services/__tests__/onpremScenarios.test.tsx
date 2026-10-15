import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { renderToStaticMarkup } from 'react-dom/server'
import { acceptScenarioSnapshot, admissionLimit, allocationAdmitted, canCancelScenario, cancelScenarioRound, freshTimestamp, getScenarioRound, parseScenarioAllocation, parseScenarioSnapshot, pendingScenarioResolved, readPendingScenario, roundIsReleased, SCENARIO_EVENTS, ScenarioHttpError, startScenarioRound, strategyAvailable, verifiedReceiverMeasurements, type ScenarioSnapshot } from '../onpremScenarios'
import { ScenarioAdapterProvider, type ScenarioAdapter } from '../../components/OnpremRuntime/ScenarioContext'
import { EventConsole } from '../../../components/EventConsole/EventConsole'
import { LearningLab } from '../../../components/LearningLab/LearningLab'
import { LearningTopology } from '../../../components/LearningLab/LearningTopology'
import { onpremJourneyStep, OnpremPolicyPanel, OnpremRoundEvidence, scenarioConsoleView } from '../../components/OnpremRuntime/ScenarioPanels'

  it.each(['en', 'zh-TW'] as const)('keeps aborted outcome and verified cleanup prominent in %s without successful step markers', (locale) => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => locale } })
    for (const executionOutcome of ['failed', 'cancelled'] as const) {
      const s = { ...snapshot(), stage: 'completed', executionOutcome, cleanupStatus: 'verified' }
      const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter(s)}><LearningLab locale={locale} setLocale={() => undefined} onOpenLearning={() => undefined} runtimeBusy={false} /></ScenarioAdapterProvider>)
      const top = html.slice(0, html.indexOf('aria-label="' + (locale === 'en' ? 'Experiment steps' : '實驗步驟') + '"'))
      expect(top).toContain(`data-execution-outcome="${executionOutcome}"`)
      expect(top).toContain('data-cleanup-status="verified"')
      expect(top).toContain(locale === 'en' ? 'Cleanup completion does not mean execution succeeded.' : '清理完成不代表執行成功。')
      const nav = html.match(/<nav[^>]*>[\s\S]*?<\/nav>/)![0]
      expect(nav).not.toContain('✓')
      expect(nav).not.toContain('bg-emerald-100')
      const panel = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter(s)}><OnpremPolicyPanel /></ScenarioAdapterProvider>)
      expect(panel.indexOf('data-testid="onprem-round-outcome"')).toBeLessThan(panel.indexOf('historical round audit records') >= 0 ? panel.indexOf('historical round audit records') : panel.indexOf('以下為此輪歷史稽核'))
    }
  })
  it.each(['en', 'zh-TW'] as const)('renders bounded diagnostics in %s, never policy booleans', (locale) => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => locale } })
    const s = snapshot()
    s.actions = [
      { id: 'execution', kind: 'execution_failure', code: 'ue.registration_rejected', stage: 'registering', observedAt: new Date(now).toISOString(), requested: false, accepted: false, installed: false, effectVerified: false },
      { id: 'traffic', kind: 'traffic_failure', code: 'batch.window_unverified', phase: 'final_freshness', requestedAt: new Date(now).toISOString(), requested: true, accepted: false, installed: false, effectVerified: false },
      { id: 'unknown-diagnostic', kind: 'traffic_failure', code: 'raw-secret', phase: 'raw-secret', requestedAt: 'raw-secret', requested: false, accepted: false, installed: false, effectVerified: false },
    ]
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter(s)}><OnpremPolicyPanel /></ScenarioAdapterProvider>)
    const cards = html.match(/<article[\s\S]*?<\/article>/g)!.join('')
    expect(cards).toContain('ue.registration_rejected')
    expect(cards).toContain('registering')
    expect(cards).toContain('batch.window_unverified')
    expect(cards).toContain('final_freshness')
    expect(cards).toContain(new Date(now).toISOString())
    expect(cards).toContain(locale === 'en' ? 'Execution stopped diagnostic (not policy)' : '執行未完成診斷（非政策）')
    expect(cards).not.toContain('raw-secret')
    expect(cards).not.toContain('effectVerified')
    expect(cards).not.toContain('Unclassified')
    expect(cards).not.toContain('application-policy-audit')
  })
const now = Date.parse('2026-09-28T02:00:00Z')
const empty = { concert: 0, typhoon: 0, accident: 0, medical: 0, iot_surge: 0 }
const draft = { concert: '0', typhoon: '0', accident: '0', medical: '0', iot_surge: '0' }
function snapshot(): ScenarioSnapshot {
  const binding = { scenario: 'baseline' as const, supi: 'imsi-208930000000001', sessionId: '1', ueIp: '10.101.0.1', tun: 'uesimtun0', upf: 'upf-embb', podUid: 'uid1' }
  return { roundId: 'round1', generation: 1, sequence: 1, policyRevision: 0, observedAt: new Date(now).toISOString(), stage: 'measuring_baseline', executionOutcome: null, cleanupStatus: 'pending', allocation: { baselineUes: 1, events: empty, total: 1 }, counts: { allocated: 1, registered: 1, pduEstablished: 1, trafficVerified: 1 }, capabilities: { start: true, staticPolicy: false, aiPolicy: false }, actions: [], errors: [], perUe: [binding], measurements: [{ ...binding, roundId: 'round1', generation: 1, policyRevision: 0, source: 'receiver', observedAt: new Date(now).toISOString(), receivedUplinkMbps: 2, receivedDownlinkMbps: 3, rttMs: null }] }
}
function adapter(s: ScenarioSnapshot | null = snapshot()): ScenarioAdapter {
  return { snapshot: s, error: '', pending: false, uncertain: false, now, fresh: true, submit: vi.fn(), cancel: vi.fn() }
}
afterEach(() => { vi.unstubAllEnvs(); vi.unstubAllGlobals() })

describe('historical derived traffic aggregates', () => {
  it('reads old aggregate classification without mutating the historical input', () => {
    const old = { id: 'aggregate', kind: 'traffic_aggregate', accepted: true, effectVerified: true }
    const result = parseScenarioSnapshot({ ...snapshot(), actions: [old] })
    expect(result.actions[0]).toEqual({ ...old, requested: false, installed: false })
    expect(old).not.toHaveProperty('requested')
    expect(old).not.toHaveProperty('installed')
  })
  it.each([
    { id: 'a', kind: 'policy_apply', accepted: true, effectVerified: true },
    { id: 'a', kind: 'traffic_aggregate', accepted: true },
    { id: 'a', kind: 'traffic_aggregate', accepted: true, effectVerified: true, requested: null },
  ])('still rejects missing observations or malformed classifications: %j', (action) => {
    expect(() => parseScenarioSnapshot({ ...snapshot(), actions: [action] })).toThrow('Invalid scenario snapshot')
  })
})

describe('commissioning and verified AI admission', () => {
  const commissioning = { applicationMaxUes: 100, verifiedMaxUes: 0,
    verifiedMaxUesScope: 'scenario-offered-load-v1' as const,
    commissioningEnabled: true, candidateMaxUes: 100, admissionMaxUes: 100,
    commissioningProfile: 'scenario-offered-load-v1', staticPolicy: false, aiPolicy: false }
  const allocation = { baselineUes: 100, events: empty, total: 100 }

  it('admits the explicit unverified candidate while rejecting a verified-one claim', () => {
    expect(admissionLimit(commissioning)).toBe(100)
    expect(allocationAdmitted(commissioning, allocation)).toBe(true)
    expect(admissionLimit({ ...commissioning, verifiedMaxUes: 1 })).toBeNull()
    expect(allocationAdmitted({ ...commissioning, verifiedMaxUes: 1 }, allocation)).toBe(false)
  })

  it('requires verified 100 UE and AI policy for formal admission', () => {
    const formal = { ...commissioning, commissioningEnabled: false,
      candidateMaxUes: null, commissioningProfile: null,
      verifiedMaxUes: 100, aiPolicy: true }
    expect(admissionLimit(formal)).toBe(100)
    expect(admissionLimit({ ...formal, verifiedMaxUes: 1 })).toBeNull()
    expect(admissionLimit({ ...formal, aiPolicy: false })).toBeNull()
    expect(admissionLimit({ ...formal, commissioningEnabled: true })).toBeNull()
  })
})

describe('historical capacity verdict is separate from execution success', () => {
  const actual154 = Object.values(import.meta.glob<ScenarioSnapshot>('../../../../.cache/kubeadm-lab/gen154-quality-summary111.json', { eager: true, import: 'default' }))[0]
  it.skipIf(!actual154)('parses and renders the actual immutable gen154 summary without live flow promotion', () => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => 'en' } })
    const s = parseScenarioSnapshot(JSON.parse(JSON.stringify(actual154)))
    expect(s.generation).toBe(154)
    expect(s.performance?.flowCount).toBe(100)
    expect(s.performance?.status).toBe('passed')
    expect(s.cleanupStatus).toBe('not_started')
    const html = renderToStaticMarkup(<OnpremRoundEvidence adapter={adapter(s)} />)
    expect(html).toContain('Criteria met')
    expect(s.performance?.promotionEligible).toBe(false)
    expect(verifiedReceiverMeasurements(s, Date.parse(s.observedAt!) + 60000)).toEqual([])
  })
  function failedCapacity(): ScenarioSnapshot {
    const s = { ...snapshot(), stage: 'completed', executionOutcome: 'passed' as const, cleanupStatus: 'verified' }
    return { ...s, performance: { status: 'failed', criteriaId: 'capacity-delivery-v1',
      scope: 'historical-bounded-offered-load-delivery', reason: 'delivery_criteria_not_met',
      flowCount: 4, failedFlowCount: 1, failedFlows: [{ stage: 'measuring_result', supi: s.perUe[0].supi,
        direction: 'dl', appliedKbps: 400, offeredAppliedRatio: 1, receivedAppliedRatio: 0.85,
        conservativeUniqueAppliedRatio: 0.85, receiverLossPercent: 15 }],
      provenance: { roundId: s.roundId, generation: s.generation, sequence: s.sequence, observedAt: s.observedAt,
        source: 'raw-native-iperf3-reports', historical: true, currentNetworkStateClaimed: false },
      promotionEligible: false, qosEffectClaimed: false } }
  }
  it.each(['en', 'zh-TW'] as const)('shows failed delivery despite passed execution in %s', (locale) => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => locale } })
    const s = parseScenarioSnapshot(failedCapacity())
    const html = renderToStaticMarkup(<OnpremRoundEvidence adapter={adapter(s)} />)
    expect(html).toContain('data-execution-outcome="passed"')
    expect(html).toContain('data-performance-status="failed"')
    expect(html).toContain(locale === 'en' ? 'Criteria not met' : '未達標')
    expect(html).toContain('1 / 4')
    expect(html).toContain(locale === 'en' ? 'historical round measurements' : '本輪歷史量測')
  })
  it('does not infer a capacity pass from missing evidence', () => {
    const html = renderToStaticMarkup(<OnpremRoundEvidence adapter={adapter(snapshot())} />)
    expect(html).toContain('data-performance-status="unavailable"')
  })
  it.each(['results_ready', 'cleaning', 'completed'])('shows historical quality in %s without admitting stale current traffic', (stage) => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => 'en' } })
    const s = failedCapacity()
    s.stage = stage
    s.cleanupStatus = stage === 'completed' ? 'verified' : 'blocked'
    s.executionOutcome = 'failed'
    s.observedAt = '2000-01-01T00:00:00Z'
    s.performance!.provenance.observedAt = s.observedAt
    const parsed = parseScenarioSnapshot(s)
    const html = renderToStaticMarkup(<OnpremRoundEvidence adapter={adapter(parsed)} />)
    expect(html).toContain('data-performance-status="failed"')
    expect(html).toContain('data-execution-outcome="failed"')
    expect(html).toContain('Criteria not met')
    expect(freshTimestamp(s.observedAt, now)).toBe(false)
    expect(s.capabilities.staticPolicy).toBe(false)
    expect(s.capabilities.aiPolicy).toBe(false)
    expect(s.performance!.promotionEligible).toBe(false)
  })
  it.each(['results_ready', 'cleaning'])('accepts complete passed historical verdict before release in %s', (stage) => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => 'en' } })
    const s = failedCapacity(); s.stage = stage; s.cleanupStatus = 'not_started'
    Object.assign(s.performance!, { status: 'passed', reason: 'delivery_criteria_met', failedFlowCount: 0, failedFlows: [] })
    const html = renderToStaticMarkup(<OnpremRoundEvidence adapter={adapter(parseScenarioSnapshot(s))} />)
    expect(html).toContain('Criteria met')
    expect(html).toContain('data-cleanup-status="not_started"')
    expect(html).toContain('not current network state, capacity certification or a QoS policy effect')
  })
  it.each(['measurements_not_ready', 'round_not_completed', 'evidence_invalid_or_incomplete'])('labels pending versus unavailable: %s', (reason) => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => 'en' } })
    const s = failedCapacity()
    Object.assign(s.performance!, { status: 'unavailable', reason, flowCount: 0, failedFlowCount: 0, failedFlows: [] })
    const html = renderToStaticMarkup(<OnpremRoundEvidence adapter={adapter(parseScenarioSnapshot(s))} />)
    expect(html).toContain(reason === 'evidence_invalid_or_incomplete' ? 'Measurement evidence unavailable' : 'Waiting for complete measurements')
    expect(html).not.toContain('Criteria met')
  })
  it.each(['sequence', 'observedAt', 'failedFlowCount', 'nan', 'inflight', 'promotion', 'foreignUe', 'duplicate'])('rejects invalid verdict: %s', (mutation) => {
    const s = failedCapacity()
    const p = s.performance!
    if (mutation === 'sequence') p.provenance.sequence += 1
    if (mutation === 'observedAt') p.provenance.observedAt = null
    if (mutation === 'failedFlowCount') p.failedFlowCount = 0
    if (mutation === 'nan') p.failedFlows[0].receiverLossPercent = NaN
    if (mutation === 'inflight') s.stage = 'measuring_result'
    if (mutation === 'promotion') Object.assign(p, { promotionEligible: true })
    if (mutation === 'foreignUe') p.failedFlows[0].supi = 'imsi-208930999999999'
    if (mutation === 'duplicate') { p.failedFlows.push({ ...p.failedFlows[0] }); p.failedFlowCount = 2 }
    expect(() => parseScenarioSnapshot(s)).toThrow('Invalid capacity performance verdict')
  })
})

describe('active allocation versus untouched next-round draft', () => {
  it.each([403, 409])('keeps an empty draft disabled after definitive HTTP%s', (status) => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => 'en' } })
    const completed = { ...snapshot(), stage: 'completed', cleanupStatus: 'verified', capabilities: { ...snapshot().capabilities,
      verifiedMaxUes: 100, commissioningEnabled: false, candidateMaxUes: null, commissioningProfile: null, admissionMaxUes: 100, aiPolicy: true } }
    const value = { ...adapter(completed), error: `Scenario API unavailable: HTTP ${status}`, blockingError: false }
    const render = (a: ScenarioAdapter) => renderToStaticMarkup(<ScenarioAdapterProvider value={a}><EventConsole /></ScenarioAdapterProvider>)
    expect(render(value)).toMatch(/type="submit" disabled=""/)
    expect(render({ ...value, blockingError: true })).toMatch(/type="submit" disabled=""/)
    expect(render({ ...value, uncertain: true })).toMatch(/type="submit" disabled=""/)
  })
  it.each(['en', 'zh-TW'] as const)('mounts existing registering25 and cleaning from snapshot in %s', (locale) => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => locale } })
    for (const stage of ['registering', 'cleaning']) {
      const s = { ...snapshot(), stage, strategy: 'none', allocation: { baselineUes: 0, events: { ...empty, concert: 25 }, total: 25 } }
      const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter(s)}><EventConsole /></ScenarioAdapterProvider>)
      expect(html).toContain('data-source="active-round"')
      expect(html).toContain(locale === 'en' ? 'Current round allocation (read-only; not the next draft)' : '目前輪次配置（唯讀；非下一輪草稿）')
      expect(html).toContain(locale === 'en' ? 'Requested round participants 25 / 100' : '本輪要求參與者 25 / 100')
      expect(html).not.toContain(locale === 'en' ? 'remaining 25' : '剩餘 25')
      expect(html).toMatch(/id="scenario-ues-concert"[^>]*value="25"/)
      expect(html).toMatch(/type="checkbox"[^>]*checked=""/)
      expect(html).toContain('<fieldset disabled=""')
      expect(html).toMatch(/type="submit" disabled=""/)
    }
  })
  it('restores the same user draft after active and cleaning projections without overwriting it', () => {
    const local = { baseline: '3', draft: { ...draft, concert: '7', medical: '2' },
      included: { concert: true, typhoon: false, accident: false, medical: true, iot_surge: false }, strategy: 'ai' as const }
    const original = JSON.stringify(local)
    const active = { ...snapshot(), strategy: 'none', allocation: { baselineUes: 0, events: { ...empty, concert: 25 }, total: 25 } }
    expect(scenarioConsoleView(active, local).draft.concert).toBe('25')
    expect(scenarioConsoleView({ ...active, stage: 'cleaning' }, local).draft.concert).toBe('25')
    const released = { ...active, stage: 'completed', cleanupStatus: 'verified' }
    expect(scenarioConsoleView(released, local)).toEqual({ ...local, active: false })
    expect(scenarioConsoleView({ ...released, stage: 'idle' }, local)).toEqual({ ...local, active: false })
    expect(JSON.stringify(local)).toBe(original)
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter(released)}><EventConsole /></ScenarioAdapterProvider>)
    expect(html).toContain('data-source="next-draft"')
    expect(html).not.toContain('<fieldset disabled=""')
  })
  it.each(['pending', 'uncertain'] as const)('labels locked next draft honestly while %s', (status) => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => 'en' } })
    const value = { ...adapter({ ...snapshot(), stage: 'completed', cleanupStatus: 'verified' }), [status]: true }
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={value}><EventConsole /></ScenarioAdapterProvider>)
    expect(html).toContain('data-source="next-draft"')
    expect(html).toContain(status === 'pending' ? 'Submission pending' : 'Submission outcome uncertain')
    expect(html).toMatch(/type="submit" disabled=""/)
  })
  it('does not infer a missing active strategy from local draft', () => {
    const local = { baseline: '0', draft, included: Object.fromEntries(SCENARIO_EVENTS.map(k => [k, false])) as Record<typeof SCENARIO_EVENTS[number], boolean>, strategy: 'none' as const }
    expect(scenarioConsoleView(snapshot(), local).strategy).toBeNull()
  })
})

describe('actual shared UE budget', () => {
  it.each([0, 1, 50, 99, 100])('accepts baseline-only draft %i without phantom event allocation', (n) => expect(parseScenarioAllocation(String(n), draft)?.total).toBe(n))
  it('includes all five event groups in the same total', () => {
    expect(parseScenarioAllocation('20', { concert: '10', typhoon: '15', accident: '20', medical: '5', iot_surge: '30' })?.total).toBe(100)
    expect(parseScenarioAllocation('101', { concert: '80', typhoon: '80', accident: '80', medical: '80', iot_surge: '80' })).toBeNull()
  })
  it.each(['101', '501', '-1', '1.5', 'NaN', 'Infinity', '', '1e1'])('rejects invalid counts %s', (value) => expect(parseScenarioAllocation(value, draft)).toBeNull())
  it('supports all32 event combinations within the budget', () => {
    for (let mask = 0; mask < 32; mask++) {
      const events = Object.fromEntries(SCENARIO_EVENTS.map((key, i) => [key, mask & (1 << i) ? '5' : '0'])) as typeof draft
      expect(parseScenarioAllocation('5', events)?.total).toBeLessThanOrEqual(30)
    }
  })
})

describe('snapshot freshness and identity', () => {
  it.each(['cleaning', 'completed'])('accepts serialized preallocation %s without inventing UE identity', (stage) => {
    const cleanup = JSON.parse('{"roundId":"cancelled-before-allocation","requestId":"cancelled-request","generation":null,"policyRevision":0,"sequence":12,"observedAt":null,"stage":"cleaning","executionOutcome":"cancelled","cleanupStatus":"pending","allocation":{"baselineUes":0,"events":{"concert":0,"typhoon":0,"accident":0,"medical":0,"iot_surge":0},"total":0},"counts":{"allocated":null,"registered":null,"pduEstablished":null,"trafficVerified":null},"perUe":[],"actions":[],"measurements":[],"errors":[],"capabilities":{"start":false,"staticPolicy":false,"aiPolicy":false}}')
    cleanup.stage = stage
    cleanup.cleanupStatus = stage === 'completed' ? 'verified' : 'pending'
    const parsed = parseScenarioSnapshot(cleanup)
    expect(parsed.generation).toBeNull()
    expect(parsed.executionOutcome).toBe('cancelled')
    expect(roundIsReleased(parsed)).toBe(stage === 'completed')
    expect(verifiedReceiverMeasurements(parsed, now)).toEqual([])
    expect(() => parseScenarioSnapshot({ ...cleanup, perUe: snapshot().perUe })).toThrow()
    expect(() => parseScenarioSnapshot({ ...cleanup, measurements: snapshot().measurements })).toThrow()
  })
  it('accepts actual serialized backend idle shape without inventing generation or observations', () => {
    const idle = JSON.parse('{"roundId":null,"generation":null,"policyRevision":0,"sequence":0,"observedAt":null,"stage":"idle","executionOutcome":null,"cleanupStatus":"not_started","allocation":{"baselineUes":0,"events":{"concert":0,"typhoon":0,"accident":0,"medical":0,"iot_surge":0},"total":0},"counts":{"allocated":null,"registered":null,"pduEstablished":null,"trafficVerified":null},"perUe":[],"actions":[],"measurements":[],"errors":[],"capabilities":{"start":false,"staticPolicy":false,"aiPolicy":false,"reason":"Native scenario traffic/policy capability verification is incomplete"}}')
    expect(parseScenarioSnapshot(idle).generation).toBeNull()
    expect(verifiedReceiverMeasurements(idle, now)).toEqual([])
    expect(strategyAvailable(idle, 'none')).toBe(false)
    expect(() => parseScenarioSnapshot({ ...snapshot(), generation: null })).toThrow()
  })
  it('accepts new rounds with global sequence and rejects prior idle replay', () => {
    const current = { ...snapshot(), roundId: 'round1', sequence: 80, stage: 'completed', cleanupStatus: 'verified' }
    const incoming = { ...snapshot(), roundId: 'round2', sequence: 81, generation: 2 }
    expect(acceptScenarioSnapshot(current, incoming)).toBe(incoming)
    expect(acceptScenarioSnapshot(incoming, { ...snapshot(), roundId: null, generation: null, sequence: 0, stage: 'idle' })).toBe(incoming)
  })
  it('accepts actual ledger reserve before UE generation is assigned', () => {
    const reserved = JSON.parse('{"roundId":"round2","requestId":"request2","generation":null,"policyRevision":0,"sequence":81,"observedAt":null,"stage":"preflight","executionOutcome":null,"cleanupStatus":"not_started","allocation":{"baselineUes":1,"events":{"concert":0,"typhoon":0,"accident":0,"medical":0,"iot_surge":0},"total":1},"counts":{"allocated":null,"registered":null,"pduEstablished":null,"trafficVerified":null},"perUe":[],"actions":[],"measurements":[],"errors":[],"capabilities":{"start":false,"staticPolicy":false,"aiPolicy":false}}')
    const parsed = parseScenarioSnapshot(reserved)
    const old = { ...snapshot(), sequence: 80, stage: 'completed', cleanupStatus: 'verified' }
    expect(acceptScenarioSnapshot(old, parsed)).toBe(parsed)
    expect(parsed.generation).toBeNull()
    expect(verifiedReceiverMeasurements(parsed, now)).toEqual([])
    expect(parseScenarioSnapshot({ ...reserved, stage: 'allocating' }).generation).toBeNull()
    expect(() => parseScenarioSnapshot({ ...reserved, perUe: snapshot().perUe })).toThrow()
  })
  it('accepts only exact fresh authoritative receiver joins', () => {
    expect(verifiedReceiverMeasurements(snapshot(), now)).toHaveLength(1)
    expect(verifiedReceiverMeasurements(snapshot(), now + 15001)).toEqual([])
    expect(verifiedReceiverMeasurements(snapshot(), now - 1001)).toEqual([])
    expect(freshTimestamp(null, now)).toBe(false)
  })
  it.each(['roundId', 'generation', 'policyRevision', 'supi', 'ueIp', 'sessionId', 'podUid', 'tun', 'upf', 'scenario', 'source'])('rejects changed %s', (key) => {
    const s = snapshot()
    Object.assign(s.measurements[0], { [key]: 'other' })
    expect(verifiedReceiverMeasurements(s, now)).toEqual([])
  })
  it('rejects ambiguous duplicate bindings and measurements', () => {
    const s = snapshot(); s.perUe.push(s.perUe[0])
    expect(verifiedReceiverMeasurements(s, now)).toEqual([])
    const t = snapshot(); t.measurements.push(t.measurements[0])
    expect(verifiedReceiverMeasurements(t, now)).toEqual([])
  })
  it('ping/counts alone, cleaning, and null rates do not animate', () => {
    const s = snapshot(); s.measurements = []
    expect(verifiedReceiverMeasurements(s, now)).toEqual([])
    expect(verifiedReceiverMeasurements({ ...snapshot(), stage: 'cleaning' }, now)).toEqual([])
    const t = snapshot(); t.measurements[0].receivedUplinkMbps = null; t.measurements[0].receivedDownlinkMbps = null
    expect(verifiedReceiverMeasurements(t, now)).toEqual([])
  })
  it('ignores stale polling, old generations, and old policy revisions', () => {
    const s = snapshot()
    expect(acceptScenarioSnapshot(s, { ...s, sequence: 0 })).toBe(s)
    expect(acceptScenarioSnapshot(s, { ...s, sequence: 2, generation: 0 })).toBe(s)
    const t = { ...s, policyRevision: 3 }
    expect(acceptScenarioSnapshot(t, { ...s, sequence: 2 })).toBe(t)
    expect(acceptScenarioSnapshot(s, { ...s, sequence: 2 }).sequence).toBe(2)
  })
  it('rejects malformed observations without fabricating counts or timestamps', () => {
    expect(parseScenarioSnapshot(snapshot())).toEqual(snapshot())
    for (const change of [{ observedAt: undefined }, { sequence: -1 }, { counts: {} }, { measurements: [null] }, { executionOutcome: {} }, { actions: [{ id: 'a', effectVerified: 'yes' }] }]) {
      expect(() => parseScenarioSnapshot({ ...snapshot(), ...change })).toThrow()
    }
  })
})

describe('durable request reconciliation', () => {
  it.each([400, 401, 403, 404, 409, 422, 503])('HTTP%i is a definitive rejection, not an uncertain accepted action', (status) => {
    expect(new ScenarioHttpError(status).definitive).toBe(true)
  })
  it('transport errors and HTTP500 do not claim rejection', () => {
    expect(new ScenarioHttpError(500).definitive).toBe(false)
    expect(new TypeError('network') instanceof ScenarioHttpError).toBe(false)
  })
  it('restores a pending request after reload and reconciles only the matching request', () => {
    const pending = { id: 'request1', kind: 'start' as const, roundId: null }
    const restored = readPendingScenario({ getItem: () => JSON.stringify(pending) })
    expect(restored).toEqual(pending)
    expect(pendingScenarioResolved(restored, { ...snapshot(), requestId: 'other' })).toBe(false)
    expect(canCancelScenario(restored, { ...snapshot(), requestId: 'other' })).toBe(false)
    expect(pendingScenarioResolved(restored, { ...snapshot(), requestId: 'request1' })).toBe(true)
    expect(canCancelScenario(restored, { ...snapshot(), requestId: 'request1' })).toBe(true)
  })
  it('allows cancellation of a known owned round during uncertain cancellation, and reconciles cleanup', () => {
    const pending = { id: 'cancel1', kind: 'cancel' as const, roundId: 'round1' }
    expect(canCancelScenario(pending, snapshot())).toBe(true)
    expect(pendingScenarioResolved(pending, snapshot())).toBe(false)
    expect(pendingScenarioResolved(pending, { ...snapshot(), stage: 'cleaning' })).toBe(true)
    expect(pendingScenarioResolved(pending, { ...snapshot(), stage: 'completed' })).toBe(true)
    expect(canCancelScenario(pending, { ...snapshot(), roundId: 'round2' })).toBe(false)
  })
  it('does not discard malformed durable state as if nothing was sent', () => {
    expect(() => readPendingScenario({ getItem: () => '{bad' })).toThrow()
    expect(() => readPendingScenario({ getItem: () => '{"id":null}' })).toThrow()
  })
})

describe('native lifecycle UI and unchanged cloud path', () => {
  beforeEach(() => vi.stubGlobal('window', { sessionStorage: { getItem: () => 'en' } }))
  it('does not treat results-ready or failed-cleanup as released', () => {
    expect(roundIsReleased({ ...snapshot(), stage: 'results_ready', cleanupStatus: 'pending' })).toBe(false)
    expect(roundIsReleased({ ...snapshot(), stage: 'completed', cleanupStatus: 'failed' })).toBe(false)
    expect(roundIsReleased({ ...snapshot(), stage: 'completed', cleanupStatus: 'verified' })).toBe(true)
    expect(onpremJourneyStep('cleaning')).toBe(5)
    expect(onpremJourneyStep('registering')).toBe(3)
  })
  it('missing capabilities are unavailable, never advisory success', () => {
    expect(strategyAvailable(null, 'none')).toBe(false)
    expect(strategyAvailable(snapshot(), 'none')).toBe(false)
    expect(strategyAvailable(snapshot(), 'ai')).toBe(false)
    expect(strategyAvailable(snapshot(), 'static')).toBe(false)
  })
  it('actually wires original LearningLab and EventConsole to native form, not legacy scales', () => {
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter(null)}><LearningLab locale="en" setLocale={() => undefined} onOpenLearning={() => undefined} runtimeBusy={false} /></ScenarioAdapterProvider>)
    expect(html).toContain('onprem-scenario-console')
    expect(html).toContain('persistent-fleet-panel')
    expect(html).toContain('This fleet is independent of per-round scenario traffic')
    expect(html).toContain('Online status (not round participants)')
    expect(html).toContain('Requested round participants 0 / 100')
    expect(html).toContain('Only AI strategy selection is open for now')
    expect(html).toMatch(/<input(?=[^>]*name="onprem-strategy")(?=[^>]*value="none")(?=[^>]*disabled="")[^>]*>/)
    expect(html).toMatch(/<input(?=[^>]*name="onprem-strategy")(?=[^>]*value="static")(?=[^>]*disabled="")[^>]*>/)
    expect(html).toMatch(/<input(?=[^>]*name="onprem-strategy")(?=[^>]*value="ai")(?=[^>]*checked="")[^>]*>/)
    expect(html).toMatch(/type="submit" disabled=""/)
    expect(html).not.toContain('round request must exactly match')
    expect(html).not.toContain('remaining 50')
    expect(html).toMatch(/data-testid="fleet-round-assigned"[^>]*>—</)
    expect(html).toContain('scenario-baseline-ues')
    expect(html).toContain('max="100"')
    expect(html).not.toContain('max="1500000"')
    expect(html).not.toContain('scenario-flow-particle')
    expect(html).toContain('verification_unavailable')
    for (const event of SCENARIO_EVENTS) expect(html).toContain(`scenario-ues-${event}`)
  })
  it('renders original cloud event limits without native provider', () => {
    const html = renderToStaticMarkup(<EventConsole />)
    expect(html).toContain('max="1500000"')
    expect(html).not.toContain('onprem-scenario-console')
    expect(html).toMatch(/<input(?=[^>]*name="slice-strategy")(?=[^>]*value="none")(?=[^>]*disabled="")[^>]*>/)
    expect(html).toMatch(/<input(?=[^>]*name="slice-strategy")(?=[^>]*value="static")(?=[^>]*disabled="")[^>]*>/)
    expect(html).toMatch(/<input(?=[^>]*name="slice-strategy")(?=[^>]*value="ai")(?=[^>]*checked="")[^>]*>/)
  })
  it('shows native flow only for fresh receiver evidence, not stale cloud data', () => {
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter()}><LearningTopology /></ScenarioAdapterProvider>)
    expect(html).toContain('scenario-flow-particle')
    const stale = { ...adapter(), now: now + 16000 }
    expect(renderToStaticMarkup(<ScenarioAdapterProvider value={stale}><LearningTopology /></ScenarioAdapterProvider>)).not.toContain('scenario-flow-particle')
    expect(renderToStaticMarkup(<ScenarioAdapterProvider value={{ ...adapter(), error: 'offline', fresh: false }}><LearningTopology /></ScenarioAdapterProvider>)).not.toContain('scenario-flow-particle')
  })
  it('keeps requested/accepted/installed/effectVerified independent', () => {
    const s = snapshot(); s.actions = [{ id: 'a', kind: 'application_policy', requested: true, accepted: true, installed: false, effectVerified: false }]
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter(s)}><OnpremPolicyPanel /></ScenarioAdapterProvider>)
    expect(html).toContain('application-policy-audit')
    expect(html).toContain('Official PCF')
    expect(html).toContain('Effect verified</dt><dd>Not confirmed')
    expect(html).toContain('Installed</dt><dd>Not confirmed')
    expect(html).toContain('Requested</dt><dd>Recorded: yes')
    expect(html).toContain('Accepted</dt><dd>Recorded: yes')
  })
  it('NONE resource audits and unknown kinds never imply official policy confirmation', () => {
    const s = snapshot()
    s.actions = ['ue_allocation', 'traffic_window', 'no_additional_policy', 'zero_workload', 'ue_stop', 'future_kind', undefined].map((kind, i) => ({ id: String(i), kind, requested: true, accepted: true, installed: true, effectVerified: true }))
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter(s)}><OnpremPolicyPanel /></ScenarioAdapterProvider>)
    expect(html).not.toContain('Official PCF')
    expect(html).not.toContain('application-policy-audit')
    expect(html.match(/data-testid="resource-action-audit"/g)).toHaveLength(7)
    expect(html).toContain('No additional policy (no N5 policy submitted)')
    expect(html).toContain('Unclassified action (not treated as policy)')
  })
  it('preserves historical policy audit without claiming current installation', () => {
    const s = snapshot(); s.actions = [{ id: 'past', kind: 'application_policy', requested: true, accepted: true, installed: true, effectVerified: true }]
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={{ ...adapter(s), fresh: false }}><OnpremPolicyPanel /></ScenarioAdapterProvider>)
    expect(html).toContain('historical round audit records')
    expect(html).toContain('Installed</dt><dd>Recorded: yes')
  })
  it('labels a completed receiver window as recent measurement, not live traffic', () => {
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter({ ...snapshot(), stage: 'results_ready' })}><LearningTopology /></ScenarioAdapterProvider>)
    expect(html).toContain('recent receiver measurement')
    expect(html).not.toContain('traffic live')
    expect(html).not.toContain('>LIVE<')
    const cleaning = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter({ ...snapshot(), stage: 'cleaning' })}><LearningTopology /></ScenarioAdapterProvider>)
    expect(cleaning).not.toContain('scenario-flow-particle')
    expect(cleaning).not.toContain('recent receiver measurement')
  })
  it('identifies the header controller as a separate source from the round', () => {
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter({ ...snapshot(), stage: 'results_ready' })}><LearningLab locale="en" setLocale={() => undefined} onOpenLearning={() => undefined} runtimeBusy={false} /></ScenarioAdapterProvider>)
    expect(html).toContain('UE controller (separate source)')
    expect(html).toContain('results_ready')
  })
  it('renders equivalent Chinese truthfulness labels', () => {
    vi.stubGlobal('window', { sessionStorage: { getItem: () => 'zh-TW' } })
    const s = snapshot(); s.actions = [{ id: 'none', kind: 'no_additional_policy', requested: false, accepted: false, installed: false, effectVerified: false }]
    const html = renderToStaticMarkup(<ScenarioAdapterProvider value={adapter(s)}><OnpremPolicyPanel /><LearningTopology /></ScenarioAdapterProvider>)
    expect(html).toContain('不新增策略（未送出 N5 政策）')
    expect(html).toContain('資源與量測稽核（非政策確認）')
    expect(html).toContain('近期接收端實測')
    expect(html).not.toContain('流量傳輸中')
  })
  it('preserves failed execution after cleanup and warns unknown submissions', () => {
    const s = { ...snapshot(), stage: 'completed', executionOutcome: 'failed' as const, cleanupStatus: 'verified' }
    const html = renderToStaticMarkup(<OnpremRoundEvidence adapter={{ ...adapter(s), uncertain: true }} />)
    expect(html).toContain('failed'); expect(html).toContain('verified')
    expect(html).not.toContain('scenario-flow-particle')
  })
  it('keeps prior cleanup diagnostics separate from current verified release in both locales', () => {
    const s = { ...snapshot(), stage: 'completed', executionOutcome: 'passed' as const,
      cleanupStatus: 'verified', errors: ['Cleanup probe: release.observation_failed'] }
    for (const locale of ['en', 'zh-TW']) {
      vi.stubGlobal('window', { sessionStorage: { getItem: () => locale } })
      const html = renderToStaticMarkup(<OnpremRoundEvidence adapter={adapter(s)} />)
      expect(html).toContain('aria-label="Round diagnostic history"')
      expect(html).toContain(locale === 'en' ? 'Round diagnostic history (not live status)' : '本輪診斷紀錄（非即時狀態）')
      expect(html).toContain('Cleanup probe: release.observation_failed')
      expect(html).toContain('data-cleanup-status="verified"')
    }
  })
  it('allows only blocked-cleaning retry and never restarts a completed round', () => {
    const html = (stage: string, cleanupStatus: string) => renderToStaticMarkup(<OnpremRoundEvidence adapter={adapter({ ...snapshot(), stage, cleanupStatus, executionOutcome: 'failed' })} />)
    expect(html('cleaning', 'pending')).toMatch(/<button[^>]*disabled=""[^>]*>Normal cleanup in progress/)
    expect(html('cleaning', 'blocked')).toContain('>Retry cleanup</button>')
    expect(html('cleaning', 'blocked')).not.toMatch(/<button[^>]*disabled=""/)
    expect(html('completed', 'verified')).not.toContain('<button')
    expect(html('cleaning', 'blocked')).toContain('failed')
  })
})

describe('on-prem route contract', () => {
  it('uses dedicated exact routes and numeric zero values, never legacy scenario trigger', async () => {
    vi.stubEnv('VITE_API_URL', 'http://localhost:8000'); vi.stubEnv('VITE_RUNTIME_PROFILE', 'onprem')
    const fetch = vi.fn().mockResolvedValue({ ok: true, json: async () => snapshot() }); vi.stubGlobal('fetch', fetch)
    await getScenarioRound()
    const request = { requestId: 'r1', baselineUes: 0, events: { ...empty, concert: 10, typhoon: 5 }, strategy: 'ai' as const }
    await startScenarioRound(request); await cancelScenarioRound('round1', 'r2')
    expect(fetch.mock.calls[0][0]).toBe('http://localhost:8000/api/onprem/scenario-rounds/current?view=summary')
    expect(fetch.mock.calls[1][1].body).toBe(JSON.stringify(request))
    expect(fetch.mock.calls[2][0]).toBe('http://localhost:8000/api/onprem/scenario-rounds/round1/cancel')
  })
  it('rejects 501 locally and missing API cannot silently fall back', async () => {
    vi.stubEnv('VITE_RUNTIME_PROFILE', 'onprem')
    const fetch = vi.fn().mockResolvedValue({ ok: false, status: 404 }); vi.stubGlobal('fetch', fetch)
    expect(() => startScenarioRound({ requestId: 'r', baselineUes: 501, events: empty, strategy: 'none' })).toThrow()
    expect(fetch).not.toHaveBeenCalled()
    await expect(getScenarioRound()).rejects.toThrow('HTTP 404')
    expect(fetch).toHaveBeenCalledTimes(1)
  })
})
