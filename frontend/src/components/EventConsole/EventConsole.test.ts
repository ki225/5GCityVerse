import { describe, it, expect } from 'vitest'
import { canSubmitWithRuntime, EVENT_SCALE_STEP, EVENTS, extendPollingDeadline, formatOptionalMeasurement, isBaselineFlow, resolveSubmitPanelPhase, runtimeCapDescription, scenarioRuntimeLabel, selectSessionBearerFlows, SERVICE_NEEDS, shouldEarlyExitOnWsSignal, shouldShowResetControl, stageDescription, STATUS_POLL_GRACE_MS, strategyLockMessage, submitPanelButtonLabel, submitPanelTitle } from './EventConsole'
import type { AgentDecision, PacketFlow, RuntimePrimeStatus } from '../../types'
import { useAppStore } from '../../store/appStore'

describe('novice 5G content', () => {
  it('defines four service-need categories in plain language', () => {
    expect(SERVICE_NEEDS.map((need) => need.type)).toEqual(['eMBB', 'URLLC', 'mMTC', 'V2X'])
    expect(SERVICE_NEEDS.find((need) => need.type === 'eMBB')?.needZh).toContain('很多資料')
    expect(SERVICE_NEEDS.find((need) => need.type === 'URLLC')?.needZh).toContain('不能等')
    expect(SERVICE_NEEDS.find((need) => need.type === 'mMTC')?.titleZh).toContain('MIoT')
    expect(SERVICE_NEEDS.find((need) => need.type === 'V2X')?.needZh).toContain('車輛')
  })

  it('gives every scenario a primary category and a reason without presenting fixed SST or 5QI values', () => {
    expect(Object.fromEntries(EVENTS.map((event) => [event.type, event.slice]))).toEqual({
      concert: 'eMBB',
      typhoon: 'URLLC',
      accident: 'V2X',
      medical: 'URLLC',
      iot_surge: 'mMTC / MIoT',
    })
    expect(EVENTS.every((event) => event.whyZh.length > 10 && event.whyEn.length > 10)).toBe(true)
    expect(EVENTS.map((event) => event.slice).join(' ')).not.toMatch(/SST|5QI/)
  })

  it('states that typhoon and emergency-room traffic can include other service needs', () => {
    const typhoon = EVENTS.find((event) => event.type === 'typhoon')!
    const medical = EVENTS.find((event) => event.type === 'medical')!
    expect(typhoon.alsoZh).toContain('mMTC')
    expect(typhoon.alsoZh).toContain('eMBB')
    expect(medical.alsoZh).toContain('eMBB')
    expect(medical.alsoZh).toContain('mMTC')
  })
})

describe('event scale controls', () => {
  it('uses one shared integer step so number and range inputs accept identical values', () => {
    expect(EVENT_SCALE_STEP).toBe(1)
  })
})

describe('optional bearer measurements', () => {
  it('renders unavailable latency as a dash rather than zero', () => {
    expect(formatOptionalMeasurement(undefined, 'ms')).toBe('—')
    expect(formatOptionalMeasurement(null, 'ms')).toBe('—')
    expect(formatOptionalMeasurement(12.5, 'ms')).toBe('12.5 ms')
  })
})

describe('local runtime traffic cap disclosure', () => {
  const runtimePrime = {
    status: 'success',
    eventType: 'concert',
    observedBeforePlanning: true,
    observedScenarios: ['concert'],
    requestedTrafficProfile: { rateMbps: 80, packetBytes: 1400 },
    appliedTrafficProfile: { rateMbps: 1, packetBytes: 800 },
    localTrafficCapMbps: 1,
  } as RuntimePrimeStatus

  it('states requested and generated traffic without claiming the cap meets the SLA', () => {
    expect(runtimeCapDescription(runtimePrime, 'en')).toBe(
      'Local safety cap 1 Mbps: requested aggregate 80 Mbps, generated aggregate 1 Mbps with 800 B packets; SLA is still evaluated against the original request.',
    )
    expect(stageDescription('traffic_observed', runtimePrime, 'en')).toContain('requested aggregate 80 Mbps, generated aggregate 1 Mbps')
  })

  it('uses aggregate rates for a 12-stream IoT profile and shows the optional PPS cap', () => {
    expect(runtimeCapDescription({
      ...runtimePrime,
      eventType: 'iot_surge',
      requestedTrafficProfile: { rateMbps: 0.417, aggregateRateMbps: 5.004, estimatedAggregatePps: 9773.4375, packetBytes: 64, parallel: 12 },
      appliedTrafficProfile: { rateMbps: 0.0064, aggregateRateMbps: 0.0768, estimatedAggregatePps: 150, packetBytes: 64, parallel: 12 },
      localTrafficCapPps: 150,
    }, 'en')).toBe(
      'Local safety cap 1 Mbps / 150 PPS: requested aggregate 5.004 Mbps, generated aggregate 0.0768 Mbps with 64 B packets; SLA is still evaluated against the original request.',
    )
  })

  it('stays absent when the backend did not report a cap contract', () => {
    expect(runtimeCapDescription({ status: 'success' }, 'en')).toBe('')
  })

  it('keeps the concrete runtime failure and cap visible after the scenario is removed', () => {
    expect(stageDescription('runtime_blocked', {
      ...runtimePrime,
      status: 'error',
      detail: 'concert did not sustain receiver traffic for 35s',
    }, 'en')).toBe(
      'Execution blocked: concert did not sustain receiver traffic for 35s. Local safety cap 1 Mbps: requested aggregate 80 Mbps, generated aggregate 1 Mbps with 800 B packets; SLA is still evaluated against the original request.',
    )
  })
})

describe('submit panel state', () => {
  const text = (zh: string) => zh

  it('stops describing an accepted, running scenario as submitting', () => {
    const phase = resolveSubmitPanelPhase({
      loading: false,
      isSimulating: true,
      reportPending: false,
      isReportGenerating: false,
    })

    expect(phase).toBe('running')
    expect(submitPanelTitle(phase, text)).toBe('情境執行中')
    expect(submitPanelButtonLabel(phase, text)).toBe('情境執行中…')
  })

  it('uses submitting only while the request is waiting for acceptance', () => {
    const phase = resolveSubmitPanelPhase({
      loading: true,
      isSimulating: true,
      reportPending: false,
      isReportGenerating: false,
    })

    expect(phase).toBe('submitting')
    expect(submitPanelTitle(phase, text)).toBe('正在送出情境')
  })

  it('gives report generation precedence after orchestration completes', () => {
    const phase = resolveSubmitPanelPhase({
      loading: false,
      isSimulating: true,
      reportPending: true,
      isReportGenerating: false,
    })

    expect(phase).toBe('reporting')
    expect(submitPanelTitle(phase, text)).toBe('正在產生報告')
  })

  it('gives a blocked terminal state precedence over stale report generation', () => {
    const phase = resolveSubmitPanelPhase({
      loading: false,
      isSimulating: false,
      reportPending: true,
      isReportGenerating: true,
      blocked: true,
    })

    expect(phase).toBe('blocked')
    expect(submitPanelTitle(phase, text)).toBe('執行受阻')
    expect(submitPanelButtonLabel(phase, text)).toBe('重設')
  })
})

describe('strategy-specific lock message', () => {
  const text = (zh: string) => zh

  it('does not describe no-slice or static slicing as AI orchestration', () => {
    expect(strategyLockMessage('none', text)).toContain('共用容量')
    expect(strategyLockMessage('static', text)).toContain('固定切片比例')
    expect(strategyLockMessage('none', text)).not.toContain('AI')
    expect(strategyLockMessage('static', text)).not.toContain('AI')
  })

  it('mentions AI only for the AI dynamic slicing strategy', () => {
    expect(strategyLockMessage('ai', text)).toContain('AI 動態切片')
  })
})

describe('local degraded runtime submission', () => {
  it('allows on-prem submission when free5GC is offline so degraded AI analysis can run', () => {
    expect(canSubmitWithRuntime({ selectedCount: 1, onPremProfile: true, free5gcOffline: true })).toBe(true)
  })

  it('keeps cloud submissions locked when free5GC is offline', () => {
    expect(canSubmitWithRuntime({ selectedCount: 1, onPremProfile: false, free5gcOffline: true })).toBe(false)
  })
})

describe('session bearer filtering', () => {
  const flows = [
    { id: 'baseline', active: true, plane: 'user', scenario: 'baseline' },
    { id: 'concert', active: true, plane: 'user', scenario: 'concert' },
    { id: 'typhoon', active: true, plane: 'user', scenario: 'typhoon' },
    { id: 'control', active: true, plane: 'control', scenario: 'concert' },
  ] as PacketFlow[]

  it('keeps baseline but excludes global scenarios not selected in this session', () => {
    expect(selectSessionBearerFlows(flows, ['concert']).map((flow) => flow.id)).toEqual(['baseline', 'concert'])
    expect(selectSessionBearerFlows(flows, []).map((flow) => flow.id)).toEqual(['baseline'])
  })
})

describe('polling deadline', () => {
  it('extends through the backend traffic end plus inference grace', () => {
    expect(extendPollingDeadline(10_000, 20_000)).toBe(20_000 + STATUS_POLL_GRACE_MS)
    expect(extendPollingDeadline(200_000, 20_000)).toBe(200_000)
  })
})

describe('beginAgentRound', () => {
  it('clears the completed AI center when a newly accepted round starts', () => {
    useAppStore.setState({
      agentDecision: { agentName: 'old-round' } as AgentDecision,
      agentDecisionHistory: [{ executionId: 'old-execution' }] as ReturnType<typeof useAppStore.getState>['agentDecisionHistory'],
      roundReportReady: true,
      agentLog: ['old evidence'],
      runtimePrime: { status: 'success' } as ReturnType<typeof useAppStore.getState>['runtimePrime'],
      orchestrationStage: 'complete',
      isReportGenerating: true,
      reportRequestId: 7,
    })

    useAppStore.getState().beginAgentRound()

    const state = useAppStore.getState()
    expect(state.agentDecision).toBeNull()
    expect(state.agentDecisionHistory).toEqual([])
    expect(state.roundReportReady).toBe(false)
    expect(state.agentLog).toEqual([])
    expect(state.runtimePrime).toBeNull()
    expect(state.orchestrationStage).toBe('queued')
    expect(state.isReportGenerating).toBe(false)
    expect(state.reportRequestId).toBe(7)
  })

  it('locks the strategy selected when the accepted round begins', () => {
    useAppStore.getState().reset()
    useAppStore.getState().setSliceStrategy('ai')
    useAppStore.getState().beginAgentRound()

    expect(useAppStore.getState().submittedSliceStrategy).toBe('ai')
    useAppStore.getState().setSliceStrategy('static')
    expect(useAppStore.getState().sliceStrategy).toBe('ai')

    useAppStore.getState().reset()
    expect(useAppStore.getState().sliceStrategy).toBe('none')
    expect(useAppStore.getState().submittedSliceStrategy).toBeNull()
  })

  it('allows choosing the next strategy after the round has no active scenarios', () => {
    useAppStore.setState({
      sliceStrategy: 'ai',
      submittedSliceStrategy: 'ai',
      orchestrationStage: 'complete',
      isSimulating: false,
      isReportGenerating: false,
      activeScenarios: [],
    })

    useAppStore.getState().setSliceStrategy('static')

    const state = useAppStore.getState()
    expect(state.sliceStrategy).toBe('static')
    expect(state.submittedSliceStrategy).toBeNull()
    expect(state.orchestrationStage).toBe('idle')
  })
})

describe('active scenario lifecycle', () => {
  it('keeps scenarios visible while backend orchestration is still running', () => {
    useAppStore.setState({
      isSimulating: true,
      activeScenarios: [{
        type: 'concert',
        label: 'AR Concert',
        startedAt: 1_000,
        endsAt: 2_000,
        eventScale: 10,
        cityResidents: 100,
        executionId: 'exec-1',
      }],
    })

    useAppStore.getState().pruneActiveScenarios(3_000)

    expect(useAppStore.getState().activeScenarios).toHaveLength(1)
  })

  it('synchronizes all scenarios in a batch to the backend traffic window', () => {
    useAppStore.setState({
      isSimulating: true,
      activeScenarios: ['concert', 'typhoon'].map((type) => ({
        type: type as 'concert' | 'typhoon',
        label: type,
        startedAt: 1_000,
        endsAt: 2_000,
        eventScale: 10,
        cityResidents: 100,
        executionId: 'exec-1',
      })),
    })

    useAppStore.getState().syncActiveScenarioWindow('exec-1', 50_000, 170_000)

    expect(useAppStore.getState().activeScenarios.map(({ startedAt, endsAt }) => [startedAt, endsAt])).toEqual([
      [50_000, 170_000],
      [50_000, 170_000],
    ])
  })
})

describe('scenario runtime label', () => {
  const text = (zh: string) => zh

  it('shows preparation instead of a countdown before traffic is measured', () => {
    expect(scenarioRuntimeLabel({ trafficObserved: false, endsAt: 5_000, now: 1_000, isRunning: true, decisionReady: false }, text)).toBe('流量準備中')
  })

  it('keeps the scenario visibly alive when its nominal timer expires during AI reasoning', () => {
    expect(scenarioRuntimeLabel({ trafficObserved: true, endsAt: 2_000, now: 3_000, isRunning: true, decisionReady: false }, text)).toBe('AI 推理中 · 流量持續')
  })

  it('shows the remaining seconds while the traffic window still has time', () => {
    expect(scenarioRuntimeLabel({ trafficObserved: true, endsAt: 62_000, now: 1_500, isRunning: true, decisionReady: false }, text)).toBe('61s')
  })
})

describe('reset control visibility', () => {
  it('stays visible after a terminal round so the user can call the backend reset API', () => {
    expect(shouldShowResetControl({
      activeCount: 0,
      isSimulating: false,
      isResetting: false,
      hasDecision: true,
      reportReady: false,
      orchestrationStage: 'complete',
    })).toBe(true)
  })

  it('stays hidden before any round starts', () => {
    expect(shouldShowResetControl({
      activeCount: 0,
      isSimulating: false,
      isResetting: false,
      hasDecision: false,
      reportReady: false,
      orchestrationStage: 'idle',
    })).toBe(false)
  })

  it('is available for a blocked round even when no AI decision or report exists', () => {
    expect(shouldShowResetControl({
      activeCount: 0,
      isSimulating: false,
      isResetting: false,
      hasDecision: false,
      reportReady: false,
      orchestrationStage: 'runtime_blocked',
    })).toBe(true)
  })
})

describe('shouldEarlyExitOnWsSignal', () => {
  it('does not early-exit for a multi-scenario batch even when the global WS signal advanced (verificationSummary)', () => {
    const agentDecision = { verificationSummary: { verdict: 'pass' } } as unknown as AgentDecision
    expect(shouldEarlyExitOnWsSignal(2, agentDecision, 'action')).toBe(false)
  })

  it('does not early-exit for a multi-scenario batch even when the global WS signal advanced (blocked stage)', () => {
    expect(shouldEarlyExitOnWsSignal(3, null, 'blocked')).toBe(false)
  })

  it('keeps polling a single scenario after the decision arrives', () => {
    const agentDecision = { verificationSummary: { verdict: 'pass' } } as unknown as AgentDecision
    expect(shouldEarlyExitOnWsSignal(1, agentDecision, 'action')).toBe(false)
  })

  it('lets the terminal REST status end a blocked scenario', () => {
    expect(shouldEarlyExitOnWsSignal(1, null, 'blocked')).toBe(false)
  })

  it('does not early-exit for a single scenario when neither signal is present', () => {
    expect(shouldEarlyExitOnWsSignal(1, null, 'planning')).toBe(false)
  })
})

describe('isBaselineFlow', () => {
  it('treats an undefined scenario as baseline', () => {
    expect(isBaselineFlow(undefined)).toBe(true)
  })

  it('treats an unrecognized scenario string as baseline', () => {
    expect(isBaselineFlow('some_unknown_scenario')).toBe(true)
  })

  it('does not treat a known burst-event scenario as baseline', () => {
    expect(isBaselineFlow('typhoon')).toBe(false)
    expect(isBaselineFlow('concert')).toBe(false)
  })
})
