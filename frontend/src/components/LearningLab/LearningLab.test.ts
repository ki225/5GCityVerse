import { describe, expect, it } from 'vitest'
import { createElement } from 'react'
import { renderToStaticMarkup } from 'react-dom/server'
import { deriveJourneyStep, shouldAutoAdvanceToOutcomes } from './LearningLab'
import { combineDuplexFlows, hasMeasuredScenarioTraffic, NetworkDomainMap } from './LearningTopology'
import type { CityEventType, PacketFlow } from '../../types'

describe('learning lab journey', () => {
  it('moves from setup to baseline, analysis, and outcomes using runtime state', () => {
    expect(deriveJourneyStep({ isSimulating: false, activeCount: 0, hasDecision: false, reportReady: false })).toBe(1)
    expect(deriveJourneyStep({ isSimulating: true, activeCount: 1, hasDecision: false, reportReady: false })).toBe(3)
    expect(deriveJourneyStep({ isSimulating: true, activeCount: 1, hasDecision: true, reportReady: false })).toBe(4)
    expect(deriveJourneyStep({ isSimulating: false, activeCount: 0, hasDecision: true, reportReady: true })).toBe(5)
  })

  it('returns to the visible strategy panel when runtime execution is blocked', () => {
    expect(deriveJourneyStep({ isSimulating: false, activeCount: 0, hasDecision: false, reportReady: true, blocked: true })).toBe(2)
  })

  it('does not let a delayed report callback hide a blocked result', () => {
    expect(shouldAutoAdvanceToOutcomes(true)).toBe(false)
    expect(shouldAutoAdvanceToOutcomes(false)).toBe(true)
  })
})

describe('duplex topology aggregation', () => {
  it('keeps UL and DL separate while rendering one combined link', () => {
    const flows: PacketFlow[] = [
      { id: 'a', sourceNodeId: 'ue', targetNodeId: 'gnb', sliceType: 'eMBB', plane: 'user', active: true, uplinkMbps: 12, downlinkMbps: 80, latencyMs: 8, packetLossPercent: 1, evidenceCount: 2 },
      { id: 'b', sourceNodeId: 'ue', targetNodeId: 'gnb', sliceType: 'eMBB', plane: 'user', active: true, uplinkMbps: 6, downlinkMbps: 20, latencyMs: 12, packetLossPercent: 3, evidenceCount: 1 },
      { id: 'control', sourceNodeId: 'gnb', targetNodeId: 'amf', sliceType: 'eMBB', plane: 'control', active: true, uplinkMbps: 999, downlinkMbps: 999 },
    ]

    expect(combineDuplexFlows(flows)).toMatchObject({
      uplinkMbps: 18,
      downlinkMbps: 100,
      latencyMs: 10,
      packetLossPercent: 2,
      evidenceCount: 3,
    })
  })

  it('counts one bearer measurement once when it is repeated across RAN, N3, and N6 hops', () => {
    const repeatedPath: PacketFlow[] = ['ran', 'n3', 'n6'].map((hop) => ({
      id: `live-concert-0-${hop}`,
      sourceNodeId: hop === 'ran' ? 'mall' : hop === 'n3' ? 'gnb1' : 'upf',
      targetNodeId: hop === 'ran' ? 'gnb1' : hop === 'n3' ? 'upf' : 'dn',
      sliceType: 'eMBB',
      plane: 'user',
      scenario: 'concert',
      active: true,
      bandwidthMbps: 1.03,
      uplinkMbps: 1.03,
      evidenceCount: 1,
    }))

    expect(combineDuplexFlows(repeatedPath)).toMatchObject({
      uplinkMbps: 1.03,
      downlinkMbps: null,
      latencyMs: null,
      evidenceCount: 1,
    })
  })

  it('only shows live traffic when measured evidence and throughput both exist', () => {
    expect(hasMeasuredScenarioTraffic({ uplinkMbps: 240, downlinkMbps: 0, latencyMs: 10.9, packetLossPercent: 0, evidenceCount: 3 })).toBe(true)
    expect(hasMeasuredScenarioTraffic({ uplinkMbps: 240, downlinkMbps: 0, latencyMs: 10.9, packetLossPercent: 0, evidenceCount: 0 })).toBe(false)
    expect(hasMeasuredScenarioTraffic({ uplinkMbps: 0, downlinkMbps: 0, latencyMs: null, packetLossPercent: null, evidenceCount: 3 })).toBe(false)
  })

  it('renders measured scenario traffic on the topology instead of a static-only path', () => {
    const idle = { uplinkMbps: 0, downlinkMbps: 0, latencyMs: null, packetLossPercent: null, evidenceCount: 0 }
    const concert = { uplinkMbps: 240, downlinkMbps: 12, latencyMs: 10.9, packetLossPercent: 0, evidenceCount: 3 }
    const html = renderToStaticMarkup(createElement(NetworkDomainMap, {
      activeTypes: new Set<CityEventType>(['concert']),
      endpointFlows: { baseline: idle, concert, typhoon: idle, accident: idle, medical: idle, iot_surge: idle },
      runningPods: {},
      metrics: null,
      connected: true,
      selectedNf: null,
      onSelect: () => undefined,
      measured: true,
    }))
    expect(html).toContain('data-testid="scenario-traffic-status"')
    expect(html).toContain('data-testid="scenario-traffic-metrics"')
    expect((html.match(/data-testid="scenario-flow-particle"/g) ?? []).length).toBe(24)
  })

  it('does not claim receiver evidence for selected B when only A has measured traffic', () => {
    const idle = { uplinkMbps: null, downlinkMbps: null, latencyMs: null, packetLossPercent: null, evidenceCount: 0 }
    const concert = { ...idle, uplinkMbps: 8, evidenceCount: 1 }
    const props = { activeTypes: new Set<CityEventType>(['concert']),
      endpointFlows: { baseline: idle, concert, typhoon: idle, accident: idle, medical: idle, iot_surge: idle },
      runningPods: {}, metrics: null, connected: true, selectedNf: null, onSelect: () => undefined,
      measured: true, nativeMode: true }
    const waiting = renderToStaticMarkup(createElement(NetworkDomainMap, { ...props, selectedScenario: 'baseline' }))
    expect(waiting).toContain('AWAITING RECEIVER EVIDENCE')
    expect(waiting).not.toContain('scenario-flow-particle')
    const flowing = renderToStaticMarkup(createElement(NetworkDomainMap, { ...props, selectedScenario: 'concert' }))
    expect(flowing).toContain('FRESH RECEIVER EVIDENCE')
    expect(flowing).toContain('scenario-flow-particle')
  })
})
