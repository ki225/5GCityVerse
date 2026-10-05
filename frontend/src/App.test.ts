import { describe, expect, it } from 'vitest'
import { isAiWorkspaceEnabled, workspaceHeightStyle } from './App'
import { compactObservationSource, currentDailyTrend, dailySliceCount, failedDailyTrend } from './onprem/components/OnpremRuntime/DailyNativeObservationPanel'
import type { DailyNativeObservation, DailyTrend } from './services/api'

describe('AI workspace access', () => {
  it('keeps AI Decisions unavailable for no slicing and static slicing', () => {
    expect(isAiWorkspaceEnabled('none', null)).toBe(false)
    expect(isAiWorkspaceEnabled('static', null)).toBe(false)
  })

  it('enables AI Decisions only for AI dynamic slicing', () => {
    expect(isAiWorkspaceEnabled('ai', null)).toBe(true)
  })

  it('uses the strategy locked for the submitted round', () => {
    expect(isAiWorkspaceEnabled('none', 'ai')).toBe(true)
    expect(isAiWorkspaceEnabled('ai', 'static')).toBe(false)
  })
})

describe('workspace height contract', () => {
  it('binds the right workspace to the observed topology-card height', () => {
    expect(workspaceHeightStyle(760.2)).toEqual({ '--topology-card-height': '761px' })
    expect(workspaceHeightStyle(0)).toEqual({ '--topology-card-height': 'auto' })
  })
})

describe('daily native trend identity', () => {
  const trend = { snapshotId: 'snapshot-a' } as DailyTrend
  const observed = { available: true, snapshotId: 'snapshot-a' } as DailyNativeObservation

  it('keeps a rendered trend only for the same available native snapshot', () => {
    expect(currentDailyTrend(observed, trend)).toBe(trend)
    expect(currentDailyTrend({ ...observed, snapshotId: 'snapshot-b' }, trend)).toBeNull()
    expect(currentDailyTrend({ ...observed, available: false }, trend)).toBeNull()
  })

  it('projects stable aggregate UI values without UE identities', () => {
    const value = {
      ...observed,
      source: 'amf+smf-pdu+upf-n6/v1',
      slices: { embb: { ueCount: 12 }, urllc: { ueCount: 3 } },
    } as DailyNativeObservation
    expect(compactObservationSource(value)).toBe('"amf+smf-pdu+upf-n6/v1"')
    expect(dailySliceCount(value, 'embb')).toBe(12)
    expect(dailySliceCount(value, 'urllc')).toBe(3)
    expect(dailySliceCount(value, 'mmtc')).toBe(0)
  })

  it('fails closed and clears a trend when OpenAI authentication is rejected', () => {
    expect(failedDailyTrend(new Error('AI_GENERATION_FAILED: OpenAI API returned HTTP 401'))).toEqual({
      trend: null,
      error: 'Error: AI_GENERATION_FAILED: OpenAI API returned HTTP 401',
    })
  })
})
