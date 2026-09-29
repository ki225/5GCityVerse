import { afterEach, describe, expect, it, vi } from 'vitest'
import { getScenarioRound, ScenarioHttpError, scenarioErrorText } from '../onpremScenarios'
import { scenarioErrors, scenarioErrorBlocks } from '../../components/OnpremRuntime/ScenarioContext'

afterEach(() => { vi.unstubAllGlobals(); vi.unstubAllEnvs() })
describe('safe persistent scenario rejection diagnostics', () => {
  it.each(['en', 'zh-TW'])('localizes known conflict without rendering server text: %s', (locale) => {
    const known = new ScenarioHttpError(409, { error: 'ROUND_CONFLICT', detail: 'Fresh known-scope resource baseline is unavailable' })
    expect(scenarioErrorText(known, locale)).toContain(locale === 'en' ? 'baseline is unavailable' : '資源基準')
    const arbitrary = new ScenarioHttpError(409, { error: 'ROUND_CONFLICT', detail: 'SECRET<script>' })
    expect(scenarioErrorText(arbitrary, locale)).toContain(locale === 'en' ? 'Round state conflict' : '輪次狀態衝突')
    expect(scenarioErrorText(arbitrary, locale)).not.toContain('SECRET')
    expect(scenarioErrorText(new ScenarioHttpError(403, { error: 'SECRET', detail: 'SECRET' }), locale)).toContain('403')
  })
  it('poll success never clears mutation rejection, successful next mutation clears it', () => {
    const cause = new ScenarioHttpError(409)
    let state = scenarioErrors({ poll: null, mutation: null }, { source: 'mutation', cause })
    state = scenarioErrors(state, { source: 'poll', cause: new Error('poll failed') })
    expect(scenarioErrorBlocks(state)).toBe(true)
    state = scenarioErrors(state, { source: 'poll', cause: null })
    expect(state.mutation).toBe(cause)
    expect(scenarioErrorBlocks(state)).toBe(false)
    state = scenarioErrors(state, { source: 'mutation', cause: null })
    expect(state).toEqual({ poll: null, mutation: null })
  })
  it.each([
    [409, JSON.stringify({ error: 'ROUND_CONFLICT', detail: 'Fresh known-scope resource baseline is unavailable' }), true],
    [409, JSON.stringify({ error: 'ROUND_CONFLICT', detail: 'SECRET'.repeat(1000) }), false],
    [409, JSON.stringify({ error: 'UNKNOWN', detail: 'SECRET' }), false],
    [403, JSON.stringify({ error: 'ROUND_CONFLICT', detail: 'SECRET' }), false],
    [409, 'not json SECRET', false],
  ] as const)('keeps HTTP rejection classification for %s', async (status, raw, baseline) => {
    vi.stubEnv('VITE_RUNTIME_PROFILE', 'onprem')
    vi.stubGlobal('fetch', vi.fn().mockResolvedValue({ ok: false, status, text: async () => raw }))
    const error = await getScenarioRound().catch((cause: unknown) => cause)
    expect(error).toBeInstanceOf(ScenarioHttpError)
    expect((error as ScenarioHttpError).definitive).toBe(true)
    expect((error as ScenarioHttpError).baselineUnavailable).toBe(baseline)
    expect(scenarioErrorText(error, 'en')).not.toContain('SECRET')
  })
})
