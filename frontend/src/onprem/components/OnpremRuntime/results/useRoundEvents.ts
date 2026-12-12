import { useEffect, useState } from 'react'
import { startScenarioPolling } from '../../../services/scenarioPolling'
import { ROUND_ENDED_POLL_MS } from '../../../../services/pollingPolicy'
import { applyRoundEventPage, emptyRoundEvents, readRoundEvents, readRoundList, type RoundEventsState, type RoundListItem } from '../../../services/evidence/roundEvents'

/** The backend event journal of one round, polled incrementally (afterSeq) and merged by event id.
 *  `roundId` a string: that round. null: the latest round with a journal (the fallback when no round is active, so a reload
 *  after a stop still has its events; a newer round replaces it). undefined: idle, nothing is read.
 *  A new mount (page reload) reads from seq 0, so the full list is restored. */
export function useRoundEvents(roundId: string | null | undefined, options: { intervalMs?: number } = {}): RoundEventsState {
  const [state, setState] = useState<{ key: string | null | undefined; value: RoundEventsState }>({ key: undefined, value: emptyRoundEvents })
  const interval = options.intervalMs ?? (roundId === null ? 5000 : 3000)
  useEffect(() => {
    let held: RoundEventsState = { ...emptyRoundEvents, roundId: roundId ?? null }
    setState({ key: roundId, value: held })
    if (roundId === undefined) return
    const follow = roundId === null
    return startScenarioPolling(async signal => {
      const page = await readRoundEvents(roundId, held.cursor, signal)
      signal.throwIfAborted()
      const { state, refetch } = applyRoundEventPage(held, page, follow)
      return { state, immediate: page.hasMore || refetch }
    }, ({ state }) => {
      held = state
      setState(current => current.key === roundId && current.value !== state ? { key: roundId, value: state } : current)
    }, () => setState(current => current.key === roundId && !current.value.stale
      ? { key: roundId, value: { ...current.value, stale: true } } : current),
    { intervalMs: page => page.immediate ? 0 : interval, idleMs: 15000, endedMs: ROUND_ENDED_POLL_MS })
  }, [roundId, interval])
  return state.key === roundId ? state.value : { ...emptyRoundEvents, roundId: roundId ?? null }
}

/** Recent rounds for the selector; read while `enabled` (the panel is open), refreshed every 10 s. */
export function useRoundList(enabled: boolean): RoundListItem[] {
  const [rounds, setRounds] = useState<RoundListItem[]>([])
  useEffect(() => {
    if (!enabled) return
    return startScenarioPolling(signal => readRoundList(signal), setRounds, () => undefined, { intervalMs: 10000 })
  }, [enabled])
  return rounds
}
