import { useEffect, useState } from 'react'
import { startScenarioPolling } from '../../../services/scenarioPolling'
import { mergeRoundEvents, readRoundEvents, type RoundEvent } from '../../../services/evidence/roundEvents'

/** The round's backend event journal. A new mount (page reload) reads from seq 0, so the full list is restored. */
export function useRoundEvents(roundId: string | null): RoundEvent[] {
  const [state, setState] = useState<{ owner: string | null; events: RoundEvent[] }>({ owner: null, events: [] })
  useEffect(() => {
    setState({ owner: roundId, events: [] })
    if (!roundId) return
    let cursor = 0
    return startScenarioPolling(signal => readRoundEvents(roundId, cursor, signal), page => {
      cursor = page.nextSeq
      if (page.events.length) setState(current => current.owner === roundId ? { owner: roundId, events: mergeRoundEvents(current.events, page.events) } : current)
    }, () => undefined, { intervalMs: page => page.hasMore ? 0 : 2000 })
  }, [roundId])
  return state.owner === roundId ? state.events : []
}
