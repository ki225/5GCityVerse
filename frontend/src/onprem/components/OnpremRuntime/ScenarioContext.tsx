import { createContext, useContext, useEffect, useReducer, useRef, useState, type ReactNode } from 'react'
import { useLocale } from '../../../i18n'
import { scenarioErrorText } from '../../services/onpremScenarios'
import { scenarioPollInterval, startScenarioPolling } from '../../services/scenarioPolling'
import { acceptScenarioSnapshot, canCancelScenario, cancelScenarioRound, freshTimestamp, getScenarioRound, PENDING_SCENARIO_KEY, pendingScenarioResolved, readPendingScenario, ScenarioHttpError, startScenarioRound, type PendingScenarioRequest, type ScenarioRequest, type ScenarioSnapshot } from '../../services/onpremScenarios'

export type ScenarioAdapter = {
  snapshot: ScenarioSnapshot | null; error: string; pending: boolean; uncertain: boolean; now: number; fresh: boolean
  canCancel?: boolean
  blockingError?: boolean
  submit: (request: Omit<ScenarioRequest, 'requestId'>) => Promise<void>; cancel: () => Promise<void>
}
const ScenarioContext = createContext<ScenarioAdapter | null>(null)
export const useOnpremScenario = () => useContext(ScenarioContext)
export const ScenarioAdapterProvider = ScenarioContext.Provider

export type ScenarioErrors = { poll: unknown; mutation: unknown }
export function scenarioErrors(state: ScenarioErrors, event: { source: 'poll' | 'mutation'; cause: unknown }): ScenarioErrors {
  return { ...state, [event.source]: event.cause }
}
export function scenarioErrorBlocks(state: ScenarioErrors): boolean {
  return state.poll != null || (state.mutation != null && !(state.mutation instanceof ScenarioHttpError && state.mutation.definitive))
}

export function OnpremScenarioProvider({ children }: { children: ReactNode }) {
  const [snapshot, setSnapshot] = useState<ScenarioSnapshot | null>(null)
  const [errors, setError] = useReducer(scenarioErrors, { poll: null, mutation: null })
  const { locale } = useLocale()
  const error = scenarioErrorText(errors.mutation ?? errors.poll, locale)
  const [pending, setPending] = useState(false)
  const [uncertain, setUncertain] = useState(false)
  const [now, setNow] = useState(Date.now())
  const mounted = useRef(true)
  const busy = useRef(false)
  const pendingRequest = useRef<PendingScenarioRequest | null>(null)
  function clearPending() {
    sessionStorage.removeItem(PENDING_SCENARIO_KEY)
    pendingRequest.current = null
    setUncertain(false)
  }
  function receive(incoming: ScenarioSnapshot) {
    setSnapshot((current) => acceptScenarioSnapshot(current, incoming))
    if (pendingScenarioResolved(pendingRequest.current, incoming)) clearPending()
  }
  useEffect(() => {
    mounted.current = true
    try { pendingRequest.current = readPendingScenario(sessionStorage); setUncertain(Boolean(pendingRequest.current)) }
    catch (cause) { setError({ source: 'mutation', cause }); setUncertain(true) }
    const stopPolling = startScenarioPolling(getScenarioRound,
      (incoming) => { receive(incoming); setError({ source: 'poll', cause: null }) },
      (cause) => setError({ source: 'poll', cause }), { intervalMs: scenarioPollInterval })
    const clock = setInterval(() => setNow(Date.now()), 1000)
    return () => { mounted.current = false; stopPolling(); clearInterval(clock) }
  }, [])
  async function mutate(kind: 'start' | 'cancel', action: (id: string) => Promise<ScenarioSnapshot>) {
    if (busy.current || (uncertain && (kind === 'start' || !canCancelScenario(pendingRequest.current, snapshot)))) return
    busy.current = true; setPending(true); setError({ source: 'mutation', cause: null })
    let sent = false
    try {
      const previous = pendingRequest.current
      const request: PendingScenarioRequest = { id: kind === 'cancel' && previous?.kind === 'cancel' && previous.roundId === snapshot?.roundId ? previous.id : crypto.randomUUID(), kind, roundId: kind === 'cancel' ? snapshot?.roundId ?? null : null }
      sessionStorage.setItem(PENDING_SCENARIO_KEY, JSON.stringify(request))
      pendingRequest.current = request
      sent = true
      const incoming = await action(request.id)
      if (kind === 'start' && incoming.requestId !== request.id) throw new Error('Submitted request identity is not confirmed; reconciliation required')
      if (mounted.current) { receive(incoming); clearPending(); setError({ source: 'mutation', cause: null }) }
    }
    catch (cause) {
      if (mounted.current) {
        setError({ source: 'mutation', cause })
        if (!sent || (cause instanceof ScenarioHttpError && cause.definitive)) {
          if (sent) clearPending()
        } else setUncertain(true)
      }
    } finally { busy.current = false; if (mounted.current) setPending(false) }
  }
  return <ScenarioContext.Provider value={{ snapshot, error, pending, uncertain, now,
    blockingError: scenarioErrorBlocks(errors),
    fresh: !error && freshTimestamp(snapshot?.observedAt, now),
    canCancel: canCancelScenario(pendingRequest.current, snapshot),
    submit: (request) => mutate('start', (requestId) => startScenarioRound({ ...request, requestId })),
    cancel: () => snapshot?.roundId ? mutate('cancel', (requestId) => cancelScenarioRound(snapshot.roundId!, requestId)) : Promise.resolve(),
  }}>{children}</ScenarioContext.Provider>
}
