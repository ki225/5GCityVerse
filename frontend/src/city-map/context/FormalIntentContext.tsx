import { createContext, useCallback, useContext, useEffect, useState, type ReactNode } from 'react'
import { getIntentCapabilities, getServiceIntent,
  type IntentCapabilities, type IntentSubmission, type ServiceIntentView } from '../../services/intent/intents'
import { ACTIVE_CITY_INTENT, PENDING_CITY_INTENT, parseIntentSubmission } from '../../services/intent/cityIntent'

function useFormalIntentState() {
  const [caps, setCaps] = useState<IntentCapabilities | null>(null)
  const [capError, setCapError] = useState('')
  const [capLoading, setCapLoading] = useState(true)
  const [capRevision, setCapRevision] = useState(0)
  const [submission, setSubmission] = useState<IntentSubmission | null>(null)
  const [active, setActive] = useState<ServiceIntentView | null>(null)
  const [activeObservedAt, setActiveObservedAt] = useState(0)
  const [error, setError] = useState('')
  const pending = false
  const [uncertain, setUncertain] = useState(false)
  const [editDemandRevision, setEditDemandRevision] = useState(0)
  const [workspace, setWorkspace] = useState<{ intentId: string; serial: number } | null>(null)
  useEffect(() => {
    try {
      // Preserve old pending evidence, but never retry an obsolete mutation contract.
      if (sessionStorage.getItem(PENDING_CITY_INTENT) || sessionStorage.getItem('cityverse:formal-intent:pending:v1')) {
        setUncertain(true); setError('legacy_intent_requires_review')
      }
      const accepted = sessionStorage.getItem(ACTIVE_CITY_INTENT)
      if (accepted) setSubmission(parseIntentSubmission(JSON.parse(accepted)))
    } catch { setError('saved_intent_requires_review'); setUncertain(true) }
  }, [])
  useEffect(() => {
    const abort = new AbortController(); setCaps(null); setCapError(''); setCapLoading(true)
    void getIntentCapabilities(abort.signal).then(value => {
      if (abort.signal.aborted) return
      setCaps(value)
    }).catch(cause => { if (!abort.signal.aborted) setCapError(cause instanceof Error ? cause.message : 'capabilities_connection') })
      .finally(() => { if (!abort.signal.aborted) setCapLoading(false) })
    return () => abort.abort()
  }, [capRevision])
  useEffect(() => {
    if (!submission) return
    const abort = new AbortController(); let timer: ReturnType<typeof setTimeout> | undefined
    const poll = async () => {
      try {
        const value = await getServiceIntent(submission.intent_id, abort.signal)
        if (!abort.signal.aborted) {
          if (value.intent_id !== submission.intent_id) throw new Error('intent_identity_mismatch')
          setActive(value); setActiveObservedAt(Date.now()); setError('')
        }
      } catch { if (!abort.signal.aborted) { setActive(null); setActiveObservedAt(0); setError('intent_observation_unavailable') } }
      finally { if (!abort.signal.aborted) timer = setTimeout(poll, 3000) }
    }
    void poll(); return () => { abort.abort(); clearTimeout(timer) }
  }, [submission, capRevision])
  const openWorkspace = useCallback((intentId = '') => setWorkspace(current => ({ intentId, serial: (current?.serial ?? 0) + 1 })), [])
  return { editDemandRevision, editDemand: () => setEditDemandRevision(value => value + 1), caps, capError, capLoading, active, activeObservedAt, submission, pending, uncertain, error, workspace, openWorkspace,
    refresh: () => { setCaps(null); setCapError(''); setCapLoading(true); setCapRevision(value => value + 1) },

  }
}
type FormalIntentState = ReturnType<typeof useFormalIntentState>
const Context = createContext<FormalIntentState | null>(null)
export const useFormalIntent = () => useContext(Context)
export function FormalIntentProvider({ children }: { children: ReactNode }) {
  return <Context.Provider value={useFormalIntentState()}>{children}</Context.Provider>
}
