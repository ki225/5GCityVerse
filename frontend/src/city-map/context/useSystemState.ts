import {useSyncExternalStore} from 'react'
import {systemStateStore,type SystemStateStore} from '../../services/systemState'

/** The backend's system state, polled; the only source for "may the operator edit now". */
export function useSystemState(store:SystemStateStore=systemStateStore) {
  return useSyncExternalStore(store.subscribe,store.getSnapshot,store.getSnapshot)
}
