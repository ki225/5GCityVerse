import { createContext, useContext, useEffect, useMemo, useState, type ReactNode } from 'react'
import { readServiceCapabilities, type ServiceCapabilities } from '../../onprem/services/city/serviceRequirements'
import type { Point } from '../domain/model'
import { createCityPreset } from '../data/presets'
import type {CityDemand} from '../domain/demand'
import { useCityPopulation } from './useCityPopulation'
import { parseCityCatalog } from '../../onprem/services/city/cityCatalog'
import { cityServiceAdapter } from '../services/serviceAdapter'

function useDemandState() {
  const population = useCityPopulation()
  const rows=useMemo<CityDemand[]>(()=>[],[])
  const [caps, setCaps] = useState<ServiceCapabilities | null>(null)
  const [catalogError, setCatalogError] = useState('')
  const [retry, setRetry] = useState(0)
  const [focus, setFocus] = useState<{ id: string; serial: number } | null>(null)
  const [eventPoint, setEventPoint] = useState<Point | null>(null)
  const [placingEvent, setPlacingEvent] = useState(false)
  useEffect(() => {
    const abort = new AbortController()
    setCatalogError('')
    void readServiceCapabilities(abort.signal).then(value => {
      const city = parseCityCatalog(value.cityAccessCatalog)
      if (abort.signal.aborted) return
      setCaps({ ...value, cityAccessCatalog: city })
    }).catch(error => { if (!abort.signal.aborted) {setCaps(null);setCatalogError(String(error.message))} })
    return () => abort.abort()
  }, [retry])
  useEffect(() => {
    const refresh = () => setRetry(value => value+1)
    const timer = window.setInterval(refresh, 30000)
    window.addEventListener('focus', refresh)
    return () => { window.clearInterval(timer); window.removeEventListener('focus', refresh) }
  }, [])
  const map = useMemo(() => caps?.cityAccessCatalog ? createCityPreset(caps.cityAccessCatalog).map : null, [caps])
  const serviceAdapter = useMemo(()=>cityServiceAdapter(caps?.cityAccessCatalog,caps),[caps])
  return { map, rows, caps, serviceAdapter, catalogError, focus, eventPoint, placingEvent, ...population,
    refreshCatalog: () => setRetry(value => value + 1),
    focusDemand: (id: string) => setFocus(current => ({ id, serial: (current?.serial ?? 0) + 1 })),
    setEventPoint, setPlacingEvent,

  }
}
type CityDemandState = ReturnType<typeof useDemandState>
const Context = createContext<CityDemandState | null>(null)
export const useCityDemand = () => useContext(Context)
export function CityDemandProvider({ children }: { children: ReactNode }) {
  return <Context.Provider value={useDemandState()}>{children}</Context.Provider>
}
