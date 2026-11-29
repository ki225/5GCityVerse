import { createContext, useContext, useEffect, useMemo, useState, type ReactNode } from 'react'
import { terms } from '../../i18n/terms'
import { readServiceCapabilities, type ServiceCapabilities } from '../../onprem/services/city/serviceRequirements'
import { createCityPreset } from '../data/presets'
import { useCityPopulation } from './useCityPopulation'
import { parseCityCatalog } from '../../onprem/services/city/cityCatalog'
import { cityServiceAdapter } from '../services/serviceAdapter'

function useDemandState() {
  const population = useCityPopulation()
  const [caps, setCaps] = useState<ServiceCapabilities | null>(null)
  const [catalogError, setCatalogError] = useState('')
  const [retry, setRetry] = useState(0)
  useEffect(() => {
    const abort = new AbortController()
    setCatalogError('')
    void readServiceCapabilities(abort.signal).then(value => {
      const city = parseCityCatalog(value.cityAccessCatalog)
      if (abort.signal.aborted) return
      setCaps(current => current?.cityAccessCatalog?.configDigest === city.configDigest ? {...value,cityAccessCatalog:current.cityAccessCatalog} : {...value,cityAccessCatalog:city})
    }).catch(error => {
      if (abort.signal.aborted) return
      console.warn('city-catalog', error)
      setCaps(null)
      setCatalogError(terms.loadFailed)
    })
    return () => abort.abort()
  }, [retry])
  useEffect(() => {
    const refresh = () => setRetry(value => value+1)
    const timer = window.setInterval(refresh, 30000)
    window.addEventListener('focus', refresh)
    return () => { window.clearInterval(timer); window.removeEventListener('focus', refresh) }
  }, [])
  const map = useMemo(() => caps?.cityAccessCatalog ? createCityPreset(caps.cityAccessCatalog).map : null, [caps?.cityAccessCatalog])
  const serviceAdapter = useMemo(()=>cityServiceAdapter(caps?.cityAccessCatalog,caps),[caps])
  return { map, caps, serviceAdapter, catalogError, ...population,
    refreshCatalog: () => setRetry(value => value + 1),

  }
}
type CityDemandState = ReturnType<typeof useDemandState>
const Context = createContext<CityDemandState | null>(null)
export const useCityDemand = () => useContext(Context)
export function CityDemandProvider({ children }: { children: ReactNode }) {
  return <Context.Provider value={useDemandState()}>{children}</Context.Provider>
}
