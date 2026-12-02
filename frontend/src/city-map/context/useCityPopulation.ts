import { useEffect, useState } from 'react'
import { adaptivePoll } from '../../services/pollingPolicy'
import { populationErrorMessage, readCityPopulation, type CityPopulation } from '../../onprem/services/city/cityPopulation'

function newer(current: CityPopulation | null, incoming: CityPopulation) {
  return current && (current.populationRevision > incoming.populationRevision || current.allocationRevision > incoming.allocationRevision) ? current : incoming
}

/** Population outlives scenario drafts and flows; this adapter is read-only. */
export function useCityPopulation() {
  const [population, setPopulation] = useState<CityPopulation | null>(null)
  const [populationError, setPopulationError] = useState('')
  const [populationLoading, setPopulationLoading] = useState(true)
  const [revision, refresh] = useState(0)
  useEffect(() => {
    let disposed = false, pending = false, current: AbortController | null = null
    async function poll() {
      if (disposed || pending || document.hidden) return
      pending = true
      const controller = new AbortController(); current = controller
      const timer = setTimeout(() => controller.abort(), 15000)
      try {
        const next = await readCityPopulation(controller.signal)
        if (!disposed) { setPopulation(current => newer(current, next)); setPopulationError('') }
      } catch (error) { if (!disposed) setPopulationError(populationErrorMessage(error)) }
      finally { clearTimeout(timer); pending = false; if (!disposed) setPopulationLoading(false) }
    }
    const stopPolling = adaptivePoll(poll, 5000, 15000)
    return () => { disposed = true; current?.abort(); stopPolling() }
  }, [revision])
  return { population, populationError, populationLoading,
    refreshPopulation: () => refresh(value => value + 1),
  }
}
