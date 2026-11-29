import { useCityDemand } from '../context/CityDemandContext'
import type { CityPopulation } from '../../onprem/services/city/cityPopulation'

export function FixedPopulationPanel() {
  const city = useCityDemand()
  if (!city) return null
  return <FixedPopulationView population={city.population} loading={city.populationLoading} error={city.populationError} onRefresh={city.refreshPopulation}/>
}

export function FixedPopulationView({ population: value, loading, error, onRefresh }: {
  population: CityPopulation | null; loading: boolean; error: string; onRefresh: () => void
}) {
  return <section aria-label="固定城市人口" data-testid="fixed-population" className="space-y-2 rounded-xl border border-slate-200 bg-white p-3 text-xs">
    <div className="flex items-center justify-between"><h3 className="font-bold">固定城市人口</h3><button type="button" onClick={onRefresh} disabled={loading} className="min-h-9 rounded border px-3">更新人口</button></div>
    {value ? <p>共 {value.total} 位 · 可分配 {value.available} · 使用中 {value.allocated} · 不可用 {value.unavailable}</p> : <p role="status">{loading ? '正在讀取既有市民…' : '尚未取得城市人口。'}</p>}
    <p>人口名冊由已核准的城市配置及既有名冊對應建立，此處僅供讀取。情境草稿只分配既有 UE，不建立或重設身分；未分配不代表尚未註冊。</p>
    {error && <p role="alert" className="text-amber-800">{error}</p>}
    {value?.total === 0 && <p>目前沒有可分配人口。請確認核准配置與名冊接納狀態；明示零 UE 的配置僅啟動基礎設施，不能由此頁補建人口。</p>}
  </section>
}
