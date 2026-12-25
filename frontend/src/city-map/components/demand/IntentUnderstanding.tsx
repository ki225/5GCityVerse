import { useEffect, useRef, useState } from 'react'
import { continuityLabels, positionText, serviceName, trafficName } from '../../../i18n/terms'
import { demandLimitMessage, resolveDemandLimit } from '../../../domain/scenarioLimits'
import { validateServiceDemands, type DemandCatalog, type ServiceDemand } from '../../../services/intent/cityDemandWorkspace'
import { understandIntent, type Understanding } from '../../../services/intent/understanding'
import { formatRate } from '../../domain/rateFormat'
import { availableUes } from './DemandEditor'

const preferenceLabels = { hard: '硬性', negotiable: '可協商' }

function exampleText(catalog: DemandCatalog, demands: ServiceDemand[]) {
  const ue = availableUes(catalog, demands)[0]
  const serviceId = ue?.serviceIds.find(id => Object.keys(catalog.catalog.services[id]?.trafficProfiles ?? {}).length)
  if (!ue || !serviceId) return ''
  const [profileId, profile] = Object.entries(catalog.catalog.services[serviceId].trafficProfiles)[0]
  const rate = profile.supportsTargetSendRate ? profile.defaultBps ?? profile.minBps : undefined
  return [ue.ueId, serviceId, profileId, ...(rate ? [`${rate / 1e6} Mbps`] : []), '基本', catalog.continuityRequirements?.includes('僅觀測連線狀態') ? '僅觀測連線狀態' : '嚴格連線保持', '硬性'].join(' ')
}

function problem(catalog: DemandCatalog, demands: ServiceDemand[], added: ServiceDemand[]) {
  const ues = new Set(demands.map(row => row.ueId))
  for (const row of added) {
    if (ues.has(row.ueId)) return `UE ${row.ueId} 已有需求或重複指定；每個 UE 只能有一項需求。`
    ues.add(row.ueId)
  }
  const exceeded = demandLimitMessage(demands.length + added.length, resolveDemandLimit(catalog.limits))
  if (exceeded) return exceeded
  try { validateServiceDemands([...demands, ...added], catalog) }
  catch { return '與現有需求合併後驗證失敗，請修改描述或現有需求。' }
  return null
}

export function IntentUnderstanding({ catalog, demands, onApply }: {
  catalog: DemandCatalog; demands: ServiceDemand[]; onApply: (demands: ServiceDemand[], negotiableIds: string[]) => void
}) {
  const [input, setInput] = useState('')
  const [answer, setAnswer] = useState<{ key: string; result: Understanding }>()
  const [busy, setBusy] = useState(false)
  const [failed, setFailed] = useState(false)
  const request = useRef<AbortController | null>(null)
  const key = JSON.stringify([input, catalog.cityDefinitionRef, catalog.catalogRef, demands])

  useEffect(() => () => request.current?.abort(), [])
  useEffect(() => {
    request.current?.abort()
    setBusy(false)
    setFailed(false)
  }, [key])

  async function analyze() {
    request.current?.abort()
    const abort = new AbortController()
    request.current = abort
    setBusy(true)
    setFailed(false)
    setAnswer(undefined)
    try {
      const result = await understandIntent(catalog, input, abort.signal)
      if (abort.signal.aborted) return
      const ids = new Map(result.serviceDemands.map(row => [row.demandId, crypto.randomUUID() as string]))
      setAnswer({ key, result: { ...result,
        serviceDemands: result.serviceDemands.map(row => ({ ...row, demandId: ids.get(row.demandId)! })),
        constraints: result.constraints.map(row => ({ ...row, demandId: ids.get(row.demandId)! })),
        targets: Object.fromEntries(Object.entries(result.targets).map(([id, list]) => [ids.get(id) ?? id, list])),
      } })
    } catch {
      if (!abort.signal.aborted) setFailed(true)
    } finally {
      if (!abort.signal.aborted) setBusy(false)
    }
  }

  function reset() {
    request.current?.abort()
    setInput('')
    setAnswer(undefined)
    setBusy(false)
    setFailed(false)
  }

  const result = answer?.result
  const stale = answer !== undefined && answer.key !== key
  const ready = result?.status === 'ready' && !stale
  const error = ready ? problem(catalog, demands, result.serviceDemands) : null
  const example = exampleText(catalog, demands)

  function confirm() {
    if (!ready || error) return
    onApply([...demands, ...result.serviceDemands], result.constraints.filter(c => c.preference === 'negotiable').map(c => c.demandId))
    reset()
  }

  return <section data-testid="intent-understanding" aria-label="需求理解" className="space-y-2 rounded border p-3 text-xs">
    <h4 className="font-bold">以文字描述需求</h4>
    <label className="block space-y-1">
      <span>每項流量以分號或換行分隔，需指定 UE 編號</span>
      <textarea className="w-full rounded border p-2" rows={3} maxLength={4000} value={input} placeholder={example}
        onChange={event => setInput(event.target.value)} />
    </label>
    <p>可填寫「位置 (x, y)」，或加入需求後在地圖定位。</p>
    <div className="flex flex-wrap gap-2">
      <button type="button" disabled={busy || !input.trim()} onClick={() => void analyze()} className="min-h-9 rounded border px-3 disabled:opacity-40">{busy ? '分析中…' : '分析需求'}</button>
      {example && <button type="button" onClick={() => setInput(example)} className="min-h-9 rounded border px-3">帶入範例</button>}
      <button type="button" onClick={reset} className="min-h-9 rounded border px-3">清除</button>
    </div>
    {failed && <p role="alert" className="text-red-700">需求分析失敗，請稍後再試。</p>}
    {stale && <p role="status" className="text-amber-700">描述或現有需求已變更，請重新分析。</p>}
    {result?.status === 'clarify' && !stale && <div role="alert" className="text-amber-700">
      <p className="font-bold">請修改上方描述以釐清：</p>
      <ul className="list-disc pl-4">{result.questions.map((question, i) => <li key={i}>{question}</li>)}</ul>
    </div>}
    {result?.status === 'ready' && <div className={'space-y-2' + (stale ? ' opacity-40' : '')}>
      <p className="font-bold">預覽（確認前不會變更需求）</p>
      {result.serviceDemands.map((row, i) => {
        const profile = catalog.catalog.services[row.serviceId]?.trafficProfiles[row.traffic.profileId]
        const preference = result.constraints.find(c => c.demandId === row.demandId)!.preference
        return <article key={row.demandId} className="space-y-1 rounded border p-2 break-all">
          <dl>{[
            ['UE', row.ueId],
            ['服務', `${serviceName(row.serviceId, i)}（${row.serviceId}）`],
            ['流量類型', profile ? trafficName(profile.protocol, profile.direction, i, row.traffic.profileId) : row.traffic.profileId],
            ['傳送速率', formatRate(row.traffic.loadParameters.targetSendRateBps ?? profile?.defaultBps)],
            ['服務品質', row.qualityLevel],
            ['連線保持', continuityLabels[row.continuityRequirement]],
            ['位置', positionText(row.position)],
            ['偏好', preferenceLabels[preference]],
          ].map(([label, value]) => <div key={label} className="flex gap-2"><dt className="font-semibold">{label}</dt><dd>{value}</dd></div>)}</dl>
          <div className="overflow-auto">
            <table className="w-full text-left">
              <caption className="text-left font-semibold">品質指標</caption>
              <thead><tr>{['指標 ID', '指標', '統計', '門檻', '單位', '方向', '視窗 (ms)', '量測定義'].map(head => <th key={head} scope="col" className="pr-2">{head}</th>)}</tr></thead>
              <tbody>{result.targets[row.demandId].map(t => <tr key={t.targetId}>
                {[t.targetId, t.metric, t.statistic, `${t.comparator === 'gte' ? '≥' : '≤'} ${t.threshold}`, t.unit, t.direction, t.windowMs, t.measurementDefinitionRef]
                  .map((value, column) => <td key={column} className="pr-2">{value}</td>)}
              </tr>)}</tbody>
            </table>
          </div>
        </article>
      })}
      {result.assumptions.length > 0 && <div>
        <p className="font-semibold">採用的預設值與假設</p>
        <ul className="list-disc pl-4">{result.assumptions.map((assumption, i) => <li key={i}>{assumption}</li>)}</ul>
      </div>}
      {error && <p role="alert" className="text-red-700">{error}</p>}
      <button type="button" disabled={!ready || error !== null} onClick={confirm} className="min-h-9 rounded bg-primary-600 px-4 font-semibold text-white disabled:opacity-40">確認加入需求</button>
    </div>}
  </section>
}
