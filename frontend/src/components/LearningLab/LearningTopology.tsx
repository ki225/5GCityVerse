import { useEffect, useMemo, useState } from 'react'
import { useLocale } from '../../i18n'
import { useAppStore } from '../../store/appStore'
import { uniqueBearerFlows } from '../../services/bearerFlows'
import type { CityEventType, PacketFlow, SliceType } from '../../types'
import { useOnpremScenario, type ScenarioAdapter } from '../../onprem/components/OnpremRuntime/ScenarioContext'
import { selectedActiveScenario, verifiedReceiverMeasurements, type ScenarioGroup } from '../../onprem/services/onpremScenarios'

const SLICE_COLOR: Record<SliceType, string> = {
  eMBB: '#2874ef',
  URLLC: '#e54855',
  mMTC: '#25a96b',
  V2X: '#f59e0b',
}

type EndpointDefinition = {
  id: 'baseline' | CityEventType
  icon: string
  zh: string
  en: string
  slice: SliceType
}

const ENDPOINTS: EndpointDefinition[] = [
  { id: 'baseline', icon: '🏙️', zh: '一般市民', en: 'City residents', slice: 'eMBB' },
  { id: 'concert', icon: '🎤', zh: 'AR 演唱會', en: 'AR concert', slice: 'eMBB' },
  { id: 'typhoon', icon: '🌀', zh: '颱風災防', en: 'Typhoon response', slice: 'URLLC' },
  { id: 'accident', icon: '🚗', zh: '交通事故', en: 'Traffic accident', slice: 'V2X' },
  { id: 'medical', icon: '🏥', zh: '急診壅塞', en: 'ER surge', slice: 'URLLC' },
  { id: 'iot_surge', icon: '📡', zh: '大量 IoT 上線', en: 'IoT surge', slice: 'mMTC' },
]

type CombinedFlow = {
  uplinkMbps: number | null
  downlinkMbps: number | null
  latencyMs: number | null
  packetLossPercent: number | null
  evidenceCount: number
  lastObservedAt?: string
}

export function combineDuplexFlows(flows: PacketFlow[]): CombinedFlow {
  const active = uniqueBearerFlows(flows.filter((flow) => flow.active && flow.plane !== 'control'))
  const uplink = active.map((flow) => flow.uplinkMbps).filter((value): value is number => Number.isFinite(value))
  const downlink = active.map((flow) => flow.downlinkMbps).filter((value): value is number => Number.isFinite(value))
  const weightedLatency = active.filter((flow) => Number.isFinite(flow.latencyMs))
  const weightedLoss = active.filter((flow) => Number.isFinite(flow.packetLossPercent))
  const observedTimes = active.map((flow) => flow.lastObservedAt).filter((value): value is string => Boolean(value)).sort()
  return {
    uplinkMbps: uplink.length ? sum(uplink) : null,
    downlinkMbps: downlink.length ? sum(downlink) : null,
    latencyMs: weightedLatency.length ? average(weightedLatency.map((flow) => flow.latencyMs ?? 0)) : null,
    packetLossPercent: weightedLoss.length ? average(weightedLoss.map((flow) => flow.packetLossPercent ?? 0)) : null,
    evidenceCount: sum(active.map((flow) => flow.evidenceCount ?? 0)),
    lastObservedAt: observedTimes[observedTimes.length - 1],
  }
}

export function hasMeasuredScenarioTraffic(flow: CombinedFlow) {
  return flow.evidenceCount > 0 && ((flow.uplinkMbps ?? 0) > 0 || (flow.downlinkMbps ?? 0) > 0)
}

export function LearningTopology() {
  const adapter = useOnpremScenario()
  return adapter ? <OnpremLearningTopology adapter={adapter} /> : <CloudLearningTopology />
}

function OnpremLearningTopology({ adapter }: { adapter: ScenarioAdapter }) {
  const { text } = useLocale()
  const [selected, setSelected] = useState<ScenarioGroup>('baseline')
  useEffect(() => setSelected((current) => selectedActiveScenario(current, adapter.snapshot?.allocation)), [adapter.snapshot?.allocation])
  const [selectedNf, setSelectedNf] = useState<string | null>(null)
  const measurements = adapter.fresh ? verifiedReceiverMeasurements(adapter.snapshot, adapter.now) : []
  const endpointFlows = Object.fromEntries(ENDPOINTS.map((endpoint) => {
    const rows = measurements.filter((row) => row.scenario === endpoint.id)
    const ul = rows.map((row) => row.receivedUplinkMbps).filter((value): value is number => value !== null)
    const dl = rows.map((row) => row.receivedDownlinkMbps).filter((value): value is number => value !== null)
    return [endpoint.id, { uplinkMbps: ul.length ? sum(ul) : null, downlinkMbps: dl.length ? sum(dl) : null,
      latencyMs: null, packetLossPercent: null, evidenceCount: rows.length }]
  })) as Record<ScenarioGroup, CombinedFlow>
  const activeTypes = new Set<CityEventType>(ENDPOINTS.flatMap((endpoint) => endpoint.id !== 'baseline' && (adapter.snapshot?.allocation.events[endpoint.id] ?? 0) > 0 ? [endpoint.id] : []))
  return <section className="flex min-h-0 flex-col overflow-hidden rounded-2xl border border-slate-200 bg-white shadow-sm" aria-labelledby="learning-topology-title"
    data-testid="onprem-native-topology" data-round-id={adapter.snapshot?.roundId ?? ''}
    data-generation={adapter.snapshot?.generation ?? ''} data-sequence={adapter.snapshot?.sequence ?? ''}
    data-policy-revision={adapter.snapshot?.policyRevision ?? ''} data-stage={adapter.snapshot?.stage ?? ''}
    data-observed-at={adapter.snapshot?.observedAt ?? ''} data-fresh={String(adapter.fresh)}
    data-selected-scenario={selected} data-selected-receiver-rows={endpointFlows[selected].evidenceCount}>
    <header className="border-b border-slate-200 bg-blue-50 px-4 py-4"><p className="text-xs font-bold text-blue-700">City Network Map · On-prem</p><h2 id="learning-topology-title" className="mt-1 text-lg font-black">{text('情境需求 → gNB → 5GC → Data Network', 'Scenario demand → gNB → 5GC → Data Network')}</h2><p className="mt-2 text-xs text-slate-600">{text('四切片／四 UPF。流動僅代表已確認 receiver 流量，不代表每顆封包時間。', 'Four slices / four UPFs. Motion represents verified receiver activity, not individual packet timing.')}</p></header>
    <div className="min-h-0 flex-1 overflow-auto p-3"><div className="min-w-[720px]">
      <NetworkDomainMap activeTypes={activeTypes} endpointFlows={endpointFlows} runningPods={{}} metrics={null} connected={measurements.length > 0} selectedNf={selectedNf} onSelect={setSelectedNf} measured={measurements.length > 0} nativeMode selectedScenario={selected} onSelectScenario={setSelected} />
      <div className="mt-3 rounded-xl border border-slate-200 p-3"><h3 className="text-sm font-bold">{text('情境 UE 配額與新鮮 receiver 證據', 'Scenario UE allocation and fresh receiver evidence')}</h3><p className="mt-1 text-xs text-slate-600">{text('點選情境查看其路徑；配額不是實測頻寬或資源保證。', 'Select a scenario to inspect its path. UE allocation is not measured bandwidth or a resource guarantee.')}</p><table className="mt-3 w-full text-left text-xs"><thead><tr><th>{text('情境', 'Scenario')}</th><th>UE</th><th>{text('已測 UE', 'Measured UEs')}</th><th>UL / DL Mbps</th></tr></thead><tbody>{ENDPOINTS.map((endpoint) => <tr key={endpoint.id} className="border-t border-slate-100"><th className="py-2"><button type="button" onClick={() => setSelected(endpoint.id)} aria-pressed={selected === endpoint.id} className="min-h-9 rounded px-2 text-blue-800">{text(endpoint.zh, endpoint.en)}</button></th><td>{adapter.snapshot ? endpoint.id === 'baseline' ? adapter.snapshot.allocation.baselineUes : adapter.snapshot.allocation.events[endpoint.id] : '—'}</td><td>{adapter.fresh ? endpointFlows[endpoint.id].evidenceCount : '—'}</td><td>{endpointFlows[endpoint.id].uplinkMbps?.toFixed(2) ?? '—'} / {endpointFlows[endpoint.id].downlinkMbps?.toFixed(2) ?? '—'}</td></tr>)}</tbody></table></div>
      {selectedNf && <NfExplanation nf={selectedNf} onClose={() => setSelectedNf(null)} />}
    </div></div>
  </section>
}

function CloudLearningTopology() {
  const { text } = useLocale()
  const { activeScenarios, packetFlows, pods, metrics, slices, free5gcStatus, runtimePrime } = useAppStore()
  const [selectedNf, setSelectedNf] = useState<string | null>('SMF')

  const activeTypes = useMemo(() => new Set(activeScenarios.map((scenario) => scenario.type)), [activeScenarios])
  const endpointFlows = useMemo(() => Object.fromEntries(ENDPOINTS.map((endpoint) => [
    endpoint.id,
    combineDuplexFlows(packetFlows.filter((flow) => matchesEndpoint(flow, endpoint.id))),
  ])) as Record<EndpointDefinition['id'], CombinedFlow>, [packetFlows])
  const runningPods = Object.fromEntries(pods.map((component) => [
    component.component.toUpperCase(),
    component.pods.filter((pod) => pod.phase === 'Running').length,
  ]))
  const allocation = normalizedAllocation(slices)
  const measured = packetFlows.some((flow) => flow.active && (flow.evidenceCount ?? 0) > 0)

  return (
    <section className="flex min-h-0 flex-col overflow-hidden rounded-2xl border border-slate-200 bg-white shadow-[0_14px_40px_rgba(35,58,100,.09)]" aria-labelledby="learning-topology-title">
      <header className="shrink-0 border-b border-slate-200 bg-[radial-gradient(circle_at_top_right,#dbeafe_0,transparent_42%)] px-4 py-4 sm:px-5">
        <div className="flex flex-wrap items-start justify-between gap-3">
        <div>
          <p className="text-[11px] font-black uppercase tracking-[0.14em] text-blue-600">City Network Map</p>
          <h2 id="learning-topology-title" className="mt-1 text-lg font-black text-slate-900">{text('情境需求 → gNB → 5GC → Data Network', 'Scenario demand → gNB → 5GC → Data Network')}</h2>
          <p className="mt-1 text-xs text-slate-500">{text('UL／DL 以同一條雙向通道呈現；主圖簡化控制面與使用者面。', 'UL and DL share one duplex lane; control and user planes are simplified.')}</p>
        </div>
        <div className="flex flex-wrap gap-2 text-[10px] font-bold text-slate-600">
          {(Object.keys(SLICE_COLOR) as SliceType[]).map((slice) => <span key={slice} className="flex items-center gap-1 rounded-full border border-slate-200 bg-white px-2 py-1"><i className="h-2 w-2 rounded-full" style={{ backgroundColor: SLICE_COLOR[slice] }} />{slice}</span>)}
        </div>
        </div>
      </header>

      <div className="shrink-0 border-b border-slate-200 bg-blue-50/70 px-4 py-2.5 text-xs text-blue-900">
        <b>{text('讀圖方式：', 'How to read: ')}</b>{text('每列只有一條雙向鏈路，綠色 UL 與藍色 DL 數值仍分開量測。虛線 N2 是控制面，N3／N6 是使用者面。', 'Each row has one duplex link. UL and DL remain separate measurements. Dashed N2 is control plane; N3/N6 are user plane.')}
      </div>

      <div className="min-h-0 flex-1 overflow-auto overscroll-contain bg-slate-50/50 p-3 sm:p-4">
        <div className="min-w-[720px]">
          <NetworkDomainMap
            activeTypes={activeTypes}
            endpointFlows={endpointFlows}
            runningPods={runningPods}
            metrics={metrics}
            connected={free5gcStatus?.connected === true}
            selectedNf={selectedNf}
            onSelect={setSelectedNf}
            measured={measured}
          />

          <div className="mt-3 rounded-xl border border-violet-200 bg-white p-3 shadow-sm">
            <div className="flex flex-wrap items-center justify-between gap-2">
              <div><b className="text-xs text-violet-900">Network Slicing · {text('資源比例', 'Resource allocation')}</b><p className="text-[9px] text-slate-500">{runtimePrime?.observedBeforePlanning ? text('基準流量已觀測', 'Baseline traffic observed') : text('由目前切片狀態計算', 'Derived from current slice status')}</p></div>
              <span className={`rounded-full px-2 py-1 text-[9px] font-bold ${measured ? 'bg-emerald-100 text-emerald-700' : 'bg-amber-100 text-amber-800'}`}>{measured ? text('具流量證據', 'traffic evidence') : text('等待實測', 'awaiting measurement')}</span>
            </div>
            <div className="mt-2 flex h-7 overflow-hidden rounded-md bg-slate-100">
              {allocation.map((item) => <div key={item.type} className="grid min-w-0 place-items-center text-[8px] font-black text-white" style={{ width: `${item.percent}%`, backgroundColor: SLICE_COLOR[item.type] }} title={`${item.type} ${item.percent}%`}>{item.percent >= 12 ? `${item.type} ${item.percent}%` : item.type}</div>)}
            </div>
          </div>

          {selectedNf && <NfExplanation nf={selectedNf} onClose={() => setSelectedNf(null)} />}
        </div>
      </div>
    </section>
  )
}

export function NetworkDomainMap({ activeTypes, endpointFlows, runningPods, metrics, connected, selectedNf, onSelect, measured, nativeMode = false, selectedScenario, onSelectScenario }: {
  activeTypes: Set<CityEventType>
  endpointFlows: Record<EndpointDefinition['id'], CombinedFlow>
  runningPods: Record<string, number>
  metrics: ReturnType<typeof useAppStore.getState>['metrics']
  connected: boolean
  selectedNf: string | null
  onSelect: (nf: string) => void
  measured: boolean
  nativeMode?: boolean
  selectedScenario?: ScenarioGroup
  onSelectScenario?: (scenario: ScenarioGroup) => void
}) {
  const { text } = useLocale()
  const controlNfs = ['AMF', 'SMF', 'PCF', 'NSSF', 'UDM/AUSF', 'NRF']
  const activeEndpoint = (selectedScenario ? ENDPOINTS.find((endpoint) => endpoint.id === selectedScenario) : ENDPOINTS.find((endpoint) => endpoint.id !== 'baseline' && activeTypes.has(endpoint.id))) ?? ENDPOINTS[0]
  const activeFlow = endpointFlows[activeEndpoint.id]
  const trafficVisible = measured && hasMeasuredScenarioTraffic(activeFlow)
  const trafficRate = (activeFlow.uplinkMbps ?? 0) + (activeFlow.downlinkMbps ?? 0)
  const trafficSpeed = trafficRate >= 100 ? 'fast' : trafficRate >= 10 ? 'normal' : 'slow'

  return <div className="overflow-hidden rounded-xl border border-slate-200 bg-white shadow-sm">
    <div className="grid grid-cols-[1.18fr_.9fr_1.18fr_.9fr_.92fr] border-b border-slate-200 bg-slate-50/80 text-center text-[9px] font-black tracking-wide">
      <DomainHeading label={text('城市接入／UE 來源', 'City access / UE')} tone="slate" />
      <DomainHeading label={text('無線接取 RAN', 'Radio access RAN')} tone="emerald" />
      <DomainHeading label={text('5G Core 控制面', '5G Core control')} tone="violet" />
      <DomainHeading label={text('使用者面 UPF', 'User plane UPF')} tone="emerald" />
      <DomainHeading label={text('資料網路 DN', 'Data network DN')} tone="blue" />
    </div>

    <div className="relative h-[430px] overflow-hidden bg-white">
      <div className="absolute inset-0 grid grid-cols-[1.18fr_.9fr_1.18fr_.9fr_.92fr]">
        <div className="border-r border-slate-200 bg-slate-50/50" /><div className="border-r border-emerald-100 bg-emerald-50/25" /><div className="border-r border-violet-100 bg-violet-50/25" /><div className="border-r border-emerald-100 bg-emerald-50/25" /><div className="bg-blue-50/25" />
      </div>

      {nativeMode ? <>
        <MapConnector left="13%" top="93%" width="16%" angle={0} active flowing={trafficVisible} uplink={(activeFlow.uplinkMbps ?? 0) > 0} downlink={(activeFlow.downlinkMbps ?? 0) > 0} speed={trafficSpeed} />
        <MapConnector left="29%" top="93%" width="43%" angle={0} active flowing={trafficVisible} uplink={(activeFlow.uplinkMbps ?? 0) > 0} downlink={(activeFlow.downlinkMbps ?? 0) > 0} speed={trafficSpeed} />
        <MapConnector left="72%" top="93%" width="20%" angle={0} active flowing={trafficVisible} uplink={(activeFlow.uplinkMbps ?? 0) > 0} downlink={(activeFlow.downlinkMbps ?? 0) > 0} speed={trafficSpeed} />
      </> : <><MapConnector left="13%" top="18%" width="22%" angle={42} active flowing={trafficVisible} uplink={(activeFlow.uplinkMbps ?? 0) > 0} downlink={(activeFlow.downlinkMbps ?? 0) > 0} speed={trafficSpeed} />
      <MapConnector left="29%" top="44%" width="23%" angle={-31} active flowing={trafficVisible} uplink={(activeFlow.uplinkMbps ?? 0) > 0} downlink={(activeFlow.downlinkMbps ?? 0) > 0} speed={trafficSpeed} />
      <MapConnector left="51%" top="31%" width="22%" angle={29} active flowing={trafficVisible} uplink={(activeFlow.uplinkMbps ?? 0) > 0} downlink={(activeFlow.downlinkMbps ?? 0) > 0} speed={trafficSpeed} />
      <MapConnector left="72%" top="43%" width="20%" angle={0} active flowing={trafficVisible} uplink={(activeFlow.uplinkMbps ?? 0) > 0} downlink={(activeFlow.downlinkMbps ?? 0) > 0} speed={trafficSpeed} /></>}
      <MapConnector left="13%" top="35%" width="18%" angle={12} />
      <MapConnector left="13%" top="51%" width="18%" angle={-8} />
      <MapConnector left="13%" top="68%" width="20%" angle={-28} />
      <MapConnector left="50%" top="17%" width="11%" angle={90} />
      <MapConnector left="50%" top="51%" width="11%" angle={90} />
      <MapConnector left="50%" top="67%" width="19%" angle={-30} />

      <div className="relative z-10 grid h-full grid-cols-[1.18fr_.9fr_1.18fr_.9fr_.92fr]">
        <div className="flex flex-col justify-center gap-2 px-4">
          {ENDPOINTS.map((endpoint) => {
            const active = endpoint.id === 'baseline' || activeTypes.has(endpoint.id)
            return <button key={endpoint.id} type="button" onClick={() => onSelectScenario?.(endpoint.id)} className={`flex min-h-12 items-center gap-2 rounded-lg border bg-white px-2.5 py-2 text-left shadow-[0_3px_10px_rgba(15,23,42,.07)] transition ${endpoint.id === activeEndpoint.id ? 'border-blue-400 ring-2 ring-blue-100' : active ? 'border-slate-200' : 'border-slate-200 opacity-55'}`}>
              <span className="grid h-8 w-8 shrink-0 place-items-center rounded-md text-base" style={{ backgroundColor: `${SLICE_COLOR[endpoint.slice]}14`, color: SLICE_COLOR[endpoint.slice] }}>{endpoint.icon}</span>
              <span className="min-w-0 flex-1"><b className="block truncate text-[9px] text-slate-800">{text(endpoint.zh, endpoint.en)}</b><small className="flex items-center gap-1 text-[7px] font-bold" style={{ color: SLICE_COLOR[endpoint.slice] }}><i className="h-1.5 w-1.5 rounded-full" style={{ backgroundColor: SLICE_COLOR[endpoint.slice] }} />{endpoint.slice}</small></span>
              {endpoint.id === activeEndpoint.id && trafficVisible && <span className="flex shrink-0 items-center gap-1 rounded-full bg-emerald-50 px-1.5 py-1 text-[6px] font-black text-emerald-700" data-testid="scenario-traffic-status"><i className="h-1.5 w-1.5 motion-safe:animate-pulse rounded-full bg-emerald-500" />{nativeMode ? text('近期實測', 'MEASURED') : text('傳輸中', 'LIVE')}</span>}
            </button>
          })}
        </div>

        <div className="flex items-center justify-center">
          <MapNode label="gNB" subtitle={nativeMode ? `${activeEndpoint.slice} RAN` : text('共享基地台', 'shared RAN')} symbol="⌁" tone="emerald" selected={selectedNf === 'gNB'} onClick={() => onSelect('gNB')} />
        </div>

        <div className="flex flex-col items-center justify-center gap-2 px-3">
          {controlNfs.map((nf, index) => <MapNode key={nf} label={nf} subtitle={nativeMode ? text('控制面', 'control plane') : `${runningPods[normalizeNf(nf)] ?? 0} pod`} symbol={index === 0 ? '◇' : index === 1 ? '⌘' : index === 2 ? '▽' : index === 3 ? '▱' : index === 4 ? '◎' : '○'} tone="violet" compact selected={selectedNf === nf} onClick={() => onSelect(nf)} />)}
        </div>

        <div className="flex items-center justify-center">
          <MapNode label="UPF" subtitle={nativeMode ? activeEndpoint.slice : `${metrics?.upfPodCount ?? runningPods.UPF ?? 0} pods`} symbol="⇅" tone="emerald" selected={selectedNf === 'UPF'} onClick={() => onSelect('UPF')} />
        </div>

        <div className="flex items-center justify-center px-3">
          <MapNode label="Data Network" subtitle="Internet / MEC" symbol="◎" tone="blue" />
        </div>
      </div>

      <div className={`absolute bottom-3 left-[18%] z-20 rounded-lg border bg-white/95 px-3 py-2 shadow-lg backdrop-blur ${trafficVisible ? 'border-emerald-300 ring-2 ring-emerald-100' : 'border-blue-100'}`}>
        <div className="flex items-center gap-3 text-[8px]" data-testid="scenario-traffic-metrics"><b className="text-blue-700">{text(activeEndpoint.zh, activeEndpoint.en)} · {activeEndpoint.slice}</b>{trafficVisible && <span className="flex items-center gap-1 font-black text-emerald-700"><i className="h-1.5 w-1.5 motion-safe:animate-pulse rounded-full bg-emerald-500" />{nativeMode ? text('近期接收端實測', 'recent receiver measurement') : text('流量傳輸中', 'traffic live')}</span>}<span className="text-emerald-700">UL <strong>{measured && activeFlow.uplinkMbps !== null ? compact(activeFlow.uplinkMbps) : '—'}</strong></span><span className="text-blue-700">DL <strong>{measured && activeFlow.downlinkMbps !== null ? compact(activeFlow.downlinkMbps) : '—'}</strong></span><span className="text-slate-500">{activeFlow.latencyMs === null ? '—' : `${activeFlow.latencyMs.toFixed(1)} ms`}</span></div>
      </div>
      <span data-testid={nativeMode ? 'onprem-traffic-receiver-badge' : undefined} className={`absolute right-3 top-3 z-20 rounded-full px-2 py-1 text-[7px] font-black ${(nativeMode ? trafficVisible : connected) ? 'bg-emerald-100 text-emerald-700' : nativeMode ? 'bg-slate-100 text-slate-700' : 'bg-red-100 text-red-700'}`}>{nativeMode ? trafficVisible ? 'FRESH RECEIVER EVIDENCE' : 'AWAITING RECEIVER EVIDENCE' : connected ? 'CONNECTED' : 'OFFLINE'}</span>
    </div>

    <div className="border-t border-slate-200 bg-slate-50/60 p-3">
      <p className="mb-2 text-[8px] font-black uppercase tracking-[.12em] text-slate-500">{text('封包路徑（目前路徑）', 'Packet path (current route)')}</p>
      <div className="flex items-center justify-between rounded-lg border border-slate-200 bg-white px-4 py-2.5 shadow-sm">
        {(nativeMode ? [[text('城市 UE', 'City UE'), '▯'], ['gNB', '⌁'], ['UPF', '⇅'], ['N6 receiver', '◎']] : [
          [text('城市 UE', 'City UE'), '▯'], ['gNB', '⌁'], ['AMF', '◇'], ['SMF', '⌘'], ['UPF', '⇅'], ['DN', '◎'],
        ]).map(([label, symbol], index, route) => <div key={label} className="contents"><button type="button" onClick={() => ['gNB', 'AMF', 'SMF', 'UPF'].includes(label) && onSelect(label)} className={`flex items-center gap-1.5 rounded-md px-2 py-1 text-[8px] font-bold ${label === 'SMF' ? 'border border-dashed border-violet-400 bg-violet-50 text-violet-800' : 'text-slate-700'}`}><span className="text-sm text-blue-600">{symbol}</span>{label}</button>{index < route.length - 1 && <span className="text-slate-400">→</span>}</div>)}
      </div>
    </div>
  </div>
}

function DomainHeading({ label, tone }: { label: string; tone: 'slate' | 'emerald' | 'violet' | 'blue' }) {
  const tones = { slate: 'text-slate-600', emerald: 'text-emerald-700', violet: 'text-violet-700', blue: 'text-blue-700' }
  return <div className={`border-r border-slate-200 px-2 py-2.5 last:border-r-0 ${tones[tone]}`}>{label}</div>
}

function MapConnector({ left, top, width, angle, active = false, flowing = false, uplink = false, downlink = false, speed = 'normal' }: { left: string; top: string; width: string; angle: number; active?: boolean; flowing?: boolean; uplink?: boolean; downlink?: boolean; speed?: 'slow' | 'normal' | 'fast' }) {
  return <div className={`pointer-events-none absolute z-[1] origin-left ${active ? 'h-0.5 bg-blue-400/80 shadow-[0_0_6px_rgba(59,130,246,.35)]' : 'h-px border-t border-dashed border-slate-300'}`} style={{ left, top, width, transform: `rotate(${angle}deg)` }}>
    {flowing && uplink && [0, 1, 2].map((particle) => <i key={`ul-${particle}`} className={`topology-flow-particle topology-flow-forward topology-flow-${speed} bg-emerald-500`} style={{ animationDelay: `${particle * -0.55}s` }} data-testid="scenario-flow-particle" aria-hidden="true" />)}
    {flowing && downlink && [0, 1, 2].map((particle) => <i key={`dl-${particle}`} className={`topology-flow-particle topology-flow-reverse topology-flow-${speed} bg-blue-600`} style={{ animationDelay: `${particle * -0.55}s` }} data-testid="scenario-flow-particle" aria-hidden="true" />)}
  </div>
}

function MapNode({ label, subtitle, symbol, tone, compact = false, selected = false, onClick }: { label: string; subtitle: string; symbol: string; tone: 'emerald' | 'violet' | 'blue'; compact?: boolean; selected?: boolean; onClick?: () => void }) {
  const tones = { emerald: 'border-emerald-300 text-emerald-800 bg-emerald-50/90', violet: 'border-violet-300 text-violet-800 bg-white', blue: 'border-blue-300 text-blue-800 bg-blue-50/90' }
  return <button type="button" onClick={onClick} className={`${compact ? 'min-h-11 w-full max-w-[116px] flex-row px-2 py-1' : 'min-h-20 w-[92px] flex-col px-2 py-3'} flex items-center justify-center gap-1 rounded-lg border bg-white text-center shadow-[0_4px_12px_rgba(15,23,42,.09)] transition hover:-translate-y-0.5 ${tones[tone]} ${selected ? 'ring-2 ring-violet-500 ring-offset-2' : ''}`}>
    <span className={`${compact ? 'text-base' : 'text-2xl'} leading-none`}>{symbol}</span><span><b className={`block ${compact ? 'text-[9px]' : 'text-[11px]'}`}>{label}</b><small className="block text-[7px] opacity-75">{subtitle}</small></span>
  </button>
}

const NF_DESCRIPTION: Record<string, [string, string]> = {
  gNB: ['RAN 基地台：彙整 UE 的無線連線，使用 N2 與控制面溝通、使用 N3 把資料送往 UPF。', 'RAN base station: aggregates UE radio access, using N2 for control and N3 for user data.'],
  AMF: ['接入與移動管理，處理 UE 註冊及 N2 控制訊號。', 'Access and mobility management for registration and N2 signalling.'],
  SMF: ['建立 PDU Session、選擇 UPF，並透過 N4 管理使用者面。', 'Creates PDU sessions, selects UPF, and manages user plane over N4.'],
  PCF: ['提供 QoS 與策略規則。', 'Provides QoS and policy rules.'],
  NSSF: ['根據需求選擇 Network Slice。', 'Selects the network slice for each service need.'],
  'UDM/AUSF': ['管理訂閱資料與身分驗證。', 'Manages subscription data and authentication.'],
  NRF: ['登錄並發現可用的 5GC 網路功能。', 'Registers and discovers available 5GC network functions.'],
  UPF: ['承載使用者資料，經 N3 接收流量並透過 N6 前往 Data Network。', 'Carries user data from N3 to the Data Network through N6.'],
}

function NfExplanation({ nf, onClose }: { nf: string; onClose: () => void }) {
  const { locale } = useLocale()
  const description = NF_DESCRIPTION[nf] ?? [nf, nf]
  return <aside className="mt-3 flex items-start justify-between gap-3 rounded-xl border border-blue-200 bg-blue-50 px-3 py-2 text-xs text-blue-950"><div><b>{nf}</b><p className="mt-1 leading-relaxed text-blue-800">{locale === 'zh-TW' ? description[0] : description[1]}</p></div><button type="button" onClick={onClose} className="rounded px-2 py-1 text-blue-700 hover:bg-white" aria-label="Close">×</button></aside>
}

function matchesEndpoint(flow: PacketFlow, endpoint: EndpointDefinition['id']) {
  const scenario = String(flow.scenario ?? '').toLowerCase()
  if (endpoint === 'baseline') return ['baseline', 'resident', 'citizen', 'city'].some((token) => scenario.includes(token))
  return scenario.includes(endpoint)
}

function normalizedAllocation(slices: ReturnType<typeof useAppStore.getState>['slices']) {
  const entries = (['eMBB', 'URLLC', 'mMTC', 'V2X'] as SliceType[]).map((type) => ({ type, value: Math.max(0, slices.find((slice) => slice.type === type)?.load ?? 0) }))
  const total = entries.reduce((sumValue, entry) => sumValue + entry.value, 0)
  return entries.map((entry) => ({ type: entry.type, percent: total > 0 ? Math.round(entry.value / total * 100) : 25 }))
}

function normalizeNf(value: string) { return value.split('/')[0].toUpperCase() }
function compact(value: number) { return value >= 1000 ? `${(value / 1000).toFixed(1)}k` : value.toFixed(value < 10 ? 1 : 0) }
function sum(values: number[]) { return values.reduce((total, value) => total + (Number.isFinite(value) ? value : 0), 0) }
function average(values: number[]) { return values.length ? sum(values) / values.length : 0 }
