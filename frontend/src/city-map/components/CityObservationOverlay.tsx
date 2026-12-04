import { useCityDemand } from '../context/CityDemandContext'
import { residentStatus, statusMeta } from '../../theme/status'
import { TwinBadges, TwinFlow, type Badge, type FlowSpec } from './TwinLayer'
import { useEffect, useMemo, useRef, useSyncExternalStore } from 'react'
import { DataCenter, Gnb, type CityMap, type Point } from '../domain/model'
import { LAMP } from '../rendering/calloutLayout'
import type { CityMapRenderer } from '../rendering/renderer'
import { useCityMonitor } from '../context/CityMonitorContext'
import { observationMatchesCity } from '../services/observability'
import { observationFresh, healthStatus, segmentState, siteState } from '../services/observability'
import { ribbonWaypoints, roundedRibbon } from '../rendering/trafficRibbon'

/** A small projection layer; camera updates move overlays, never recreate city objects. */
export interface TwinView { flows: FlowSpec[]; badges: Badge[]; banner: string | null }
export function CityObservationOverlay({ map, renderer, labels, round, twin, onChoose }: { onChoose?:()=>void; map: CityMap; renderer: CityMapRenderer | null; labels:boolean; round:string|null; twin?: TwinView }) {
  const monitor = useCityMonitor()
  const city = useCityDemand()!
  const revision = useSyncExternalStore(map.subscribe,map.getRevision,map.getRevision)
  const spatiallyBound = observationMatchesCity(monitor?.snapshot, city.caps?.cityAccessCatalog, monitor?.now) && !monitor?.error
  const root = useRef<HTMLDivElement>(null)

  const paths = useMemo(() => spatiallyBound && monitor?.showPaths ? monitor.snapshot?.paths.filter(p =>
    (p.id === monitor.pathId || !monitor.pathId && (!monitor.selectedId || p.segments.some(s => s.toId === monitor.selectedId || s.fromId === monitor.selectedId))) && p.segments.some(s => observationFresh(s, monitor.now))) ?? [] : [],
    [spatiallyBound, monitor?.showPaths, monitor?.snapshot, monitor?.pathId, monitor?.selectedId, monitor?.now])
  const sites = map.objects.filter(o => o.layer === 'network' || o.layer === 'ue')
  useEffect(() => {
    renderer?.setTransportLinksVisible(Boolean(monitor?.showPaths))
    return () => renderer?.setTransportLinksVisible(true)
  }, [renderer, monitor?.showPaths])
  useEffect(() => {
    if (!renderer || !root.current) return
    const update = () => {
      const bounds = renderer.canvas.getBoundingClientRect()
      const point = (id: string | null, fallback?: Point) => {
        const o = id ? map.get(id) : null
        if (o?.space === 'external') return renderer.projection.unproject({ x: bounds.width - 88, y: 84 })
        return o?.position ?? fallback ?? null
      }
      for (const node of root.current!.querySelectorAll<HTMLElement>('[data-pin-id]')) {
        const pin = renderer.pins.get(node.dataset.pinId!)
        if (!pin) { node.hidden = true; continue }
        node.hidden = false
        node.style.left = pin.anchor.x+'px'
        node.style.top = pin.anchor.y+'px'
        const pill = node.querySelector<HTMLElement>('.pin-pill')
        if (!pill) continue
        pill.hidden = !pin.label
        if (pin.label) {
          const half = pin.icon ? LAMP/2 : 8
          pill.style.left = pin.label.x-pin.anchor.x+half+'px'
          pill.style.top = pin.label.y-pin.anchor.y+half+'px'
          pill.style.width = pin.label.width+'px'
        }
      }
      paths.forEach((path, n) => path.segments.forEach((segment, i) => {
        const group = root.current!.querySelector<SVGGElement>(`[data-route-index="${n}-${i}"]`)
        if (!group) return
        const a = point(segment.fromId, i === 0 ? path.sourceLocation.position : undefined), b = point(segment.toId)
        const same = segment.interface === 'N6' && segment.fromId === segment.toId
        const d = a && b ? roundedRibbon(ribbonWaypoints(a, b, same).map(p => renderer.projection.project(p, .04))) : ''
        group.querySelectorAll('path').forEach(node => { if (node.getAttribute('d') !== d) node.setAttribute('d', d) })
      }))
    }
    update()
    return renderer.subscribeFrame(update)
  }, [map, renderer, paths, revision, labels, round, monitor?.showHealth])
  if (!monitor) return null
  const residents = new Map(city.population?.residents.flatMap(row=>[[row.deviceId,row],[row.citizenId,row]] as const))
  const choose = (id: string) => { onChoose?.(); monitor.setSelectedId(id); monitor.setPathId(null) }
  return <div ref={root} className="city-observation-overlay" aria-label="城市網路觀測">
    {monitor.showPaths && <TwinFlow renderer={renderer} map={map} flows={twin?.flows ?? []}/>}
    <TwinBadges renderer={renderer} badges={twin?.badges ?? []} expandedId={monitor.selectedId}/>
    {twin?.banner && <div className="twin-banner" role="status" data-testid="twin-ai-banner"><i/>{twin.banner}</div>}
    <svg className="city-route-layer" aria-label="所選服務路徑">
      {paths.flatMap((p, n) => p.segments.map((s, i) => observationFresh(s, monitor.now) && <g key={`${p.id}-${i}`} data-route-index={`${n}-${i}`}
        className="city-ribbon-group" data-state={segmentState(s, monitor.now, Boolean(monitor.error))}
        role="button" tabIndex={0} aria-label={`${s.interface} 服務路徑`}
        onClick={() => monitor.setPathId(p.id)} onKeyDown={e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); monitor.setPathId(p.id) } }}>
        <title>{s.interface}</title>
        <path className="city-ribbon-bed"/><path className="city-observed-route"/>
        {round && (!monitor.snapshot?.scope || monitor.snapshot.scope.roundId===round) && s.state==='verified' &&
          p.traffic && observationFresh(p.traffic,monitor.now) && (['ul','dl'] as const).map(dir =>
            (p.traffic?.[dir==='ul'?'ulMbps':'dlMbps'] ?? 0)>0 && <path key={dir} className="route-dash" data-direction={dir}/>)}
        <path className="city-ribbon-hit"/>
      </g>))}
    </svg>
    {(monitor.showHealth || labels) && sites.map(site => {
      const health = spatiallyBound ? monitor.snapshot?.infra.find(s => s.id === site.id) : undefined
      const state = siteState(health, monitor.now, Boolean(monitor.error))
      const resident = site.layer==='ue' ? residents.get(site.label) : undefined
      const status = resident ? city.populationError ? 'unknown' : residentStatus[resident.status] : healthStatus[state]
      const description = site.label+' · '+statusMeta[status].label
      return <button key={site.id} type="button" className="city-pin" data-pin-id={site.id} data-tier={site instanceof DataCenter ? site.tier : site instanceof Gnb ? 'gnb' : undefined}
        data-lamp-id={monitor.showHealth ? site.id : undefined} data-health={state} data-status={monitor.showHealth ? status : undefined}
        style={{color:monitor.showHealth ? statusMeta[status].color : undefined}}
        onClick={() => choose(site.id)} title={description} aria-label={description}>
        {monitor.showHealth && <i className="pin-dot"/>}
        {labels && <span className="pin-pill">{site.label}</span>}
      </button>
    })}
  </div>
}
