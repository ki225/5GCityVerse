import {residentForDemand} from '../../onprem/services/city/cityPopulation'
import { useCityDemand } from '../context/CityDemandContext'
import { residentStatus, statusMeta } from '../../theme/status'
import { terms } from '../../i18n/terms'
import { RouteCard } from './RouteCard'
import { createPortal } from 'react-dom'
import { useEffect, useMemo, useRef, useState, useSyncExternalStore } from 'react'
import type { CityMap, Point } from '../domain/model'
import type { Pin } from '../rendering/calloutLayout'
import type { CityMapRenderer } from '../rendering/renderer'
import { useCityMonitor } from '../context/CityMonitorContext'
import { observationMatchesCity } from '../services/observability'
import { observationFresh, healthStatus, segmentState, siteState } from '../services/observability'
import { routeArc } from '../rendering/trafficRibbon'

// The local App badge is 38×18. Try either side before using space below the site.
function appBadge({anchor,box}: Pin, pins: Iterable<Pin>, bounds: DOMRect) {
  const occupied = Array.from(pins).flatMap(p => p.label ? [p.box,p.label] : [p.box])
  return [
    {x:box.x+box.width+24, y:anchor.y},
    {x:box.x-24, y:anchor.y},
    {x:anchor.x, y:box.y+box.height+14},
    {x:anchor.x, y:box.y-14},
  ].find(({x,y}) => x>=19 && y>=9 && x+19<=bounds.width && y+9<=bounds.height &&
    !occupied.some(b => x+22>b.x && x-22<b.x+b.width && y+12>b.y && y-12<b.y+b.height))
}

/** A small projection layer; camera updates move overlays, never recreate city objects. */
export function CityObservationOverlay({ map, renderer, labels, round, onChoose }: { onChoose?:()=>void; map: CityMap; renderer: CityMapRenderer | null; labels:boolean; round:string|null }) {
  const monitor = useCityMonitor()
  const city = useCityDemand()!
  const revision = useSyncExternalStore(map.subscribe,map.getRevision,map.getRevision)
  const spatiallyBound = observationMatchesCity(monitor?.snapshot, city.caps?.cityAccessCatalog, monitor?.now) && !monitor?.error
  const root = useRef<HTMLDivElement>(null)

  const [hover, setHover] = useState<{id:string; segment:number} | null>(null)
  const [picked, setPicked] = useState<number | null>(null)
  const current = Boolean(round && spatiallyBound && monitor?.snapshot?.scope?.roundId === round)
  const paths = useMemo(() => current && monitor?.showPaths ? monitor.snapshot?.paths ?? [] : [],
    [current, monitor?.showPaths, monitor?.snapshot])
  // 地圖 UE 用需求的 ueId 或居民 deviceId，兩者都要能對到路徑。
  const selectedNode = monitor?.selectedId ? map.get(monitor.selectedId) : null
  const selectedResident = selectedNode?.layer === 'ue' ? residentForDemand(city.population, selectedNode.label) : undefined
  const ofSelectedUe = (p: (typeof paths)[number]) => selectedNode?.layer === 'ue' &&
    (p.segments[0]?.fromId === selectedNode.id || [selectedNode.label, selectedResident?.deviceId].some(id => id && id === p.ueId))
  const focused = paths.filter(p => monitor?.pathId ? p.id === monitor.pathId
    : Boolean(monitor?.selectedId) && (ofSelectedUe(p) || p.segments.some(s => s.toId === monitor!.selectedId || s.fromId === monitor!.selectedId)))
  const preview = monitor?.pathId || selectedNode ? null : paths.find(p => p.id === hover?.id)
  const highlighted = preview ? [preview] : focused
  const card = monitor?.pathId ? focused[0] : preview
  const liveTraffic = (p: (typeof paths)[number]) => current && p.traffic && observationFresh(p.traffic, monitor!.now) ? p.traffic : null
  const flowing = paths.some(p => { const t = liveTraffic(p); return t && ((t.ulMbps ?? 0) > 0 || (t.dlMbps ?? 0) > 0) })
  const name = (id: string | null) => id ? map.get(id)?.label ?? id : '—'
  const hasPaths = paths.length > 0
  const sites = map.objects.filter(o => o.layer === 'network' || o.layer === 'ue')
  useEffect(() => {
    renderer?.setTransportLinksVisible(Boolean(monitor?.showPaths) && !hasPaths)
    return () => renderer?.setTransportLinksVisible(true)
  }, [renderer, monitor?.showPaths, hasPaths])
  const setPathId = monitor?.setPathId
  useEffect(() => {
    if (!monitor?.pathId) return
    const escape = (e: KeyboardEvent) => { if (e.key === 'Escape') { setPathId?.(null); setHover(null) } }
    window.addEventListener('keydown', escape)
    return () => window.removeEventListener('keydown', escape)
  }, [monitor?.pathId, setPathId])
  useEffect(() => {
    if (!renderer || !root.current) return
    const update = () => {
      const bounds = renderer.canvas.getBoundingClientRect()
      const point = (id: string | null, fallback?: Point) => {
        const o = id ? map.get(id) : null
        if (o?.space === 'external') return { x: bounds.width - 88, y: 84 }
        const position = o?.position ?? fallback
        return (id && renderer.pins.get(id)?.anchor) || (position ? renderer.projection.project(position) : null)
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
          pill.style.left = pin.label.x-pin.anchor.x+8+'px'
          pill.style.top = pin.label.y-pin.anchor.y+8+'px'
          pill.style.width = pin.label.width+'px'
        }
      }
      paths.forEach((path, n) => path.segments.forEach((segment, i) => {
        const group = root.current!.querySelector<SVGGElement>(`[data-route-index="${n}-${i}"]`)
        if (!group) return
        const from = i === 0 && path.ueId && map.get('resident/'+path.ueId) ? 'resident/'+path.ueId : segment.fromId
        const a = point(from, i === 0 ? path.sourceLocation.position : undefined), b = point(segment.toId)
        group.toggleAttribute('data-unplaced', !a || !b)
        if (!a || !b) return
        if (group.hasAttribute('data-local')) {
          const pin = from ? renderer.pins.get(from) : undefined
          const badge = pin && appBadge(pin, renderer.pins.values(), bounds)
          group.toggleAttribute('data-unplaced', !!pin && !badge)
          const transform = `translate(${badge?.x ?? a.x} ${badge?.y ?? a.y+26})`
          if (group.getAttribute('transform') !== transform) group.setAttribute('transform', transform)
          return
        }
        const center = routeArc(a, b)
        group.querySelectorAll('path').forEach(node => {
          const lane = Number(node.dataset.lane || 0)
          const d = lane ? routeArc(a, b, lane) : center
          if (node.getAttribute('d') === d) return
          node.setAttribute('d', d)
          const arrow = node.nextElementSibling
          if (arrow instanceof SVGPolygonElement) arrow.style.offsetPath = d ? `path("${d}")` : 'none'
        })
      }))
    }
    update()
    return renderer.subscribeFrame(update)
  }, [map, renderer, paths, revision, labels, round, monitor?.showHealth])
  if (!monitor) return null
  const choose = (id: string) => {
    onChoose?.()
    const route = paths.find(p => p.segments[0]?.fromId === id || (p.ueId && 'resident/'+p.ueId===id))
    setHover(null)
    setPicked(null)
    monitor.setSelectedId(route ? null : id)
    monitor.setPathId(route?.id ?? null)
  }
  const host = renderer?.canvas.closest('.city-network-map')
  const ue = card?.segments[0]?.fromId
  const appSites = new Set<string>()
  return <div ref={root} className="city-observation-overlay" aria-label="城市網路觀測">
    <svg className="city-route-layer" aria-label="服務路徑（UE、gNB、UPF、App）">
      {paths.flatMap((p, n) => p.segments.map((s, i) => {
        const state = segmentState(s, monitor.now, !current)
        const traffic = state !== 'unknown' && p.actualGnbId && s.fromId && s.toId ? liveTraffic(p) : null
        const pick = () => { onChoose?.(); monitor.setSelectedId(null); renderer?.select(null); setHover(null); monitor.setPathId(p.id); setPicked(i) }
        const appSite = s.interface === 'N6' && s.fromId === s.toId ? s.fromId : null
        const local = Boolean(appSite)
        const dim = highlighted.length > 0 && !highlighted.includes(p)
        const hideApp = appSite && (dim || appSites.has(appSite))
        if (appSite && !hideApp) appSites.add(appSite)
        const bidirectional = (traffic?.ulMbps ?? 0)>0 && (traffic?.dlMbps ?? 0)>0
        return <g key={`${p.id}-${i}`} data-route-index={`${n}-${i}`} className="city-ribbon-group" data-state={state} data-local={local || undefined}
          data-dim={dim || undefined} data-highlight={highlighted.includes(p) || undefined} display={hideApp ? 'none' : undefined}
          role="button" tabIndex={0} aria-label={`UE ${p.ueId ?? p.demandGroupId} ${s.interface === 'access' ? '無線接取' : s.interface} 服務路徑`}
          onClick={pick} onKeyDown={e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); pick() } }}
          onPointerEnter={() => setHover({id:p.id, segment:i})} onPointerLeave={() => setHover(null)}
          onFocus={() => setHover({id:p.id, segment:i})} onBlur={() => setHover(null)}>
          {local ? <g className="route-app">
            <rect x="-19" y="-9" width="38" height="18" rx="6"/>
            <text textAnchor="middle" y="4">App</text>
          </g> : <>
          <path className="city-observed-route"/>
          {(['ul','dl'] as const).map(dir => {
            const mbps = traffic?.[dir === 'ul' ? 'ulMbps' : 'dlMbps'] ?? 0
            return mbps > 0 && <g key={dir} className="route-stream" data-direction={dir}>
              <path data-lane={bidirectional ? (dir==='ul' ? -1 : 1) : 0}
                style={{strokeWidth: 1.2 + Math.min(1.2, Math.log10(1 + mbps))}}/>
              <polygon points="-7,-5.5 7,0 -7,5.5 -4,0"/>
            </g>
          })}
          <path className="city-ribbon-hit"/>
          </>}
        </g>
      }))}
    </svg>
    {card && host ? createPortal(<RouteCard path={card} segment={preview ? hover?.segment ?? null : picked} now={monitor.now} name={name}
      onDetail={monitor.pathId && ue && map.get(ue)?.layer==='ue' ? () => { setHover(null); monitor.setPathId(null); monitor.setSelectedId(ue) } : undefined}
      onClose={monitor.pathId ? () => { setHover(null); monitor.setPathId(null); monitor.setSelectedId(null); renderer?.select(null) } : undefined}/>,host)
      : flowing && <p className="route-caption"><i data-direction="ul">↑ UL</i> <i data-direction="dl">↓ DL</i> 端到端實收 · 非逐段量測</p>}
    {(monitor.showHealth || labels) && sites.map(site => {
      const health = spatiallyBound ? monitor.snapshot?.infra.find(s => s.id === site.id) : undefined
      const state = siteState(health, monitor.now, Boolean(monitor.error))
      const resident = site.layer==='ue' ? residentForDemand(city.population,site.label) : undefined
      const status = site.layer==='ue' ? city.populationError || !resident ? 'unknown' : residentStatus[resident.status] : healthStatus[state]
      const description = site.label+' · '+(resident && !city.populationError ? terms[resident.status] : statusMeta[status].label)
      return <button key={site.id} type="button" className={site.layer==='ue' ? 'city-pin ue-pin' : 'city-pin'} data-pin-id={site.id}
        data-lamp-id={monitor.showHealth ? site.id : undefined} data-health={site.layer==='ue' ? undefined : state} data-status={monitor.showHealth ? status : undefined}
        style={{color:monitor.showHealth ? statusMeta[status].color : undefined}}
        onClick={() => choose(site.id)} title={description} aria-label={description}>
        {monitor.showHealth && site.layer!=='ue' && <i className="pin-dot"/>}
        {labels && <span className="pin-pill">{site.label}</span>}
      </button>
    })}
  </div>
}
