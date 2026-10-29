import { useEffect, useId, useRef } from 'react'
import type { CityMap } from '../domain/model'
import { DataCenter, Gnb } from '../domain/model'
import type { CityMapRenderer } from '../rendering/renderer'
import { useCityMonitor } from '../context/CityMonitorContext'
import { freshUntil, healthLabels, healthSymbols, segmentState, siteState } from '../services/observability'

/** A small projection layer; camera updates move overlays, never recreate city objects. */
export function CityObservationOverlay({ map, renderer }: { map: CityMap; renderer: CityMapRenderer | null }) {
  const monitor = useCityMonitor()
  const root = useRef<HTMLDivElement>(null)
  const marker = useId().replace(/:/g, '')
  const paths = monitor?.showPaths && monitor.mode === 'monitor' ? monitor.snapshot?.paths.filter(p =>
    p.id === monitor.pathId || (!monitor.pathId && p.sourceLocation.buildingId === monitor.selectedId)) ?? [] : []
  const sites = map.objects.filter(o => o instanceof Gnb || o instanceof DataCenter)
  useEffect(() => {
    if (!renderer || !root.current) return
    const update = () => {
      const bounds = renderer.canvas.getBoundingClientRect()
      const point = (id: string | null, fallback?: { x: number; y: number }) => {
        const o = id ? map.get(id) : null
        if (o?.space === 'external') return { x: bounds.width - 88, y: 42 }
        return o ? renderer.toScreen(o) : fallback ? renderer.projection.project(fallback) : null
      }
      for (const node of root.current!.querySelectorAll<HTMLElement>('[data-lamp-id]')) {
        const o = map.get(node.dataset.lampId!)
        if (!o || o.space === 'external') continue
        const p = renderer.projection.project(o.position, o.size.height)
        node.style.left = `${p.x}px`; node.style.top = `${p.y - 12}px`
      }
      for (const path of paths) path.segments.forEach((segment, i) => {
        const node = root.current!.querySelector<SVGPathElement>(`[data-route-index="${paths.indexOf(path)}-${i}"]`)
        if (!node) return
        const a = point(segment.fromId, i === 0 ? path.sourceLocation.position : undefined), b = point(segment.toId)
        if (!a || !b) { node.setAttribute('d', ''); return }
        // N6 at the same site is a local service hop, not a fake geographic distance.
        const same = segment.interface === 'N6' && segment.fromId === segment.toId
        node.setAttribute('d', same ? `M${a.x},${a.y}c45,-55 60,20 10,12` : `M${a.x},${a.y}L${b.x},${b.y}`)
      })
    }
    update()
    return renderer.subscribeFrame(update)
  }, [map, renderer, paths, monitor?.snapshot])
  if (!monitor) return null
  const choose = (id: string) => { monitor.setSelectedId(id); monitor.setPathId(null); monitor.setMode('monitor') }
  return <div ref={root} className="city-observation-overlay" aria-label="城市網路觀測">
    <svg className="city-route-layer" aria-label="所選服務路徑">
      <defs><marker id={marker} viewBox="0 0 10 10" refX="8" refY="5" markerWidth="5" markerHeight="5" orient="auto"><path d="M0 0L10 5L0 10Z" className="city-route-arrow"/></marker></defs>
      {paths.flatMap((p, n) => p.segments.map((s, i) => <path key={`${p.id}-${i}`} data-route-index={`${n}-${i}`}
        className="city-observed-route" data-state={segmentState(s, monitor.now, Boolean(monitor.error))}
        data-active={!monitor.error && p.traffic && freshUntil(p.traffic.validUntil, monitor.now) && ((p.traffic.ulMbps ?? 0) + (p.traffic.dlMbps ?? 0) > 0) ? 'true' : 'false'}
        markerEnd={`url(#${marker})`} role="button" tabIndex={0} aria-label={`${s.interface} 服務路徑`}
        onClick={() => monitor.setPathId(p.id)} onKeyDown={e => { if (e.key === 'Enter' || e.key === ' ') { e.preventDefault(); monitor.setPathId(p.id) } }}><title>{s.interface} · {segmentState(s, monitor.now, Boolean(monitor.error))}</title></path>))}
    </svg>
    {sites.filter(site => monitor.showHealth || site.space === 'external' && paths.some(p => p.segments.some(s => s.toId === site.id))).map(site => {
      const health = monitor.snapshot?.infra.find(s => s.id === site.id)
      const state = site instanceof DataCenter && site.tier === 'edge' && !health ? 'reserved' : siteState(health, monitor.now, Boolean(monitor.error))
      return <button key={site.id} type="button" className={`city-health-lamp ${site.space === 'external' ? 'city-external-endpoint' : ''}`}
        data-lamp-id={site.id} data-health={state} onClick={() => choose(site.id)}
        title={`${site.label} · ${healthLabels[state]}`} aria-label={`${site.label} NF 健康：${healthLabels[state]}`}>
        {site.space === 'external' ? <>Central ↗ <span>{healthSymbols[state]}</span></> : healthSymbols[state]}
      </button>
    })}
  </div>
}
