import { useEffect, useRef } from 'react'
import { colors } from '../../theme/colors'
import type { CityMap, Point } from '../domain/model'
import type { CityMapRenderer } from '../rendering/renderer'
import { ribbonWaypoints, roundedRibbon } from '../rendering/trafficRibbon'
import { flowSpeed, flowWidth } from '../../onprem/services/evidence/twinData'

/** One UE's live path: UE → serving gNB → the sites after it (UPF, application). Width and speed follow the receive rate. */
export interface FlowSpec { id: string; ue: string; gnb: string; after: string[]; mbps: number; dir?: string }

function waypoints(map: CityMap, spec: FlowSpec, external: Point): Point[] | null {
  const ids = [spec.ue, spec.gnb, ...spec.after]
  const points: Point[] = []
  for (const id of ids) {
    const o = map.get(id)
    if (!o) { if (id === spec.ue || id === spec.gnb) return null; continue }
    points.push(o.space === 'external' ? external : o.position)
  }
  if (points.length < 2) return null
  const out: Point[] = []
  for (let i = 1; i < points.length; i++) out.push(...ribbonWaypoints(points[i - 1], points[i]).slice(i === 1 ? 0 : 1))
  return out
}

/** Animated flow along every active UE's path; only this transparent canvas is repainted between camera frames. */
export function TwinFlow({ renderer, map, flows }: { renderer: CityMapRenderer | null; map: CityMap; flows: FlowSpec[] }) {
  const canvas = useRef<HTMLCanvasElement>(null)
  const signature = JSON.stringify(flows), latest = useRef(flows)
  latest.current = flows
  useEffect(() => {
    const surface = canvas.current, flows = latest.current
    if (!renderer || !surface || !flows.length) return
    const ctx = surface.getContext('2d')!
    const reduced = matchMedia('(prefers-reduced-motion: reduce)')
    let frame = 0, paths: Array<{ path: Path2D; spec: FlowSpec; width: number; sign: number }> = []
    function paint(time: number) {
      ctx.clearRect(0, 0, surface!.width, surface!.height)
      ctx.lineCap = 'round'
      for (const { path, spec, width, sign } of paths) {
        ctx.setLineDash([]); ctx.lineWidth = width + 5; ctx.strokeStyle = colors.primary[400]; ctx.globalAlpha = .22; ctx.stroke(path)
        ctx.globalAlpha = 1; ctx.lineWidth = width; ctx.strokeStyle = colors.primary[700]
        ctx.setLineDash([width * 2 + 3, width * 2 + 11])
        ctx.lineDashOffset = reduced.matches ? 0 : -(time / 1000) * flowSpeed(Math.max(spec.mbps, .3)) * sign
        ctx.stroke(path)
      }
      if (!reduced.matches) frame = requestAnimationFrame(paint)
    }
    const sync = () => {
      cancelAnimationFrame(frame)
      if (surface.width !== renderer.canvas.width) surface.width = renderer.canvas.width
      if (surface.height !== renderer.canvas.height) surface.height = renderer.canvas.height
      const ratio = renderer.stats.pixelRatio
      ctx.setTransform(ratio, 0, 0, ratio, 0, 0)
      ctx.clearRect(0, 0, surface.width, surface.height)
      paths = []
      if (document.hidden) return
      const bounds = renderer.canvas.getBoundingClientRect()
      const external = renderer.projection.unproject({ x: bounds.width - 88, y: 84 })
      for (const spec of flows) {
        const points = waypoints(map, spec, external)
        if (!points) continue
        const path = new Path2D(roundedRibbon(points.map(p => renderer.projection.project(p, .04))))
        const width = Math.max(2.2, flowWidth(spec.mbps))
        if (spec.dir === 'dl' || spec.dir === 'downlink' || spec.dir === 'bidirectional') paths.push({ path, spec, width, sign: -1 })
        if (spec.dir !== 'dl' && spec.dir !== 'downlink') paths.push({ path, spec, width, sign: 1 })
      }
      frame = requestAnimationFrame(paint)
    }
    sync()
    const unsubscribe = renderer.subscribeFrame(sync)
    reduced.addEventListener('change', sync)
    document.addEventListener('visibilitychange', sync)
    return () => {
      unsubscribe(); cancelAnimationFrame(frame)
      reduced.removeEventListener('change', sync)
      document.removeEventListener('visibilitychange', sync)
      ctx.clearRect(0, 0, surface.width, surface.height)
    }
  }, [renderer, map, signature])
  return <canvas className="access-flow" ref={canvas} aria-hidden="true" data-flow-count={flows.length}/>
}

export interface Badge { id: string; kind: 'ue' | 'gnb' | 'site'; text: string; ai: boolean; aiText?: string }

/** Live numbers beside nodes (UE receive rate, gNB attached UEs) and the "AI adjusting" mark on the node the AI touches. */
export function TwinBadges({ renderer, badges }: { renderer: CityMapRenderer | null; badges: Badge[] }) {
  const root = useRef<HTMLDivElement>(null), signature = JSON.stringify(badges)
  useEffect(() => {
    if (!renderer || !root.current) return
    const update = () => {
      for (const node of root.current!.querySelectorAll<HTMLElement>('[data-twin-id]')) {
        const object = renderer.map.get(node.dataset.twinId!)
        if (!object || object.space === 'external') { node.hidden = true; continue }
        const anchor = renderer.pins.get(object.id)?.anchor ?? renderer.projection.project(object.position, .1)
        node.hidden = false
        node.style.left = anchor.x + 'px'
        node.style.top = anchor.y + 'px'
      }
    }
    update()
    return renderer.subscribeFrame(update)
  }, [renderer, signature])
  return <div ref={root} className="twin-badges" aria-hidden="true">
    {badges.map(b => <div key={b.id} className="twin-badge" data-twin-id={b.id} data-kind={b.kind} data-ai={b.ai} hidden>
      {b.ai && <i className="twin-ai-ring"/>}
      {b.text && <span className="twin-badge-text">{b.text}</span>}
      {b.ai && <span className="twin-ai-chip">{b.aiText ?? 'AI 調整中'}</span>}
    </div>)}
  </div>
}
