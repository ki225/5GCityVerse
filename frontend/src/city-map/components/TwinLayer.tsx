import { useEffect, useRef } from 'react'
import { colors } from '../../theme/colors'
import type { CityMap, Point } from '../domain/model'
import type { CityMapRenderer } from '../rendering/renderer'
import { airArc, roundedRibbon, wiredRoute } from '../rendering/trafficRibbon'
import { flowSpeed, flowWidth } from '../../onprem/services/evidence/twinData'

/** One UE's live path: UE → serving gNB (radio, through the air) → the sites after it (UPF, application; wired). Width and speed follow the receive rate. */
export interface FlowSpec { id: string; ue: string; gnb: string; after: string[]; mbps: number; dir?: string; verdict?: 'met' | 'not_met' | 'undecided' }

const sitePoint = (map: CityMap, id: string, external: Point): Point | null => {
  const o = map.get(id)
  return o ? (o.space === 'external' ? external : o.position) : null
}
/** Radio end points (UE, gNB antenna); null when either is not on the map. */
export function radioEnds(map: CityMap, spec: FlowSpec, external: Point): [Point, Point] | null {
  const ue = sitePoint(map, spec.ue, external), gnb = sitePoint(map, spec.gnb, external)
  return ue && gnb ? [ue, gnb] : null
}
/** Wired backhaul waypoints from the gNB onwards (N3/N6); null when nothing lies behind the gNB. */
export function wiredWaypoints(map: CityMap, spec: FlowSpec, external: Point): Point[] | null {
  const sites = [spec.gnb, ...spec.after].map(id => sitePoint(map, id, external)).filter((p): p is Point => p !== null)
  if (sites.length < 2 || !sitePoint(map, spec.gnb, external)) return null
  return wiredRoute(sites)
}
// The radio link has its own hue family (the wired ribbon stays green): met cyan/blue, not met red, undecided grey.
export const AIR_COLOR = { met: '#0891b2', not_met: '#dc2626', undecided: '#64748b' } as const
const AIR_GLOW = { met: '#a5f3fc', not_met: '#fecaca', undecided: '#e2e8f0' } as const
const UE_HEIGHT = .5, ANTENNA_HEIGHT = 8

type Drawn =
  | { kind: 'wire'; path: Path2D; spec: FlowSpec; width: number; sign: number }
  | { kind: 'air'; path: Path2D; spec: FlowSpec; width: number; sign: number; origin: Point }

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
    let frame = 0, paths: Drawn[] = []
    function paint(time: number) {
      ctx.clearRect(0, 0, surface!.width, surface!.height)
      ctx.lineCap = 'round'
      const seconds = time / 1000
      for (const item of paths) {
        const { path, spec, width, sign } = item
        const speed = reduced.matches ? 0 : seconds * flowSpeed(Math.max(spec.mbps, .3)) * sign
        if (item.kind === 'wire') {
          // Wired backhaul: a solid ribbon with a steady stream of packets.
          ctx.setLineDash([]); ctx.lineWidth = width + 5; ctx.strokeStyle = colors.primary[400]; ctx.globalAlpha = .22; ctx.stroke(path)
          ctx.globalAlpha = .85; ctx.lineWidth = width; ctx.strokeStyle = colors.primary[700]; ctx.stroke(path)
          ctx.globalAlpha = 1; ctx.strokeStyle = colors.white; ctx.lineWidth = Math.max(1, width * .45)
          ctx.setLineDash([width * 2 + 3, width * 2 + 11]); ctx.lineDashOffset = -speed; ctx.stroke(path)
          continue
        }
        // Radio: round dots spaced wide (never a dash, so it differs from the dashed 預期 line), with bright pulses running along
        // it and a ripple at the UE, all tinted by the confirmed verdict.
        const key = spec.verdict ?? 'undecided', tint = AIR_COLOR[key]
        const dot = Math.max(3.4, width * .9)
        ctx.strokeStyle = tint; ctx.lineWidth = dot
        ctx.globalAlpha = .75; ctx.setLineDash([.01, dot * 3.4]); ctx.lineDashOffset = 0; ctx.stroke(path)
        const pulse = Math.max(6, width * 1.6)
        ctx.globalAlpha = 1; ctx.lineWidth = pulse; ctx.setLineDash([.01, 46]); ctx.lineDashOffset = -speed * 1.6; ctx.stroke(path)
        ctx.strokeStyle = AIR_GLOW[key]; ctx.lineWidth = pulse * .45; ctx.stroke(path)
        if (!reduced.matches && spec.mbps > 0 && sign > 0) {
          // Two ripples leave the UE while it sends.
          ctx.setLineDash([]); ctx.strokeStyle = tint; ctx.lineWidth = 2.6
          for (const shift of [0, .5]) {
            const phase = (seconds * .8 + shift + (spec.id.length % 7) / 7) % 1, r = 8 + phase * 34
            ctx.globalAlpha = .95 * (1 - phase); ctx.beginPath(); ctx.ellipse(item.origin.x, item.origin.y, r, r / 2, 0, 0, Math.PI * 2); ctx.stroke()
          }
        }
        ctx.globalAlpha = 1
      }
      ctx.globalAlpha = 1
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
      const downlink = (d?: string) => d === 'dl' || d === 'downlink' || d === 'bidirectional'
      const uplink = (d?: string) => d !== 'dl' && d !== 'downlink'
      for (const spec of flows) {
        const width = Math.max(2.2, flowWidth(spec.mbps))
        const ends = radioEnds(map, spec, external)
        if (!ends) continue
        const arc = airArc(renderer.projection.project(ends[0], UE_HEIGHT), renderer.projection.project(ends[1], ANTENNA_HEIGHT))
        if ([arc.from, arc.control, arc.to].some(p => !Number.isFinite(p.x) || !Number.isFinite(p.y))) continue
        const air = new Path2D(`M${arc.from.x},${arc.from.y}Q${arc.control.x},${arc.control.y} ${arc.to.x},${arc.to.y}`)
        const wired = wiredWaypoints(map, spec, external)
        const wire = wired ? new Path2D(roundedRibbon(wired.map(p => renderer.projection.project(p, .04)))) : null
        if (downlink(spec.dir)) { paths.push({ kind: 'air', path: air, spec, width, sign: -1, origin: arc.from }); if (wire) paths.push({ kind: 'wire', path: wire, spec, width, sign: -1 }) }
        if (uplink(spec.dir)) { paths.push({ kind: 'air', path: air, spec, width, sign: 1, origin: arc.from }); if (wire) paths.push({ kind: 'wire', path: wire, spec, width, sign: 1 }) }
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
