import { useEffect, useRef } from 'react'
import { colors } from '../../theme/colors'
import type { CityMap, Point } from '../domain/model'
import type { CityMapRenderer } from '../rendering/renderer'
import { nearSpots, placeBadges, type BadgeInput, type BadgeSpot, type LabelRect } from '../rendering/labelAvoid'
import { airArc, roundedRibbon, wiredRoute } from '../rendering/trafficRibbon'
import { LAMP } from '../rendering/calloutLayout'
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
const UE_HEIGHT = .5

/** The radio link ends near the top of the gNB mast (the mast is drawn in screen pixels, see gnbPixels). */
const antennaHeight = (map: CityMap, id: string) => { const o = map.get(id); return o ? o.size.height * .8 : 0 }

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
        const arc = airArc(renderer.projection.project(ends[0], UE_HEIGHT), renderer.projection.project(ends[1], antennaHeight(map, spec.gnb)))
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

export interface Badge { id: string; kind: 'ue' | 'gnb' | 'site'; text: string; ai: boolean; aiText?: string; /** UE badges: the gNB the UE is on (its badge folds into that gNB's total when there is no room). */ group?: string }

/** Largest distance between a node and its badge: a gNB / site number sits right against its node; UE rates may sit a little further, or fold. */
export const BADGE_GAP = { gnb: [8, 60], site: [8, 60], ue: [8, 34] } as const
const BADGE_H = 18, CHIP_H = 22

/** Live numbers beside nodes (UE receive rate, gNB UE count and total rate, UPF/application throughput) and the "AI adjusting" mark on the node the AI touches.
 *  Obstacles are measured from the DOM: every visible node-name pill and every node dot, plus the icon box of gNB / site art. */
export function TwinBadges({ renderer, badges, expandedId }: { renderer: CityMapRenderer | null; badges: Badge[]; expandedId?: string | null }) {
  const root = useRef<HTMLDivElement>(null), signature = JSON.stringify(badges), hover = useRef<string | null>(null), refresh = useRef<() => void>(() => {})
  const expanded = useRef<string | null>(expandedId ?? null)
  expanded.current = expandedId ?? null
  useEffect(() => {
    if (!renderer || !root.current) return
    const widths = new Map<string, number>()
    const spotsOf = (kind: Badge['kind'], w: number, h: number): BadgeSpot[] => nearSpots(w, h, BADGE_GAP[kind][0], BADGE_GAP[kind][1], 4)
    const rank = { gnb: 0, site: 1, ue: 2 }
    const update = (depth = 0) => {
      const base = root.current!.getBoundingClientRect()
      const nodes = [...root.current!.querySelectorAll<HTMLElement>('[data-twin-id]')]
      const items: Array<BadgeInput & { node: HTMLElement; kind: Badge['kind']; group?: string }> = []
      const members = new Map<string, string[]>()
      for (const node of nodes) if (node.dataset.group) members.set(node.dataset.group, [...members.get(node.dataset.group) ?? [], node.dataset.twinId!])
      const open = new Set<string>()
      for (const id of [hover.current, expanded.current]) {
        if (!id) continue
        open.add(id)
        for (const [g, ids] of members) if (g === id || ids.includes(id)) { open.add(g); ids.forEach(i => open.add(i)) }
      }
      for (const node of nodes) {
        const object = renderer.map.get(node.dataset.twinId!)
        if (!object || object.space === 'external') { node.hidden = true; continue }
        const anchor = renderer.pins.get(object.id)?.anchor ?? renderer.projection.project(object.position, .1)
        node.hidden = false
        node.style.left = anchor.x + 'px'
        node.style.top = anchor.y + 'px'
        const text = node.querySelector<HTMLElement>('.twin-badge-text')
        if (!text) {
          // AI mark without a number: the chip itself is the badge.
          const only = node.querySelector<HTMLElement>('.twin-ai-chip')
          if (only) { only.hidden = false; items.push({ id: object.id, x: anchor.x, y: anchor.y, width: only.offsetWidth, height: CHIP_H, spots: spotsOf(node.dataset.kind as Badge['kind'], only.offsetWidth, CHIP_H), node, kind: node.dataset.kind as Badge['kind'], group: node.dataset.group }) }
          continue
        }
        text.hidden = false
        const key = node.dataset.twinId + '|' + text.textContent + '|' + (text.dataset.fold ?? '')
        let width = widths.get(key + '|' + (node.querySelector('.twin-ai-chip') ? 1 : 0))
        const chipEl = node.querySelector<HTMLElement>('.twin-ai-chip')
        if (width === undefined || width === 0) { width = Math.max(text.offsetWidth, chipEl?.offsetWidth ?? 0); widths.set(key + '|' + (chipEl ? 1 : 0), width) }
        const kind = node.dataset.kind as Badge['kind']
        items.push({ id: object.id, x: anchor.x, y: anchor.y, width, height: BADGE_H + (chipEl ? CHIP_H : 0), spots: spotsOf(kind, width, BADGE_H + (chipEl ? CHIP_H : 0)), node, kind, group: node.dataset.group,
          collapsible: kind === 'ue' && !open.has(object.id) })
      }
      // Obstacles, all in the badge layer's own coordinates: node-name pills and node dots as measured in the DOM, icon boxes for gNB / site art.
      const obstacles: LabelRect[] = []
      const rel = (el: Element): LabelRect => { const r = el.getBoundingClientRect(); return { x: r.left - base.left, y: r.top - base.top, width: r.width, height: r.height } }
      const overlay = root.current!.parentElement
      const pills = new Set<string>()
      overlay?.querySelectorAll<HTMLElement>('[data-pin-id]').forEach(pin => {
        if (pin.hidden) return
        const pill = pin.querySelector<HTMLElement>('.pin-pill:not([hidden])')
        if (pill) { obstacles.push(rel(pill)); pills.add(pin.dataset.pinId!) }
      })
      for (const [id, pin] of renderer.pins) {
        if (pin.label && !pills.has(id)) obstacles.push(pin.label)
        const layer = renderer.map.get(id)?.layer
        // The symbol's own pixel box (pad, body, roof art, lamp) for infrastructure; the dot for a UE.
        if (pin.icon) obstacles.push(pin.icon, { x: pin.anchor.x - LAMP / 2, y: pin.anchor.y - LAMP / 2, width: LAMP, height: LAMP })
        else obstacles.push(layer === 'ue' ? { x: pin.anchor.x - 8, y: pin.anchor.y - 8, width: 16, height: 16 } : { x: pin.anchor.x - 14, y: pin.anchor.y - 26, width: 28, height: 34 })
      }
      const spots = placeBadges(items.sort((a, b) => rank[a.kind] - rank[b.kind]), obstacles)
      const folded = new Map<string, number>()
      for (const it of items) {
        const spot = spots.get(it.id) ?? null
        const text = it.node.querySelector<HTMLElement>('.twin-badge-text'), chip = it.node.querySelector<HTMLElement>('.twin-ai-chip')
        if (text) {
          text.hidden = !spot; text.dataset.open = open.has(it.id) ? 'true' : 'false'
          if (spot) { text.style.left = spot.dx + 'px'; text.style.top = spot.dy + (chip ? CHIP_H : 0) + 'px' }
          else if (it.group) folded.set(it.group, (folded.get(it.group) ?? 0) + 1)
        }
        const leader = it.node.querySelector<HTMLElement>('.twin-leader')
        if (leader) {
          // A short leader from the node to its badge when the badge had to sit a little away.
          const nx = spot ? Math.max(spot.dx, Math.min(0, spot.dx + it.width)) : 0, ny = spot ? Math.max(spot.dy, Math.min(0, spot.dy + it.height)) : 0, len = Math.hypot(nx, ny)
          leader.hidden = !spot || len < 14
          if (spot && len >= 14) { leader.style.width = len + 'px'; leader.style.transform = 'rotate(' + Math.atan2(ny, nx) + 'rad)' }
        }
        if (chip) {
          chip.hidden = !spot
          if (spot) { chip.style.left = spot.dx + 'px'; chip.style.top = spot.dy + 'px' }
        }
      }
      let changed = false
      for (const it of items) {
        const text = it.node.querySelector<HTMLElement>('.twin-badge-text'), n = folded.get(it.id), next = n ? '+' + n : undefined
        if (text && text.dataset.fold !== next) { changed = true; if (next) text.dataset.fold = next; else delete text.dataset.fold }
      }
      // The fold mark is part of the badge's width: lay out once more with the final widths.
      if (changed && depth < 2) update(depth + 1)
    }
    refresh.current = () => update()
    update()
    const parent = root.current.parentElement
    const over = (e: Event) => { const id = (e.target as HTMLElement).closest?.('[data-pin-id]')?.getAttribute('data-pin-id') ?? null; if (id !== hover.current) { hover.current = id; update() } }
    parent?.addEventListener('pointerover', over); parent?.addEventListener('pointerleave', over)
    const unsubscribe = renderer.subscribeFrame(() => update())
    return () => { unsubscribe(); parent?.removeEventListener('pointerover', over); parent?.removeEventListener('pointerleave', over); refresh.current = () => {} }
  }, [renderer, signature])
  useEffect(() => { refresh.current() }, [expandedId])
  return <div ref={root} className="twin-badges" aria-hidden="true">
    {badges.map(b => <div key={b.id} className="twin-badge" data-twin-id={b.id} data-kind={b.kind} data-group={b.group} data-ai={b.ai} hidden>
      <i className="twin-leader" hidden/>
      {b.ai && <i className="twin-ai-ring"/>}
      {b.text && <span className="twin-badge-text">{b.text}</span>}
      {b.ai && <span className="twin-ai-chip">{b.aiText ?? 'AI 調整中'}</span>}
    </div>)}
  </div>
}
