import { useEffect, useRef } from 'react'
import type { ConnectionProgress } from '../../onprem/services/progress/ueConnectionProgress'
import { colors } from '../../theme/colors'
import type { CityMapRenderer } from '../rendering/renderer'
import { accessRibbon } from '../rendering/trafficRibbon'

/** Only the transparent flow surface changes between camera frames. */
export function AccessFlow({renderer, progress, directions}: {renderer:CityMapRenderer|null; progress:ConnectionProgress|null; directions?:ReadonlyMap<string,string>}) {
  const canvas = useRef<HTMLCanvasElement>(null)
  useEffect(() => {
    const surface = canvas.current
    if (!renderer || !surface || !progress || ['failed','blocked','stopped'].includes(progress.status)) return
    const active = new Set(progress.ues.filter(ue=>ue.trafficStarted || ue.receiverVerified).map(ue=>'resident/'+ue.deviceId))
    if (!active.size) return
    const ctx = surface.getContext('2d')!
    const reduced = matchMedia('(prefers-reduced-motion: reduce)')
    let frame = 0, ribbons: {path:Path2D; sign:number}[] = []
    function paint(time: number) {
      ctx.clearRect(0,0,surface!.width,surface!.height)
      ctx.setLineDash([5,17])
      ctx.lineWidth = 2.6
      ctx.lineCap = 'round'
      ctx.strokeStyle = colors.primary[600]
      const offset = -(time%500)*22/500
      for (const {path,sign} of ribbons) {
        ctx.lineDashOffset = offset*sign
        ctx.stroke(path)
      }
      frame = requestAnimationFrame(paint)
    }
    const sync = () => {
      cancelAnimationFrame(frame)
      if (surface.width !== renderer.canvas.width) surface.width = renderer.canvas.width
      if (surface.height !== renderer.canvas.height) surface.height = renderer.canvas.height
      const ratio = renderer.stats.pixelRatio
      ctx.setTransform(ratio,0,0,ratio,0,0)
      ctx.clearRect(0,0,surface.width,surface.height)
      ribbons = []
      if (document.hidden || reduced.matches) return
      for (const link of renderer.map.links) {
        if (!active.has(link.from)) continue
        const from = renderer.map.get(link.from), to = renderer.map.get(link.to)
        if (!from || !to) continue
        const path = new Path2D(accessRibbon(from.position,to.position,renderer.projection))
        const dir = directions?.get(link.from)
        if (dir==='dl' || dir==='downlink' || dir==='bidirectional') ribbons.push({path,sign:-1})
        if (dir!=='dl' && dir!=='downlink') ribbons.push({path,sign:1})
      }
      if (ribbons.length) frame = requestAnimationFrame(paint)
    }
    sync()
    const unsubscribe = renderer.subscribeFrame(sync)
    reduced.addEventListener('change',sync)
    document.addEventListener('visibilitychange',sync)
    return () => {
      unsubscribe(); cancelAnimationFrame(frame)
      reduced.removeEventListener('change',sync)
      document.removeEventListener('visibilitychange',sync)
      ctx.clearRect(0,0,surface.width,surface.height)
    }
  },[renderer,progress,directions])
  return <canvas className="access-flow" ref={canvas} aria-hidden="true"/>
}
