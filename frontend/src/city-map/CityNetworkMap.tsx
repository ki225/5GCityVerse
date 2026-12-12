import {actualGnbByUe} from './domain/actualGnb'
import {useEffect, useMemo, useRef, useState} from 'react'
import { usePresence } from './components/CityMotion'
import { MapLayers, MapLegend } from './components/MapLayers'
import {demandLimitReached} from '../domain/scenarioLimits'
import { colors } from '../theme/colors'
import { CityMapCanvas } from './components/CityMapCanvas'
import { CityObservationOverlay } from './components/CityObservationOverlay'
import { NodeDetailPanel } from './components/NodeDetailPanel'
import { CityObject, NetworkLink, Gnb, DataCenter } from './domain/model'
import { useCityDemand } from './context/CityDemandContext'
import { useCityMonitor } from './context/CityMonitorContext'
import type { CityMapRenderer } from './rendering/renderer'
import { nearSpots } from './rendering/labelAvoid'
import { pointWithinBounds } from '../onprem/services/city/cityCatalog'
import type { ConnectionProgress } from '../onprem/services/progress/ueConnectionProgress'
import { terms } from '../i18n/terms'
import { statusMeta,residentStatus } from '../theme/status'
import type {Point} from './domain/model'
import type {WorkspaceState,CityDemandWorkspaceModel} from './domain/cityDemandWorkspaceModel'
import {availableUes,newDemand,type DemandSelection} from './components/demand/DemandEditor'
import {DemandMapLayer} from './components/demand/DemandMapLayer'
import {placementBlock,isPlacing} from './domain/placement'
import {residentForDemand} from '../onprem/services/city/cityPopulation'
import {observationMatchesCity,observationFresh} from './services/observability'
import {attributeRates,formatRate,gnbCounts,routeAfterGnb,type AiActivity} from '../onprem/services/evidence/twinData'
import type {TwinView} from './components/CityObservationOverlay'
import './styles/city-map.css'
import './styles/city-network-map.css'
import './styles/city-demand.css'

export interface TwinInput {rates:ReadonlyMap<string,number>;demandIds:ReadonlyMap<string,string[]>;ai:AiActivity;banner:string|null;verdicts?:ReadonlyMap<string,'met'|'not_met'|'undecided'>}
export function CityNetworkMap({progress=null,round=null,introStart,directions,planning,selection,onSelectDemand,state,model,twin}:{
  twin?:TwinInput;
  planning:boolean;selection:DemandSelection;onSelectDemand:(s:DemandSelection)=>void;state:WorkspaceState;model:CityDemandWorkspaceModel
  progress?:ConnectionProgress|null;round?:string|null;introStart?:number;directions?:ReadonlyMap<string,string>}) {
  const city = useCityDemand()!, monitor = useCityMonitor()!
  const map=city.map, catalog=city.caps?.cityAccessCatalog
  const [renderer,setRenderer]=useState<CityMapRenderer|null>(null)
  const [showLabels,setShowLabels]=useState(true)
  const mapRegion=useRef<HTMLElement>(null)
  const population=city.population
  const claimed=useMemo(()=>new Set(planning ? state.demands.map(row=>residentForDemand(population,row.ueId)?.deviceId) : []),[planning,state.demands,population])
  const atLimit=demandLimitReached(state.demands.length,model.demandLimit())
  const choices=state.catalog ? availableUes(state.catalog,state.demands) : []
  const disabledReason=placementBlock({editLock:state.editLock,atLimit,noUnusedUe:!choices.length,editable:model.editable(),text:terms})
  const placing=isPlacing(planning,selection,disabledReason)
  const [preview,setPreview]=useState<Point|null>(null)
  const [placeNote,setPlaceNote]=useState('')
  const noteTimer=useRef<ReturnType<typeof setTimeout>>()
  const flashPlaceNote=(text:string)=>{setPlaceNote(text);clearTimeout(noteTimer.current);noteTimer.current=setTimeout(()=>setPlaceNote(''),3000)}
  useEffect(()=>()=>clearTimeout(noteTimer.current),[])
  const actualGnb=useMemo(()=>round?actualGnbByUe(population,progress?.ues):undefined,[round,population,progress])
  const rows=state.demands.map(row=>({row,position:row.position??residentForDemand(population,row.ueId)?.position??undefined}))
  const shownDevices=useMemo(()=>{
    if(planning)return new Set<string>()
    // A progress row is keyed by the demand's UE id (citizen id); the map node by the resident's device id.
    const ids=new Set<string>()
    for(const row of progress?.ues??[]){const resident=residentForDemand(population,row.deviceId);if(resident)ids.add(resident.deviceId)}
    for(const row of state.demands){const resident=residentForDemand(population,row.ueId);if(resident)ids.add(resident.deviceId)}
    return ids
  },[planning,progress,state.demands,population])
  const edited=selection?.kind==='edit' ? rows.find(r=>r.row.demandId===selection.id) : undefined
  const target=edited ? {...edited,editing:true} : selection?.kind==='new' ? {row:selection.row,position:selection.row.position,editing:false} : null
  useEffect(()=>{
    setPreview(null)
    if(!selection)return
    monitor.setSelectedId(null)
    renderer?.select(null)
    if(selection.kind==='place')mapRegion.current?.focus({preventScroll:true})
    mapRegion.current?.scrollIntoView({block:'nearest'})
    if(selection.kind==='edit' && selection.focus && edited?.position)renderer?.focusPoint(edited.position)
    const escape=(e:KeyboardEvent)=>{if(e.key==='Escape'){onSelectDemand(null);mapRegion.current?.focus({preventScroll:true})}}
    window.addEventListener('keydown',escape)
    return ()=>window.removeEventListener('keydown',escape)
  },[selection,renderer,onSelectDemand])
  useEffect(()=>{
    if(disabledReason && (selection?.kind==='place'||selection?.kind==='new'))onSelectDemand(null)
  },[disabledReason,selection,onSelectDemand])
  const deployed=new Set(!monitor.error && observationMatchesCity(monitor.snapshot,catalog,monitor.now)
    ? monitor.snapshot?.infra.filter(site=>observationFresh(site,monitor.now) && (site.readyReplicas??0)>0 && !['inactive','reserved'].includes(site.health)).map(s=>s.id) : [])
  const twinView=useMemo<TwinView|undefined>(()=>{
    if(planning||!twin||!round||!progress||['failed','blocked','stopped'].includes(progress.status))return undefined
    const flows=[],badges:TwinView['badges']=[],ues:Array<{gnb?:string;after:string[];mbps?:number}>=[]
    const aiText='AI 調整中'
    for(const row of progress.ues){
      const resident=residentForDemand(population,row.deviceId)
      if(!resident)continue
      const id='resident/'+resident.deviceId,citizen=resident.citizenId,gnb=row.actualGnbId??undefined
      if(!map?.get(id))continue
      const mbps=twin.rates.get(citizen),ai=twin.ai.ueIds.has(citizen)
      const after=gnb?routeAfterGnb(monitor.snapshot?.paths,gnb,twin.demandIds.get(citizen)):[]
      ues.push({gnb,after,mbps})
      if(gnb&&(row.trafficStarted||row.receiverVerified))
        flows.push({id,ue:id,gnb,after,mbps:mbps??0,dir:directions?.get(id),verdict:twin.verdicts?.get(citizen)})
      if(mbps!==undefined||ai)badges.push({id,kind:'ue' as const,text:mbps!==undefined?formatRate(mbps)+' Mbps':'',ai,aiText,group:gnb})
    }
    // gNB: UE count and the summed live rate of the UEs on it now; UPF / application: the rate passing through (same 30 s window as the UEs).
    const counts=gnbCounts(progress.ues),sums=attributeRates(ues)
    const rate=(m:Map<string,number>,id:string)=>m.has(id)?formatRate(m.get(id)!)+' Mbps':''
    for(const [gnb,count] of counts)badges.push({id:gnb,kind:'gnb',text:[count+' UE',rate(sums.gnb,gnb)].filter(Boolean).join(' · '),ai:twin.ai.gnbIds.has(gnb),aiText})
    for(const id of new Set([...sums.site.keys(),...twin.ai.gnbIds]))
      if(!counts.has(id)&&map?.get(id))badges.push({id,kind:'site',text:rate(sums.site,id),ai:twin.ai.gnbIds.has(id),aiText})
    return {flows,badges,banner:twin.banner}
  },[planning,twin,round,progress,population,map,monitor.snapshot?.paths,directions])
  const closeEditor=()=>{onSelectDemand(null);mapRegion.current?.focus({preventScroll:true})}
  useEffect(()=>{
    if(!map||!catalog)return
    map.batch(()=>{
      const old=new Set(map.ordered('ue').map(node=>node.id))
      const links=new Map(map.links.filter(link=>map.get(link.from)?.layer==='ue').map(link=>[link.from,link]))
      const connections=new Map(progress?.ues.map(row=>[residentForDemand(population,row.deviceId)?.deviceId??row.deviceId,row]))
      for(const ue of population?.residents??[]){
        // Only the draft's or the round's UEs are drawn: while editing the draft layer draws them, afterwards the round's UEs.
        if(claimed.has(ue.deviceId)||!shownDevices.has(ue.deviceId)||!ue.position||!pointWithinBounds(ue.position,catalog.coordinates.bounds))continue
        const id='resident/'+ue.deviceId
        const color=statusMeta[city.populationError?'unknown':residentStatus[ue.status]].color
        old.delete(id)
        let node=map.get(id)
        if(!node || node.color!==color){
          if(node){map.remove(id);links.delete(id)}
          node=map.add(new CityObject('resident','ue',{id,label:ue.citizenId,...ue.position,color}))
        }else node.setPosition(ue.position.x,ue.position.y)
        const row=connections.get(ue.deviceId)
        const dest=city.populationError ? null : row?.actualGnbId??row?.expectedGnbId, expected=!row?.actualGnbId
        const link=links.get(id)
        if(link && (link.to!==dest||link.expected!==expected))map.removeLink(link.id)
        if(dest && map.get(dest) instanceof Gnb && (!link||link.to!==dest||link.expected!==expected))
          map.addLink(new NetworkLink(id,id,dest,'transport',expected))
      }
      for(const id of old)map.remove(id)
    })
  },[map,catalog,population,progress,city.populationError,claimed,shownDevices])
  useEffect(()=>renderer?.registerPainter('resident',(node,{ctx,projection})=>{
    const p=projection.project(node.position)
    ctx.beginPath(); ctx.arc(p.x,p.y,5,0,Math.PI*2); ctx.fillStyle=monitor.showHealth ? node.color : colors.slate[500]; ctx.fill()
    ctx.lineWidth=1.5; ctx.strokeStyle=colors.white; ctx.stroke()
  }),[renderer,monitor.showHealth])
  const selected=monitor.selectedId ? map?.get(monitor.selectedId) ?? null : null
  const detail=usePresence(selected)
  if(!map||!catalog)return <section className="city-lab city-network-map"><header className="city-board-header"><h2>{terms.mapTitle}</h2></header></section>
  const inspectorOpen=Boolean(selected)
  const close=()=>{monitor.setSelectedId(null);renderer?.select(null);mapRegion.current?.focus({preventScroll:true})}
  const place=(point:Point)=>{
    if(!placing || !renderer || !state.catalog)return false
    const outside=!pointWithinBounds(point,catalog.coordinates.bounds)
    if(outside||renderer.onInfra(point)){
      flashPlaceNote(outside?terms.placeOutside:terms.placeOnInfra)
      const control=mapRegion.current?.querySelector('.place-toggle')
      if(!matchMedia('(prefers-reduced-motion: reduce)').matches)control?.animate([{translate:'-3px'},{translate:'3px'},{translate:'0px'}],180)
      return true
    }
    setPlaceNote('')
    onSelectDemand({kind:'new',row:newDemand(state.catalog,choices[0].ueId,point)})
    return true
  }
  return <section ref={mapRegion} tabIndex={-1} className="city-lab city-network-map" aria-labelledby="city-network-map-title" data-testid="city-network-map"
    onKeyDown={e=>{
      if(!placing||!renderer||e.target!==e.currentTarget||e.altKey||e.ctrlKey||e.metaKey)return
      if(e.key==='Enter'&&preview){e.preventDefault();place(preview);return}
      const dx=Number(e.key==='ArrowRight')-Number(e.key==='ArrowLeft')
      const dy=Number(e.key==='ArrowDown')-Number(e.key==='ArrowUp')
      if(!dx&&!dy)return
      e.preventDefault()
      const {canvas,projection}=renderer
      const rect=canvas.getBoundingClientRect()
      const p=preview?projection.project(preview):{x:canvas.clientWidth/2,y:canvas.clientHeight/2}
      const step=e.shiftKey?1:12
      // Snap the first position to nearby free space. Subsequent moves follow the arrow.
      const reach=Math.max(canvas.clientWidth,canvas.clientHeight)
      for(let gap=0;gap<=reach;gap+=12){
        const options=preview||!gap?[{dx:gap*dx,dy:gap*dy}]:nearSpots(0,0,gap,gap)
        for(const offset of options){
          const x=p.x+step*dx+offset.dx,y=p.y+step*dy+offset.dy
          if(x<0||x>canvas.clientWidth||y<0||y>canvas.clientHeight)continue
          const point=projection.unproject({x,y})
          if(pointWithinBounds(point,catalog.coordinates.bounds)&&!renderer.onInfra(point)&&!renderer.pick({x,y})
            &&document.elementFromPoint(rect.left+x,rect.top+y)===canvas){
            setPreview(point)
            return
          }
        }
      }
    }}>
    <header className="city-board-header">
      <h2 id="city-network-map-title" className="shrink-0">{terms.mapTitle}</h2>
      {placing&&<span role="status" className="text-xs">點選空地，或用方向鍵定位後按 Enter。Esc 取消</span>}
    </header>
    <div className="city-map-surface" data-inspector-open={inspectorOpen} data-placing={placing}
      onPointerLeave={()=>setPreview(null)} onPointerMove={e=>{
        if(!placing || !renderer || e.target!==renderer.canvas || e.buttons){if(preview)setPreview(null);return}
        const rect=renderer.canvas.getBoundingClientRect(),pixel={x:e.clientX-rect.left,y:e.clientY-rect.top}
        const world=renderer.projection.unproject(pixel)
        setPreview(pointWithinBounds(world,catalog.coordinates.bounds) && !renderer.pick(pixel) && !renderer.onInfra(world)?world:null)
      }}>
      <CityMapCanvas map={map} introStart={introStart} showLabels={showLabels} className="city-canvas" onReady={setRenderer}
        onMapClick={(point,object)=>!object&&place(point)}
        onSelect={node=>{if(node && target)onSelectDemand(null);monitor.setSelectedId(node instanceof Gnb||node instanceof DataCenter||node?.layer==='ue'?node.id:null);monitor.setPathId(null)}}/>
      <CityObservationOverlay onChoose={()=>{if(target)onSelectDemand(null)}} map={map} renderer={renderer} labels={showLabels} round={round} twin={twinView}/>
      {planning && renderer && <DemandMapLayer actualGnb={actualGnb} renderer={renderer} state={state} model={model} rows={rows}
        gnbs={catalog.gnbs.filter(g=>deployed.has(g.cellId))} showPaths={monitor.showPaths} labels={showLabels}
        preview={placing?preview:null} target={target} onEdit={id=>onSelectDemand({kind:'edit',id})} onClose={closeEditor}/>}
      <MapLayers renderer={renderer} links={{ visible: monitor.showPaths, setVisible: monitor.setShowPaths }}
        status={{ visible: monitor.showHealth, setVisible: monitor.setShowHealth }}
        labels={{ visible: showLabels, setVisible: setShowLabels }}
        unbound={Boolean(monitor.snapshot && (monitor.snapshot.configDigest !== catalog.configDigest || monitor.snapshot.cityId !== catalog.cityId))}>
        {planning && <span data-tip={disabledReason??terms.placeUe}><button type="button" className="place-toggle" title={disabledReason??terms.placeUe}
          disabled={Boolean(disabledReason)} aria-pressed={placing} onClick={()=>onSelectDemand(placing?null:{kind:'place'})}>{placing?terms.cancel:terms.placeUe}</button></span>}
      </MapLayers>
      {placeNote && <p className="place-note" role="status" data-testid="place-note">{placeNote}</p>}
      <MapLegend total={planning?state.demands.length:shownDevices.size} unlocated={rows.filter(r=>!r.position||!pointWithinBounds(r.position,catalog.coordinates.bounds)).length}/>
      <aside className="city-map-inspector" aria-hidden={!inspectorOpen} data-closing={detail.closing}>
        {detail.content && <NodeDetailPanel key={detail.content.id} node={detail.content} progress={progress} onClose={close}/>}
      </aside>
    </div>
  </section>
}
