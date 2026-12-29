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
import { drawPerson } from './rendering/painters/actor-painters'
import { pointWithinBounds } from '../onprem/services/city/cityCatalog'
import type { ConnectionProgress } from '../onprem/services/progress/ueConnectionProgress'
import { terms } from '../i18n/terms'
import { statusMeta,residentStatus } from '../theme/status'
import type {Point} from './domain/model'
import type {WorkspaceState,CityDemandWorkspaceModel} from './domain/cityDemandWorkspaceModel'
import {availableUes,newDemand,type DemandSelection} from './components/demand/DemandEditor'
import {DemandMapLayer} from './components/demand/DemandMapLayer'
import {residentForDemand} from '../onprem/services/city/cityPopulation'
import {observationMatchesCity,observationFresh} from './services/observability'
import './styles/city-map.css'
import './styles/city-network-map.css'
import './styles/city-demand.css'

export function CityNetworkMap({progress=null,round=null,introStart,planning,selection,onSelectDemand,state,model}:{
  planning:boolean;selection:DemandSelection;onSelectDemand:(s:DemandSelection)=>void;state:WorkspaceState;model:CityDemandWorkspaceModel
  progress?:ConnectionProgress|null;round?:string|null;introStart?:number}) {
  const city = useCityDemand()!, monitor = useCityMonitor()!
  const map=city.map, catalog=city.caps?.cityAccessCatalog
  const [renderer,setRenderer]=useState<CityMapRenderer|null>(null)
  const [showLabels,setShowLabels]=useState(true)
  const mapRegion=useRef<HTMLElement>(null)
  const population=city.population
  const demands=planning ? state.demands : state.nativeDraft?.serviceDemands ?? state.demands
  const rows=useMemo(()=>demands.map(row=>({row,position:row.position})),[demands])
  const atLimit=demandLimitReached(state.demands.length,model.demandLimit())
  const choices=state.catalog ? availableUes(state.catalog,state.demands) : []
  const disabledReason=atLimit?terms.limitReached:!choices.length?terms.noUnusedUe:!model.editable()?terms.locked:undefined
  const moving=selection?.kind==='move' && model.editable() ? demands.find(d=>d.demandId===selection.id) : undefined
  const placing=planning && (Boolean(moving) || (selection?.kind==='place' && !disabledReason))
  const placementLabel=placing?'取消定位':disabledReason??terms.placeUe
  const [preview,setPreview]=useState<Point|null>(null)
  const edited=selection?.kind==='edit' ? rows.find(r=>r.row.demandId===selection.id) : undefined
  const target=edited ? {...edited,editing:true} : selection?.kind==='new' ? {row:selection.row,position:selection.row.position,editing:false} : null
  useEffect(()=>{
    setPreview(null)
    if(!selection)return
    monitor.setSelectedId(null)
    monitor.setPathId(null)
    renderer?.select(null)
    if(selection.kind==='place'||selection.kind==='move')mapRegion.current?.focus({preventScroll:true})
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
    ? monitor.snapshot?.infra.filter(site=>observationFresh(site,monitor.now) && (site.readyReplicas??0)>0 && !['error','inactive','reserved'].includes(site.health)).map(s=>s.id) : [])
  const closeEditor=()=>{onSelectDemand(null);mapRegion.current?.focus({preventScroll:true})}
  useEffect(()=>{
    if(!map||!catalog)return
    map.batch(()=>{
      const old=new Set(map.ordered('ue').map(node=>node.id))
      const links=new Map(map.links.filter(link=>map.get(link.from)?.layer==='ue').map(link=>[link.from,link]))
      const connections=new Map(progress?.ues.map(row=>[row.deviceId,row]))
      if(!planning) for(const {row:demand,position} of rows){
        if(!position||!pointWithinBounds(position,catalog.coordinates.bounds))continue
        const ue=residentForDemand(population,demand.ueId)
        const id='resident/'+demand.ueId
        const color=statusMeta[city.populationError||!ue?'unknown':residentStatus[ue.status]].color
        old.delete(id)
        let node=map.get(id)
        if(!node || node.color!==color){
          if(node){map.remove(id);links.delete(id)}
          node=map.add(new CityObject('resident','ue',{id,label:demand.ueId,...position,color}))
        }else node.setPosition(position.x,position.y)
        const row=round && progress?.roundId===round ? connections.get(demand.ueId)??(ue && connections.get(ue.deviceId)) : undefined
        const dest=city.populationError ? null : row?.actualGnbId??row?.expectedGnbId, expected=!row?.actualGnbId
        const link=links.get(id)
        if(link && (link.to!==dest||link.expected!==expected))map.removeLink(link.id)
        if(dest && map.get(dest) instanceof Gnb && (!link||link.to!==dest||link.expected!==expected))
          map.addLink(new NetworkLink(id,id,dest,'transport',expected))
      }
      for(const id of old)map.remove(id)
    })
  },[map,catalog,population,progress,city.populationError,planning,rows,round])
  // Drawn as an overlay: constant pixel size, never hidden behind landmarks, clickable over the whole figure.
  useEffect(()=>renderer?.registerPainter('resident',(node,{ctx,projection})=>{
    drawPerson(ctx,projection.project(node.position),monitor.showHealth ? node.color : colors.slate[700])
  },{hitTest:(node,point,{projection})=>{
    const feet=projection.project(node.position)
    return Math.abs(point.x-feet.x)<=12 && point.y>=feet.y-31 && point.y<=feet.y+3
  }}),[renderer,monitor.showHealth])
  const selected=monitor.selectedId ? map?.get(monitor.selectedId) ?? null : null
  const detail=usePresence(selected)
  if(!map||!catalog)return <section className="city-lab city-network-map"><header className="city-board-header"><h2>{terms.mapTitle}</h2></header></section>
  const inspectorOpen=Boolean(selected)
  const close=()=>{monitor.setSelectedId(null);renderer?.select(null);mapRegion.current?.focus({preventScroll:true})}
  function place(point:Point) {
    if(!state.catalog)return
    if(moving){
      model.replaceDemands(state.demands.map(d=>d.demandId===moving.demandId?{...d,position:point}:d))
      if(!model.getSnapshot().error)closeEditor()
    }else if(choices.length)onSelectDemand({kind:'new',row:newDemand(state.catalog,choices[0].ueId,point)})
  }
  return <section ref={mapRegion} tabIndex={placing?0:-1} className="city-lab city-network-map" aria-labelledby="city-network-map-title" data-testid="city-network-map"
    aria-describedby={placing?'city-placement-hint':undefined}
    onKeyDown={event=>{
      if(!placing||!renderer||event.target!==event.currentTarget||event.altKey||event.metaKey||event.ctrlKey)return
      const {projection,canvas}=renderer
      const origin=preview?projection.project(preview):{x:canvas.clientWidth/2,y:canvas.clientHeight/2}
      if(event.key==='Enter'&&preview){
        event.preventDefault()
        if(pointWithinBounds(preview,catalog.coordinates.bounds)&&!renderer.pick(origin, 0))place(preview)
        return
      }
      const step=event.shiftKey?4:20
      const offsets:Record<string,Point>={ArrowLeft:{x:-step,y:0},ArrowRight:{x:step,y:0},ArrowUp:{x:0,y:-step},ArrowDown:{x:0,y:step}}
      const offset=offsets[event.key]
      if(!offset)return
      event.preventDefault()
      // Skip occupied footprints so Enter works wherever the preview stops.
      const pixel={...origin}
      do {
        pixel.x+=offset.x
        pixel.y+=offset.y
        if(pixel.x<0||pixel.y<0||pixel.x>=canvas.clientWidth||pixel.y>=canvas.clientHeight)return
      } while(renderer.pick(pixel, 0))
      const point=projection.unproject(pixel)
      if(pointWithinBounds(point,catalog.coordinates.bounds))setPreview(point)
    }}>
    <header className="city-board-header">
      <h2 id="city-network-map-title">{terms.mapTitle}</h2>
      {placing && <span id="city-placement-hint" role="status" className="text-xs">
        <span className="place-pointer">點選地圖空白處放置 {moving?.ueId??terms.ue}</span>
        <span className="place-keys">方向鍵移動 · Enter 放置 · Esc 取消</span>
      </span>}
    </header>
    <div className="city-map-surface" data-inspector-open={inspectorOpen} data-placing={placing}
      onPointerLeave={()=>setPreview(null)} onPointerMove={e=>{
        if(!placing || !renderer || e.target!==renderer.canvas || e.buttons){if(preview)setPreview(null);return}
        const rect=renderer.canvas.getBoundingClientRect(),pixel={x:e.clientX-rect.left,y:e.clientY-rect.top}
        const world=renderer.projection.unproject(pixel)
        setPreview(pointWithinBounds(world,catalog.coordinates.bounds) && !renderer.pick(pixel, 0)?world:null)
      }}>
      <CityMapCanvas map={map} introStart={introStart} showLabels={showLabels} className="city-canvas" onReady={setRenderer}
        onMapClick={(point,object)=>{
          if(!placing || !renderer || !state.catalog)return false
          // 放置 UE 時只排除設施本體，保留一般點選設施的容許範圍。
          if(object && renderer.pick(renderer.projection.project(point), 0))return false
          if(!pointWithinBounds(point,catalog.coordinates.bounds)){
            const control=mapRegion.current?.querySelector('.place-toggle')
            if(!matchMedia('(prefers-reduced-motion: reduce)').matches)control?.animate([{translate:'-3px'},{translate:'3px'},{translate:'0px'}],180)
            return true
          }
          place(point)
          return true
        }}
        onSelect={node=>{if(node && target)onSelectDemand(null);monitor.setSelectedId(node instanceof Gnb||node instanceof DataCenter||node?.layer==='ue'?node.id:null);monitor.setPathId(null)}}/>
      <CityObservationOverlay onChoose={()=>{if(target)onSelectDemand(null)}} map={map} renderer={renderer} labels={showLabels} round={round}/>
      {planning && renderer && <DemandMapLayer renderer={renderer} state={state} model={model} rows={rows}
        gnbs={catalog.gnbs.filter(g=>deployed.has(g.cellId))} showPaths={monitor.showPaths} labels={showLabels}
        preview={placing?preview:null} target={target} onEdit={id=>onSelectDemand({kind:'edit',id})} onClose={closeEditor}/>}
      <MapLayers renderer={renderer} links={{ visible: monitor.showPaths, setVisible: monitor.setShowPaths }}
        status={{ visible: monitor.showHealth, setVisible: monitor.setShowHealth }}
        labels={{ visible: showLabels, setVisible: setShowLabels }}
        unbound={Boolean(monitor.snapshot && (monitor.snapshot.configDigest !== catalog.configDigest || monitor.snapshot.cityId !== catalog.cityId))}>
        {planning && <span data-tip={placementLabel}><button type="button" className="place-toggle" title={placementLabel}
          disabled={!placing && Boolean(disabledReason)} aria-pressed={placing} onClick={()=>onSelectDemand(placing?null:{kind:'place'})}>{placing?'取消定位':terms.placeUe}</button></span>}
      </MapLayers>
      <MapLegend total={rows.length} unlocated={rows.filter(r=>!r.position).length}/>
      <aside className="city-map-inspector" aria-hidden={!inspectorOpen} data-closing={detail.closing}>
        {detail.content && <NodeDetailPanel key={detail.content.id} node={detail.content} progress={progress} onClose={close}/>}
      </aside>
    </div>
  </section>
}
