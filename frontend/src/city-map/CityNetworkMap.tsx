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

export function CityNetworkMap({progress=null,round=null,introStart,directions,planning,selection,onSelectDemand,state,model}:{
  planning:boolean;selection:DemandSelection;onSelectDemand:(s:DemandSelection)=>void;state:WorkspaceState;model:CityDemandWorkspaceModel
  progress?:ConnectionProgress|null;round?:string|null;introStart?:number;directions?:ReadonlyMap<string,string>}) {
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
  return <section ref={mapRegion} tabIndex={-1} className="city-lab city-network-map" aria-labelledby="city-network-map-title" data-testid="city-network-map">
    <header className="city-board-header">
      <h2 id="city-network-map-title">{terms.mapTitle}</h2>
      {placing && <span role="status" className="text-xs">點選地圖空白處放置 {moving?.ueId??terms.ue}</span>}
    </header>
    <div className="city-map-surface" data-inspector-open={inspectorOpen} data-placing={placing}
      onPointerLeave={()=>setPreview(null)} onPointerMove={e=>{
        if(!placing || !renderer || e.target!==renderer.canvas || e.buttons){if(preview)setPreview(null);return}
        const rect=renderer.canvas.getBoundingClientRect(),pixel={x:e.clientX-rect.left,y:e.clientY-rect.top}
        const world=renderer.projection.unproject(pixel)
        setPreview(pointWithinBounds(world,catalog.coordinates.bounds) && !renderer.pick(pixel) && !renderer.sceneryAt(world)?world:null)
      }}>
      <CityMapCanvas map={map} introStart={introStart} showLabels={showLabels} className="city-canvas" onReady={setRenderer}
        onMapClick={(point,object)=>{
          if(!placing || object || !renderer || !state.catalog)return false
          if(!pointWithinBounds(point,catalog.coordinates.bounds)){
            const control=mapRegion.current?.querySelector('.place-toggle')
            if(!matchMedia('(prefers-reduced-motion: reduce)').matches)control?.animate([{translate:'-3px'},{translate:'3px'},{translate:'0px'}],180)
            return true
          }
          if(renderer.sceneryAt(point))return true
          if(moving){
            model.replaceDemands(state.demands.map(d=>d.demandId===moving.demandId?{...d,position:point}:d))
            if(!model.getSnapshot().error)closeEditor()
          }else onSelectDemand({kind:'new',row:newDemand(state.catalog,choices[0].ueId,point)})
          return true
        }}
        onSelect={node=>{if(node && target)onSelectDemand(null);monitor.setSelectedId(node instanceof Gnb||node instanceof DataCenter||node?.layer==='ue'?node.id:null);monitor.setPathId(null)}}/>
      <CityObservationOverlay onChoose={()=>{if(target)onSelectDemand(null)}} map={map} renderer={renderer} labels={showLabels} progress={progress} round={round} directions={directions}/>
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
