import {useLayoutEffect,useRef,useState,useSyncExternalStore} from 'react'
import type {CityMapRenderer} from '../../rendering/renderer'
import type {Point} from '../../domain/model'
import type {ServiceDemand} from '../../../services/intent/cityDemandWorkspace'
import type {CityDemandWorkspaceModel,WorkspaceState} from '../../domain/cityDemandWorkspaceModel'
import {usePresence} from '../CityMotion'
import {terms} from '../../../i18n/terms'
import {demandLimitReached} from '../../../domain/scenarioLimits'
import {statusMeta} from '../../../theme/status'
import {DemandEditor} from './DemandEditor'
import {personPath} from '../../rendering/painters/actor-painters'

const Person=()=><svg className="pin-person" viewBox="0 0 24 32" aria-hidden="true"><path d={personPath}/></svg>

type Cell={cellId:string;position:Point;serviceIds?:string[];coverageRadiusM?:number}
export function expectedGnb(catalog:{accessMode?:string;fixedGnbId?:string},gnbs:Cell[],position?:Point,serviceIds:string[]=[]) {
  const fixed=catalog.accessMode==='fixed-logical-association'
  if(!fixed && catalog.accessMode!=='nearest-deployed-gnb')return undefined
  const usable=gnbs.filter(g=>(!fixed||g.cellId===catalog.fixedGnbId) && serviceIds.every(id=>g.serviceIds?.includes(id)))
  if(!position)return fixed?usable[0]:undefined
  const d=(g:Cell)=>Math.hypot(position.x-g.position.x,position.y-g.position.y)
  return usable.filter(g=>d(g)<=(g.coverageRadiusM??6000))
    .reduce<Cell|undefined>((a,b)=>!a||d(b)<d(a)||(d(b)===d(a)&&b.cellId<a.cellId)?b:a,undefined)
}
export interface EditorTarget {row:ServiceDemand; position?:Point; editing:boolean}
export function DemandMapLayer({renderer,state,model,rows,gnbs,showPaths,labels,target,preview,onEdit,onClose}:{
  renderer:CityMapRenderer;state:WorkspaceState;model:CityDemandWorkspaceModel
  rows:{row:ServiceDemand;position?:Point}[];gnbs:Cell[]
  showPaths:boolean;labels:boolean;target:EditorTarget|null;preview:Point|null
  onEdit:(id:string)=>void;onClose:()=>void
}) {
  const {projection,canvas}=renderer
  const camera=()=>[projection.scale,projection.origin.x,projection.origin.y,canvas.clientWidth,canvas.clientHeight].join('/')
  useSyncExternalStore(fn=>renderer.subscribeFrame(fn),camera,camera)
  useLayoutEffect(()=>{
    renderer.setDraftPins(rows.flatMap(({row,position})=>position ? [{position,label:row.ueId}] : []))
    return ()=>renderer.setDraftPins([])
  },[renderer,rows])
  const card=usePresence(target)
  const frame=useRef<HTMLDivElement|null>(null)
  const [size,setSize]=useState({width:0,height:0})
  const cardId=card.content?.row.demandId
  useLayoutEffect(()=>{
    const node=frame.current
    if(!node)return
    const measure=()=>setSize({width:node.offsetWidth,height:node.offsetHeight})
    measure()
    const observer=new ResizeObserver(measure)
    observer.observe(node)
    return ()=>observer.disconnect()
  },[cardId])
  const screen=(p:Point)=>{const {x,y}=projection.project(p);return {left:x,top:y}}
  const width=canvas.clientWidth,height=canvas.clientHeight
  const anchor=card.content?.position ? projection.project(card.content.position) : {x:width/2,y:height/2}
  // Leave room for the pin label on its right as well as for the figure.
  const spaceLeft=anchor.x-24, spaceRight=width-anchor.x-72
  const placeLeft=spaceLeft>=320 || spaceLeft>=spaceRight
  const cardWidth=Math.max(0,Math.min(320,placeLeft?spaceLeft:spaceRight,width-16))
  const left=placeLeft ? anchor.x-16-cardWidth : anchor.x+64
  const cardStyle={width:cardWidth,left:Math.max(8,Math.min(left,width-cardWidth-8)),top:Math.max(8,Math.min(anchor.y-size.height/2,height-size.height-8))}
  const ghost=target && !target.editing ? target.position : preview
  const catalog=state.catalog
  if(!catalog)return null
  const services=(row:ServiceDemand)=>[row.serviceId,...state.demands.filter(d=>d.ueId===row.ueId&&d.demandId!==row.demandId).map(d=>d.serviceId)]
  return <div className="demand-map-layer">
    {showPaths && <svg className="demand-links" aria-label={terms.expected}>{rows.map(({row,position})=>{
      const nearest=expectedGnb(catalog,gnbs,position,services(row))
      if(!position || !nearest)return null
      const a=projection.project(position),b=projection.project(nearest.position)
      return <line key={row.demandId} data-demand-link={row.demandId} data-gnb={nearest.cellId} x1={a.x} y1={a.y} x2={b.x} y2={b.y}><title>{terms.expected} · {nearest.cellId}</title></line>
    })}</svg>}
    {rows.map(({row,position})=>{
      if(!position)return null
      const local=row.position && catalog.positionedDemands!==true
      const title=[row.ueId,terms.expected,local && terms.localPosition].filter(Boolean).join(' · ')
      return <button key={row.demandId} type="button" className="city-pin demand-pin" data-status="idle" data-demand-pin={row.demandId}
        data-x={position.x} data-y={position.y} title={title} aria-label={title} onClick={()=>onEdit(row.demandId)}
        style={{...screen(position),color:statusMeta.idle.color}}>
        <Person/>{labels &&<span className="pin-pill">{row.ueId}</span>}
        {local && <span className="local-position" title={terms.localPosition} aria-label={terms.localPosition}>ⓘ</span>}
      </button>
    })}
    {ghost && <span className="city-pin demand-ghost" data-testid={target?'temporary-pin':'preview-pin'} data-status="idle"
      style={{...screen(ghost),color:statusMeta.idle.color}}><Person/><span className="pin-pill">{terms.ue}</span></span>}
    {card.content && <div className="demand-card-anchor" ref={node=>{frame.current=node;node?.toggleAttribute('inert',card.closing)}} data-closing={card.closing} style={cardStyle}
      aria-hidden={card.closing}>
      <DemandEditor key={card.content.row.demandId} initial={card.content.row} position={card.content.position} editing={card.content.editing}
        editable={model.editable() && (card.content.editing || !demandLimitReached(state.demands.length,model.demandLimit()))}
        catalog={catalog} servingGnb={expectedGnb(catalog,gnbs,card.content.position,services(card.content.row))?.cellId} demands={state.demands} onClose={onClose}
        onRemove={()=>{if(!target?.editing)return;model.replaceDemands(state.demands.filter(row=>row.demandId!==target.row.demandId));onClose()}}
        onSave={row=>{
          if(!target)return
          model.replaceDemands(target.editing?state.demands.map(d=>d.demandId===row.demandId?row:d):[...state.demands,row])
          if(!model.getSnapshot().error)onClose()
        }}/>
    </div>}
  </div>
}
