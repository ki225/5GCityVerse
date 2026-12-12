import {gnbChange} from '../../domain/actualGnb'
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
import {placePills} from '../../rendering/labelAvoid'

/** The gNB the backend will register this UE on; undefined when it cannot be determined. */
export function expectedGnb(catalog:{accessMode?:string;fixedGnbId?:string},gnbs:{cellId:string;position:Point}[],position?:Point,servingGnbId?:string) {
  // An operator-chosen gNB overrides the access mode, exactly as the backend does.
  if(servingGnbId)return gnbs.find(g=>g.cellId===servingGnbId)
  if(catalog.accessMode==='fixed-logical-association')return gnbs.find(g=>g.cellId===catalog.fixedGnbId)
  if(catalog.accessMode!=='nearest-deployed-gnb'||!position)return undefined
  // Same order as backend selected_gnb: (distance, id).
  const d=(g:typeof gnbs[number])=>Math.hypot(position.x-g.position.x,position.y-g.position.y)
  return gnbs.reduce<typeof gnbs[number]|undefined>((a,b)=>!a||d(b)<d(a)||(d(b)===d(a)&&b.cellId<a.cellId)?b:a,undefined)
}
export interface EditorTarget {row:ServiceDemand; position?:Point; editing:boolean}
export function DemandMapLayer({renderer,state,model,rows,gnbs,showPaths,labels,target,preview,onEdit,onClose,actualGnb}:{actualGnb?:ReadonlyMap<string,string>
  
  renderer:CityMapRenderer;state:WorkspaceState;model:CityDemandWorkspaceModel
  rows:{row:ServiceDemand;position?:Point}[];gnbs:{cellId:string;position:Point}[]
  showPaths:boolean;labels:boolean;target:EditorTarget|null;preview:Point|null
  onEdit:(id:string)=>void;onClose:()=>void
}) {
  const {projection,canvas}=renderer
  const layout=()=>renderer.labelObstacles
  const obstacles=useSyncExternalStore(fn=>renderer.subscribeFrame(fn),layout,layout)
  useLayoutEffect(()=>renderer.setDraftPins(rows.flatMap(({position})=>position?[position]:[])),[renderer,rows])
  useLayoutEffect(()=>()=>renderer.setDraftPins([]),[renderer])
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
  // Prefer the side with room for the pin, but keep the form usable on narrow maps.
  const spaceLeft=anchor.x-24, spaceRight=width-anchor.x-72
  const placeLeft=spaceLeft>=320 || spaceLeft>=spaceRight
  const cardWidth=Math.max(0,Math.min(320,Math.max(280,spaceLeft,spaceRight),width-16))
  const left=placeLeft ? anchor.x-16-cardWidth : anchor.x+64
  const cardStyle={width:cardWidth,left:Math.max(8,Math.min(left,width-cardWidth-8)),top:Math.max(8,Math.min(anchor.y-size.height/2,height-size.height-8))}
  const ghost=target && !target.editing ? target.position : preview
  const catalog=state.catalog
  if(!catalog)return null
  // Draft-UE labels avoid the gNB/edge labels drawn on the canvas and each other; with no free spot a label is hidden (tooltip stays).
  const pills=placePills(rows.flatMap(({row,position})=>{
    if(!position||!labels)return []
    const p=projection.project(position)
    return [{id:row.demandId,x:p.x,y:p.y,width:Math.min(160,row.ueId.length*7+16)}]
  }),obstacles,width,height)
  return <div className="demand-map-layer">
    {showPaths && <svg className="demand-links" aria-label={terms.expected}>{rows.map(({row,position})=>{
      const draft=expectedGnb(catalog,gnbs,position,row.servingGnbId)
      // While a round runs the line follows the real connection; an AI re-attach shows as "draft → actual".
      const moved=gnbChange(draft?.cellId,actualGnb?.get(row.ueId)),nearest=(moved&&gnbs.find(g=>g.cellId===moved.actual))||draft
      if(!position || !nearest)return null
      const a=projection.project(position),b=projection.project(nearest.position)
      return <line key={row.demandId} data-demand-link={row.demandId} data-gnb={nearest.cellId} data-moved={moved?'true':undefined} x1={a.x} y1={a.y} x2={b.x} y2={b.y}><title>{moved?`原設定 ${moved.draft} → AI 改到 ${moved.actual}`:`${terms.expected} · ${nearest.cellId}`}</title></line>
    })}</svg>}
    {rows.map(({row,position})=>{
      if(!position)return null
      const local=row.position && catalog.positionedDemands!==true
      const title=[row.ueId,terms.expected,local && terms.localPosition].filter(Boolean).join(' · ')
      return <button key={row.demandId} type="button" className="city-pin demand-pin" data-status="idle" data-demand-pin={row.demandId}
        data-x={position.x} data-y={position.y} title={title} aria-label={title} onClick={()=>onEdit(row.demandId)}
        style={{...screen(position),color:statusMeta.idle.color}}>
        <i className="pin-dot"/>{labels && <span className="pin-pill" data-testid="demand-pin-label" hidden={!pills.get(row.demandId)} style={pills.get(row.demandId)??undefined}>{row.ueId}</span>}
        {local && <span className="local-position" title={terms.localPosition} aria-label={terms.localPosition}>ⓘ</span>}
      </button>
    })}
    {ghost && <span className="city-pin demand-ghost" data-testid={target?'temporary-pin':'preview-pin'} data-status="idle"
      style={{...screen(ghost),color:statusMeta.idle.color}}><i className="pin-dot"/><span className="pin-pill">{terms.ue}</span></span>}
    {card.content && <div className="demand-card-anchor" ref={node=>{frame.current=node;node?.toggleAttribute('inert',card.closing)}} data-closing={card.closing} style={cardStyle}
      aria-hidden={card.closing}>
      <DemandEditor key={card.content.row.demandId} initial={card.content.row} position={card.content.position} editing={card.content.editing}
        editable={model.editable() && (card.content.editing || !demandLimitReached(state.demands.length,model.demandLimit()))}
        catalog={catalog} servingGnb={expectedGnb(catalog,gnbs,card.content.position,card.content.row.servingGnbId)?.cellId} demands={state.demands} onClose={onClose}
        onRemove={()=>{if(!target?.editing)return;model.replaceDemands(state.demands.filter(row=>row.demandId!==target.row.demandId));onClose()}}
        onSave={row=>{
          if(!target)return
          model.replaceDemands(target.editing?state.demands.map(d=>d.demandId===row.demandId?row:d):[...state.demands,row])
          if(!model.getSnapshot().error)onClose()
        }}/>
    </div>}
  </div>
}
