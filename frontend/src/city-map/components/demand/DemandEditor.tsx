import {useEffect,useRef,useState} from 'react'
import {terms,continuityLabels,positionText,serviceName,trafficName} from '../../../i18n/terms'
import type {DemandCatalog,ServiceDemand} from '../../../services/intent/cityDemandWorkspace'
import type {Point} from '../../domain/model'
import {formatRate,RATE_GRANULARITY_BPS,RATE_STEP_BPS} from '../../domain/rateFormat'

export type DemandSelection = {kind:'place'} | {kind:'move';id:string} | {kind:'new';row:ServiceDemand} | {kind:'edit';id:string;focus?:boolean} | null

function servicesFor(catalog:DemandCatalog,ueId:string) {
  const ue=catalog.cityDefinition.ueRoster.find(row=>row.ueId===ueId)
  return ue?.serviceIds.filter(id=>Object.keys(catalog.catalog.services[id]?.trafficProfiles??{}).length)??[]
}
export function availableUes(catalog:DemandCatalog,demands:ServiceDemand[],editing?:ServiceDemand) {
  const used=new Set(demands.filter(d=>d.demandId!==editing?.demandId).map(d=>d.ueId))
  return catalog.cityDefinition.ueRoster.filter(ue=>(ue.ueId===editing?.ueId || !used.has(ue.ueId)) && servicesFor(catalog,ue.ueId).length)
}
function chooseProfile(catalog:DemandCatalog, ueId:string, serviceId=servicesFor(catalog,ueId)[0], profileId?:string) {
  const profiles=catalog.catalog.services[serviceId].trafficProfiles
  const id=profileId??Object.keys(profiles)[0], profile=profiles[id]
  return {ueId,serviceId,traffic:{profileId:id,loadParameters:profile.supportsTargetSendRate?{targetSendRateBps:profile.defaultBps??profile.minBps}:{}}}
}
export function newDemand(catalog:DemandCatalog,ueId:string,position:Point):ServiceDemand {
  return {demandId:crypto.randomUUID(),...chooseProfile(catalog,ueId),position,qualityLevel:terms.basic,continuityRequirement:catalog.continuityRequirements?.[0]??'嚴格連線保持'}
}
function Choices({label,values,selected,onChange,dropdown=false}:{dropdown?:boolean;label:string;values:[string,string][];selected:string;onChange:(id:string)=>void}) {
  if(values.length===1)return <div className="demand-value"><span>{label}</span><strong>{values[0][1]}</strong></div>
  if(dropdown)return <label className="demand-value"><span>{label}</span>
    <select value={selected} onChange={e=>onChange(e.target.value)}>{values.map(([id,name])=><option key={id} value={id}>{name}</option>)}</select></label>
  return <fieldset className="demand-choices"><legend>{label}</legend><div>{values.map(([id,name])=>
    <button type="button" key={id} aria-pressed={selected===id} onClick={()=>onChange(id)}>{name}</button>)}</div></fieldset>
}
export function DemandEditor({catalog,demands,initial,position,editing,editable,servingGnb,onSave,onClose,onRemove}:{
  servingGnb?:string;catalog:DemandCatalog;demands:ServiceDemand[];initial:ServiceDemand;position?:Point;editing:boolean;editable:boolean
  onSave:(row:ServiceDemand)=>void;onClose:()=>void;onRemove:()=>void
}) {
  const [row,setRow]=useState(initial)
  const header=useRef<HTMLHeadingElement>(null)
  useEffect(()=>{header.current?.focus({preventScroll:true})},[])
  const services=servicesFor(catalog,row.ueId)
  const profiles=catalog.catalog.services[row.serviceId].trafficProfiles, profile=profiles[row.traffic.profileId]
  const rate=row.traffic.loadParameters.targetSendRateBps??profile.defaultBps
  const targets=profile.targets?.[row.qualityLevel]?.map(t=>{
    if(t.metric==='app_rtt_ms')return `RTT p95 ≤ ${t.threshold} ms`
    if(t.metric==='app_probe_loss_ratio')return `探測丟包 ≤ ${t.threshold*100}%`
    if(t.metric==='app_received_bps'&&rate&&profile.defaultBps)
      return `${t.direction} ≥ ${formatRate(Math.ceil(t.threshold*rate/profile.defaultBps))}`
  }).filter(Boolean)
  return <section className="demand-editor" role="dialog" aria-labelledby="demand-editor-title" data-testid="demand-editor">
    <header><h3 id="demand-editor-title" ref={header} tabIndex={-1}>{editing?terms.editUe:terms.placeUe}</h3><small>{positionText(position)}</small></header>
    <fieldset className="demand-inputs" disabled={!editable}>
      <Choices dropdown label={terms.ue} values={availableUes(catalog,demands,editing?initial:undefined).map(ue=>[ue.ueId,ue.ueId])} selected={row.ueId}
        onChange={id=>setRow({...row,...chooseProfile(catalog,id)})}/>
      <Choices label={terms.service} values={services.map((id,i)=>[id,serviceName(id,i)])} selected={row.serviceId}
        onChange={id=>setRow({...row,...chooseProfile(catalog,row.ueId,id)})}/>
      <Choices dropdown label={terms.trafficType} values={Object.entries(profiles).map(([id,p],i)=>[id,trafficName(p.protocol,p.direction,i,id)])}
        selected={row.traffic.profileId} onChange={id=>setRow({...row,...chooseProfile(catalog,row.ueId,row.serviceId,id)})}/>
      <label className="demand-rate"><span>{profile.direction==='bidirectional'?'每方向發送速率':terms.sendRate}</span><output>{formatRate(rate)}</output>
        {profile.supportsTargetSendRate && <input aria-label={terms.sendRate} type="range" min={profile.minBps} max={profile.maxBps} step={RATE_STEP_BPS}
          value={rate??profile.minBps} onChange={e=>setRow({...row,traffic:{...row.traffic,loadParameters:{targetSendRateBps:Math.round(Number(e.target.value)/RATE_GRANULARITY_BPS)*RATE_GRANULARITY_BPS}}})}/>}</label>
      <Choices label={terms.serviceQuality} values={([terms.basic,terms.highQuality] as const).map(q=>[q,q])} selected={row.qualityLevel}
        onChange={q=>setRow({...row,qualityLevel:q as ServiceDemand['qualityLevel']})}/>
      {!!targets?.length && <small>{targets.join(' · ')}</small>}
      <Choices label={terms.continuity} values={Array.from(new Set([row.continuityRequirement,...(catalog.continuityRequirements??['嚴格連線保持' as const])])).map(c=>[c,continuityLabels[c]])} selected={row.continuityRequirement}
        onChange={c=>setRow({...row,continuityRequirement:c as ServiceDemand['continuityRequirement']})}/>
    </fieldset>
    <div className="demand-value" data-testid="serving-gnb"><span>{terms.servingGnb}</span><strong>{servingGnb??'—'}</strong></div>
    <footer>{editing && <button disabled={!editable} className="remove" onClick={onRemove}>{terms.remove}</button>}
      <button onClick={onClose}>{terms.cancel}</button><button disabled={!editable} className="confirm" onClick={()=>onSave(row)}>{editing?terms.apply:terms.add}</button></footer>
  </section>
}
