import {useEffect,useRef,useState} from 'react'
import {terms,continuityLabels,positionText,serviceName,trafficName} from '../../../i18n/terms'
import {useCases,type DemandCatalog,type DemandPriority,type ServiceDemand} from '../../../services/intent/cityDemandWorkspace'
import type {Point} from '../../domain/model'
import {formatRate,clampRate,parseMbps,mbpsText,RATE_STEP_BPS} from '../../domain/rateFormat'

export type DemandSelection = {kind:'place'} | {kind:'new';row:ServiceDemand} | {kind:'edit';id:string;focus?:boolean} | null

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
/** The number box beside the slider: Mbps, same limits, kept in step with the slider. Typing is free; a valid value applies at once,
 *  and leaving the box (or Enter) pulls an out-of-range value back to the nearest limit. */
export function RateBox({bps,min,max,onChange}:{bps:number;min:number;max:number;onChange:(bps:number)=>void}) {
  const [text,setText]=useState(mbpsText(bps))
  const editing=useRef(false)
  useEffect(()=>{if(!editing.current)setText(mbpsText(bps))},[bps])
  const commit=()=>{
    editing.current=false
    const parsed=parseMbps(text),next=clampRate(parsed??bps,min,max)
    setText(mbpsText(next));if(next!==bps)onChange(next)
  }
  return <span className="demand-rate-box"><input data-testid="demand-rate-number" aria-label={terms.sendRate+' (Mbps)'} type="number" inputMode="decimal" min={min/1e6} max={max/1e6} step="any" value={text}
    onFocus={()=>{editing.current=true}} onBlur={commit} onKeyDown={e=>{if(e.key==='Enter'){e.preventDefault();commit()}}}
    onChange={e=>{setText(e.target.value);const parsed=parseMbps(e.target.value);if(parsed!==null&&parsed>=min&&parsed<=max)onChange(clampRate(parsed,min,max))}}/> <small>Mbps</small></span>
}
/** A demand with the chosen gNB set, or without the key when the access mode decides. */
function withServing(row:ServiceDemand,gnb?:string):ServiceDemand {
  const {servingGnbId:_,...rest}=row
  return gnb?{...rest,servingGnbId:gnb}:rest
}
/** A demand with the chosen priority; normal is the absence of the key. */
function withPriority(row:ServiceDemand,priority:DemandPriority):ServiceDemand {
  const {priority:_,...rest}=row
  return priority==='normal'?rest:{...rest,priority}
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
  // Only gNBs that serve this UE's service may be chosen; a choice the service no longer fits is dropped on save.
  const choices=(catalog.servingGnbs??[]).filter(g=>g.serviceIds.includes(row.serviceId))
  const lo=profile.minBps??0, hi=profile.maxBps??Number.MAX_SAFE_INTEGER
  const setRate=(bps:number)=>setRow(current=>({...current,traffic:{...current.traffic,loadParameters:{targetSendRateBps:bps}}}))
  function applyPreset(useCase:keyof typeof useCases) {
    const preset=useCases[useCase]
    const direction=useCase==='emergency'?'UL':'DL'
    const profileId=Object.keys(profiles).find(id=>profiles[id].direction===direction)??row.traffic.profileId
    const selected=profiles[profileId]
    const traffic={profileId,loadParameters:selected.supportsTargetSendRate
      ? {targetSendRateBps:clampRate(preset.bps,selected.minBps!,selected.maxBps!)} : {}}
    setRow(withPriority({...row,useCase,traffic,qualityLevel:preset.qualityLevel},preset.priority))
  }
  const chosen=row.servingGnbId&&choices.some(g=>g.id===row.servingGnbId)?row.servingGnbId:undefined
  return <section className="demand-editor" role="dialog" aria-labelledby="demand-editor-title" data-testid="demand-editor">
    <header><h3 id="demand-editor-title" ref={header} tabIndex={-1}>{editing?terms.editUe:terms.placeUe}</h3><small>{positionText(position)}</small></header>
    <fieldset className="demand-inputs" disabled={!editable}>
      <Choices dropdown label={terms.ue} values={availableUes(catalog,demands,editing?initial:undefined).map(ue=>[ue.ueId,ue.ueId])} selected={row.ueId}
        onChange={id=>setRow({...row,...chooseProfile(catalog,id)})}/>
      <Choices label={terms.service} values={services.map((id,i)=>[id,serviceName(id,i)])} selected={row.serviceId}
        onChange={id=>setRow({...row,...chooseProfile(catalog,row.ueId,id)})}/>
      <fieldset className="demand-choices"><legend>使用情境</legend><div>
        {(Object.keys(useCases) as Array<keyof typeof useCases>).map(key=>
          <button type="button" key={key} aria-pressed={row.useCase===key} onClick={()=>applyPreset(key)}>{useCases[key].name}</button>)}
      </div><small>以 {profile.protocol.toUpperCase()} {profile.direction} 模擬負載，可再調整速率、品質與優先級。</small></fieldset>
      <Choices label={terms.trafficType} values={Object.entries(profiles).map(([id,p],i)=>[id,trafficName(p.protocol,p.direction,i)])}
        selected={row.traffic.profileId} onChange={id=>{
          const next=chooseProfile(catalog,row.ueId,row.serviceId,id), target=profiles[id]
          if(target.supportsTargetSendRate && rate!==undefined)
            next.traffic.loadParameters.targetSendRateBps=clampRate(rate,target.minBps!,target.maxBps!)
          setRow({...row,...next})
        }}/>
      <div className="demand-rate"><label htmlFor="demand-rate-range"><span>{terms.sendRate}</span></label><output>{formatRate(rate)}</output>
        {profile.supportsTargetSendRate && <>
          <input id="demand-rate-range" aria-label={terms.sendRate} type="range" min={profile.minBps} max={profile.maxBps} step={RATE_STEP_BPS}
            value={rate??profile.minBps} onChange={e=>setRate(clampRate(Number(e.target.value),lo,hi))}/>
          <RateBox bps={rate??lo} min={lo} max={hi} onChange={setRate}/></>}</div>
      <Choices label={terms.serviceQuality} values={([terms.basic,terms.highQuality] as const).map(q=>[q,q])} selected={row.qualityLevel}
        onChange={q=>setRow({...row,qualityLevel:q as ServiceDemand['qualityLevel']})}/>
      <Choices label={terms.priority} values={([['high',terms.priorityHigh],['normal',terms.priorityNormal],['low',terms.priorityLow]] as [string,string][])} selected={row.priority??'normal'}
        onChange={p=>setRow(withPriority(row,p as DemandPriority))}/>
      <Choices label={terms.continuity} values={(catalog.continuityRequirements??['嚴格連線保持']).map(c=>[c,continuityLabels[c]])} selected={row.continuityRequirement}
        onChange={c=>setRow({...row,continuityRequirement:c as ServiceDemand['continuityRequirement']})}/>
    </fieldset>
    {choices.length>0 && editable
      ? <label className="demand-value" data-testid="serving-gnb-choice"><span>{terms.servingGnb}</span>
        <select value={chosen??''} onChange={e=>setRow(withServing(row,e.target.value||undefined))}>
          <option value="">{terms.servingGnbAuto}{servingGnb?' · '+servingGnb:''}</option>
          {choices.map(g=><option key={g.id} value={g.id}>{g.id}</option>)}</select></label>
      : <div className="demand-value" data-testid="serving-gnb"><span>{terms.servingGnb}</span><strong>{chosen??servingGnb??'—'}</strong></div>}
    <footer>{editing && <button disabled={!editable} className="remove" onClick={onRemove}>{terms.remove}</button>}
      <button onClick={onClose}>{terms.cancel}</button><button disabled={!editable} className="confirm" onClick={()=>onSave(withServing(row,chosen))}>{editing?terms.apply:terms.add}</button></footer>
  </section>
}
