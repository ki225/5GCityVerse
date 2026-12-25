import {residentForDemand} from '../../onprem/services/city/cityPopulation'
import { api } from '../../services/apiPaths'
import {useEffect,useMemo,useRef,useState} from 'react'
import { terms,siteNames,positionText } from '../../i18n/terms'
import {StatusBadge} from '../../theme/StatusBadge'
import {CityObject,DataCenter,Gnb} from '../domain/model'
import {useCityDemand} from '../context/CityDemandContext'
import {useCityMonitor} from '../context/CityMonitorContext'
import {observationMatchesCity,healthStatus,siteState,observationFresh} from '../services/observability'
import {HttpInfraSource} from '../services/infra'
import {apiBaseUrl} from '../../services/runtimeConfig'
import {sessionHeaders} from '../../services/browserSession'
import {InfraCard} from './InfraCard'
import type {ConnectionProgress} from '../../onprem/services/progress/ueConnectionProgress'
import {residentStatus} from '../../theme/status'

export function NodeDetailPanel({node,progress,onClose}:{node:CityObject;progress:ConnectionProgress|null;onClose:()=>void}){
  const city=useCityDemand()!, monitor=useCityMonitor()!
  const [pods,setPods]=useState(false)
  const close=useRef<HTMLButtonElement>(null)
  useEffect(()=>{close.current?.focus({preventScroll:true})},[])
  const source=useMemo(()=>new HttpInfraSource(import.meta.env.VITE_CITY_INFRA_API_URL || apiBaseUrl()+api.infra,sessionHeaders),[])
  const bound=!monitor.error && observationMatchesCity(monitor.snapshot,city.caps?.cityAccessCatalog,monitor.now)
  const health=bound?monitor.snapshot?.infra.find(s=>s.id===node.id&&observationFresh(s,monitor.now)):undefined
  const resident=node.layer==='ue'?residentForDemand(city.population,node.label):null
  const row=node.layer==='ue' ? progress?.ues.find(r=>r.deviceId===node.label||r.deviceId===resident?.deviceId):null
  const status=node.layer==='ue' ? city.populationError||!resident?'unknown':residentStatus[resident.status] : healthStatus[siteState(health,monitor.now)]
  const capacity=health?.nfCapacity
  const rows=[
    [terms.category,node.layer==='ue'?terms.ue:siteNames[node instanceof DataCenter?node.tier:'ran']],
    [terms.position,positionText(node.position,node.layer==='ue'?'demand':undefined)],
    ...(node.layer==='ue' ? [[terms.allocation,resident?terms[resident.status]:'—'],[terms.baseStation,row?.actualGnbId??(row?.expectedGnbId?terms.expected+' '+row.expectedGnbId:'—')]] :
      [[terms.replicas,health?`${health.readyReplicas??'—'} / ${health.desiredReplicas??'—'}`:'—'],[terms.functions,health?.workloads.filter(w=>w.desiredReplicas!==0).length??'—']]),
    ...(capacity ? [['NF Pod 占用 / 上限',`${capacity.usedNfPods} / ${capacity.maxNfPods}`],
      ['可用 NF Pod 數',capacity.freeNfPods],['站點占用成本',capacity.cost===null?'—':`${(capacity.cost*100).toFixed(1)}%`]] : [])
  ]
  return <section className="city-monitor-panel" data-testid="node-detail" aria-label={terms.node} onKeyDown={e=>{if(e.key==='Escape')onClose()}}>
    <header className="city-monitor-heading"><h2>{node.label}</h2><button ref={close} onClick={onClose} aria-label={terms.close}>×</button></header>
    <StatusBadge status={status} label={resident && !city.populationError ? terms[resident.status] : undefined}/>
    <dl>{rows.map(([label,value])=><div key={label} className="city-monitor-row"><dt>{label}</dt><dd>{value}</dd></div>)}</dl>
    {(node instanceof Gnb || node instanceof DataCenter) && <details onToggle={e=>setPods(e.currentTarget.open)}><summary>{terms.podDetails}</summary>
      {pods && <InfraCard target={node} source={source}/>}</details>}
  </section>
}
