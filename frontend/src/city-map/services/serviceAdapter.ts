import { SERVICE_PROFILES, MAX_SCENARIO_UES, SCENARIO_ADAPTER_ID, type ScenarioGroup } from '../../domain/scenarios'
import { parseCityCatalog, type CityAccessCatalog } from '../../onprem/services/city/cityCatalog'
import type { ServiceCapabilities } from '../../onprem/services/city/serviceRequirements'

type Service = { sst:number; sd:string; dnn:string }
function service(value:unknown): value is Service {
  const v=value as Service
  return !!v && Number.isSafeInteger(v.sst) && v.sst>=1 && v.sst<=255
    && typeof v.sd==='string' && /^[0-9a-fA-F]{6}$/.test(v.sd) && typeof v.dnn==='string' && v.dnn.trim().length>0
}
/** Mirrors current backend placement_input's explicit profile->catalog-key
 * adapter. Never match a different service by slice equality or DNN guessing. */
export function declaredAdapterService(catalog:CityAccessCatalog, profileId:ScenarioGroup, serviceId?:string) {
  const city=parseCityCatalog(catalog), profile=SERVICE_PROFILES.find(p=>p.id===profileId)
  if (!profile || (serviceId!==undefined && serviceId!==profile.id)) throw Error('unsupported:adapter-service-mapping')
  const binding=city.services[profile.slice]
  if (!service(binding)) throw Error('not_configured:adapter-service-mapping')
  if (!city.gnbs.some(g=>g.serviceIds.includes(profile.slice))) throw Error('unsupported:declared-ran-service')
  return {profileId:profile.id,catalogServiceId:profile.slice,snssai:{sst:binding.sst,sd:binding.sd},dnn:binding.dnn}
}
export function cityServiceAdapter(catalog:CityAccessCatalog | undefined, caps:ServiceCapabilities | null) {
  const profiles:Array<ReturnType<typeof declaredAdapterService>>=[]
  const unsupported:Array<{serviceId:string;dnn:string;reason:string}>=[]
  if (!catalog) return {adapterId:SCENARIO_ADAPTER_ID,profiles,unsupported,maxUes:null,status:'not_configured'}
  const city=parseCityCatalog(catalog)
  for(const profile of SERVICE_PROFILES) {
    try {
      const binding=declaredAdapterService(city,profile.id), advertised=caps?.trafficDefaults?.[profile.id]
      if (advertised?.slice===profile.slice && advertised.protocol==='udp') profiles.push(binding)
    } catch { /* A declared service is not automatically executable by this adapter. */ }
  }
  for(const [serviceId,value] of Object.entries(city.services)) {
    if (!profiles.some(p=>p.catalogServiceId===serviceId)) unsupported.push({serviceId,
      dnn:service(value)?value.dnn:'unknown',reason:'unsupported:current-adapter-mapping'})
  }
  const limit=caps?.generatorLimits?.maxUes
  const maxUes=limit===undefined ? MAX_SCENARIO_UES
    : Number.isSafeInteger(limit)&&Number(limit)>=1 ? Math.min(MAX_SCENARIO_UES,Number(limit)) : null
  return {adapterId:SCENARIO_ADAPTER_ID,profiles,unsupported,maxUes,status:profiles.length?'declared-adapter-mapping':'not_configured'}
}
