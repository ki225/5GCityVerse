import {residentForDemand} from '../../onprem/services/city/cityPopulation'
import type {CityPopulation} from '../../onprem/services/city/cityPopulation'

/** The gNB each UE really serves on right now (UE id → gNB id), from the round's connection progress: after an AI re-attach it
 *  differs from the draft's chosen gNB. Only UEs with a known serving gNB appear. */
export function actualGnbByUe(population:CityPopulation|null|undefined,rows:ReadonlyArray<{deviceId:string;actualGnbId:string|null}>|undefined):Map<string,string>{
  const result=new Map<string,string>()
  for(const row of rows??[]){
    if(!row.actualGnbId)continue
    const ue=residentForDemand(population,row.deviceId)?.citizenId??row.deviceId
    result.set(ue,row.actualGnbId)
  }
  return result
}
/** Label of a gNB choice against reality: just the draft's gNB, or "draft → actual" when the AI moved the UE. */
export const gnbChange=(draft:string|undefined,actual:string|undefined)=>draft&&actual&&draft!==actual?{draft,actual}:null
