import type {DemandSelection} from '../components/demand/DemandEditor'

/** Why a UE cannot be placed on the map right now (backend lock reason first); undefined when it can. */
export function placementBlock(input:{editLock:string|null;atLimit:boolean;noUnusedUe:boolean;editable:boolean;
  text:{limitReached:string;noUnusedUe:string;locked:string}}):string|undefined {
  const {editLock,atLimit,noUnusedUe,editable,text}=input
  return editLock??(atLimit?text.limitReached:noUnusedUe?text.noUnusedUe:!editable?text.locked:undefined)
}
/** A click on empty map opens the settings card only while placing is allowed. */
export const isPlacing=(planning:boolean,selection:DemandSelection,block:string|undefined)=>
  planning && selection?.kind==='place' && !block
