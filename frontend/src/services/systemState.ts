import {api} from './apiPaths'
import {workspaceRequest} from './intent/cityDemandWorkspace'
import {scenarioStateIsActive,scheduleAfter,setScenarioActive,setRoundEnded} from './pollingPolicy'

/** The backend's single system state (design B.8). The UI never derives editability from anything else. */
export type ScenarioStateName='NO_CITY'|'EDITING'|'SUBMITTING'|'STARTING'|'OBSERVING'|'AI_DECIDING'|'AI_APPLYING'|'AI_MEASURING'
  |'STOPPING'|'FAILED_RECOVERABLE'|'CLEANUP_BLOCKED'
const scenarioStates:ScenarioStateName[]=['NO_CITY','EDITING','SUBMITTING','STARTING','OBSERVING','AI_DECIDING','AI_APPLYING','AI_MEASURING',
  'STOPPING','FAILED_RECOVERABLE','CLEANUP_BLOCKED']
export interface Allowed {editMap:boolean;submit:boolean;stop:boolean;retryAi:boolean;view:boolean}
export interface SystemState {
  schemaVersion:'cityverse.system-state/v1'
  stateRevision:number
  observedAt:number
  staleAfterSeconds:number
  city:{state:string;stage:string|null;reason:string|null}
  scenario:{state:ScenarioStateName;roundSeq:number;roundId:string|null;stage:string|null
    draft:{runId:string|null;revision:string|null;editable:boolean}|null;submission:{queueId:string;status:string}|null}
  lock:{held:boolean;holder:'ai'|null;reason:string|null;sinceAt:string|null;decisionId:string|null;phase:string|null}
  ai:{cycle:number;maxCycles:number|null;nextAt:string|null;phase:string|null}
  allowed:Allowed
  error:{code:string;scope:string;retryable:boolean;at:number}|null
}
export type Connectivity='live'|'stale'|'unreachable'
export interface SystemSnapshot {state:SystemState|null;connectivity:Connectivity;receivedAt:number}

const object=(v:unknown):v is Record<string,any>=>v!==null&&typeof v==='object'&&!Array.isArray(v)
const bool=(v:unknown)=>typeof v==='boolean'
const text=(v:unknown)=>v===null||typeof v==='string'
function bad():never{throw new Error('system_state_invalid')}
export function parseSystemState(value:unknown):SystemState {
  if(!object(value)||value.schemaVersion!=='cityverse.system-state/v1'||!Number.isSafeInteger(value.stateRevision)
    ||!Number.isFinite(value.observedAt)||!Number.isFinite(value.staleAfterSeconds)||value.staleAfterSeconds<=0)bad()
  const {city,scenario,lock,ai,allowed,error}=value
  if(!object(city)||typeof city.state!=='string'||!object(scenario)||!scenarioStates.includes(scenario.state)
    ||!Number.isSafeInteger(scenario.roundSeq)||!object(lock)||!bool(lock.held)||!object(ai)||!object(allowed))bad()
  for(const key of ['editMap','submit','stop','retryAi','view'])if(!bool(allowed[key]))bad()
  if(!text(lock.reason)||!text(scenario.roundId)||(error!==null&&!(object(error)&&typeof error.code==='string')))bad()
  return {schemaVersion:value.schemaVersion,stateRevision:value.stateRevision,observedAt:value.observedAt,staleAfterSeconds:value.staleAfterSeconds,
    city:{state:city.state,stage:city.stage??null,reason:city.reason??null},
    scenario:{state:scenario.state,roundSeq:scenario.roundSeq,roundId:scenario.roundId,stage:scenario.stage??null,
      draft:object(scenario.draft)?{runId:scenario.draft.runId??null,revision:scenario.draft.revision??null,editable:scenario.draft.editable===true}:null,
      submission:object(scenario.submission)?{queueId:String(scenario.submission.queueId),status:String(scenario.submission.status)}:null},
    lock:{held:lock.held,holder:lock.holder==='ai'?'ai':null,reason:lock.reason,sinceAt:lock.sinceAt??null,decisionId:lock.decisionId??null,phase:lock.phase??null},
    ai:{cycle:Number(ai.cycle)||0,maxCycles:Number.isFinite(ai.maxCycles)?ai.maxCycles:null,nextAt:ai.nextAt??null,phase:ai.phase??null},
    allowed:{editMap:allowed.editMap,submit:allowed.submit,stop:allowed.stop,retryAi:allowed.retryAi,view:allowed.view},
    error:error?{code:error.code,scope:String(error.scope),retryable:error.retryable===true,at:Number(error.at)||0}:null}
}

/** Step the three-step view opens on for a state (design B.8). Only a default: the tabs stay clickable. */
export function stepForState(state:ScenarioStateName|undefined,fallback=1):number {
  if(!state||state==='NO_CITY'||state==='EDITING')return state?1:fallback
  return 2
}

/**
 * Where the step view goes when the system state changes. Entering a running state opens the progress step; leaving a round
 * (a stop: EDITING with no round named) keeps the operator where they are, so the 已結束 result stays visible until they pick step 1
 * themselves. The first state after a load, and an AI loop that ended while its round still runs, keep the old default (step 1).
 */
export function stepAfterState(current:number,previous:ScenarioStateName|undefined,next:{state:ScenarioStateName;roundId:string|null}|undefined):number {
  if(!next)return current
  const mapped=stepForState(next.state)
  if(mapped!==1)return mapped
  const left=previous==='STOPPING'||previous==='CLEANUP_BLOCKED'||previous==='FAILED_RECOVERABLE'
  const roundEnded=previous!==undefined&&stepForState(previous)===2&&(next.roundId===null||left)
  return roundEnded?current:1
}

/**
 * The round the screen may end when the backend reports a blocked cleanup or a recoverable failure (design T26/T28).
 * Ending is the route the backend accepts there; withdrawing a queued submission answers 409 once the start began.
 */
export function recoveryRound(snapshot:SystemSnapshot):{roundId:string;state:'CLEANUP_BLOCKED'|'FAILED_RECOVERABLE'}|null {
  const {state}=snapshot
  if(!state||snapshot.connectivity!=='live'||!state.allowed.stop||!state.scenario.roundId)return null
  const kind=state.scenario.state
  return kind==='CLEANUP_BLOCKED'||kind==='FAILED_RECOVERABLE'?{roundId:state.scenario.roundId,state:kind}:null
}

/** Stale or unreachable state never allows a write and never shows an old value as current. */
export function effectiveAllowed(snapshot:SystemSnapshot):Allowed {
  const none={editMap:false,submit:false,stop:false,retryAi:false,view:false}
  return snapshot.state&&snapshot.connectivity==='live'?snapshot.state.allowed:none
}
/** Why the map is read-only right now, in the backend's words; null when editing is allowed. */
export function editLockReason(snapshot:SystemSnapshot,text={unknown:'系統狀態未知,暫時不能編輯',notEditing:'目前情境不在編輯中'}):string|null {
  if(!snapshot.state||snapshot.connectivity!=='live')return text.unknown
  if(snapshot.state.allowed.editMap)return null
  return snapshot.state.lock.held&&snapshot.state.lock.reason?snapshot.state.lock.reason:text.notEditing
}

export type StateReader=(signal?:AbortSignal)=>Promise<unknown>
const readFromBackend:StateReader=signal=>workspaceRequest(api.systemState,{signal},8000)

/** Polls GET /api/system/state; the snapshot is the only thing the UI reads. */
export class SystemStateStore {
  private value:SystemSnapshot={state:null,connectivity:'unreachable',receivedAt:0}
  private listeners=new Set<()=>void>()
  private cancelNext:(()=>void)|null=null
  private running=false
  private loop=0
  private abort:AbortController|null=null
  constructor(private reader:StateReader=readFromBackend,private clock:()=>number=Date.now,readonly intervalMs=2000){}
  getSnapshot=()=>this.value
  subscribe=(listener:()=>void)=>{
    this.listeners.add(listener)
    if(this.listeners.size===1)this.start()
    return ()=>{this.listeners.delete(listener);if(!this.listeners.size)this.stop()}
  }
  private publish(next:SystemSnapshot){this.value=next;for(const listener of this.listeners)listener()}
  /** One serial loop. Idle (no scenario in progress) waits longer but stays well inside staleAfterSeconds; a hidden tab pauses. */
  private start(){
    const loop=++this.loop
    this.running=true
    const alive=()=>this.running&&loop===this.loop
    const tick=async()=>{
      if(!alive())return
      const from=Date.now()
      await this.refresh();this.expire()
      if(alive())this.cancelNext=scheduleAfter(()=>void tick(),this.intervalMs,Math.round(this.intervalMs*1.5),from)
    }
    if(typeof document!=='undefined'&&document.hidden)this.cancelNext=scheduleAfter(()=>void tick(),0)
    else void tick()
  }
  private stop(){this.running=false;this.cancelNext?.();this.cancelNext=null;this.abort?.abort();this.abort=null}
  /** Mark an answer stale once the backend's own freshness window has passed. */
  expire=()=>{
    const {state,receivedAt,connectivity}=this.value
    if(state&&connectivity==='live'&&this.clock()-receivedAt>state.staleAfterSeconds*1000)this.publish({...this.value,connectivity:'stale'})
  }
  refresh=async()=>{
    this.abort?.abort()
    const abort=this.abort=new AbortController()
    try{
      const state=parseSystemState(await this.reader(abort.signal))
      if(abort.signal.aborted)return
      currentRevision=state.stateRevision
      setScenarioActive(scenarioStateIsActive(state.scenario.state))
      setRoundEnded(state.scenario.roundId===null&&!scenarioStateIsActive(state.scenario.state))
      this.publish({state,connectivity:'live',receivedAt:this.clock()})
    }catch{
      if(abort.signal.aborted)return
      // Keep the last answer only to name what became unknown; it is never presented as current.
      this.publish({state:this.value.state,connectivity:this.value.state?'stale':'unreachable',receivedAt:this.value.receivedAt})
    }
  }
}
let currentRevision:number|undefined
/** The revision the operator last saw; sent with a submit so a changed state is refused, not overwritten. */
export const latestStateRevision=()=>currentRevision
export const systemStateStore=new SystemStateStore()
