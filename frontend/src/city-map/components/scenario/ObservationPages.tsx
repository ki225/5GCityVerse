import {useEffect,useRef,useState,type ReactNode} from 'react'
import {type RoundEventsState} from '../../../onprem/services/evidence/roundEvents'
import {EventsPanel} from './EventsPanel'


export type {Entry as EventEntry}
export type EventSample={source:string;level?:'info'|'success'|'warning'|'error';message?:string;scope?:string|null;detail:unknown}
type Entry=EventSample & {id:number;at:number;detail:string}
export function useEventEntries(samples:EventSample[]){
  const [entries,setEntries]=useState<Entry[]>([])
  const previous=useRef(new Map<string,string>()),sequence=useRef(0)
  useEffect(()=>{
    const added:Entry[]=[]
    for(const sample of samples){
      if(sample.detail==null||sample.detail===''){previous.current.delete(sample.source);continue}
      // Bound retained snapshots even when a radio log contains thousands of rows.
      const json=JSON.stringify(sample.detail)
      const detail=json.length>32000 ? json.slice(0,32000)+' …' : json
      const signature=JSON.stringify([sample.scope,detail])
      if(previous.current.get(sample.source)===signature)continue
      previous.current.set(sample.source,signature)
      added.push({...sample,detail,id:++sequence.current,at:Date.now()})
    }
    if(added.length)setEntries(rows=>[...rows,...added].slice(-100))
  },[samples])
  return entries
}
const tabs={map:'城市實驗',city:'城市儀表板',agents:'Agent 決策',events:'事件',logs:'網路日誌'}
export type Panel=keyof typeof tabs

export function ObservationPages({current,active,rawEntries,children,panel,onPanel,stop,dashboard,agents}:{
  current:RoundEventsState; active:boolean; rawEntries:Entry[]; children:ReactNode; stop?:ReactNode
  panel:Panel; onPanel:(tab:Panel)=>void; dashboard:ReactNode; agents:ReactNode
}){
  useEffect(()=>{
    if(panel==='map')return
    const onKey=(e:KeyboardEvent)=>{if(e.key==='Escape')onPanel('map')}
    window.addEventListener('keydown',onKey)
    return ()=>window.removeEventListener('keydown',onKey)
  },[panel,onPanel])
  return <>
    <nav className="city-pages" aria-label="城市觀測">
      {(Object.keys(tabs) as Panel[]).map(key=>
        <button key={key} type="button" aria-current={panel===key?'page':undefined} onClick={()=>onPanel(key)}>
          {tabs[key]}{key==='events'&&<small>{current.events.length}</small>}</button>)}
      {panel!=='map'&&active&&stop}
    </nav>
    {panel!=='map'&&<section key={panel} className="observation-page" aria-label={tabs[panel]}>
      {panel==='city'?dashboard:panel==='agents'?agents:<EventsPanel logs={panel==='logs'} current={current} active={active}/>}
      {panel==='events'&&<><details className="events-raw" data-testid="events-raw"><summary>原始狀態(除錯)</summary>
        {rawEntries.length?<ol>{rawEntries.slice().reverse().map(e=><li key={e.id} data-level={e.level??'info'}>
          <time>{new Date(e.at).toLocaleTimeString('zh-TW',{hour12:false})}</time> <b>{e.source}</b> {e.message}<pre>{e.scope} {e.detail}</pre></li>)}</ol>:<p>尚無原始狀態</p>}
      </details>
        {children}</>}
    </section>}
  </>
}
