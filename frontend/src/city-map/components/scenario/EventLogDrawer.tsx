import {createContext,useContext,useEffect,useRef,useState,type ReactNode} from 'react'
import {usePresence} from '../CityMotion'
import {createPortal} from 'react-dom'
import {terms} from '../../../i18n/terms'
import {latestEvent,type RoundEventsState} from '../../../onprem/services/evidence/roundEvents'
import {EventsPanel} from './EventsPanel'

const Target=createContext<HTMLDivElement|null>(null)
export const DrawerProvider=Target.Provider
export function DrawerContent({children}:{children:ReactNode}){
  const host=useContext(Target)
  return host?createPortal(children,host):null
}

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
/** `stop` is the round's stop button: the sheet sits over the flow panel's own, so it is repeated in the sheet header.
 *  The 紀錄 entry: a toggle in the flow panel (showing the latest backend event) that opens a wide sheet with the events table.
 *  The polling-diff snapshots are kept only in the collapsed 「原始狀態(除錯)」 section. */
export function EventLogDrawer({current,active,rawEntries,children,setHost,open:openRequest,onOpenChange,stop}:{current:RoundEventsState;active:boolean;rawEntries:Entry[];children:ReactNode;stop?:ReactNode;setHost:(node:HTMLDivElement|null)=>void;open?:boolean;onOpenChange?:(open:boolean)=>void}){
  const [openLocal,setOpenLocal]=useState(false)
  // The sheet opens short so the map stays visible; it can shrink to its title bar or grow to most of the screen.
  const [size,setSize]=useState<'min'|'compact'|'large'>('compact')
  const open=openRequest??openLocal
  const setOpen=(value:boolean)=>{setOpenLocal(value);onOpenChange?.(value)}
  const presence=usePresence(open ? true : null)
  const latest=latestEvent(current.events)
  const section=useRef<HTMLElement>(null)
  useEffect(()=>{if(openRequest)section.current?.scrollIntoView?.({block:'nearest'})},[openRequest])
  useEffect(()=>{
    if(!open)return
    const onKey=(e:KeyboardEvent)=>{if(e.key==='Escape')setOpen(false)}
    window.addEventListener('keydown',onKey);return()=>window.removeEventListener('keydown',onKey)
  })
  return <section ref={section} className="experiment-stop-log event-drawer" data-testid="event-log-drawer">
    <button type="button" className="experiment-log-toggle" aria-expanded={open} onClick={()=>setOpen(!open)}>
      <strong>{open?'▾':'▸'} {terms.events}</strong><span>{latest?.text??terms.noEvents}</span><small>{current.events.length}</small>
    </button>
    {presence.content && createPortal(<div className="events-sheet" role="dialog" aria-label="事件" data-testid="events-sheet" data-size={size} data-closing={presence.closing} aria-hidden={presence.closing}>
      <header><h2>事件</h2><span className="events-sheet-actions">
        {stop}
        <button type="button" data-testid="events-collapse" aria-pressed={size==='min'} onClick={()=>setSize(size==='min'?'compact':'min')}>{size==='min'?'展開':'收合'}</button>
        <button type="button" data-testid="events-enlarge" aria-pressed={size==='large'} onClick={()=>setSize(size==='large'?'compact':'large')}>{size==='large'?'縮小':'放大'}</button>
        <button type="button" data-testid="events-close" onClick={()=>setOpen(false)}>關閉 ✕</button></span></header>
      {size!=='min'&&<EventsPanel current={current} active={active}/>}
      {size!=='min'&&<details className="events-raw" data-testid="events-raw"><summary>原始狀態(除錯)</summary>
        {rawEntries.length?<ol>{rawEntries.slice().reverse().map(e=><li key={e.id} data-level={e.level??'info'}>
          <time>{new Date(e.at).toLocaleTimeString('zh-TW',{hour12:false})}</time> <b>{e.source}</b> {e.message}<pre>{e.scope} {e.detail}</pre></li>)}</ol>:<p>尚無原始狀態</p>}
      </details>}
      {size!=='min'&&children}<div ref={setHost}/>
    </div>,document.body)}
  </section>
}
