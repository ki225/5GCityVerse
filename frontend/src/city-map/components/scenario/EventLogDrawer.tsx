import {createContext,useContext,useEffect,useRef,useState,type ReactNode} from 'react'
import {usePresence} from '../CityMotion'
import {createPortal} from 'react-dom'
import {terms} from '../../../i18n/terms'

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
export function EventLogDrawer({entries,children,setHost,open:openRequest,onOpenChange}:{entries:Entry[];children:ReactNode;setHost:(node:HTMLDivElement|null)=>void;open?:boolean;onOpenChange?:(open:boolean)=>void}){
  const [openLocal,setOpenLocal]=useState(false),[raw,setRaw]=useState(false)
  const open=openRequest??openLocal
  const setOpen=(value:boolean)=>{setOpenLocal(value);onOpenChange?.(value)}
  const [following,setFollowing]=useState(true),[copied,setCopied]=useState(false)
  const viewport=useRef<HTMLDivElement>(null)
  useEffect(()=>{
    if(open && following && viewport.current)viewport.current.scrollTop=viewport.current.scrollHeight
  },[open,following,entries])
  const presence=usePresence(open ? true : null)
  const latest=entries[entries.length-1]
  const section=useRef<HTMLElement>(null)
  useEffect(()=>{if(openRequest)section.current?.scrollIntoView?.({block:'nearest'})},[openRequest])
  return <section ref={section} className="experiment-stop-log event-drawer" data-testid="event-log-drawer">
    <button type="button" className="experiment-log-toggle" aria-expanded={open} onClick={()=>setOpen(!open)}>
      <strong>{open?'▾':'▸'} {terms.events}</strong><span>{latest?.message??latest?.source??terms.noEvents}</span><small>{entries.length}</small>
    </button>
    {presence.content && <div className="drawer-body" data-closing={presence.closing} aria-hidden={presence.closing}>
      <div className="experiment-log-toolbar"><button onClick={()=>setRaw(!raw)} aria-pressed={raw}>{terms.raw}</button>
        <button onClick={()=>setFollowing(!following)} aria-pressed={following}>{terms.follow}</button>
        <button onClick={async()=>{try{await navigator.clipboard.writeText(entries.map(e=>new Date(e.at).toISOString()+' '+e.source+' '+e.detail).join('\n'));setCopied(true)}catch{setCopied(false)}}}>{copied?terms.copied:terms.copy}</button></div>
      <div ref={viewport} className="experiment-log-viewport"><ol>{entries.map(e=><li key={e.id} data-level={e.level??'info'}>
        <time>{new Date(e.at).toLocaleTimeString('zh-TW')}</time><span className="experiment-log-level">{terms[e.level??'info']}</span><div>{e.message??e.source}{raw&&<pre>{e.scope} {e.detail}</pre>}</div>
      </li>)}</ol></div>
      {children}<div ref={setHost}/>
    </div>}
  </section>
}
