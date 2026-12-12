import {useEffect,useRef,useState,type ReactNode} from 'react'
import {usePresence} from '../CityMotion'
import {createPortal} from 'react-dom'
import {terms} from '../../../i18n/terms'
import {latestEvent,type RoundEventsState} from '../../../onprem/services/evidence/roundEvents'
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
const tabs={city:'城市儀表板',events:'事件',logs:'網路日誌'}
export type Panel=keyof typeof tabs|null

export function EventLogDrawer({current,active,rawEntries,children,panel,onPanel,stop,dashboard}:{
  current:RoundEventsState; active:boolean; rawEntries:Entry[]; children:ReactNode; stop?:ReactNode
  panel:Panel; onPanel:(tab:Panel)=>void; dashboard:ReactNode
}){
  const [size,setSize]=useState<'min'|'compact'|'large'>('large')
  const {content,closing}=usePresence(panel)
  const latest=latestEvent(current.events)
  useEffect(()=>{
    if(!panel)return
    const onKey=(e:KeyboardEvent)=>{if(e.key==='Escape')onPanel(null)}
    window.addEventListener('keydown',onKey);return()=>window.removeEventListener('keydown',onKey)
  },[panel,onPanel])
  const nav=<nav className="events-seg" aria-label="城市觀測">
    {(Object.keys(tabs) as Array<keyof typeof tabs>).map(key=>
      <button key={key} type="button" aria-pressed={panel===key} onClick={()=>{onPanel(key);setSize('large')}}>
        {tabs[key]}{key==='events'?' · '+current.events.length:''}</button>)}
  </nav>
  return <section className="experiment-stop-log event-drawer" data-testid="event-log-drawer">
    {nav}
    <button type="button" className="experiment-log-toggle" aria-expanded={panel!==null} onClick={()=>onPanel(panel?null:'events')}>
      <span>{current.stale?'事件更新中斷':latest?.text??terms.noEvents}</span>
    </button>
    {content && createPortal(<div className="events-sheet" role="dialog" aria-label={tabs[content]} data-testid="events-sheet" data-size={size} data-closing={closing} aria-hidden={closing}>
      <header>{nav}<span className="events-sheet-actions">
        {stop}
        <button type="button" data-testid="events-collapse" aria-pressed={size==='min'} onClick={()=>setSize(size==='min'?'compact':'min')}>{size==='min'?'展開':'收合'}</button>
        <button type="button" data-testid="events-enlarge" aria-pressed={size==='large'} onClick={()=>setSize(size==='large'?'compact':'large')}>{size==='large'?'縮小':'放大'}</button>
        <button type="button" data-testid="events-close" onClick={()=>onPanel(null)}>關閉 ✕</button></span></header>
      {size!=='min'&&(content==='city'?dashboard:<EventsPanel key={content} logs={content==='logs'} current={current} active={active}/>)}
      {size!=='min'&&content==='events'&&<details className="events-raw" data-testid="events-raw"><summary>原始狀態(除錯)</summary>
        {rawEntries.length?<ol>{rawEntries.slice().reverse().map(e=><li key={e.id} data-level={e.level??'info'}>
          <time>{new Date(e.at).toLocaleTimeString('zh-TW',{hour12:false})}</time> <b>{e.source}</b> {e.message}<pre>{e.scope} {e.detail}</pre></li>)}</ol>:<p>尚無原始狀態</p>}
      </details>}
      {size!=='min'&&content==='events'&&children}
    </div>,document.body)}
  </section>
}
