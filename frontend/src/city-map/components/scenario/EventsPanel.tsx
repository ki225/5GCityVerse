import {Fragment,useEffect,useMemo,useState} from 'react'
import {useRoundEvents,useRoundList} from '../../../onprem/components/OnpremRuntime/results/useRoundEvents'
import {EVENT_TAG_NAMES,eventTag,filterEvents,highlightParts,isFiltered,isNetEvent,noFilter,roundLabel,ROW_CAP,sortEvents,type EventFilter,type LevelFilter,type RoundEvent,type RoundEventsState} from '../../../onprem/services/evidence/roundEvents'

export const SOURCE_NAMES:Record<RoundEvent['source'],string>={scenario:'情境',ue:'UE',gnb:'gNB',net:'網路',ai:'AI',system:'系統'}
export const LEVEL_NAMES:Record<RoundEvent['level'],string>={ok:'成功',info:'資訊',warn:'警告',error:'錯誤'}
const SOURCES=Object.keys(SOURCE_NAMES) as RoundEvent['source'][]
const LEVELS:Array<[LevelFilter,string]>=[['all','全部'],['warn','警告以上'],['error','錯誤']]

const Mark=({text,query}:{text:string;query:string})=><>{highlightParts(text,query).map((p,i)=>p.hit?<mark key={i}>{p.text}</mark>:<span key={i}>{p.text}</span>)}</>
const show=(value:unknown)=>typeof value==='string'?value:JSON.stringify(value)
const clock=(at:number)=>new Date(at).toLocaleTimeString('zh-TW',{hour12:false})

/** The full event list of a round: sortable, filterable, searchable table of the backend journal. */
export function EventsPanel({current,active}:{current:RoundEventsState;active:boolean}){
  const [selected,setSelected]=useState<string|null>(null)
  const [filter,setFilter]=useState<EventFilter>(noFilter)
  const [order,setOrder]=useState<'newest'|'oldest'>('newest')
  const [open,setOpen]=useState<ReadonlySet<string>>(new Set())
  const [copied,setCopied]=useState(false)
  const rounds=useRoundList(true)
  const own=selected===null||selected===current.roundId
  const other=useRoundEvents(own?undefined:selected,{intervalMs:10000})
  const view=own?current:other
  const roundId=view.roundId??current.roundId
  const choices=useMemo(()=>rounds.some(r=>r.roundId===roundId)||!roundId?rounds:[{roundId,startedAt:null,ueCount:null,state:null,eventCount:view.events.length},...rounds],[rounds,roundId,view.events.length])
  useEffect(()=>{setFilter(noFilter);setOpen(new Set())},[roundId])
  const filtered=useMemo(()=>sortEvents(filterEvents(view.events,filter),order),[view.events,filter,order])
  const rows=filtered.slice(0,ROW_CAP)
  const patch=(next:Partial<EventFilter>)=>setFilter(f=>({...f,...next}))
  const toggleSource=(s:RoundEvent['source'])=>patch({sources:filter.sources.includes(s)?filter.sources.filter(x=>x!==s):[...filter.sources,s]})
  const toggleRow=(id:string)=>setOpen(rows=>{const next=new Set(rows);if(!next.delete(id))next.add(id);return next})
  const copy=async()=>{try{await navigator.clipboard.writeText(filtered.map(e=>`${new Date(e.at).toISOString()} ${LEVEL_NAMES[e.level]} ${SOURCE_NAMES[e.source]}${e.ueId?' '+e.ueId:''} ${e.text}`).join('\n'));setCopied(true)}catch{setCopied(false)}}
  return <div className="events-panel" data-testid="events-panel">
    <div className="events-toolbar">
      <label className="events-round">場次
        <select value={roundId??''} data-testid="events-round" onChange={e=>setSelected(e.target.value)} disabled={!choices.length}>
          {!choices.length&&<option value="">尚無場次</option>}
          {choices.map((r,i)=><option key={r.roundId} value={r.roundId}>{i===0?(active?'目前 · ':'最新 · '):''}{roundLabel(r)}</option>)}
        </select></label>
      <div role="group" aria-label="等級" className="events-seg">{LEVELS.map(([key,label])=><button key={key} type="button" aria-pressed={filter.level===key} data-testid={'events-level-'+key} onClick={()=>patch({level:key})}>{label}</button>)}</div>
      <input type="search" className="events-search" data-testid="events-search" placeholder="搜尋事件、UE、參數" aria-label="搜尋事件" value={filter.query} onChange={e=>patch({query:e.target.value})}/>
    </div>
    <div className="events-toolbar">
      <div role="group" aria-label="來源" className="events-chips">{SOURCES.map(s=><button key={s} type="button" aria-pressed={filter.sources.includes(s)} data-testid={'events-source-'+s} onClick={()=>toggleSource(s)}>{SOURCE_NAMES[s]}</button>)}
        {filter.ueId&&<button type="button" aria-pressed="true" data-testid="events-ue-chip" title="取消 UE 篩選" onClick={()=>patch({ueId:null})}>{filter.ueId} ✕</button>}</div>
      <span className="events-count" data-testid="events-count">顯示 {Math.min(filtered.length,ROW_CAP)} / {view.events.length} 筆</span>
      <button type="button" data-testid="events-sort" onClick={()=>setOrder(order==='newest'?'oldest':'newest')}>{order==='newest'?'最新在前 ↓':'最舊在前 ↑'}</button>
      <button type="button" onClick={copy}>{copied?'已複製':'複製'}</button>
      <button type="button" data-testid="events-clear" disabled={!isFiltered(filter)} onClick={()=>setFilter(noFilter)}>清除篩選</button>
    </div>
    {filtered.length>ROW_CAP&&<p className="events-notice" role="status" data-testid="events-cap">符合 {filtered.length} 筆,僅顯示 {ROW_CAP} 筆;請縮小篩選條件。</p>}
    <div className="events-scroll">
      <table className="events-table">
        <thead><tr><th>時間</th><th>等級</th><th>來源</th><th>事件</th></tr></thead>
        <tbody>
          {rows.map(e=>{const expanded=open.has(e.id);return <Fragment key={e.id}>
            <tr data-level={e.level} data-testid="events-row" data-expanded={expanded} data-net={isNetEvent(e)||undefined}>
              <td className="events-time"><time dateTime={new Date(e.at).toISOString()}>{clock(e.at)}</time></td>
              <td><span className="events-level"><i aria-hidden="true"/>{LEVEL_NAMES[e.level]}</span></td>
              <td className="events-source">{isNetEvent(e)&&<span className="events-net" data-testid="events-net" title="來自網路日誌(AMF / gNB / UE)" aria-hidden="true">5G</span>}<button type="button" className="events-link" title="只看此來源" onClick={()=>toggleSource(e.source)}>{SOURCE_NAMES[e.source]}</button>
                {e.ueId&&<button type="button" className="events-link events-ue" title="只看此 UE" data-testid="events-ue" onClick={()=>patch({ueId:e.ueId})}><Mark text={e.ueId} query={filter.query}/></button>}</td>
              <td className="events-text">{eventTag(e)&&<b className="event-tag" data-tag={eventTag(e)!}>{EVENT_TAG_NAMES[eventTag(e)!]}</b>}<button type="button" className="events-expand" aria-expanded={expanded} aria-label="展開詳細資料" onClick={()=>toggleRow(e.id)}>{expanded?'▾':'▸'}</button><Mark text={e.text} query={filter.query}/></td>
            </tr>
            {expanded&&<tr className="events-detail" data-testid="events-detail"><td colSpan={4}><dl>
              <dt>kind</dt><dd>{e.kind}</dd>{e.demandId&&<><dt>demandId</dt><dd><Mark text={e.demandId} query={filter.query}/></dd></>}
              {Object.entries(e.params).map(([k,v])=><Fragment key={k}><dt>{k}</dt><dd><Mark text={show(v)} query={filter.query}/></dd></Fragment>)}
            </dl></td></tr>}
          </Fragment>})}
        </tbody>
      </table>
      {!rows.length&&<p className="events-empty" data-testid="events-empty">{view.events.length?'沒有符合篩選的事件':'此場次尚無事件'}</p>}
    </div>
  </div>
}
