import {useEffect,useState} from 'react'
import {systemTerms as t} from '../../../i18n/terms'
import {readDraftDiff,type DemandCatalog,type DraftDiff,type DraftDiffItem} from '../../../services/intent/cityDemandWorkspace'
import type {SystemSnapshot} from '../../../services/systemState'

/** One banner for everything the backend says about the system: unknown, locked, or editing the next round. */
export function SystemStateBanner({snapshot}:{snapshot:SystemSnapshot}){
  const {state,connectivity}=snapshot
  if(!state||connectivity!=='live')
    return <p role="status" data-testid="system-state-banner" data-kind="unknown" className="system-state-banner">{state?t.stale:t.unknown}</p>
  const {scenario,lock,error}=state
  if(lock.held)
    return <p role="status" data-testid="system-state-banner" data-kind="locked" className="system-state-banner">{lock.reason??t.notEditing}</p>
  if(scenario.state==='CLEANUP_BLOCKED'||scenario.state==='FAILED_RECOVERABLE')
    return <p role="alert" data-testid="system-state-banner" data-kind="recovery" className="system-state-banner">
      {scenario.state==='CLEANUP_BLOCKED'?t.cleanupBlocked:t.failedRecoverable}{error?' · '+error.code:''}</p>
  if(scenario.state==='EDITING'){
    // The red warning is true only while a round is really running; after a stop the next submit replaces nothing.
    const replacing=scenario.roundSeq>=1&&Boolean(scenario.roundId)
    return <p role="status" data-testid="system-state-banner" data-kind={replacing?'replace':'editing'} className="system-state-banner">
      {replacing?t.replaceBanner:t.editingFirst}{error?' · '+error.code:''}</p>
  }
  return null
}

const kindLabel:Record<DraftDiffItem['kind'],string>={added:t.diffAdded,removed:t.diffRemoved,modified:t.diffModified,unchanged:t.diffUnchanged,
  reattach:t.diffReattach,baseline_unknown:t.diffBaseUnknown}
/** The draft against the round that ran. P1 replaces the whole round, so the list informs; it does not select. */
export function DraftDiffView({diff}:{diff:DraftDiff|null}){
  if(!diff)return null
  const changed=diff.items.filter(i=>i.kind!=='unchanged')
  return <section data-testid="draft-diff" className="draft-diff" aria-label={t.diffTitle}>
    <h4>{t.diffTitle}</h4><p data-testid="draft-diff-restart">{t.diffRestartAll}</p>
    {!changed.length&&<p data-testid="draft-diff-none">{t.diffNone}</p>}
    <ul>{changed.map((i,n)=><li key={n} data-kind={i.kind} data-ue={i.ueId}>
      <strong>{kindLabel[i.kind]}</strong> {i.ueId}
      {i.kind==='modified'&&i.fields&&<small> · {i.fields.map(f=>t.fieldNames[f]??f).join('、')}</small>}
      {i.kind==='reattach'&&<small> · {i.baseGnbId} → {i.targetGnbId} · {t.diffInterrupt}</small>}
      {i.kind==='baseline_unknown'&&<small> · {t.diffBaseUnknown}</small>}
    </li>)}</ul>
  </section>
}

/** Reads the diff whenever the draft revision changes. Only meaningful in EDITING after a round ran. */
export function useDraftDiff(catalog:DemandCatalog|null,runId:string|undefined,revision:string|undefined,baseRoundId:string|null|undefined,saved:boolean){
  const [diff,setDiff]=useState<DraftDiff|null>(null)
  useEffect(()=>{
    setDiff(null)
    if(!catalog||!runId||!baseRoundId||runId===baseRoundId||!saved)return
    const abort=new AbortController()
    readDraftDiff(catalog,runId,baseRoundId,abort.signal).then(value=>{if(!abort.signal.aborted)setDiff(value)},()=>{})
    return()=>abort.abort()
  },[catalog,runId,revision,baseRoundId,saved])
  return diff
}
