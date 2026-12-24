import {useEffect,useRef,useState} from 'react'
import {workspaceMessage} from '../../../i18n/terms'
import {previewIntentDraft,WorkspaceError,type DemandCatalog,type IntentPreview,type IntentOptions} from '../../../services/intent/cityDemandWorkspace'
import {formatRate} from '../../domain/rateFormat'
import type {CityDemandWorkspaceModel} from '../../domain/cityDemandWorkspaceModel'

const labels:Record<string,string>={ueId:'UE',serviceId:'服務','traffic.profileId':'流量設定',
  'traffic.loadParameters.targetSendRateBps':'傳送速率',qualityLevel:'品質',continuityRequirement:'連線',priority:'優先權'}
const metrics:Record<string,string>={app_received_bps:'接收速率',app_rtt_ms:'往返延遲',app_probe_loss_ratio:'探測封包遺失率'}
const axes={xMin:'X 下限',xMax:'X 上限',yMin:'Y 下限',yMax:'Y 上限'} as const

function intentOptions(form:FormData):IntentOptions {
  const context:NonNullable<IntentOptions['context']>={}
  const read=(key:string)=>String(form.get(key)??'').trim()
  if(read('ueIds'))context.ueIds=read('ueIds').split(/[、,，]/).map(id=>id.trim())
  if(Object.keys(axes).some(read)){
    const [xMin,xMax,yMin,yMax]=Object.keys(axes).map(key=>read(key)?Number(read(key)):NaN)
    if(!(xMin<xMax&&yMin<yMax))throw new Error('請填寫四個座標，且下限須小於上限。')
    context.area={xMin,xMax,yMin,yMax}
  }
  for(const key of ['admitFrom','admitUntil'] as const){
    if(read(key))context[key]=new Date(read(key)).toISOString()
  }
  if(context.admitFrom&&context.admitUntil&&context.admitFrom>=context.admitUntil)throw new Error('截止時間須晚於開始時間。')
  return {context:Object.keys(context).length?context:undefined,preferences:form.has('suggestRate')?['targetSendRateBps']:undefined}
}

function FeasibilityResult({result}:{result:IntentPreview['feasibility']}){
  const label={feasible:'可行',infeasible:'不可行',unknown:'尚無法確認'}
  return <div className={result.status==='feasible'?'text-emerald-800':'text-amber-900'}>
    <p>啟動可行性 · {label[result.status]} · <time dateTime={result.checkedAt}>{new Date(result.checkedAt).toLocaleString('zh-TW')}</time></p>
    {result.reasons.map(reason=><p key={reason}>{workspaceMessage(reason)}</p>)}
    <p>僅供預覽，啟動前會再次檢查。</p>
  </div>
}

function IntentTargets({expectations}:{expectations:IntentPreview['expectations']}){
  return <>{expectations.map(({expectationObject:scope,expectationTargets})=>
    <div key={scope.demandId} className="space-y-1 rounded bg-emerald-50 p-2">
      <p className="font-semibold">{scope.ueId} · {scope.serviceId} 的驗證目標</p>
      {expectationTargets.map(t=><p key={t.targetId} title={t.measurementDefinitionRef}>
        {metrics[t.metric]??t.metric}（{t.direction} · {t.statistic}）{t.comparator==='gte'?'≥':'≤'}{' '}
        {t.unit==='ratio'?t.threshold.toLocaleString('zh-TW',{style:'percent',maximumFractionDigits:10}):`${t.threshold} ${t.unit}`} · {t.windowMs} ms 視窗
      </p>)}
    </div>)}</>
}

export function IntentDraftEditor({catalog,model}:{catalog:DemandCatalog;model:CityDemandWorkspaceModel}){
  const [text,setText]=useState(''),[error,setError]=useState('')
  const [preview,setPreview]=useState<IntentPreview|null>(null)
  const [loading,setLoading]=useState(false)
  const request=useRef<AbortController|null>(null)
  useEffect(()=>()=>request.current?.abort(),[])
  const capabilities=catalog.ihfCapabilities
  if(!capabilities)return null
  const {textExample,profiles,maxTextLength}=capabilities
  const offer=preview?.recommendation
  const proposal=offer??preview
  function edit(value:string){
    request.current?.abort()
    setText(value);setPreview(null);setError('');setLoading(false)
  }
  async function read(form:HTMLFormElement){
    let options:IntentOptions
    try{options=intentOptions(new FormData(form))}
    catch(e){setError(e instanceof Error?e.message:'請檢查區域與時段。');return}
    const controller=new AbortController()
    request.current=controller
    setLoading(true);setError('');setPreview(null)
    try{
      const result=await previewIntentDraft(catalog,text.trim(),controller.signal,options)
      if(!controller.signal.aborted)setPreview(result)
    }catch(e){
      if(!controller.signal.aborted)setError(e instanceof WorkspaceError&&e.code!=='workspace_http_error'
        ?workspaceMessage(e.code):'無法預覽，請確認 UE、服務與流量設定符合目前的城市目錄。')
    }finally{if(!controller.signal.aborted)setLoading(false)}
  }
  return <details className="space-y-2 rounded-lg border border-slate-200 p-2 text-xs">
    <summary className="cursor-pointer font-semibold text-emerald-800">用中文描述需求</summary>
    {textExample&&<div className="space-y-1 rounded bg-slate-50 p-2">
      <p className="break-words">{textExample}</p>
      <button type="button" className="min-h-8 font-semibold text-emerald-800 disabled:opacity-40"
        disabled={!model.editable()} onClick={()=>edit(textExample)}>套用例句</button>
    </div>}
    <details className="space-y-1 break-words">
      <summary className="cursor-pointer">查看本市可用的服務與速率</summary>
      <p>連線要求 · {catalog.continuityRequirements?.join('、')}</p>
      {profiles.map(({service,qualities,profile,range})=><p key={JSON.stringify([service,profile])}>
        {service} · {profile} · {qualities.join('、')} · {range?`${formatRate(range.minBps)} 至 ${formatRate(range.maxBps)}，每步 ${formatRate(range.stepBps)}`:'不可調整速率'}
      </p>)}
    </details>
    <label className="block">需求內容
      <textarea rows={3} maxLength={maxTextLength} value={text} disabled={!model.editable()} onChange={e=>edit(e.target.value)}
        className="mt-1 w-full rounded border p-2 text-sm" placeholder="請讓 UE 使用服務，流量設定、傳送速率、品質與連線要求"/>
    </label>
    <form className="space-y-2" onChange={()=>edit(text)} onSubmit={e=>{e.preventDefault();void read(e.currentTarget)}}>
      <fieldset disabled={!model.editable()}>
        {capabilities.suggestRate&&<label className="mb-2 block">
          <input type="checkbox" name="suggestRate" className="mr-1"/>允許建議替代傳送速率（須另行確認）
        </label>}
        <details className="space-y-2">
          <summary className="cursor-pointer">限制 UE 群組、區域與啟動時段（選填）</summary>
          <label className="block">UE 群組須與需求一致
            <input name="ueIds" className="mt-1 w-full rounded border p-1" placeholder="以頓號分隔，例如 ue1、ue2"/>
          </label>
          {catalog.bounds&&<div className="grid grid-cols-2 gap-2">
            {(Object.keys(axes) as (keyof typeof axes)[]).map(key=><label key={key}>{axes[key]}（公尺）
              <input type="number" step="any" name={key} placeholder={String(catalog.bounds?.[key])}
                className="mt-1 w-full rounded border p-1"/>
            </label>)}
          </div>}
          <p>依本機時間限制啟動時機，不會自動排程。</p>
          <label className="block">開始（含）<input type="datetime-local" name="admitFrom" className="mt-1 w-full rounded border p-1"/></label>
          <label className="block">截止（不含）<input type="datetime-local" name="admitUntil" className="mt-1 w-full rounded border p-1"/></label>
        </details>
      </fieldset>
      <button type="submit" disabled={!model.editable()||loading||!text.trim()}
        className="min-h-9 rounded border px-3 disabled:opacity-40">{loading?'解析中…':'預覽需求'}</button>
    </form>
    {error&&<p role="alert" className="text-red-700">{error}</p>}
    {preview&&proposal&&<div role="status" className="space-y-2 break-words">
      <FeasibilityResult result={preview.feasibility}/>
      {offer&&<>
        <p className="font-semibold">替代傳送速率建議</p>
        <FeasibilityResult result={offer.feasibility}/>
      </>}
      {proposal.demands.map(d=><div key={d.demandId} className="font-semibold">{d.ueId} · {d.serviceId} · {d.traffic.profileId} · 傳送 {formatRate(d.traffic.loadParameters.targetSendRateBps)} · {d.qualityLevel} · {d.continuityRequirement}</div>)}
      <IntentTargets expectations={proposal.expectations}/>
      {Object.keys(preview.origin.fieldSources).length>0&&<details><summary className="cursor-pointer">核對欄位來源</summary>
        {Object.entries(preview.origin.fieldSources).map(([field,source])=><p key={field}>{labels[field]??field} · {source}</p>)}
      </details>}
      {preview.clarifications.length>0&&<ul className="list-disc space-y-1 pl-4 text-amber-900">
        {preview.clarifications.map(({field,question})=><li key={field}>{labels[field]??field} · {question}</li>)}
      </ul>}
      {!preview.ready&&!offer?<p>請修正需求後重新預覽。</p>:<>
        <p>UE、服務、流量設定、品質、連線與確認後的傳送速率會鎖定，修改須另建草稿。</p>
        <p>{model.editable()&&!model.canCreateIntent()?'請先儲存手動編輯的需求。':'建立新草稿會保留舊稿，不會啟動情境。'}</p>
        <button type="button" disabled={!model.canCreateIntent()}
          onClick={()=>void model.createIntent(offer?{...preview,...offer,acceptRecommendation:offer.id,ready:true}:preview)}
          className="min-h-9 rounded bg-emerald-700 px-3 font-semibold text-white disabled:opacity-40">
          {offer?'接受建議速率並建立新草稿':'建立新草稿'}
        </button>
      </>}
    </div>}
  </details>
}
