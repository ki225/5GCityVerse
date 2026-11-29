import type { ServiceIntentView } from '../../../services/intent/intents'
import { factRecord, rateLabel, truthLabel } from '../../services/evidence/demoPresentation'

const names: Record<string,string> = {update_qos:'調整流量政策',resize_nf:'調整網元 CPU／RAM',add_upf:'增加 UPF',place_nf:'部署網元',
  assign_sessions:'分配連線',provision_node:'配置節點',drain_and_remove:'排空並回收',place_application:'部署應用',remove_application:'移除應用',
  drain_application:'排空應用',bind_application_endpoint:'綁定應用路徑',drain_application_endpoint:'排空應用路徑',reestablish_sessions:'重建連線',
  start_service_flows:'啟動服務流量',stop_service_flows:'停止服務流量'}
const numeric=(v:unknown,max:number):v is number=>typeof v==='number'&&Number.isFinite(v)&&v>=0&&v<=max
function Configuration({value,kind}:{value:unknown;kind:string}){
  const v=factRecord(value)
  if(kind==='update_qos'){
    const ul=factRecord(v.uplink_bps),dl=factRecord(v.downlink_bps)
    const range=(r:Record<string,unknown>)=>numeric(r.min,500e6)&&numeric(r.max,500e6)&&r.min<=r.max ? r.min===r.max?rateLabel(r.min):`${rateLabel(r.min)}–${rateLabel(r.max)}`:'未確認'
    return <span>每連線 UL {range(ul)}／DL {range(dl)}；連線數 {Number.isSafeInteger(v.session_count)&&numeric(v.session_count,1500)?String(v.session_count):'未確認'}</span>
  }
  if(kind==='resize_nf')return <span>{(['requests','limits'] as const).map((category,i)=>{
    const r=factRecord(v[category])
    return <span className="block" key={category}>{i===0?'請求資源':'資源上限'}：CPU {numeric(r.cpu_mcpu,1e6)?`${r.cpu_mcpu} mCPU`:'未確認'}／RAM {numeric(r.memory_mib,2**30)?`${r.memory_mib} MiB`:'未確認'}</span>
  })}</span>
  return <span>此動作尚無可公開確認的配置數值。</span>
}

/** Fixed labels and bounded numbers; no native selector or arbitrary payload rendering. */
export function PublicActionSummary({intent}:{intent:ServiceIntentView|null|undefined}){
  const operation=intent?.latest_operation
  const dto=factRecord(operation?.public_actions)
  const valid=operation&&intent&&operation.intent_id===intent.intent_id&&operation.revision===intent.revision
    &&dto.schema==='cityverse.public-actions/v1'&&dto.operation_id===operation.operation_id
    &&dto.intent_id===operation.intent_id&&dto.intent_revision===operation.revision&&dto.historical===true&&Array.isArray(dto.steps)&&dto.steps.length<=32
  if(!valid)return <p className="mt-2 text-sm text-slate-500">尚無可確認的安全動作摘要；不由安裝布林值推算配置。</p>
  const steps=(dto.steps as unknown[]).map(factRecord).filter(s=>typeof s.kind==='string'&&Object.prototype.hasOwnProperty.call(names,s.kind))
  if(!steps.length)return <p className="mt-2 text-sm">計畫維持現有配置；服務達標另行驗證。</p>
  return <ul className="mt-2 space-y-2 text-xs" data-testid="public-action-summary">{steps.map((s,i)=>{
    const linked=typeof s.publicStepRef==='string'&&/^step-sha256:[a-f0-9]{64}$/.test(s.publicStepRef)
    const nf=typeof s.nf_type==='string'&&['AMF','SMF','UPF','PCF','UDM','UDR','AUSF','NSSF'].includes(s.nf_type)?s.nf_type:'未確認'
    const site=typeof s.site_tier==='string'&&['edge','distributed','central'].includes(s.site_tier)?s.site_tier:'未確認'
    const states:Record<string,string>={applying:'套用中',installation_confirmed:'安裝已確認',effect_verified:'效果已驗證',compensating:'還原中',compensated:'已還原',released:'已釋放',recovery_required:'需要恢復'}
    const state=linked&&typeof s.receipt_state==='string'&&Object.prototype.hasOwnProperty.call(states,s.receipt_state)?states[s.receipt_state]:'未確認'
    return <li key={linked?String(s.publicStepRef):i} className="rounded-lg border border-slate-200 p-3"><b>步驟 {i+1} · {names[String(s.kind)]}</b>
      <p>提案：<Configuration value={s.proposal} kind={String(s.kind)}/></p>
      <p>計畫驗證：{truthLabel(linked?s.validated:null,'已通過','未通過')}；安裝讀回：{truthLabel(linked?s.installation_verified:null)}</p>
      <p>相應收據：{state}</p>
      <p>原生讀回（歷史）：<Configuration value={linked?s.installed:null} kind={String(s.kind)}/></p>
      <p>網元種類：{nf}；配置站點層級：{site}</p>
      <p className="text-slate-500">歷史讀回不代表目前仍生效，服務效果另行驗證。</p>
    </li>
  })}</ul>
}
