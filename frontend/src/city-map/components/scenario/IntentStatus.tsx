import type {RoundObservability} from '../../../onprem/services/evidence/roundObservability'

const lifecycle:Record<string,string>={RECEIVED:'已接收',EVALUATING:'評估中',FULFILLING:'履行中',FULFILLED:'已履行',
  DEGRADED:'品質退化',SUSPENDED:'已暫停',TERMINATED:'已終止'}
const reasons:Record<string,string>={insufficient_samples:'樣本不足',missing_target_definition:'目標定義缺失',
  no_measurement:'尚無量測',stale_measurement:'量測過期',target_missed:'未達目標',targets_missed:'仍有目標未達',
  receiver_mismatch:'接收端與契約不符',incomplete_scope:'未涵蓋全部需求',awaiting_confirmation:'待確認',
  budget_exhausted:'自動輪數已用完',human_handoff:'需人工處理',operator_control:'由操作員控制',
  operator_pause:'操作員已暫停協商',
  recovery_not_confirmed:'退化未持續',policy_unavailable:'目前無協商權限',not_running:'未執行'}
const states={met:'達標',not_met:'未達標',undecided:'待驗證'}
const reason=(key:string)=>reasons[key]??key
const stamp=(s:string|null)=>s?new Date(s).toLocaleString('zh-TW',{hour12:false}):'—'

export function IntentStatus({data,demandId}:{data:RoundObservability;demandId:string}){
  const report=data.intentReport
  if(!report)return null
  const child=report.children?.[demandId]
  const recovery=report.recovery
  return <details className="board-decision">
    <summary>意圖報告 · {lifecycle[data.intentLifecycleState??'']??'狀態未知'} ·
      {report.fulfilmentStatus==='FULFILLED'?' 已履行':' 尚未確認履行'}</summary>
    <p>{report.contractIntentId??'無已鎖定的契約'} · {report.reasonCodes?.map(reason).join('、')}</p>
    {recovery&&<p>退化重協商 · {recovery.demandId} · {recovery.status} {recovery.reasonCode&&reason(recovery.reasonCode)}
      <small>　達標 {stamp(recovery.fulfilledAt)} → 退化 {stamp(recovery.degradedAt)} · {recovery.targetIds.join('、')} {recovery.decisionId}</small></p>}
    {!child?<p>無此需求的分項報告。</p>:<>
      <p>子意圖 {child.intentId} · 期望 {child.expectationId} · {states[child.measurementState]} {child.reasonCodes.map(reason).join('、')}</p>
      <div className="board-table"><table>
        <thead><tr><th>目標</th><th>要求</th><th>實測</th><th>證據窗口與樣本數</th><th>結果</th></tr></thead>
        <tbody>{child.targets.map(t=><tr key={t.targetId}>
          <td>{t.targetId}<small>{t.metric}</small></td><td>{t.threshold==null?'—':(t.comparator==='lte'?'≤ ':'≥ ')+t.threshold+' '+t.unit}</td>
          <td>{t.evidence.value??'—'}</td><td>{stamp(t.evidence.windowFrom)} → {stamp(t.evidence.windowTo)}
            <small>{t.evidence.sampleCount} 筆 · 至少 {t.evidence.minimumSamples} 筆</small></td>
          <td data-alert={t.measurementState!=='met'}>{states[t.measurementState]} {t.reasonCode&&reason(t.reasonCode)}</td>
        </tr>)}</tbody>
      </table></div>
    </>}
  </details>
}
