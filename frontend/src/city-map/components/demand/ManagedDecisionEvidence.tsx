import { api, withQuery } from '../../../services/apiPaths'
import { apiBaseUrl } from '../../../services/runtimeConfig'
import { terms } from '../../../i18n/terms'
import type { DiscussionQosReadback, DiscussionView } from '../../../services/intent/discussion'

const dates = new Intl.DateTimeFormat('zh-TW', { dateStyle: 'short', timeStyle: 'medium' })
const kbps = new Intl.NumberFormat('zh-TW')
const mbps = new Intl.NumberFormat('zh-TW', { minimumFractionDigits: 3, maximumFractionDigits: 3 })

function EvidenceTime({ seconds }: { seconds: number }) {
  const date = new Date(seconds * 1000)
  return <time dateTime={date.toISOString()}>{dates.format(date)}</time>
}

function Readback({ evidence }: { evidence: DiscussionQosReadback }) {
  const { operationId, pduSessionId, readbackAt, beforeAmbrKbps, afterAmbrKbps, receiverComparison } = evidence
  return <li className="space-y-1 rounded border p-2" data-testid="managed-qos-readback">
    <p className="font-semibold">流量限制設定 · 資料連線 {pduSessionId}</p>
    <p className="break-all">動作 {operationId} · <EvidenceTime seconds={readbackAt}/></p>
    <dl className="grid grid-cols-2 gap-x-3">
      <div><dt>上行 AMBR</dt><dd>{kbps.format(beforeAmbrKbps.ul)} → {kbps.format(afterAmbrKbps.ul)} kbps</dd></div>
      <div><dt>下行 AMBR</dt><dd>{kbps.format(beforeAmbrKbps.dl)} → {kbps.format(afterAmbrKbps.dl)} kbps</dd></div>
    </dl>
    {receiverComparison ? <div data-testid="managed-receiver-comparison">
      <p className="font-semibold">接收速率比較</p>
      <ul>{receiverComparison.rates.map(rate=><li key={rate.metric}>
        {rate.metric==='ul_throughput'?'上傳':'下載'}{terms.receiverRate} {mbps.format(rate.beforeBps/1e6)} → {mbps.format(rate.afterBps/1e6)} Mbps
      </li>)}</ul>
      <p>基準收束 <EvidenceTime seconds={receiverComparison.baselineClosedAt}/> · 後測 <EvidenceTime seconds={receiverComparison.observedAt}/></p>
      <p className="break-all">後測 {receiverComparison.observationId}</p>
    </div> : <p>等待可對照的接收端前後量測。</p>}
  </li>
}

export function ManagedDecisionEvidence({ view }: { view: DiscussionView }) {
  const provenance = view.modelProvenance ?? []
  const readbacks = view.qosReadbacks ?? []
  const operation = view.managedPlan?.operationId ?? view.systemAuthorization?.operationId
  if (!provenance.length && !readbacks.length && !operation) return null

  const models = [...new Set(provenance.flatMap(row=>row.reportedModel?[row.reportedModel]:[]))]
  return <details aria-label="決策與量測紀錄" className="space-y-2" data-testid="managed-decision-evidence"><summary>決策與量測紀錄</summary>
    {models.length>0&&<p>API 回覆模型 {models.join('、')}</p>}
    {operation&&<p className="break-all">正式操作 <a className="underline" href={apiBaseUrl()+withQuery(api.operation,{operationId:operation})}>{operation}</a></p>}
    {provenance.length>0&&<details><summary>模型回覆識別碼</summary><ul>{provenance.map(row=><li key={row.responseId} className="break-all">
      {row.role} · {row.phase} · {row.responseId}{!row.reportedModel&&row.requestedModel&&` · 請求模型 ${row.requestedModel}`}
    </li>)}</ul></details>}
    {readbacks.length>0&&<ul className="space-y-2">{readbacks.map(row=><Readback key={row.operationId} evidence={row}/>)}</ul>}
  </details>
}
