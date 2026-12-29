import {failedMetricLabels,type RoundVerdict} from '../../../onprem/services/evidence/roundObservability'

export function VerdictSummary({verdict}:{verdict:RoundVerdict}){
  const {counts,perUe}=verdict
  const issue=perUe.find(d=>d.verdict==='not_met')
  return <span>達標 {counts.met}　未達標 {counts.not_met}　待判定 {counts.undecided}
    {issue&&<strong> · {issue.ueId} {issue.failedMetrics?.map(k=>failedMetricLabels[k]).join('、')}</strong>}</span>
}
