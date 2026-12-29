import { observationFresh, segmentState, type ServicePath } from '../services/observability'

const amount = (value: number | null | undefined, unit: string) => value == null ? '—' : `${Number(value.toFixed(unit==='Mbps'?3:2))} ${unit}`
const stateText = { verified: '已驗證', configured: '已配置', unknown: '無目前證據' } as const

/** 單一服務路徑摘要；數值都是端到端量測，不代表任何一段。 */
export function RouteCard({ path, segment, now, name, onClose, onDetail }: {
  path: ServicePath; segment: number | null; now: number; name: (id: string | null) => string; onClose?: () => void; onDetail?: () => void
}) {
  const traffic = path.traffic && observationFresh(path.traffic, now) ? path.traffic : null
  const up = (traffic?.ulMbps ?? 0)>0, down = (traffic?.dlMbps ?? 0)>0
  const arrow = up ? down ? '↔' : '→' : down ? '←' : '—'
  const gnb = path.actualGnbId ?? path.expectedGnbId ?? path.segments[0]?.toId ?? null
  const ue = path.ueId ?? path.segments[0]?.fromId?.replace(/^resident\//, '') ?? '—'
  const endpoints = [ue, name(gnb)+(path.actualGnbId ? '' : '（預期）'), path.upfId ?? 'UPF 未知', 'App · '+name(path.application?.siteId ?? null)]
  return <div className="route-card" role="region" aria-label="服務路徑明細">
    <header>
      <strong>{ue} · 服務路徑</strong>
      {onDetail && <button type="button" onClick={onDetail}>UE 詳情</button>}
      {onClose && <button type="button" onClick={onClose} aria-label="取消選取路徑">×</button>}
    </header>
    <ol>{path.segments.map((s, i) => <li key={i} aria-current={i === segment || undefined}>
      <b>{s.interface === 'access' ? '接取' : s.interface}</b>
      <span>{endpoints[i]} {arrow} {endpoints[i+1]}</span>
      <small>{stateText[segmentState(s, now)]}</small>
    </li>)}</ol>
    <p className="route-card-note">{traffic ? '端到端實收 · 非逐段量測' : '等待有效的接收量測'}</p>
    <dl>
      <div><dt data-direction="ul">↑ 上傳 UL</dt><dd>{amount(traffic?.ulMbps, 'Mbps')}</dd></div>
      <div><dt data-direction="dl">↓ 下載 DL</dt><dd>{amount(traffic?.dlMbps, 'Mbps')}</dd></div>
      <div><dt>RTT P95</dt><dd>{amount(traffic?.rttP95Ms, 'ms')}</dd></div>
      <div><dt>UDP echo 遺失</dt><dd>{amount(traffic?.lossPercent, '%')}</dd></div>
      {traffic?.ulLossPercent != null && <div><dt>上傳資料丟包</dt><dd>{amount(traffic.ulLossPercent, '%')}</dd></div>}
      {traffic?.dlLossPercent != null && <div><dt>下載資料丟包</dt><dd>{amount(traffic.dlLossPercent, '%')}</dd></div>}
    </dl>
  </div>
}
