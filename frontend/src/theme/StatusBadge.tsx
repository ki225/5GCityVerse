import { statusMeta, type NetworkStatus } from './status'

export function StatusDot({ status, marker=false }: { status: NetworkStatus; marker?:boolean }) {
  const meta = statusMeta[status]
  return <span role="img" aria-label={meta.label} title={meta.label} data-status={status}
    className="city-status-dot" style={{ color: meta.color, backgroundColor: meta.background }}>
    {!marker && <span aria-hidden="true">{meta.icon}</span>}
  </span>
}

export function StatusBadge({ status, label = statusMeta[status].label }: {status: NetworkStatus; label?: string}) {
  const meta = statusMeta[status]
  return <span className="city-status-badge" style={{ color: meta.color, backgroundColor: meta.background }}>
    <StatusDot status={status}/>{label}
  </span>
}
