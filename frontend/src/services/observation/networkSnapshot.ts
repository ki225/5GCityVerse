import type { FlowEdgeState, NetworkMetrics, NetworkSnapshot, SliceStatus } from '../../types'

export function normalizeNetworkSnapshot(
  value: unknown,
  fallbackMetrics: NetworkMetrics,
  fallbackSlices: SliceStatus[]
): NetworkSnapshot {
  const raw = isRecord(value) ? value : {}
  const metrics = isRecord(raw.metrics)
    ? { ...fallbackMetrics, ...raw.metrics } as unknown as NetworkMetrics
    : fallbackMetrics
  const slices = Array.isArray(raw.slices) ? raw.slices as SliceStatus[] : fallbackSlices
  const timestamp = finiteNumber(raw.timestamp, Date.now())
  const edges = Array.isArray(raw.edges)
    ? raw.edges.map((edge, index) => normalizeEdge(edge, index)).filter((edge): edge is FlowEdgeState => Boolean(edge))
    : []

  return {
    id: String(raw.id || `snapshot-${timestamp}`),
    timestamp,
    source: String(raw.source || metrics.dataSource || 'unknown'),
    metrics,
    slices,
    edges,
  }
}

function normalizeEdge(value: unknown, index: number): FlowEdgeState | null {
  if (!isRecord(value)) return null
  const sourceNodeId = String(value.sourceNodeId || value.source || '')
  const targetNodeId = String(value.targetNodeId || value.target || '')
  if (!sourceNodeId || !targetNodeId) return null
  const throughputMbps = finiteNumber(value.throughputMbps ?? value.bandwidthMbps)
  const uplinkMbps = finiteNumber(value.uplinkMbps, throughputMbps / 2)
  const downlinkMbps = value.downlinkMbps === null
    ? undefined
    : finiteNumber(value.downlinkMbps, Math.max(throughputMbps - uplinkMbps, 0))
  return {
    id: String(value.id || `${sourceNodeId}-${targetNodeId}-${index}`),
    sourceNodeId,
    targetNodeId,
    sliceType: String(value.sliceType || 'eMBB') as FlowEdgeState['sliceType'],
    plane: value.plane === 'control' ? 'control' : 'user',
    protocol: value.protocol ? String(value.protocol) : undefined,
    scenario: value.scenario ? String(value.scenario) : undefined,
    active: value.active === true || throughputMbps > 0,
    throughputMbps,
    uplinkMbps,
    downlinkMbps,
    latencyMs: optionalFiniteNumber(value.latencyMs),
    packetLossPercent: optionalFiniteNumber(value.packetLossPercent),
    upfCongestionPercent: finiteNumber(value.upfCongestionPercent),
    fiveQi: finiteNumber(value.fiveQi) || undefined,
    evidenceCount: finiteNumber(value.evidenceCount) || undefined,
    lastObservedAt: value.lastObservedAt ? String(value.lastObservedAt) : undefined,
    lastObservedEpochMillis: finiteNumber(value.lastObservedEpochMillis) || undefined,
    qosFlows: Array.isArray(value.qosFlows) ? value.qosFlows as FlowEdgeState['qosFlows'] : undefined,
  }
}

function finiteNumber(value: unknown, fallback = 0): number {
  const numberValue = Number(value)
  return Number.isFinite(numberValue) ? numberValue : fallback
}

function optionalFiniteNumber(value: unknown): number | undefined {
  if (value === null || value === undefined || value === '') return undefined
  const numberValue = Number(value)
  return Number.isFinite(numberValue) ? numberValue : undefined
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return Boolean(value && typeof value === 'object')
}
