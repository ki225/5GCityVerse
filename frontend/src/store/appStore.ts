import { create } from 'zustand'
import type {
  ComponentPods,
  Free5gcStatus,
  NetworkMetrics,
  NetworkSnapshot,
  PacketFlow,
  RuntimeStatus,
  SliceStatus,
} from '../types'
import { normalizeNetworkSnapshot } from '../services/observation/networkSnapshot'

interface AppState {
  // Network slices
  slices: SliceStatus[]

  // Pod / K8s state
  pods: ComponentPods[]

  // Metrics
  metrics: NetworkMetrics | null
  metricsHistory: NetworkMetrics[]

  agentLog: string[]

  // D3 packet flows
  packetFlows: PacketFlow[]
  networkSnapshot: NetworkSnapshot | null
  previousNetworkSnapshot: NetworkSnapshot | null
  snapshotTransitionStartedAt: number

  // free5GC live status
  free5gcStatus: Free5gcStatus | null
  runtimeStatus: RuntimeStatus | null

  // WebSocket connectivity
  wsConnected: boolean
  runtimeBusy: boolean

  // Actions
  updateMetrics: (m: NetworkMetrics) => void
  appendAgentLog: (msg: string) => void
  setFree5gcStatus: (status: Free5gcStatus) => void
  setRuntimeStatus: (status: RuntimeStatus | null) => void
  setWsConnected: (v: boolean) => void
  setRuntimeBusy: (v: boolean) => void
}

const DEFAULT_SLICES: SliceStatus[] = [
  { sst: 1, type: 'eMBB',  sd: '000001', load: 0, sessions: 0, trend: 'stable' },
  { sst: 2, type: 'URLLC', sd: '000002', load: 0, sessions: 0, trend: 'stable' },
  { sst: 3, type: 'mMTC',  sd: '000004', load: 0, sessions: 0, trend: 'stable' },
  { sst: 4, type: 'V2X',   sd: '000005', load: 0, sessions: 0, trend: 'stable' },
]

const DEFAULT_PODS: ComponentPods[] = [
  { component: 'UPF',  pods: [], desired: 0 },
  { component: 'AMF',  pods: [], desired: 0 },
  { component: 'SMF',  pods: [], desired: 0 },
  { component: 'NEF',  pods: [], desired: 0 },
  { component: 'PCF',  pods: [], desired: 0 },
  { component: 'NSSF', pods: [], desired: 0 },
  { component: 'NRF',  pods: [], desired: 0 },
  { component: 'UDR',  pods: [], desired: 0 },
  { component: 'AUSF', pods: [], desired: 0 },
  { component: 'IPERF3', pods: [], desired: 0 },
]

function defaultMetrics(): NetworkMetrics {
  return {
    upfCpuPercent: 0,
    upfPodCount: 0,
    amfPodCount: 0,
    gtpPacketsPerSec: 0,
    pduSessionCount: 0,
    latencyMs: 0,
    throughputMbps: 0,
    timestamp: Date.now(),
    dataSource: 'unavailable',
    podComponents: DEFAULT_PODS,
  }
}

function normalizeMetrics(metrics: Partial<NetworkMetrics> | undefined): NetworkMetrics {
  const fallback = defaultMetrics()
  const merged = { ...fallback, ...(metrics || {}) }
  return {
    ...merged,
    upfCpuPercent: Number(merged.upfCpuPercent || 0),
    upfPodCount: Number(merged.upfPodCount || 0),
    amfPodCount: Number(merged.amfPodCount || 0),
    gtpPacketsPerSec: Number(merged.gtpPacketsPerSec || 0),
    pduSessionCount: merged.pduSessionCount === null ? null : Number(merged.pduSessionCount || 0),
    latencyMs: Number(merged.latencyMs || 0),
    throughputMbps: Number(merged.throughputMbps || 0),
    timestamp: Number(merged.timestamp || Date.now()),
  }
}

function withResidentProbe(metrics: NetworkMetrics): NetworkMetrics {
  if (metrics.ueTunProbe) return metrics
  const sample = [...(metrics.scenarioTraffic ?? [])].reverse().find((item) =>
    (item.scenario === 'web_browsing' || item.scenario === 'residential')
      && item.bearerReady === true
      && typeof item.throughputMbps === 'number'
      && Number.isFinite(item.throughputMbps)
      && item.throughputMbps > 0)
  if (!sample) return metrics
  return {
    ...metrics,
    ueTunProbe: {
      ready: true,
      interface: 'ueTun0',
      throughputMbps: sample.throughputMbps!,
      measurementSource: 'resident-tun-iperf3',
    },
  }
}

function normalizeSlices(slices: SliceStatus[] | undefined): SliceStatus[] {
  if (!Array.isArray(slices)) return DEFAULT_SLICES
  const bySst = new Map(slices.map((slice) => [slice.sst, slice]))
  return DEFAULT_SLICES.map((fallback) => ({ ...fallback, ...(bySst.get(fallback.sst) || {}) }))
}

function syncComponentCount(pods: ComponentPods[], component: string, count: number): ComponentPods[] {
  const safeCount = Math.max(Math.floor(count || 0), 0)
  return pods.map((c) => {
    if (c.component !== component) return c
    return { ...c, desired: safeCount }
  })
}

function syncPodsFromMetrics(pods: ComponentPods[], metrics: NetworkMetrics): ComponentPods[] {
  return syncComponentCount(
    syncComponentCount(pods, 'UPF', metrics.upfPodCount),
    'AMF',
    metrics.amfPodCount
  )
}

function mergePodComponents(podComponents: ComponentPods[] | undefined, metrics: NetworkMetrics): ComponentPods[] {
  if (!podComponents) return syncPodsFromMetrics(DEFAULT_PODS, metrics)
  const byComponent = new Map(podComponents.map((component) => [component.component, component]))
  const defaults = DEFAULT_PODS.map((fallback) => {
    const actual = byComponent.get(fallback.component)
    if (!actual) return { ...fallback }
    return {
      component: actual.component,
      pods: actual.pods,
      desired: actual.pods.filter((pod) => pod.phase === 'Running').length,
    }
  })
  const extras = podComponents
    .filter((component) => component.component !== 'UNKNOWN' && !DEFAULT_PODS.some((fallback) => fallback.component === component.component))
    .map((component) => ({
      component: component.component,
      pods: component.pods,
      desired: component.pods.filter((pod) => pod.phase === 'Running').length,
    }))
  return [...defaults, ...extras]
}

function packetFlowsFromSnapshot(snapshot: NetworkSnapshot | null): PacketFlow[] {
  return snapshot?.edges.map((edge) => ({
    id: edge.id,
    sourceNodeId: edge.sourceNodeId,
    targetNodeId: edge.targetNodeId,
    sliceType: edge.sliceType,
    plane: edge.plane,
    protocol: edge.protocol,
    scenario: edge.scenario,
    active: edge.active,
    bandwidthMbps: edge.throughputMbps,
    throughputMbps: edge.throughputMbps,
    uplinkMbps: edge.uplinkMbps,
    downlinkMbps: edge.downlinkMbps,
    latencyMs: edge.latencyMs,
    fiveQi: edge.fiveQi,
    evidenceCount: edge.evidenceCount,
    lastObservedAt: edge.lastObservedAt,
    lastObservedEpochMillis: edge.lastObservedEpochMillis,
    packetLossPercent: edge.packetLossPercent,
    upfCongestionPercent: edge.upfCongestionPercent,
    qosFlows: edge.qosFlows,
  })) ?? []
}

export const useAppStore = create<AppState>((set) => ({
  slices: DEFAULT_SLICES,
  pods: DEFAULT_PODS,
  metrics: null,
  metricsHistory: [],
  agentLog: [],
  packetFlows: [],
  networkSnapshot: null,
  previousNetworkSnapshot: null,
  snapshotTransitionStartedAt: 0,
  free5gcStatus: null,
  runtimeStatus: null,
  wsConnected: false,
  runtimeBusy: false,

  updateMetrics: (m) =>
    set((state) => {
      const metrics = normalizeMetrics(m)
      return {
        metrics,
        metricsHistory: [...state.metricsHistory.slice(-59), metrics],
        pods: metrics.podComponents ? mergePodComponents(metrics.podComponents, metrics) : syncPodsFromMetrics(state.pods, metrics),
      }
    }),

  appendAgentLog: (msg) =>
    set((state) => ({ agentLog: [...state.agentLog.slice(-99), msg] })),

  setFree5gcStatus: (status) =>
    set((state) => {
      if (status?.connected === false) {
        const metrics = defaultMetrics()
        return {
          free5gcStatus: { ...status, metrics, slices: DEFAULT_SLICES },
          metrics,
          metricsHistory: [...state.metricsHistory.slice(-59), metrics],
          slices: DEFAULT_SLICES,
          pods: DEFAULT_PODS,
          packetFlows: [],
          networkSnapshot: null,
          previousNetworkSnapshot: null,
          snapshotTransitionStartedAt: 0,
        }
      }
      const registeredUeCount = status.registeredUeCount ?? status.registeredUes?.length ?? status.metrics?.registeredUeCount ?? 0
      const subscriberCount = status.subscriberCount ?? status.subscribers?.length ?? 0
      const eventSubscriberCount = status.eventSubscriberCount ?? status.eventSubscribers?.length ?? 0
      const profileCount = status.profileCount ?? status.profiles?.length ?? 0
      const metrics = withResidentProbe({
        ...normalizeMetrics(status?.metrics),
        registeredUeCount,
      })
      const slices = normalizeSlices(status?.slices)
      const networkSnapshot = status?.networkSnapshot
        ? normalizeNetworkSnapshot(status.networkSnapshot, metrics, slices)
        : null
      const podComponents = status?.podComponents || metrics.podComponents
      return {
        free5gcStatus: {
          ...status,
          subscriberCount,
          eventSubscriberCount,
          registeredUeCount,
          profileCount,
          metrics,
          slices,
        },
        metrics,
        metricsHistory: [...state.metricsHistory.slice(-59), metrics],
        slices,
        pods: podComponents
          ? mergePodComponents(podComponents, metrics)
          : syncPodsFromMetrics(state.pods, metrics),
        previousNetworkSnapshot: state.networkSnapshot,
        networkSnapshot,
        snapshotTransitionStartedAt: Date.now(),
        packetFlows: packetFlowsFromSnapshot(networkSnapshot),
      }
    }),

  setRuntimeStatus: (runtimeStatus) => set({ runtimeStatus }),

  setWsConnected: (v) => set({ wsConnected: v }),
  setRuntimeBusy: (v) => set({ runtimeBusy: v }),
}))
