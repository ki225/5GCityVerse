// Network Slices
export type SliceType = 'eMBB' | 'URLLC' | 'mMTC' | 'V2X';
export interface SliceStatus {
    sst: 1 | 2 | 3 | 4;
    type: SliceType;
    sd: string;
    load: number; // 0–100 %
    sessions: number;
    trend: 'up' | 'down' | 'stable';
    throughputMbps?: number;
    dataSource?: NetworkMetrics['dataSource'];
    loadSource?: string;
    evidenceLevel?: string;
    selectionStage?: string;
}
// K8s / Pod State
export type PodPhase = 'Pending' | 'Running' | 'Succeeded' | 'Failed' | 'Unknown' | 'Terminating';
export interface ComponentPods {
    component: string;
    pods: {
        name: string;
        phase: PodPhase;
        reason?: string;
    }[];
    desired: number;
}
// Metrics 
export interface NetworkMetrics {
    upfCpuPercent: number;
    upfPodCount: number;
    amfPodCount: number;
    amfCpuPercent?: number;
    registeredUeCount?: number;
    staleRegistrations?: number;
    gtpPacketsPerSec: number;
    pduSessionCount: number | null;
    latencyMs: number;
    throughputMbps: number;
    uplinkMbps?: number;
    downlinkMbps?: number;
    timestamp: number;
    dataSource?: 'prometheus' | 'kubernetes' | 'free5gc' | 'free5gc-oam' | 'kubernetes+iperf3' | 'free5gc-oam+iperf3' | 'unavailable';
    evidenceLevel?: string;
    unavailableMetrics?: Array<'upfCpuPercent' | 'gtpPacketsPerSec' | 'latencyMs' | string>;
    scenarioTraffic?: Array<{
        scenario: string;
        executionId?: string;
        pod?: string;
        bearerReady?: boolean;
        supi?: string | null;
        throughputMbps?: number | null;
        observedAt?: number;
        transport?: string;
    }>;
    ueTunProbe?: {
        ready: boolean;
        interface?: string;
        target?: string;
        throughputMbps?: number;
        latencyMs?: number;
        packetLossPercent?: number;
        receivedPackets?: number;
        measurementSource?: 'ue-tun-ping' | 'resident-tun-iperf3';
    };
    podComponents?: ComponentPods[];
    componentCpuPercent?: Record<string, number>;
}
export type FlowDirection = 'forward' | 'reverse' | 'idle';
export type FlowPlane = 'user' | 'control';
export interface FlowEdgeState {
    id: string;
    sourceNodeId: string;
    targetNodeId: string;
    sliceType: SliceType;
    plane?: FlowPlane;
    protocol?: string;
    scenario?: string;
    active: boolean;
    throughputMbps: number;
    uplinkMbps: number;
    downlinkMbps?: number;
    latencyMs?: number;
    packetLossPercent?: number;
    upfCongestionPercent?: number;
    fiveQi?: number;
    evidenceCount?: number;
    lastObservedAt?: string;
    lastObservedEpochMillis?: number;
    qosFlows?: Array<{
        fiveQi: number;
        bitrateMbps: number;
        priority: number;
    }>;
}
export interface NetworkSnapshot {
    id: string;
    timestamp: number;
    source: NetworkMetrics['dataSource'] | string;
    metrics: NetworkMetrics;
    slices: SliceStatus[];
    edges: FlowEdgeState[];
}
export interface Free5gcStatus {
    connected: boolean;
    source: string;
    subscriberInventoryStatus?: 'available' | 'unavailable';
    subscriberCount?: number;
    eventSubscriberCount?: number;
    registeredUeCount?: number;
    profileCount?: number;
    subscribers: {
        plmnID: string;
        ueId: string;
        gpsi?: string;
    }[];
    eventSubscribers: {
        plmnID: string;
        ueId: string;
        gpsi?: string;
    }[];
    registeredUes?: {
        Supi?: string;
        CmState?: string;
        AccessType?: string;
        PduSessions?: unknown;
    }[];
    profiles?: string[];
    metrics: NetworkMetrics;
    slices: SliceStatus[];
    networkSnapshot?: NetworkSnapshot;
    podComponents?: ComponentPods[];
    checkedAt: string;
    error?: string;
}
export interface RuntimeCapabilityStatus {
    status?: string;
    configured?: boolean;
    provider?: string;
    model?: string;
    reason?: string;
    detail?: string;
    error?: string;
}
export interface RuntimeStatus {
    mode?: 'cloud' | 'onprem' | string;
    ai?: RuntimeCapabilityStatus;
    kubernetes?: RuntimeCapabilityStatus;
    free5gc?: RuntimeCapabilityStatus;
    checkedAt?: string;
}
// Packet Flow (D3 animation)
export interface PacketFlow {
    id: string;
    sourceNodeId: string;
    targetNodeId: string;
    sliceType: SliceType;
    plane?: FlowPlane;
    protocol?: string;
    scenario?: string;
    active: boolean;
    direction?: FlowDirection;
    // Flow characteristics for multi-dimensional animation
    bandwidthMbps?: number; // 0-1000+ (controls line width & particle density)
    throughputMbps?: number;
    uplinkMbps?: number;
    downlinkMbps?: number;
    latencyMs?: number; // 0-500 (controls particle speed & jitter)
    fiveQi?: number; // 1-9 (controls priority & flicker)
    evidenceCount?: number;
    lastObservedAt?: string;
    lastObservedEpochMillis?: number;
    packetLossPercent?: number; // 0-100 (controls visibility & ghost particles)
    upfCongestionPercent?: number; // 0-100 (controls path color shift)
    qosFlows?: Array<{
        fiveQi: number;
        bitrateMbps: number;
        priority: number;
    }>;
}
