import type { SpatialDemand } from './city/spatialDemand'

export type ScopedTrafficCapability = {
  schemaVersion: 'cityverse.scoped-traffic-capabilities/v1'; profileId: 'web_browsing'
  verifiedDevices: 0 | 100; validUntil: number | null; evidenceId: string | null
  policyWritesAllowed: false; uePduReady: false
  scope: {
    profileId: 'web_browsing'; devices: 100; pdusPerDevice: 1; slice: 'embb'; trafficMode: 'qos'
    offeredUplinkKbpsPerDevice: 100; offeredDownlinkKbpsPerDevice: 100
    requirementsSchema: 'cityverse.service-requirements/v2'; demandGroups: SpatialDemand[]
  }
}
/** The legacy registry-scoped grant cannot authorize formal city demand. */
export function decodeScopedTrafficCapabilities(_value: unknown, _now = Date.now() / 1000): ScopedTrafficCapability[] {
  return []
}
