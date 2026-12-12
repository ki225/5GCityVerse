import { type ServiceProfileId } from '../../../domain/scenarios'
export type DemandEvent = ServiceProfileId
export type SpatialDemand = {
  groupId: string; profileId: DemandEvent; ueCount: number; serviceId?: string; deviceIds?: string[]
  sourceLocation: { type: 'point'; buildingId?: string; position: { x: number; y: number } }
}
