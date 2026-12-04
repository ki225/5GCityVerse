import catalog from '../../../shared/service-profiles.json'
/** Finite constant-UDP adapter vocabulary and historical codec, NOT the city
 * service catalog. Current selections must intersect the pinned city mapping. */
export type ServiceProfileId = 'embb'
export const SERVICE_PROFILES = catalog.profiles as Array<{id:ServiceProfileId;name:string;slice:string}>
export const SERVICE_PROFILE_IDS = SERVICE_PROFILES.map(profile => profile.id)
export const SCENARIO_SLICES = Object.fromEntries(SERVICE_PROFILES.map(p => [p.id,p.slice])) as Record<ServiceProfileId,string>
