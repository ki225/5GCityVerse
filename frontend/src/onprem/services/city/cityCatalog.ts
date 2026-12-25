/** Public compiler catalog: declaration geometry, never Pod/native readiness. */
export type MetreBounds = { xMin: number; xMax: number; yMin: number; yMax: number }
type CityProfilePin = { ref: string; version: string; digest: string; kind: string }
export type CityAccessCatalog = { schemaVersion: 'cityverse.city-catalog/v2'; source: 'operator-pinned-city-compiler';
  cityId: string; configRevision: string; configDigest: string; coordinateUnit: 'm';
  coordinates: { system: 'local-cartesian'; unit: 'm'; bounds: MetreBounds };
  profilePins: Record<string, unknown> | CityProfilePin[]; runtimeProfile: Record<string, unknown>; catalogDigest: string;
  nativeConnectivityVerified: false;
  sites: Array<{ siteId: string; tier: 'central' | 'distributed' | 'edge'; position: { x: number; y: number };
    admissionBudget: Record<string, unknown>; allowedWorkloadKinds: string[]; deploymentEligibility: string;
    runtime: null; effectState: 'declared' }>;
  gnbs: Array<{ cellId: string; position: { x: number; y: number }; serviceIds: string[]; coverageRadiusM?: number; runtime: null; effectState: 'declared' }>;
  services: Record<string, unknown> }
const object = (v: unknown): v is Record<string, any> => !!v && typeof v === 'object' && !Array.isArray(v)
const text = (v: unknown): v is string => typeof v === 'string' && v.trim().length > 0
function validProfilePins(value: unknown): boolean {
  if (!Array.isArray(value)) return object(value)
  return value.length > 0
    && value.every(pin => object(pin) && [pin.ref, pin.version, pin.kind].every(text)
      && typeof pin.digest === 'string' && /^[0-9a-f]{64}$/.test(pin.digest))
    && new Set(value.map(pin => pin.ref)).size === value.length
}
export function pointWithinBounds(p: { x: number; y: number }, b: MetreBounds): boolean {
  return Number.isFinite(p.x) && Number.isFinite(p.y) && p.x >= b.xMin && p.x <= b.xMax && p.y >= b.yMin && p.y <= b.yMax
}
export function parseCityCatalog(raw: unknown): CityAccessCatalog {
  const v = raw as CityAccessCatalog, b = v?.coordinates?.bounds
  if (!v || v.schemaVersion !== 'cityverse.city-catalog/v2' || v.source !== 'operator-pinned-city-compiler'
    || v.coordinateUnit !== 'm' || v.coordinates?.system !== 'local-cartesian' || v.coordinates.unit !== 'm'
    || !b || ![b.xMin,b.xMax,b.yMin,b.yMax,b.xMax-b.xMin,b.yMax-b.yMin].every(Number.isFinite)
    || b.xMax <= b.xMin || b.yMax <= b.yMin || ![v.cityId,v.configRevision,v.configDigest].every(text)
    || v.nativeConnectivityVerified !== false || !validProfilePins(v.profilePins) || !object(v.runtimeProfile)
    || v.catalogDigest !== v.configDigest || !object(v.services) || !Array.isArray(v.sites) || !Array.isArray(v.gnbs)
    || ['topologyRevision','spatialRevision','spatialContext','scenarioAccess'].some(key => key in v)
    || !v.sites.every(s => s && text(s.siteId) && ['central','distributed','edge'].includes(s.tier)
      && s.position && pointWithinBounds(s.position,b) && s.runtime === null && s.effectState === 'declared')
    || !v.gnbs.every(g => g && text(g.cellId) && g.position && pointWithinBounds(g.position,b)
      && g.runtime === null && g.effectState === 'declared' && Array.isArray(g.serviceIds) && g.serviceIds.every(text)
      && (g.coverageRadiusM === undefined || (Number.isFinite(g.coverageRadiusM) && g.coverageRadiusM > 0)))
    || new Set([...v.sites.map(s=>s.siteId),...v.gnbs.map(g=>g.cellId)]).size !== v.sites.length+v.gnbs.length) {
    throw Error('無法載入城市設定')
  }
  return structuredClone(v)
}
