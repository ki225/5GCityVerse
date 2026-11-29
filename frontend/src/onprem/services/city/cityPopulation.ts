import { api } from '../../../services/apiPaths'
import { apiBaseUrl } from '../../../services/runtimeConfig'
import { sessionHeaders } from '../../../services/browserSession'

export interface CityResident {
  citizenId: string
  deviceId: string
  enabled: boolean
  status: 'available' | 'allocated' | 'unavailable'
  scenarioId: string | null
  position: { x: number; y: number } | null
  positionSource?: 'demand' | 'bootstrap'
  sourceLocation: unknown
}
export interface CityPopulation {
  schemaVersion: 'cityverse.city-population/v1'
  populationRevision: number
  allocationRevision: number
  initialized?: boolean
  total: number
  available: number
  allocated: number
  unavailable: number
  residents: CityResident[]
}
export function residentForDemand(population: CityPopulation | null | undefined, ueId: string) {
  return population?.residents.find(row => row.citizenId === ueId)
    ?? population?.residents.find(row => row.positionSource === undefined && row.deviceId === ueId)
}

const identifier = (value: unknown): value is string => typeof value === 'string' && /^[A-Za-z0-9_.:-]{1,160}$/.test(value)
const count = (value: unknown): value is number => Number.isSafeInteger(value) && Number(value) >= 0
function position(value: unknown): CityResident['position'] {
  if (value == null) return null
  const row = value as { x: number; y: number }
  if (![row.x, row.y].every(n => typeof n === 'number' && Number.isFinite(n))) throw Error('population_invalid')
  return { x: row.x, y: row.y }
}
/** Select only public identity/location fields; never retain subscriber credentials. */
export function parseCityPopulation(raw: unknown): CityPopulation {
  const value = raw as CityPopulation
  if (!value || value.schemaVersion !== 'cityverse.city-population/v1'
    || ![value.populationRevision, value.allocationRevision, value.total, value.available, value.allocated, value.unavailable].every(count)
    || value.total > 10000 || value.total !== value.available + value.allocated + value.unavailable
    || (value.initialized !== undefined && typeof value.initialized !== 'boolean')
    || !Array.isArray(value.residents) || value.residents.length !== value.total) throw Error('population_invalid')
  const seen = new Set<string>(), citizens = new Set<string>()
  const residents = value.residents.map(row => {
    if (!row || !identifier(row.deviceId) || !identifier(row.citizenId) || seen.has(row.deviceId) || citizens.has(row.citizenId)
      || (row.positionSource !== undefined && !['demand','bootstrap'].includes(row.positionSource))
      || typeof row.enabled !== 'boolean' || !['available', 'allocated', 'unavailable'].includes(row.status)
      || !(row.scenarioId === null || identifier(row.scenarioId))
      || (row.status === 'allocated' && row.scenarioId === null)
      || (row.status === 'available' && row.scenarioId !== null)) throw Error('population_invalid')
    seen.add(row.deviceId); citizens.add(row.citizenId)
    const location = row.sourceLocation as { position?: unknown; x?: number; y?: number } | null
    return { citizenId: row.citizenId, deviceId: row.deviceId, enabled: row.enabled, status: row.status, scenarioId: row.scenarioId,
      positionSource:row.positionSource,
      position: position(row.positionSource === undefined
        ? row.position ?? location?.position ?? (location && 'x' in location ? location : null)
        : row.position), sourceLocation: undefined }
  })
  if (residents.filter(row => row.status === 'available').length !== value.available
    || residents.filter(row => row.status === 'allocated').length !== value.allocated
    || residents.filter(row => row.status === 'unavailable').length !== value.unavailable) throw Error('population_invalid')
  return { schemaVersion: value.schemaVersion, populationRevision: value.populationRevision, allocationRevision: value.allocationRevision,
    ...(value.initialized === undefined ? {} : { initialized: value.initialized }),
    total: value.total, available: value.available, allocated: value.allocated, unavailable: value.unavailable, residents }
}

const errorMessages: Record<string, string> = {
  POPULATION_OBSERVATION_UNAVAILABLE: 'UE 清單暫時無法讀取，請稍後更新。',
  POPULATION_NOT_INITIALIZED: '尚未建立 UE 清單，請確認城市設定。',
  POPULATION_EXHAUSTED: '可分配的 UE不足；請減少 UE 數量或先停止其他情境。',
  POPULATION_REVISION_CONFLICT: '城市人口或分配已更新，請更新人口資訊並重新預覽。',
  POPULATION_DEVICE_UNAVAILABLE: '指定 UE 目前不可分配，請更新人口資訊並重新預覽。',
  POPULATION_ALREADY_INITIALIZED: '城市人口已存在，請更新人口資訊。',
}
export function populationErrorMessage(cause: unknown): string {
  if (cause instanceof PopulationHttpError) return errorMessages[cause.code ?? ''] ?? `城市人口請求未完成（HTTP ${cause.status}）。`
  return cause instanceof Error && cause.message === 'population_invalid' ? '城市人口回應格式無效，請更新或檢查後端。' : '暫時無法確認城市人口，請更新後重試。'
}
export class PopulationHttpError extends Error {
  readonly code: string | null
  constructor(readonly status: number, raw: unknown) {
    super('population_http')
    const code = (raw as { error?: unknown } | null)?.error
    this.code = typeof code === 'string' && code in errorMessages ? code : null
  }
}
export async function readCityPopulation(signal?: AbortSignal): Promise<CityPopulation> {
  const response = await fetch(apiBaseUrl() + api.population, {
    method: 'GET', cache: 'no-store', signal, headers: sessionHeaders(),
  })
  const text = await response.text()
  if (text.length > 4 * 1024 * 1024) throw Error('population_invalid')
  let data: unknown
  try { data = JSON.parse(text) } catch { if (response.ok) throw Error('population_invalid') }
  if (!response.ok) throw new PopulationHttpError(response.status, data)
  return parseCityPopulation(data)
}
