/** City demand transport contract. Server context owns references and authenticates their use. */
export interface CityDemandRequest {
  schemaVersion: 'cityverse.city-demand/v1'
  requestId: string
  cityDefinitionRef: { cityId: string; revision: string }
  scenarioDemandRef: { scenarioRunId: string; revision: string }
}

function record(value: unknown): value is Record<string, unknown> {
  return value !== null && typeof value === 'object' && !Array.isArray(value)
}
function exactKeys(value: unknown, keys: string[]): value is Record<string, unknown> {
  return record(value) && Object.keys(value).sort().join(',') === [...keys].sort().join(',')
}
function identifier(value: unknown): value is string {
  if (typeof value !== 'string' || !value || [...value].length > 256 || value.includes('://')) return false
  // Iterate Unicode code points: paired surrogates form one point; unpaired ones remain.
  return ![...value].some(character => {
    const point = character.codePointAt(0)!
    return /\s/u.test(character) || point < 32 || (point >= 127 && point < 160)
      || (point >= 0xd800 && point <= 0xdfff)
  })
}

/** Reject undeclared fields; validation is not provenance or execution authorization. */
export function validateCityDemandRequest(value: unknown): asserts value is CityDemandRequest {
  if (!exactKeys(value, ['schemaVersion', 'requestId', 'cityDefinitionRef', 'scenarioDemandRef'])
    || value.schemaVersion !== 'cityverse.city-demand/v1' || !identifier(value.requestId)
    || !exactKeys(value.cityDefinitionRef, ['cityId', 'revision'])
    || !identifier(value.cityDefinitionRef.cityId) || !identifier(value.cityDefinitionRef.revision)
    || !exactKeys(value.scenarioDemandRef, ['scenarioRunId', 'revision'])
    || !identifier(value.scenarioDemandRef.scenarioRunId) || !identifier(value.scenarioDemandRef.revision)) {
    throw new Error('invalid_city_demand_request')
  }
}
