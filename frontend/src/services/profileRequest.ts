import type { ScenarioRequest } from '../onprem/services/onpremScenarios'

/** Retired profile preview/start never serializes a native execution request. */
export function profileRequest(_request: ScenarioRequest): never {
  throw Error('scenario.legacy_start_retired: use the formal city demand workspace and frozen scenario demand reference')
}
