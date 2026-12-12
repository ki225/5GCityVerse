export type IntentPolicyCatalog = { priority_policy_ids: string[]; degradation_policy_ids: string[]; resource_budget_ids: string[]; allowed_metrics?: string[] }
export function validIntentPolicyCatalog(value: unknown): value is IntentPolicyCatalog {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const catalog = value as Record<string, unknown>
  return ['priority_policy_ids', 'degradation_policy_ids', 'resource_budget_ids'].every(key => {
    const ids = catalog[key]
    return Array.isArray(ids) && ids.length <= 1000 && ids.every(id => typeof id === 'string' && /^[A-Za-z0-9_.:-]{1,128}$/.test(id)) && new Set(ids).size === ids.length
  })
}
