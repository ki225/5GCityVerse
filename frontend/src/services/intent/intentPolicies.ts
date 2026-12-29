export const policyFields = [
  { key: 'priority_policy_id', catalog: 'priority_policy_ids', label: '優先順序政策' },
  { key: 'degradation_policy_id', catalog: 'degradation_policy_ids', label: '降級政策' },
  { key: 'resource_budget_id', catalog: 'resource_budget_ids', label: '資源預算' },
] as const
export type IntentPolicyCatalog = { priority_policy_ids: string[]; degradation_policy_ids: string[]; resource_budget_ids: string[]; allowed_metrics?: string[] }
export function validIntentPolicyCatalog(value: unknown): value is IntentPolicyCatalog {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const catalog = value as Record<string, unknown>
  return policyFields.every(field => {
    const ids = catalog[field.catalog]
    return Array.isArray(ids) && ids.length <= 1000 && ids.every(id => typeof id === 'string' && /^[A-Za-z0-9_.:-]{1,128}$/.test(id)) && new Set(ids).size === ids.length
  })
}
