export const policyFields = [
  { key: 'priority_policy_id', catalog: 'priority_policy_ids', label: '優先順序政策' },
  { key: 'degradation_policy_id', catalog: 'degradation_policy_ids', label: '降級政策' },
  { key: 'resource_budget_id', catalog: 'resource_budget_ids', label: '資源預算' },
] as const
export type PolicySelection = Record<typeof policyFields[number]['key'], string>
export type IntentPolicyCatalog = { priority_policy_ids: string[]; degradation_policy_ids: string[]; resource_budget_ids: string[]; allowed_metrics?: string[] }
export const emptyPolicySelection: PolicySelection = { priority_policy_id: '', degradation_policy_id: '', resource_budget_id: '' }
export function validIntentPolicyCatalog(value: unknown): value is IntentPolicyCatalog {
  if (!value || typeof value !== 'object' || Array.isArray(value)) return false
  const catalog = value as Record<string, unknown>
  return policyFields.every(field => {
    const ids = catalog[field.catalog]
    return Array.isArray(ids) && ids.length <= 1000 && ids.every(id => typeof id === 'string' && /^[A-Za-z0-9_.:-]{1,128}$/.test(id)) && new Set(ids).size === ids.length
  })
}
export function selectedPoliciesValid(selection: PolicySelection, catalog: unknown): boolean {
  return validIntentPolicyCatalog(catalog) && policyFields.every(field => selection[field.key] !== '' && catalog[field.catalog].includes(selection[field.key]))
}
/** Only the explicit selections are added at submit time; the editable draft stays unchanged. */
export function intentTextWithPolicies(text: string, selection: PolicySelection, catalog: unknown): string {
  if (!selectedPoliciesValid(selection, catalog)) throw new Error('intent_policy_selection_required')
  const block = '明確選用的核准政策：\n' + policyFields.map(field => field.key + ': ' + selection[field.key]).join('\n')
  const draft = text.trim()
  return draft.endsWith(block) ? draft : draft + '\n\n' + block
}
