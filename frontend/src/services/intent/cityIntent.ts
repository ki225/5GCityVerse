import type { IntentSubmission } from './intents'

export function parseIntentSubmission(raw: unknown): IntentSubmission {
  const value = raw as IntentSubmission
  if (!value || ![value.intent_id, value.operation_id, value.status].every(field => typeof field === 'string' && /^[A-Za-z0-9_.:-]{1,128}$/.test(field))
    || !['runtime', 'existing'].includes(value.traffic_start_mode ?? '')) throw new Error('intent_submission_not_confirmed')
  return value
}
