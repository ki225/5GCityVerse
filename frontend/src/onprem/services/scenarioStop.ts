import type { ScenarioReference, ScenarioSubmission } from './scenarioFlow'

type Current = { roundId?: string | null; requestId?: string | null; generation?: number | null;
lifecycle?: { controlState?: string; controlRevision?: number; canSubmit?: boolean;
userActionEligible?: boolean; controlBlockReason?: string | null } } | null | undefined

export function mayCancelQueuedSubmission(queued: ScenarioSubmission | null): boolean {
 // Scenario admission reserves roundId; only status establishes active ownership.
 return Boolean(queued && ['queued', 'blocked', 'dispatching'].includes(queued.status))
}

export function mayStopCurrentRound(reference: Pick<ScenarioReference, 'roundId' | 'requestId' | 'generation'> | null, current: Current, fresh = false): boolean {
 return Boolean(fresh && reference && current?.roundId === reference.roundId
  && current.requestId === reference.requestId
  && Number.isSafeInteger(reference.generation) && current.generation === reference.generation
  && current.lifecycle?.controlState === 'steady'
  && Number.isSafeInteger(current.lifecycle.controlRevision) && Number(current.lifecycle.controlRevision) >= 0
  && current.lifecycle.userActionEligible === true && current.lifecycle.controlBlockReason === null)
}

export function cancelledSubmissionMatches(previous: ScenarioSubmission, result: ScenarioSubmission): boolean {
 return result.status === 'cancelled' && result.queueId === previous.queueId
  && result.requestId === previous.requestId && result.roundId === previous.roundId
}

export function cancelledSubmissionSettled(current: Current, pollStartedAt: number, cancelReceiptAt: number): boolean {
return Number.isFinite(cancelReceiptAt) && cancelReceiptAt > 0
&& Number.isFinite(pollStartedAt) && pollStartedAt >= cancelReceiptAt
&& current?.lifecycle?.controlState === 'idle' && current.lifecycle.canSubmit === true
}
