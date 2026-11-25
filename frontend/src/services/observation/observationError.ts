/** Presentation only: an interrupted GET never supplies a resource/SLA result. */
export function interruptedObservationMessage(cause: unknown): string | null {
  if (!cause || typeof cause !== 'object') return null
  const value = cause as { name?: unknown; message?: unknown }
  const name = typeof value.name === 'string' ? value.name : ''
  const message = typeof value.message === 'string' ? value.message : ''
  if (name === 'AbortError' || name === 'TimeoutError'
    || /^(?:Scenario snapshot request timed out; retrying|signal is aborted without reason)$/i.test(message)) {
    return '觀測暫時中斷，保留最後紀錄並重試。'
  }
  return null
}
