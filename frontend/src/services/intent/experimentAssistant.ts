import { useEffect, useRef, useState } from 'react'
import { emptyManagementGoals, type ManagementGoalsValue } from '../../city-map/domain/managementGoals'
import { api } from '../apiPaths'
import { requestManagementGoals, validateManagementGoals, workspaceRequest, WorkspaceError, type ServiceDemand } from './cityDemandWorkspace'

export const assistantTextLimit = 256
export type AssistantScope = { cityId: string; runId: string; revision: string; phase: 'setup' | 'review' }
export type AssistantMessage = { role: 'user' | 'assistant'; text: string }
export type AssistantProposal = Pick<ManagementGoalsValue, 'targets' | 'objective'> & {
  protection?: { protectedDemandId: string; backgroundDemandId: string; maxKbps: number }
}

const object = (v: unknown): v is Record<string, any> => v !== null && typeof v === 'object' && !Array.isArray(v)
function invalid(): never { throw new Error('workspace_response_invalid') }

function parseProposal(value: unknown, demands: ServiceDemand[]): AssistantProposal {
  if (!object(value) || Object.keys(value).some(key => key !== 'targets' && key !== 'objective') || !Array.isArray(value.targets)) invalid()
  const goals: unknown = { ...emptyManagementGoals, objective: value.objective, targets: value.targets.map((row: unknown) => {
    if (!object(row) || row.limit !== null) return row
    const { limit: _, ...rest } = row
    return rest
  }) }
  validateManagementGoals(goals, demands)
  const { targets, objective } = requestManagementGoals(goals)
  return { targets, objective }
}

function parseAssistant(value: unknown, phase: AssistantScope['phase'], demands: ServiceDemand[]) {
  if (!object(value) || typeof value.reply !== 'string' || !value.reply.trim() || value.reply.length > 4000) invalid()
  const proposal = phase === 'setup' && value.proposal != null ? parseProposal(value.proposal, demands) : null
  if (proposal && value.protection != null) {
    const { protectedDemandId, backgroundDemandId, maxKbps } = value.protection
    const guarded = demands.find(d => d.demandId === protectedDemandId)
    const other = demands.find(d => d.demandId === backgroundDemandId)
    if (!guarded || !other || guarded.ueId === other.ueId || !proposal.targets.some(t => t.demandId === protectedDemandId)) invalid()
    if (!Number.isInteger(maxKbps) || maxKbps < 1 || maxKbps > 100000 || maxKbps * 1000 >= (other.traffic.loadParameters.targetSendRateBps ?? 0)) invalid()
    proposal.protection = { protectedDemandId, backgroundDemandId, maxKbps }
  }
  return { reply: value.reply.trim(), proposal }
}

function failure(error: unknown) {
  const status = error instanceof WorkspaceError ? error.status : 0
  if (status === 503) return 'AI 模型尚未設定或暫時無法使用，未變更任何設定。'
  if (status === 409) return '草稿或回合狀態已變更，請重新整理後再詢問。'
  if (status === 429) return 'AI 模型忙碌中，請稍後再試。'
  return '暫時無法取得可用的 AI 回覆，未變更任何設定。'
}

export function useExperimentAssistant(scope: AssistantScope | undefined, ready: boolean, demands: ServiceDemand[]) {
  const key = JSON.stringify(scope ? [scope.cityId, scope.runId, scope.revision, scope.phase] : null)
  const empty = { key, messages: [] as AssistantMessage[], proposal: null as AssistantProposal | null }
  const [stored, setStored] = useState(empty)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const request = useRef<AbortController | null>(null)
  const chat = stored.key === key ? stored : empty

  function cancel() {
    request.current?.abort()
    request.current = null
    setBusy(false)
  }
  function reset() {
    cancel()
    setStored(empty)
    setError('')
  }
  useEffect(() => { setStored(empty) }, [key])
  useEffect(() => { setError(''); return cancel }, [key, ready])

  async function send(input: string): Promise<boolean> {
    const text = input.trim()
    if (!scope || !ready || request.current || !text || text.length > assistantTextLimit) return false
    const abort = new AbortController()
    request.current = abort
    const messages: AssistantMessage[] = [...chat.messages.slice(-6), { role: 'user', text }]
    setBusy(true)
    setError('')
    setStored({ ...chat, proposal: null })
    try {
      const { cityId, runId, revision, phase } = scope
      const response = await workspaceRequest(api.experimentAssistant, { method: 'POST', signal: abort.signal,
        body: JSON.stringify({ cityId, runId, revision, phase, messages: messages.map(row =>
          ({ role: row.role, text: [...row.text].slice(0, assistantTextLimit).join('') })) }) }, 60000)
      if (abort.signal.aborted) return false
      const { reply, proposal } = parseAssistant(response, phase, demands)
      setStored({ key, messages: [...messages, { role: 'assistant', text: reply }], proposal })
      return true
    } catch (caught) {
      if (!abort.signal.aborted) setError(failure(caught))
      return false
    } finally {
      if (request.current === abort) {
        request.current = null
        setBusy(false)
      }
    }
  }

  return { messages: chat.messages, proposal: chat.proposal, busy, error, send, cancel, reset }
}
