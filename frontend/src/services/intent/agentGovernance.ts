import { api, withQuery } from '../apiPaths'
import { workspaceRequest } from './cityDemandWorkspace'

export interface Agent { id: string; role: string; domain: string; capabilities: string[]; scopes: string[]; active: boolean }
export interface AuditEvent { id: string | number; at: number; event: string; agent_id: string; action: string | null; run: string | null; decision: string | null; reason: string | null }
export interface Approval {
  decisionId: string; roundId: string; agentId: string; choice: Record<string, string | number | boolean | null>
  expiresAt: number; reason: string; affectedDemands: string[]
}

const object = (v: unknown): v is Record<string, any> => v !== null && typeof v === 'object' && !Array.isArray(v)
const string = (v: unknown): v is string => typeof v === 'string' && v.length > 0
const strings = (v: unknown): v is string[] => Array.isArray(v) && v.every(string)
const time = (v: unknown) => typeof v === 'number' && Number.isFinite(new Date(v * 1000).getTime())
const optional = (v: unknown) => v === null || typeof v === 'string'
function invalid(): never { throw new Error('governance_response_invalid') }
function list<T>(value: unknown, key: string, valid: (row: Record<string, any>) => boolean): T[] {
  const rows = object(value) ? value[key] : undefined
  if (!Array.isArray(rows) || !rows.every(row => object(row) && valid(row))) invalid()
  return rows as T[]
}

export const readAgents = async (signal?: AbortSignal) =>
  list<Agent>(await workspaceRequest(withQuery(api.agents, { includeDisabled: true }), { signal }), 'agents',
    row => string(row.id) && string(row.role) && string(row.domain) && strings(row.capabilities) && strings(row.scopes) && typeof row.active === 'boolean')

export const setAgentActive = async (agentId: string, active: boolean) => {
  const value = await workspaceRequest(api.agents, { method: 'POST', body: JSON.stringify({ agentId, active }) })
  if (!object(value) || value.id !== agentId || value.active !== active) invalid()
}

export const readAgentAudit = async (signal?: AbortSignal) =>
  list<AuditEvent>(await workspaceRequest(api.agentAudit, { signal }), 'events',
    row => (string(row.id) || Number.isSafeInteger(row.id)) && time(row.at) && string(row.event) && string(row.agent_id)
      && [row.action, row.run, row.decision, row.reason].every(optional))

export const readApprovals = async (signal?: AbortSignal) =>
  list<Approval>(await workspaceRequest(api.approval, { signal }), 'pending',
    row => string(row.decisionId) && string(row.roundId) && string(row.agentId) && time(row.expiresAt) && typeof row.reason === 'string'
      && strings(row.affectedDemands) && object(row.choice) && string(row.choice.kind)
      && Object.values(row.choice).every(v => v === null || ['string', 'number', 'boolean'].includes(typeof v)))

export const decideApproval = async ({ roundId, decisionId }: Approval, approved: boolean) => {
  const value = await workspaceRequest(api.approval, { method: 'POST', body: JSON.stringify({ roundId, decisionId, approved }) })
  if (!object(value) || value.decisionId !== decisionId || value.approved !== approved) invalid()
}
