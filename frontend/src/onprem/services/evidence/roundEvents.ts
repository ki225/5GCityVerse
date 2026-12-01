import { api, withQuery } from '../../../services/apiPaths'
import { scenarioRead } from '../onpremScenarios'

/** One entry of the backend's per-round event journal (written at real state transitions, ordered by seq). */
export type RoundEvent = {
  id: string; seq: number; at: number; level: 'ok' | 'info' | 'warn' | 'error'; source: 'scenario' | 'ue' | 'gnb' | 'ai' | 'system'
  ueId?: string; demandId?: string; kind: string; text: string; params: Record<string, unknown>
}
export type RoundEventPage = { schemaVersion: 'cityverse.round-events/v1'; roundId: string | null; events: RoundEvent[]; nextSeq: number; hasMore: boolean }

export async function readRoundEvents(roundId: string, afterSeq: number, signal?: AbortSignal): Promise<RoundEventPage> {
  const page = await scenarioRead<RoundEventPage>(withQuery(api.roundEvents, { roundId, afterSeq, limit: 1000 }), signal, 'no-store')
  if (!page || page.schemaVersion !== 'cityverse.round-events/v1' || page.roundId !== roundId || !Array.isArray(page.events)
    || page.events.some(e => !e || !Number.isSafeInteger(e.seq) || e.seq <= afterSeq || typeof e.text !== 'string' || typeof e.kind !== 'string')) {
    throw new Error('Invalid round events')
  }
  return page
}
export const mergeRoundEvents = (current: RoundEvent[], incoming: RoundEvent[]): RoundEvent[] =>
  [...new Map([...current, ...incoming].map(e => [e.seq, e])).values()].sort((a, b) => a.seq - b.seq)

export type Milestone = { id: string; at: number; level: RoundEvent['level']; text: string; kind: string; count: number; ueId?: string }
/** The few events worth a line in the progress step; everything else lives in the full list. */
const MILESTONE_KINDS = new Set(['scenario.submitted', 'scenario.all_connected', 'scenario.stop_requested', 'scenario.cleanup_done',
  'scenario.failed', 'scenario.cleanup_blocked', 'ue.failed', 'verdict.changed'])
const RANK = { info: 0, ok: 1, warn: 2, error: 3 }
const stripCycle = (text: string) => text.replace(/^AI 第 \d+ 輪/, '')

/** Milestones, oldest first, at most `limit`: routine events dropped, one line per AI cycle, consecutive equal kinds of the same UE
 *  collapsed (xN; AI cycles are never collapsed, each is its own line). */
export function milestones(events: readonly RoundEvent[], limit = 8): Milestone[] {
  const ordered = [...events].sort((a, b) => a.seq - b.seq)
  const lines: Array<Omit<Milestone, 'count'>> = []
  const cycles = new Map<string, number>()
  for (const e of ordered) {
    if (e.kind.startsWith('ai.')) {
      const key = String(e.params.decisionId ?? e.params.cycle ?? e.seq)
      const at = cycles.get(key)
      if (at === undefined) {
        cycles.set(key, lines.length)
        lines.push({ id: e.id, at: e.at, level: e.level, text: e.text, kind: 'ai.cycle' })
      } else {
        const line = lines[at]
        lines[at] = { ...line, level: RANK[e.level] > RANK[line.level] ? e.level : line.level,
          text: `${line.text} → ${e.kind === 'ai.outcome' ? stripCycle(e.text).replace(/^成效:/, '成效 ') : stripCycle(e.text)}` }
      }
    } else if (e.kind === 'verdict.initial') {
      continue // the first verdict of a UE is routine; only confirmed changes are milestones
    } else if (MILESTONE_KINDS.has(e.kind) || e.level === 'warn' || e.level === 'error') {
      lines.push({ id: e.id, at: e.at, level: e.level, text: e.text, kind: e.kind, ueId: e.ueId })
    }
  }
  const merged: Milestone[] = []
  for (const line of lines) {
    const last = merged[merged.length - 1]
    if (last && last.kind === line.kind && last.kind !== 'ai.cycle' && last.ueId === line.ueId) merged[merged.length - 1] = { ...line, id: last.id, count: last.count + 1 }
    else merged.push({ ...line, count: 1 })
  }
  return merged.slice(-limit)
}
