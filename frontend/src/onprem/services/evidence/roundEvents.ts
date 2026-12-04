import { api, withQuery } from '../../../services/apiPaths'
import { scenarioRead } from '../onpremScenarios'

/** One entry of the backend's per-round event journal (written at real state transitions, ordered by seq). */
export type RoundEvent = {
  id: string; seq: number; at: number; level: 'ok' | 'info' | 'warn' | 'error'; source: 'scenario' | 'ue' | 'gnb' | 'ai' | 'system' | 'net'
  ueId?: string; demandId?: string; kind: string; text: string; params: Record<string, unknown>
}
export type RoundEventPage = { schemaVersion: 'cityverse.round-events/v1'; roundId: string | null; events: RoundEvent[]; nextSeq: number; hasMore: boolean }

/** `roundId` null asks for the latest round that has a journal (the page names it); a given id must come back unchanged. */
export async function readRoundEvents(roundId: string | null, afterSeq: number, signal?: AbortSignal): Promise<RoundEventPage> {
  const page = await scenarioRead<RoundEventPage>(withQuery(api.roundEvents, { ...(roundId ? { roundId } : {}), afterSeq, limit: 1000 }), signal, 'no-store')
  if (!page || page.schemaVersion !== 'cityverse.round-events/v1' || (roundId !== null && page.roundId !== roundId) || !Array.isArray(page.events)
    || page.events.some(e => !e || !Number.isSafeInteger(e.seq) || e.seq <= afterSeq || typeof e.text !== 'string' || typeof e.kind !== 'string')) {
    throw new Error('Invalid round events')
  }
  return page
}
/** Merge incremental pages: the same event id never appears twice (the newer copy wins); the result is in `seq` order. */
export const mergeRoundEvents = (current: RoundEvent[], incoming: RoundEvent[]): RoundEvent[] =>
  [...new Map([...current, ...incoming].map(e => [e.id, e])).values()].sort((a, b) => a.seq - b.seq)

/** Polling state of one event list: which round it is, the cursor to ask `afterSeq` with, and the merged events. */
export type RoundEventsState = { roundId: string | null; cursor: number; events: RoundEvent[] }
export const emptyRoundEvents: RoundEventsState = { roundId: null, cursor: 0, events: [] }
/** Fold one polled page into the state. When following "the latest round" and a different round answers than the one held,
 *  a page asked with a non-zero cursor may have skipped events, so it is dropped and `refetch` says to read again from seq 0
 *  (a page asked from seq 0 is complete and is taken as it is). */
export function applyRoundEventPage(state: RoundEventsState, page: RoundEventPage, followLatest: boolean): { state: RoundEventsState; refetch: boolean } {
  if (followLatest && page.roundId !== state.roundId) {
    if (state.cursor === 0) return { state: { roundId: page.roundId, cursor: page.nextSeq, events: mergeRoundEvents([], page.events) }, refetch: false }
    return { state: { roundId: page.roundId, cursor: 0, events: [] }, refetch: true }
  }
  return { state: { roundId: state.roundId, cursor: page.nextSeq, events: page.events.length ? mergeRoundEvents(state.events, page.events) : state.events }, refetch: false }
}

/** One recent round of the round selector (GET /api/scenarios/round-events/rounds). */
export type RoundListItem = { roundId: string; startedAt: number | null; ueCount: number | null; state: string | null; eventCount: number }
export async function readRoundList(signal?: AbortSignal): Promise<RoundListItem[]> {
  const page = await scenarioRead<{ schemaVersion: string; rounds: RoundListItem[] }>(withQuery(api.roundEventRounds, { limit: 30 }), signal, 'no-store')
  if (!page || page.schemaVersion !== 'cityverse.round-event-rounds/v1' || !Array.isArray(page.rounds)) throw new Error('Invalid round list')
  return page.rounds
}
const ROUND_STATES: Record<string, string> = { completed: '已結束', cleaning: '清理中', starting: '啟動中', failed: '啟動失敗', queued: '排隊中', running: '進行中', ended: '已結束' }
export const roundStateLabel = (state: string | null) => state ? ROUND_STATES[state] ?? state : '未知'
export const roundLabel = (round: RoundListItem) =>
  `${round.startedAt ? new Date(round.startedAt).toLocaleString('zh-TW', { hour12: false }) : round.roundId} · ${round.ueCount ?? '?'} 台 UE · ${roundStateLabel(round.state)}`
/** The round the page shows by default: the one that is active, else the newest. */
export const defaultRound = (active: string | null, rounds: readonly RoundListItem[]): string | null => active ?? rounds[0]?.roundId ?? null

// ---- the events page: filter, sort, search ----
export type LevelFilter = 'all' | 'warn' | 'error'
export type EventFilter = { level: LevelFilter; sources: readonly RoundEvent['source'][]; ueId: string | null; query: string }
export const noFilter: EventFilter = { level: 'all', sources: [], ueId: null, query: '' }
export const isFiltered = (f: EventFilter) => f.level !== 'all' || f.sources.length > 0 || f.ueId !== null || f.query.trim() !== ''
export const ROW_CAP = 2000
const flat = (value: unknown): string[] => value === null || value === undefined ? []
  : typeof value === 'object' ? Object.values(value as object).flatMap(flat) : [String(value)]
/** What the full-text search looks at besides the text: the UE id and every value of `params` (nested too). */
export const searchText = (e: RoundEvent) => [e.text, e.ueId ?? '', ...flat(e.params)].join('\n').toLowerCase()
export function filterEvents(events: readonly RoundEvent[], filter: EventFilter): RoundEvent[] {
  const query = filter.query.trim().toLowerCase()
  return events.filter(e => (filter.level === 'all' || (filter.level === 'warn' ? e.level === 'warn' || e.level === 'error' : e.level === 'error'))
    && (!filter.sources.length || filter.sources.includes(e.source)) && (filter.ueId === null || e.ueId === filter.ueId)
    && (!query || searchText(e).includes(query)))
}
export const sortEvents = (events: readonly RoundEvent[], order: 'newest' | 'oldest'): RoundEvent[] =>
  [...events].sort((a, b) => (order === 'newest' ? -1 : 1) * (a.at - b.at || a.seq - b.seq))
/** The text split into parts, the ones that match the (case-insensitive) query marked as hits. */
export function highlightParts(text: string, query: string): Array<{ text: string; hit: boolean }> {
  const needle = query.trim().toLowerCase()
  if (!needle) return [{ text, hit: false }]
  const parts: Array<{ text: string; hit: boolean }> = []
  const lower = text.toLowerCase()
  let from = 0
  for (let at = lower.indexOf(needle); at >= 0; at = lower.indexOf(needle, from)) {
    if (at > from) parts.push({ text: text.slice(from, at), hit: false })
    parts.push({ text: text.slice(at, at + needle.length), hit: true })
    from = at + needle.length
  }
  if (from < text.length) parts.push({ text: text.slice(from), hit: false })
  return parts
}
export const latestEvent = (events: readonly RoundEvent[]): RoundEvent | undefined =>
  events.reduce<RoundEvent | undefined>((best, e) => !best || e.at > best.at || (e.at === best.at && e.seq > best.seq) ? e : best, undefined)

/** Machine kinds the screen names itself (zh-TW), beyond the backend's own text: the cleanup retry and the "not enough data" hold. */
export const EVENT_KIND_NAMES: Record<string, string> = {
  'scenario.cleanup_retrying': '清理重試中', 'scenario.cleanup_retry_succeeded': '清理重試成功',
  'scenario.cleanup_blocked': '清理受阻', 'scenario.cleanup_done': '清理完成', 'scenario.stop_requested': '要求停止',
}
export type EventTag = 'cleanup_retry' | 'cleanup_retry_ok' | 'insufficient'
export type InsufficientSamples = Record<string, { rate: number; probes: number }>
/** The AI held because a UE had too few samples (skipReason insufficient_samples). Returns the per-demand counts ({} when the event carries none). */
export function insufficientSamples(e: Pick<RoundEvent, 'params'>): InsufficientSamples | null {
  const p = e.params ?? {}
  if (p.skipReason !== 'insufficient_samples') return null
  const raw = p.insufficientSamples
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {}
  return Object.fromEntries(Object.entries(raw as Record<string, any>).filter(([, v]) => v && typeof v === 'object')
    .map(([k, v]) => [k, { rate: Number(v.rate) || 0, probes: Number(v.probes) || 0 }]))
}
export function eventTag(e: Pick<RoundEvent, 'kind' | 'params'>): EventTag | null {
  if (e.kind === 'scenario.cleanup_retrying') return 'cleanup_retry'
  if (e.kind === 'scenario.cleanup_retry_succeeded') return 'cleanup_retry_ok'
  return insufficientSamples(e) ? 'insufficient' : null
}
export const EVENT_TAG_NAMES: Record<EventTag, string> = { cleanup_retry: '清理重試中', cleanup_retry_ok: '清理重試成功', insufficient: '資料不足' }
/** Whether the backend is retrying a blocked cleanup right now: the latest retry event decides, a later release or success ends it. */
export function cleanupRetryState(events: readonly Pick<RoundEvent, 'kind' | 'text' | 'seq'>[]): { retrying: boolean; attempt: number } | null {
  let state = null as { retrying: boolean; attempt: number } | null
  for (const e of [...events].sort((a, b) => a.seq - b.seq)) {
    if (e.kind === 'scenario.cleanup_retrying') state = { retrying: true, attempt: Number(/第\s*(\d+)\s*次/.exec(e.text)?.[1]) || (state?.attempt ?? 0) + 1 }
    else if (state && (e.kind === 'scenario.cleanup_retry_succeeded' || e.kind === 'scenario.cleanup_done')) state = { retrying: false, attempt: state.attempt }
  }
  return state
}

export type Milestone = { id: string; at: number; level: RoundEvent['level']; text: string; kind: string; count: number; ueId?: string
  tag?: EventTag; samples?: InsufficientSamples
  /** The AI's full reason (and the verdict it saw) of a cycle line, whose one-line text is cut short. */
  detail?: string }
/** The few events worth a line in the progress step; everything else lives in the full list. */
const MILESTONE_KINDS = new Set(['scenario.submitted', 'scenario.all_connected', 'scenario.stop_requested', 'scenario.cleanup_done',
  'scenario.failed', 'scenario.cleanup_blocked', 'scenario.cleanup_retrying', 'scenario.cleanup_retry_succeeded', 'ue.failed', 'verdict.changed'])
/** Network log events (kind `net.*`): only the failure-type ones are milestones; registration, PDU and release lines stay out. */
const NET_MILESTONE_KINDS = new Set(['net.ue.reg_rejected', 'net.ue.auth_failed', 'net.ue.pdu_rejected', 'net.ue.release_requested',
  'net.gnb.ng_setup_failed', 'net.gnb.ue_setup_failed', 'net.error'])
export const isNetEvent = (e: Pick<RoundEvent, 'kind'>) => e.kind.startsWith('net.')
const RANK = { info: 0, ok: 1, warn: 2, error: 3 }
/** Full reason of an AI action event: the model's text, then the verdict note the backend recorded beside it. */
const aiDetail = (e: RoundEvent): string | undefined => {
  if (e.kind !== 'ai.action') return undefined
  const text = [e.params.reason, e.params.verdictNote].filter(v => typeof v === 'string' && v).join('。')
  return text || undefined
}
const stripCycle = (text: string) => text.replace(/^AI 第 \d+ 輪/, '')

/** Milestones, oldest first, at most `limit`: routine events dropped, one line per AI cycle, consecutive equal kinds of the same UE
 *  collapsed (xN; AI cycles are never collapsed, each is its own line). */
export function milestones(events: readonly RoundEvent[], limit = 8): Milestone[] {
  const ordered = [...events].sort((a, b) => a.seq - b.seq)
  const lines: Array<Omit<Milestone, 'count'>> = []
  const tagged = (e: RoundEvent) => { const tag = eventTag(e); return tag ? { tag, ...(tag === 'insufficient' ? { samples: insufficientSamples(e)! } : {}) } : {} }
  const cycles = new Map<string, number>()
  for (const e of ordered) {
    if (e.kind.startsWith('ai.')) {
      const key = String(e.params.decisionId ?? e.params.cycle ?? e.seq)
      const at = cycles.get(key)
      if (at === undefined) {
        cycles.set(key, lines.length)
        lines.push({ id: e.id, at: e.at, level: e.level, text: e.text, kind: 'ai.cycle', ...tagged(e), detail: aiDetail(e) })
      } else {
        const line = lines[at]
        lines[at] = { ...line, ...tagged(e), detail: aiDetail(e) ?? line.detail, level: RANK[e.level] > RANK[line.level] ? e.level : line.level,
          text: `${line.text} → ${e.kind === 'ai.outcome' ? stripCycle(e.text).replace(/^成效:/, '成效 ') : stripCycle(e.text)}` }
      }
    } else if (isNetEvent(e)) {
      if (NET_MILESTONE_KINDS.has(e.kind)) lines.push({ id: e.id, at: e.at, level: e.level, text: e.text, kind: e.kind, ueId: e.ueId })
    } else if (e.kind === 'verdict.initial') {
      continue // the first verdict of a UE is routine; only confirmed changes are milestones
    } else if (MILESTONE_KINDS.has(e.kind) || e.level === 'warn' || e.level === 'error') {
      lines.push({ id: e.id, at: e.at, level: e.level, text: e.text, kind: e.kind, ueId: e.ueId, ...tagged(e) })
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
