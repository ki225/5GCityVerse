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
  if (!page || page.schemaVersion !== 'cityverse.round-events/v1' || (roundId !== null && page.roundId !== roundId)
    || (page.roundId !== null && (typeof page.roundId !== 'string' || !page.roundId))
    || !Array.isArray(page.events) || page.events.length > 1000 || (page.roundId === null && page.events.length)
    || typeof page.hasMore !== 'boolean' || (page.hasMore && !page.events.length)
    || page.events.some((e, i) => !e || !Number.isSafeInteger(e.seq) || e.seq <= (i ? page.events[i - 1].seq : afterSeq)
      || typeof e.id !== 'string' || !e.id || typeof e.text !== 'string' || typeof e.kind !== 'string')
    || page.nextSeq !== (page.events.length ? page.events[page.events.length - 1].seq : afterSeq)) {
    throw new Error('Invalid round events')
  }
  return page
}
/** Merge incremental pages: the same event id never appears twice (the newer copy wins); the result is in `seq` order. */
export const mergeRoundEvents = (current: RoundEvent[], incoming: RoundEvent[]): RoundEvent[] =>
  [...new Map([...current, ...incoming].map(e => [e.id, e])).values()].sort((a, b) => a.seq - b.seq)

/** Polling state of one event list: which round it is, the cursor to ask `afterSeq` with, and the merged events. */
export type RoundEventsState = { roundId: string | null; cursor: number; events: RoundEvent[]; stale?:boolean }
export const emptyRoundEvents: RoundEventsState = { roundId: null, cursor: 0, events: [] }
/** Fold one polled page into the state. When following "the latest round" and a different round answers than the one held,
 *  a page asked with a non-zero cursor may have skipped events, so it is dropped and `refetch` says to read again from seq 0
 *  (a page asked from seq 0 is complete and is taken as it is). */
export function applyRoundEventPage(state: RoundEventsState, page: RoundEventPage, followLatest: boolean): { state: RoundEventsState; refetch: boolean } {
  if (followLatest && page.roundId !== state.roundId) {
    if (state.cursor === 0) return { state: { roundId: page.roundId, cursor: page.nextSeq, events: mergeRoundEvents([], page.events) }, refetch: false }
    return { state: { roundId: page.roundId, cursor: 0, events: [] }, refetch: true }
  }
  if (!page.events.length && !state.stale && page.nextSeq === state.cursor) return { state, refetch: false }
  return { state: { roundId: state.roundId, cursor: page.nextSeq, events: mergeRoundEvents(state.events, page.events) }, refetch: false }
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

// ---- the events page: filter, sort, search ----
export type LevelFilter = 'all' | 'warn' | 'error'
export type EventFilter = { level: LevelFilter; sources: readonly RoundEvent['source'][]; ueId: string | null; query: string }
export const noFilter: EventFilter = { level: 'all', sources: [], ueId: null, query: '' }
export const isFiltered = (f: EventFilter) => f.level !== 'all' || f.sources.length > 0 || f.ueId !== null || f.query.trim() !== ''
export const ROW_CAP = 2000
const flat = (value: unknown): string[] => value === null || value === undefined ? []
  : typeof value === 'object' ? Object.values(value as object).flatMap(flat) : [String(value)]
/** What the full-text search looks at besides the text: the UE id and every value of `params` (nested too). */
export const searchText = (e: RoundEvent) => [e.kind, e.text, e.demandId ?? '', e.ueId ?? '', ...flat(e.params)].join('\n').toLowerCase()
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
export type EventTag = 'cleanup_retry' | 'cleanup_retry_ok' | 'insufficient'
export function eventTag(e: Pick<RoundEvent, 'kind' | 'params'>): EventTag | null {
  if (e.kind === 'scenario.cleanup_retrying') return 'cleanup_retry'
  if (e.kind === 'scenario.cleanup_retry_succeeded') return 'cleanup_retry_ok'
  return e.params?.skipReason === 'insufficient_samples' ? 'insufficient' : null
}
export const EVENT_TAG_NAMES: Record<EventTag, string> = { cleanup_retry: '清理重試中', cleanup_retry_ok: '清理重試成功', insufficient: '資料不足' }
export const isNetEvent = (e: Pick<RoundEvent, 'kind'>) => e.kind.startsWith('net.')
