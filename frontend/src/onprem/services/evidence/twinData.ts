import type { AgentEvent, QosSample, RoundDecision, RoundVerdict } from './roundObservability'

/**
 * Pure read models behind the result charts and the map's digital twin.
 * Inputs are the per-demand receiver samples of /api/scenarios/observation-view and the AI events of
 * /api/scenarios/events; nothing here talks to the network.
 */
export type UeSample = QosSample & { ueId?: string; demandId?: string }
export const toMs = (at: string | number | null | undefined): number =>
  typeof at === 'number' ? (at < 1e12 ? at * 1000 : at) : at ? Date.parse(at) : NaN

export interface UePoint { t: number; rateMbps: number | null; rttMs: number | null; lossPercent: number | null }
export interface UeSeries { ueId: string; demandId: string; points: UePoint[] }

/** One series per demand, ordered in time. Rate is the direction the demand actually carries. */
export function perUeSeries(samples: readonly UeSample[]): UeSeries[] {
  const groups = new Map<string, UeSeries>()
  for (const s of samples) {
    const t = toMs(s.observedAt)
    if (s.quality !== 'observed' || !Number.isFinite(t) || !s.ueId) continue
    const key = s.demandId ?? s.ueId
    const series = groups.get(key) ?? { ueId: s.ueId, demandId: key, points: [] }
    series.points.push({ t, rateMbps: s.receivedUplinkMbps ?? s.receivedDownlinkMbps ?? null, rttMs: s.rttMs ?? null, lossPercent: s.lossPercent ?? null })
    groups.set(key, series)
  }
  for (const series of groups.values()) series.points.sort((a, b) => a.t - b.t)
  return [...groups.values()].sort((a, b) => a.ueId.localeCompare(b.ueId) || a.demandId.localeCompare(b.demandId))
}

/** Latest receive rate per UE (summing the UE's demands), only from samples younger than maxAgeMs. */
export function liveRates(series: readonly UeSeries[], now: number, maxAgeMs = 30000): Map<string, number> {
  const rates = new Map<string, number>()
  for (const s of series) {
    const last = s.points[s.points.length - 1]
    if (!last || last.rateMbps === null || now - last.t > maxAgeMs) continue
    rates.set(s.ueId, (rates.get(s.ueId) ?? 0) + last.rateMbps)
  }
  return rates
}

export interface QualityTarget { minRateMbps: number | null; maxRttMs: number; maxLossPercent: number }
/** Mirrors backend quality_targets.QUALITY_THRESHOLDS: rate ratio of the send rate, RTT p95 ms, loss ratio. */
const levels: Record<string, { ratio: number; rtt: number; loss: number }> = {
  基本: { ratio: 5 / 6, rtt: 200, loss: 10 },
  高品質: { ratio: 11 / 12, rtt: 120, loss: 5 },
}
export function qualityTarget(level: string, sendBps: number | null | undefined): QualityTarget {
  const spec = levels[level] ?? levels['基本']
  return { minRateMbps: sendBps && sendBps > 0 ? sendBps * spec.ratio / 1e6 : null, maxRttMs: spec.rtt, maxLossPercent: spec.loss }
}

export interface Averaged { rate: number | null; rtt: number | null; loss: number | null; count: number }
export function average(points: readonly UePoint[]): Averaged {
  const mean = (values: Array<number | null>) => { const v = values.filter((n): n is number => n !== null); return v.length ? v.reduce((a, b) => a + b, 0) / v.length : null }
  return { rate: mean(points.map(p => p.rateMbps)), rtt: mean(points.map(p => p.rttMs)), loss: mean(points.map(p => p.lossPercent)), count: points.length }
}
/** ESTIMATE. A UE meets its target when every metric that was measured is inside the target; no rate means not judged. */
export function meetsTarget(value: Averaged, target: QualityTarget | undefined): boolean | null {
  if (!target || value.rate === null || target.minRateMbps === null) return null
  return value.rate >= target.minRateMbps && (value.rtt === null || value.rtt <= target.maxRttMs) && (value.loss === null || value.loss <= target.maxLossPercent)
}

export interface Achievement { met: number; notMet: number; unjudged: number; total: number }
/** The backend verdict as summary counts. Nothing is estimated: a missing verdict is an empty summary, an undecided demand stays undecided. */
export function achievementFromVerdict(verdict: RoundVerdict | null | undefined): Achievement {
  const c = verdict?.counts
  return { met: c?.met ?? 0, notMet: c?.not_met ?? 0, unjudged: c?.undecided ?? 0, total: verdict?.perUe.length ?? 0 }
}
/** Summary line parts, only the non-zero ones: "n 達標 · m 未達標 · k 未判定". */
export function achievementParts(a: Achievement): Array<{ key: 'met' | 'notMet' | 'undecided'; n: number; label: string }> {
  return ([{ key: 'met', n: a.met, label: '達標' }, { key: 'notMet', n: a.notMet, label: '未達標' }, { key: 'undecided', n: a.unjudged, label: '未判定' }] as const).filter(p => p.n > 0)
}
/** ESTIMATE from the receiver samples (mean RTT, receiver loss). Only for chart annotations, never for a verdict count. */
export function achievement(series: readonly UeSeries[], targets: ReadonlyMap<string, QualityTarget>, windowMs = 15000): Achievement {
  const result: Achievement = { met: 0, notMet: 0, unjudged: 0, total: series.length }
  for (const s of series) {
    const end = s.points[s.points.length - 1]?.t ?? 0
    const verdict = meetsTarget(average(s.points.filter(p => p.t > end - windowMs)), targets.get(s.demandId))
    if (verdict === null) result.unjudged++; else if (verdict) result.met++; else result.notMet++
  }
  return result
}

export interface AiChoice { kind?: string; demandId?: string; gnb?: string; facility?: string; site?: string; deployment?: string }
export interface AiMark { id: string; at: number; action: string | null; ueIds: string[]; gnbIds: string[]; label: string; insufficient?: boolean }
const choiceOf = (event: AgentEvent): AiChoice | null => {
  const v = event.inputSummary
  return v && typeof v === 'object' && !Array.isArray(v) ? v as AiChoice : null
}
type AiEvent = AgentEvent & { source?: string }
const aiEvents = (events: readonly AgentEvent[]) => (events as AiEvent[]).filter(e => e.source === 'ai' && e.callId)

/** One mark per AI round (decision), with the UE or gNB the chosen action touches. */
export function aiMarks(decisions: readonly RoundDecision[], events: readonly AgentEvent[], ueOfDemand: (demandId: string) => string | undefined,
  actionName: (action: string | null) => string): AiMark[] {
  const choices = new Map<string, AiChoice>()
  for (const e of aiEvents(events)) { const c = choiceOf(e); if (c && e.callId) choices.set(e.callId, c) }
  // A round the stop request cut short (outcome cancelled / interrupted) never took effect: no mark, so no before/after bar.
  return decisions.filter(d => d.outcome !== 'cancelled' && d.outcome !== 'interrupted').map(d => {
    const choice = choices.get(d.id), ue = choice?.demandId ? ueOfDemand(choice.demandId) : undefined
    return { id: d.id, at: toMs(d.at), action: d.action, ueIds: ue ? [ue] : [], gnbIds: choice?.gnb ? [choice.gnb] : [],
      label: d.skipReason === 'insufficient_samples' ? '資料不足' : d.action === 'hold' || !d.action ? '維持現況' : actionName(d.action),
      ...(d.skipReason === 'insufficient_samples' ? { insufficient: true } : {}) }
  }).filter(m => Number.isFinite(m.at)).sort((a, b) => a.at - b.at)
}

/** gnbIds: every map node other than a UE the action touches (gNB, new facility, application site). */
export interface AiActivity { thinking: boolean; applying: boolean; ueIds: Set<string>; gnbIds: Set<string>; label: string }
/** What the AI is doing right now: deciding (global), or adjusting specific UEs / gNBs (also shortly after it applied). */
export function aiActivity(events: readonly AgentEvent[], now: number, ueOfDemand: (demandId: string) => string | undefined,
  actionName: (action: string | null) => string, linger = 8000): AiActivity {
  const latest = new Map<string, AiEvent>()
  for (const e of aiEvents(events)) latest.set(e.callId!, e)
  const result: AiActivity = { thinking: false, applying: false, ueIds: new Set(), gnbIds: new Set(), label: '' }
  for (const e of latest.values()) {
    const at = toMs(e.at), phase = e.phase ?? e.status
    const recent = Number.isFinite(at) && now - at < linger
    if (phase === 'deciding' || phase === 'discussed') { if (now - at < 120000) result.thinking = true; continue }
    const c = choiceOf(e)
    if (!c || c.kind === 'hold' || !(phase === 'applying' || (phase === 'applied' && recent))) continue
    result.applying = true
    result.label = actionName(c.kind ?? e.tool ?? null)
    const ue = c.demandId ? ueOfDemand(c.demandId) : undefined
    if (ue) result.ueIds.add(ue)
    if (c.gnb) result.gnbIds.add(c.gnb)
    if (c.facility) result.gnbIds.add(c.facility)
    if (c.site) result.gnbIds.add(c.site)
  }
  return result
}

export interface RoundDelta { mark: AiMark; before: { rate: number | null; met: number; judged: number }; after: { rate: number | null; met: number; judged: number } }
/** Per AI round: the UEs' mean rate and number meeting target in the interval before versus after the adjustment. */
export function roundComparison(series: readonly UeSeries[], marks: readonly AiMark[], targets: ReadonlyMap<string, QualityTarget>): RoundDelta[] {
  const sum = (from: number, to: number) => {
    let rates: number[] = [], met = 0, judged = 0
    for (const s of series) {
      const part = average(s.points.filter(p => p.t > from && p.t <= to))
      if (!part.count) continue
      if (part.rate !== null) rates.push(part.rate)
      const verdict = meetsTarget(part, targets.get(s.demandId))
      if (verdict !== null) { judged++; if (verdict) met++ }
    }
    return { rate: rates.length ? rates.reduce((a, b) => a + b, 0) / rates.length : null, met, judged }
  }
  return marks.map((mark, i) => ({ mark, before: sum(i ? marks[i - 1].at : -Infinity, mark.at), after: sum(mark.at, i + 1 < marks.length ? marks[i + 1].at : Infinity) }))
}

/** Line width of an access/flow line for a receive rate (Mbps). */
export const flowWidth = (mbps: number) => mbps > 0 ? Math.min(7, 1.8 + Math.log2(1 + mbps) * 1.4) : 0
/** Dash speed in px per second for a receive rate (Mbps). */
export const flowSpeed = (mbps: number) => mbps > 0 ? Math.min(160, 30 + mbps * 30) : 0
export const formatRate = (mbps: number) => mbps >= 10 ? mbps.toFixed(0) : mbps >= 1 ? mbps.toFixed(1) : mbps.toFixed(2)

/** UEs currently served per gNB (registered UEs with a known serving gNB). */
export function gnbCounts(rows: ReadonlyArray<{ actualGnbId?: string | null; registered?: boolean | null }>): Map<string, number> {
  const counts = new Map<string, number>()
  for (const row of rows) if (row.actualGnbId && row.registered !== false) counts.set(row.actualGnbId, (counts.get(row.actualGnbId) ?? 0) + 1)
  return counts
}

/**
 * Live receive rate summed per serving gNB and per site behind it (UPF, application), from the same per-UE samples
 * (and so the same time window) as the UE labels. A UE without a fresh sample (mbps undefined) adds nothing and a
 * node with no contributing UE gets no entry, so the map shows no number there. A UE counts for the gNB it is on now.
 */
export function attributeRates(items: ReadonlyArray<{ gnb?: string | null; after?: readonly string[]; mbps?: number }>): { gnb: Map<string, number>; site: Map<string, number> } {
  const gnb = new Map<string, number>(), site = new Map<string, number>()
  for (const it of items) {
    if (it.mbps === undefined || !Number.isFinite(it.mbps)) continue
    if (it.gnb) gnb.set(it.gnb, (gnb.get(it.gnb) ?? 0) + it.mbps)
    for (const id of new Set(it.after ?? [])) site.set(id, (site.get(id) ?? 0) + it.mbps)
  }
  return { gnb, site }
}

type RoutePath ={ segments: ReadonlyArray<{ fromId: string | null; toId: string | null; interface: string }> }
/**
 * Site ids a gNB's traffic crosses after the gNB: the N3 target (UPF site), then the N6 target (application site).
 * Taken from the observed service paths; a gNB with no observed path has no route beyond itself.
 */
export function routeAfterGnb(paths: readonly (RoutePath & { id?: string })[] | undefined, gnbId: string, demandIds?: readonly string[]): string[] {
  const candidates = [...(demandIds?.length ? (paths ?? []).filter(p => p.id && demandIds.includes(p.id)) : []), ...(paths ?? [])]
  for (const path of candidates) {
    const n3 = path.segments.find(s => s.interface === 'N3' && s.fromId === gnbId && s.toId)
    if (!n3) continue
    const n6 = path.segments.find(s => s.interface === 'N6' && s.toId)
    return [n3.toId!, ...(n6?.toId && n6.toId !== n3.toId ? [n6.toId] : [])]
  }
  return []
}

const phaseLabels: Record<string, string> = { deciding: '決策中', discussed: '三方討論完成', applying: '調整中', applied: '已套用', measured: '量測調整效果完成',
  completed: '維持現況', failed: '失敗', cancelled: '已取消' }
/** AI rounds as timeline rows: one row per phase an AI decision went through. */
export function aiTimelineEntries(events: readonly AgentEvent[], actionName: (action: string | null) => string): Array<{ id: number; at: number; source: string; message: string }> {
  return (aiEvents(events) as AiEvent[]).flatMap(e => {
    const at = toMs(e.at), phase = e.phase ?? e.status ?? ''
    if (!Number.isFinite(at) || !phaseLabels[phase]) return []
    const kind = choiceOf(e)?.kind
    const action = kind && kind !== 'hold' ? ' · ' + actionName(kind) : ''
    return [{ id: 1e9 + e.sequence, at, source: 'AI', message: `AI 第 ${(e.cycle ?? 0) + 1} 輪 · ${phaseLabels[phase]}${action}` }]
  })
}
