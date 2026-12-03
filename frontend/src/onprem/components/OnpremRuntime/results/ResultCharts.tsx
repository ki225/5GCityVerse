import { useMemo } from 'react'
import { colors } from '../../../../theme/colors'
import { verdictMeta } from '../../../../theme/status'
import { actionLabels } from '../../../../i18n/terms'
import { failedMetricLabels, type AgentEvent, type QosSample, type RoundDecision, type RoundVerdict } from '../../../services/evidence/roundObservability'
import { achievementFromVerdict, achievementParts, aiMarks, perUeSeries, qualityTarget, roundComparison, type AiMark, type QualityTarget, type UeSample, type UeSeries } from '../../../services/evidence/twinData'

export interface ChartDemand { demandId: string; ueId: string; level: string; sendBps?: number | null }

/** One identity colour per UE, from the shared palette. */
export const ueColors = [colors.map.ue.web_browsing, colors.map.ue.video_streaming, colors.map.ue.realtime_control, colors.map.ue.factory_iot,
  colors.map.ue.connected_traffic, colors.teal[600], colors.amber[600], colors.blue[600], colors.rose[600], colors.indigo[600]]
export const ueColor = (index: number) => ueColors[index % ueColors.length]

const W = 600, H = 190, L = 46, R = 14, T = 26, B = 24
const niceMax = (peak: number, floor = 0.001) => { const p = Math.max(peak, floor), step = 10 ** Math.floor(Math.log10(p)) / 2; return Math.ceil(p * 1.1 / step) * step }
const fmt = (n: number) => n >= 100 ? n.toFixed(0) : n >= 10 ? n.toFixed(1) : n.toFixed(2).replace(/\.?0+$/, '')

export function LineChart({ title, unit, series, marks, start, end, testId, colorOf, labelOf, floor }: {
  floor?: number;
  title: string; unit: string; series: Array<{ key: string; ueId: string; points: Array<{ t: number; v: number }> }>; marks: AiMark[]
  start: number; end: number; testId: string; colorOf: (ueId: string) => string; labelOf: (ueId: string) => string
}) {
  const drawn = series.filter(s => s.points.length)
  if (!drawn.length) return <article className="result-chart" data-testid={testId}><h4>{title}</h4><p className="result-chart-empty">尚無量測</p></article>
  const max = niceMax(Math.max(...drawn.flatMap(s => s.points.map(p => p.v))), floor)
  const span = Math.max(1000, end - start)
  const x = (t: number) => L + (t - start) / span * (W - L - R), y = (v: number) => H - B - v / max * (H - B - T)
  return <article className="result-chart" data-testid={testId}>
    <h4>{title}<small>{unit}</small></h4>
    <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={title}>
      {[0, .5, 1].map(r => <g key={r}><path d={`M${L} ${y(max * r)}H${W - R}`} stroke={colors.slate[200]} strokeDasharray="3 3"/>
        <text x={L - 6} y={y(max * r) + 4} textAnchor="end" fontSize="11" fill={colors.slate[500]}>{fmt(max * r)}</text></g>)}
      {[0, .5, 1].map(r => <text key={r} x={L + r * (W - L - R)} y={H - 6} fontSize="11" fill={colors.slate[500]} textAnchor={r === 0 ? 'start' : r === 1 ? 'end' : 'middle'}>{Math.round(r * span / 1000)}s</text>)}
      {marks.map((m, i) => m.at >= start && m.at <= end && <g key={m.id} data-testid="ai-mark" data-insufficient={m.insufficient || undefined}><path d={`M${x(m.at)} ${T - 4}V${H - B}`} stroke={m.insufficient ? colors.slate[400] : colors.primary[600]} strokeWidth="1.5" strokeDasharray="4 3"/>
        <circle cx={x(m.at)} cy={T - 10} r="8" fill={m.insufficient ? colors.slate[500] : colors.primary[600]}/><text x={x(m.at)} y={T - 6} textAnchor="middle" fontSize="10" fill={colors.white}>{i + 1}</text>
        <title>{`AI 第 ${i + 1} 輪 · ${m.label}`}</title></g>)}
      {drawn.map(s => <g key={s.key} data-testid="chart-line" data-ue={s.ueId}>
        <polyline fill="none" stroke={colorOf(s.ueId)} strokeWidth="2" points={s.points.map(p => `${x(p.t)},${y(p.v)}`).join(' ')}/>
        {s.points.length === 1 && <circle cx={x(s.points[0].t)} cy={y(s.points[0].v)} r="3" fill={colorOf(s.ueId)}/>}
      </g>)}
    </svg>
    <ul className="result-chart-legend">{[...new Set(drawn.map(s => s.ueId))].map(ue => <li key={ue}><i style={{ background: colorOf(ue) }}/>{labelOf(ue)}</li>)}</ul>
  </article>
}

function BarPairs({ title, testId, rounds, value, label, unit, whole }: {
  whole?: boolean; title: string; testId: string; rounds: ReturnType<typeof roundComparison>; unit: string
  value: (side: ReturnType<typeof roundComparison>[number]['before']) => number | null; label: (side: ReturnType<typeof roundComparison>[number]['before']) => string
}) {
  if (!rounds.length) return <article className="result-chart" data-testid={testId}><h4>{title}</h4><p className="result-chart-empty">AI 尚未調整</p></article>
  const values = rounds.flatMap(r => [value(r.before), value(r.after)]).filter((n): n is number => n !== null)
  const max = whole ? Math.max(1, Math.ceil(Math.max(0, ...values))) : niceMax(Math.max(0, ...values)), slot = (W - L - R) / rounds.length, bar = Math.min(34, slot / 2.6)
  const y = (v: number) => H - B - v / max * (H - B - T)
  return <article className="result-chart" data-testid={testId}>
    <h4>{title}<small>{unit}</small></h4>
    <svg viewBox={`0 0 ${W} ${H}`} role="img" aria-label={title}>
      {(whole ? [0, 1] : [0, .5, 1]).map(r => <g key={r}><path d={`M${L} ${y(max * r)}H${W - R}`} stroke={colors.slate[200]} strokeDasharray="3 3"/>
        <text x={L - 6} y={y(max * r) + 4} textAnchor="end" fontSize="11" fill={colors.slate[500]}>{fmt(max * r)}</text></g>)}
      {rounds.map((r, i) => {
        const cx = L + slot * (i + .5)
        return <g key={r.mark.id} data-testid="round-bars">
          {([['調整前', r.before, colors.slate[400], -1], ['調整後', r.after, colors.primary[600], 1]] as const).map(([name, side, fill, dir]) => {
            const v = value(side), x0 = dir < 0 ? cx - bar - 2 : cx + 2
            return <g key={name}><title>{`第 ${i + 1} 輪 ${name}：${label(side)}`}</title>
              {v === null ? <text x={x0 + bar / 2} y={H - B - 4} textAnchor="middle" fontSize="10" fill={colors.slate[400]}>—</text>
                : <><rect x={x0} y={y(v)} width={bar} height={Math.max(1, H - B - y(v))} rx="2" fill={fill}/>
                  <text x={x0 + bar / 2} y={y(v) - 4} textAnchor="middle" fontSize="10" fill={colors.slate[700]}>{label(side)}</text></>}
            </g>
          })}
          <text x={cx} y={H - 6} textAnchor="middle" fontSize="11" fill={colors.slate[600]}>{i + 1}. {r.mark.label.slice(0, 7)}</text>
        </g>
      })}
    </svg>
    <ul className="result-chart-legend"><li><i style={{ background: colors.slate[400] }}/>調整前</li><li><i style={{ background: colors.primary[600] }}/>調整後</li></ul>
  </article>
}

export const pendingHint = '最近一次量測與目前判定不同(判定中);需連續兩次量測一致才會更新,計數仍以已確認的判定為準。'
export const pendingLabel = (pending: 'met' | 'not_met') => pending === 'met' ? '判定中:可能轉為達標' : '判定中:可能轉為未達標'

/** Counts come from the backend verdict only; an undecided UE is never turned into met or not met. */
export function AchievementSummary({ verdict, ueName }: { verdict: RoundVerdict | null | undefined; ueName?: (ueId: string) => string }) {
  const failing = (verdict?.perUe ?? []).filter(p => p.verdict === 'not_met' && p.failedMetrics?.length)
  const changing = (verdict?.perUe ?? []).filter(p => p.pending === 'met' || p.pending === 'not_met')
  const summary = achievementFromVerdict(verdict), parts = achievementParts(summary)
  return <article className="result-chart result-achievement" data-testid="result-achievement" data-met={summary.met} data-not-met={summary.notMet} data-undecided={summary.unjudged}>
    <h4>達標摘要<small>後端判定</small></h4>
    {summary.total === 0 ? <p className="result-chart-empty">尚無判定</p> : <>
      <p className="result-achievement-line">{parts.map((p, i) => <span key={p.key}>{i > 0 && ' · '}<b style={{ color: verdictMeta[p.key].color }}>{p.n}</b> {p.label}</span>)}</p>
      <div className="result-achievement-bar" role="img" aria-label={parts.map(p => `${p.label} ${p.n}`).join(' / ') + ` / 共 ${summary.total}`}>
        {parts.map(p => <span key={p.key} style={{ flex: p.n, background: verdictMeta[p.key].color }}>{p.n}</span>)}</div>
      {failing.length > 0 && <ul className="result-achievement-failed" data-testid="result-achievement-failed">
        {failing.map(p => <li key={p.demandId}>{ueName?.(p.ueId) ?? p.ueId}：{p.failedMetrics!.map(k => failedMetricLabels[k] ?? k).join('、')}</li>)}</ul>}
      {changing.length > 0 && <ul className="result-achievement-pending" data-testid="result-achievement-pending">
        {changing.map(p => <li key={p.demandId} data-pending={p.pending} title={pendingHint}>
          {ueName?.(p.ueId) ?? p.ueId}：<span className="result-pending-mark">{pendingLabel(p.pending!)}</span></li>)}</ul>}</>}
  </article>
}

/** The step-3 result: charts only. All numbers come from the per-demand receiver samples and AI decisions of the round. */
export function ResultCharts({ samples, decisions, events, demands, ueName, verdict }: {
  verdict?: RoundVerdict | null; samples: QosSample[]; decisions: RoundDecision[]; events: AgentEvent[]; demands: ChartDemand[]; ueName?: (ueId: string) => string
}) {
  const model = useMemo(() => {
    const series: UeSeries[] = perUeSeries(samples as UeSample[])
    const targets = new Map<string, QualityTarget>(demands.map(d => [d.demandId, qualityTarget(d.level, d.sendBps)]))
    const ueOfDemand = (id: string) => demands.find(d => d.demandId === id)?.ueId
    const marks = aiMarks(decisions, events, ueOfDemand, a => actionLabels[a ?? ''] ?? a ?? '調整')
    const times = [...series.flatMap(s => s.points.map(p => p.t)), ...marks.map(m => m.at)]
    const ueIds = [...new Set(series.map(s => s.ueId))]
    return { series, targets, marks, ueIds, start: times.length ? Math.min(...times) : 0, end: times.length ? Math.max(...times) : 1,
      rounds: roundComparison(series, marks, targets) }
  }, [samples, decisions, events, demands])
  const colorOf = (ue: string) => ueColor(Math.max(0, model.ueIds.indexOf(ue))), labelOf = (ue: string) => ueName?.(ue) ?? ue
  const lines = (pick: (p: UeSeries['points'][number]) => number | null) => model.series.map(s => ({ key: s.demandId, ueId: s.ueId,
    points: s.points.flatMap(p => { const v = pick(p); return v === null ? [] : [{ t: p.t, v }] }) }))
  const common = { marks: model.marks, start: model.start, end: model.end, colorOf, labelOf }
  const mean = (side: { rate: number | null }) => side.rate
  return <section className="result-charts" data-testid="result-charts" aria-label="情境結果圖表">
    <AchievementSummary verdict={verdict} ueName={ueName}/>
    {/* The AI before/after comparison is the headline of the result, so it sits right under the summary, above the per-UE lines. */}
    <BarPairs whole testId="chart-before-after" title="AI 調整前後：達標 UE 數（估算）" unit="個，依接收端平均值推估" rounds={model.rounds}
      value={s => s.judged ? s.met : null} label={s => `${s.met}/${s.judged}`}/>
    <BarPairs testId="chart-before-after-rate" title="AI 調整前後：平均接收速率" unit="Mbps" rounds={model.rounds}
      value={mean} label={s => s.rate === null ? '—' : fmt(s.rate)}/>
    <LineChart {...common} testId="chart-rate" title="每 UE 接收速率" unit="Mbps" series={lines(p => p.rateMbps)}/>
    <LineChart {...common} floor={10} testId="chart-rtt" title="每 UE RTT" unit="ms" series={lines(p => p.rttMs)}/>
    <LineChart {...common} floor={1} testId="chart-loss" title="每 UE 遺失率" unit="%" series={lines(p => p.lossPercent)}/>
  </section>
}
