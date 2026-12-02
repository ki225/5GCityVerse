export const RATE_STEP_BPS = 100_000
export const RATE_GRANULARITY_BPS = 1000

export function formatRate(bps?:number) {
  if (bps===undefined) return ''
  return bps>=RATE_STEP_BPS ? `${Number((bps/1_000_000).toFixed(3))} Mbps` : `${bps.toLocaleString()} bps`
}

/** The slider and the number box share one rule: round to the granularity, then stay inside the profile's limits. */
export function clampRate(bps:number,min:number,max:number) {
  if (!Number.isFinite(bps)) return min
  const rounded=Math.round(bps/RATE_GRANULARITY_BPS)*RATE_GRANULARITY_BPS
  return Math.min(max,Math.max(min,rounded))
}
/** Parse what the operator typed in Mbps; null when it is not a number. */
export function parseMbps(text:string):number|null {
  const trimmed=text.trim()
  if (!trimmed||!Number.isFinite(Number(trimmed))) return null
  return Math.round(Number(trimmed)*1_000_000)
}
export const mbpsText=(bps:number)=>String(Number((bps/1_000_000).toFixed(3)))
