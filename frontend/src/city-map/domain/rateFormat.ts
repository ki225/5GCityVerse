export const RATE_STEP_BPS = 100_000
export const RATE_GRANULARITY_BPS = 1000

export function formatRate(bps?:number) {
  if (bps===undefined) return ''
  return bps>=RATE_STEP_BPS ? `${Number((bps/1_000_000).toFixed(3))} Mbps` : `${bps.toLocaleString()} bps`
}
