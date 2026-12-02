/** One place decides how often the screen may ask the backend.
 *  - hidden tab: nothing is requested; the loop resumes (immediately) when the tab is shown again.
 *  - no scenario in progress: the idle delay applies (slower); a scenario starting shortens waiting timers at once.
 *  Unknown state counts as "in progress" so a fresh load is never slower than before. */
let active = true
const listeners = new Set<() => void>()

export const scenarioActive = () => active
export function setScenarioActive(next: boolean) {
  if (next === active) return
  active = next
  for (const listener of [...listeners]) listener()
}
/** Backend system-state names that mean "no scenario is running". */
export const scenarioStateIsActive = (state: string | null | undefined) => !!state && state !== 'NO_CITY' && state !== 'EDITING'
export const pageHidden = () => typeof document !== 'undefined' && document.hidden

/** Delay used when the page is idle: the longer of the two, never shorter than the caller's own delay. */
export const pollDelay = (activeMs: number, idleMs: number) => activeMs === 0 ? 0 : active ? activeMs : Math.max(activeMs, idleMs)

/** Run `run` once after the policy delay measured from `from`. Returns a canceller. */
export function scheduleAfter(run: () => void, activeMs: number, idleMs = activeMs, from = Date.now()): () => void {
  let timer: ReturnType<typeof setTimeout> | undefined
  let cancelled = false
  const fire = () => {
    timer = undefined
    if (cancelled) return
    if (pageHidden()) { document.addEventListener('visibilitychange', onVisible); return }
    run()
  }
  const onVisible = () => {
    if (pageHidden() || cancelled) return
    document.removeEventListener('visibilitychange', onVisible)
    run()
  }
  const arm = () => {
    if (timer !== undefined) clearTimeout(timer)
    timer = setTimeout(fire, Math.max(0, pollDelay(activeMs, idleMs) - (Date.now() - from)))
  }
  const onActivity = () => { if (timer !== undefined) arm() }
  listeners.add(onActivity)
  arm()
  return () => { cancelled = true; if (timer !== undefined) clearTimeout(timer); listeners.delete(onActivity); document.removeEventListener('visibilitychange', onVisible) }
}

/** A serial loop: run, wait by policy, run again. `task` errors are the caller's business. */
export function adaptivePoll(task: () => Promise<unknown> | void, activeMs: number, idleMs = activeMs): () => void {
  let stop: (() => void) | undefined
  let stopped = false
  const loop = async () => {
    if (stopped) return
    const from = Date.now()
    try { await task() } catch { /* the task reports its own failure */ }
    if (!stopped) stop = scheduleAfter(loop, activeMs, idleMs, from)
  }
  if (pageHidden()) stop = scheduleAfter(loop, 0)
  else void loop()
  return () => { stopped = true; stop?.() }
}
