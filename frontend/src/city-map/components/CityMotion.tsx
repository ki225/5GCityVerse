import { useLayoutEffect, useRef, useState, type ReactNode } from 'react'

export function usePresence<T>(value: T | null) {
  const [last, setLast] = useState(value)
  useLayoutEffect(() => {
    if (value !== null || matchMedia('(prefers-reduced-motion: reduce)').matches) {
      setLast(value)
      return
    }
    const timeout = window.setTimeout(() => setLast(null), 260)
    return () => clearTimeout(timeout)
  }, [value])
  return { content: value ?? last, closing: value === null }
}

export function FloatingDetails({className, summary, children}: {className:string; summary:ReactNode; children:ReactNode}) {
  const [open,setOpen] = useState(false)
  const {content, closing} = usePresence(open ? true : null)
  return <details className={className} open={Boolean(content)} data-closing={closing}>
    <summary aria-expanded={open} onClick={event => {event.preventDefault(); setOpen(!open)}}>{summary}</summary>
    {content && <div className="floating-content" ref={node=>node?.toggleAttribute('inert',closing)}>{children}</div>}
  </details>
}

export function PulseValue({value, children}: {value: string | number | undefined; children:ReactNode}) {
  const previous = useRef(value)
  const changed = useRef(false)
  if (previous.current !== value) { previous.current = value; changed.current = true }
  return <span key={value} className={changed.current ? 'row-pulse' : undefined}>{children}</span>
}

export function useCityIntro(ready: boolean, failed: boolean) {
  const first = useRef<number | undefined>(undefined)
  if (ready && first.current === undefined) first.current = performance.now()
  const [finished, setFinished] = useState(false)
  useLayoutEffect(() => {
    if (finished || (!ready && !failed)) return
    if (failed || matchMedia('(prefers-reduced-motion: reduce)').matches) {
      setFinished(true)
      return
    }
    // The canvas, pins and panel share the same deadline, including first-paint work.
    const remaining = (first.current ?? performance.now()) + 1400 - performance.now()
    const timer = setTimeout(() => setFinished(true), Math.max(0, remaining))
    return () => clearTimeout(timer)
  }, [ready, failed, finished])
  return { start: first.current, phase: finished || failed ? 'done' : ready ? 'entering' : 'loading' }
}
