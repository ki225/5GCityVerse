import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

const harness = vi.hoisted(() => ({
  request: vi.fn(),
  effects: [] as Array<() => void | (() => void)>,
  setters: [] as Array<ReturnType<typeof vi.fn>>,
}))

vi.mock('react', async (importOriginal) => {
  const actual = await importOriginal<typeof import('react')>()
  return {
    ...actual,
    useState: (initial: unknown) => {
      const setter = vi.fn()
      harness.setters.push(setter)
      return [initial, setter]
    },
    useRef: (initial: unknown) => ({ current: initial }),
    useCallback: (callback: unknown) => callback,
    useEffect: (effect: () => void | (() => void)) => { harness.effects.push(effect) },
  }
})

vi.mock('../onpremBootstrap', async (importOriginal) => ({
  ...await importOriginal<typeof import('../onpremBootstrap')>(),
  requestBootstrapStatus: harness.request,
}))

import { CityBootstrapGate } from '../../components/OnpremRuntime/CityBootstrapGate'
import { BootstrapRequestError, type BootstrapStatus } from '../onpremBootstrap'

const temporaryFailure: BootstrapStatus = { state: 'failed', stage: 'ue', message: 'UE verification unavailable', retryable: true }
const ready: BootstrapStatus = { state: 'ready', stage: 'pdu', message: 'City ready', retryable: false }

async function flushPoll() {
  await Promise.resolve()
  await Promise.resolve()
  await Promise.resolve()
}

beforeEach(() => {
  vi.useFakeTimers()
  harness.request.mockReset()
  harness.effects.length = 0
  harness.setters.length = 0
})
afterEach(() => { vi.useRealTimers() })

describe('CityBootstrapGate polling', () => {
  it('rechecks a retryable failure and clears the previous error when the same bootstrap recovers', async () => {
    harness.request.mockResolvedValueOnce(temporaryFailure).mockResolvedValueOnce(ready)
    CityBootstrapGate({ locale: 'en', children: 'City dashboard' })
    const cleanup = harness.effects[0]()
    await flushPoll()
    expect(harness.request).toHaveBeenCalledTimes(1)
    expect(harness.setters[0]).toHaveBeenCalledWith(temporaryFailure)
    await vi.advanceTimersByTimeAsync(2000)
    await flushPoll()
    expect(harness.request).toHaveBeenCalledTimes(2)
    expect(harness.setters[0]).toHaveBeenCalledWith(ready)
    expect(harness.setters[1]).toHaveBeenCalledWith('')
    if (typeof cleanup === 'function') cleanup()
  })

  it('stops polling a permanent failure', async () => {
    harness.request.mockResolvedValue({ ...temporaryFailure, retryable: false })
    CityBootstrapGate({ locale: 'en', children: 'City dashboard' })
    const cleanup = harness.effects[0]()
    await flushPoll()
    await vi.advanceTimersByTimeAsync(4000)
    expect(harness.request).toHaveBeenCalledTimes(1)
    if (typeof cleanup === 'function') cleanup()
  })

  it('rechecks a retryable non-2xx status and clears its error after recovery', async () => {
    harness.request.mockRejectedValueOnce(new BootstrapRequestError(temporaryFailure.message, temporaryFailure))
      .mockResolvedValueOnce(ready)
    CityBootstrapGate({ locale: 'en', children: 'City dashboard' })
    const cleanup = harness.effects[0]()
    await flushPoll()
    expect(harness.setters[1]).toHaveBeenCalledWith(temporaryFailure.message)
    await vi.advanceTimersByTimeAsync(2000)
    await flushPoll()
    expect(harness.request).toHaveBeenCalledTimes(2)
    expect(harness.setters[0]).toHaveBeenCalledWith(ready)
    expect(harness.setters[1]).toHaveBeenLastCalledWith('')
    if (typeof cleanup === 'function') cleanup()
  })
})
