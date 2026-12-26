import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, renderHook } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { FakeEventSource } from '../test/server'
import type { LiveProgress, RunDetail } from './types'
import { useFlow } from './useFlow'

function run(bytes: number, over: Partial<RunDetail> = {}): RunDetail {
  return {
    v: 1,
    uid: 'uid-1',
    name: 'r',
    namespace: 'p-e',
    pipeline: 'etl',
    phase: 'running',
    startedBy: { via: 'console' },
    recordedAt: '2026-12-16T10:00:00Z',
    nodes: [
      { id: 'a', phase: 'running', attempt: 1, restarts: 0, ports: [{ name: 'out', bytes }] },
      { id: 'b', phase: 'running', attempt: 1, restarts: 0, inputBytes: 0, lagBytes: 0 },
    ],
    final: false,
    full: true,
    bytes,
    live: true,
    ...over,
  }
}

function progress(at: number, durable: number, released = durable): LiveProgress {
  return { at, nodes: { a: { ports: { out: { durable, released, sealed: false } } } } }
}

function setup(record: RunDetail) {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const wrapper = ({ children }: { children: ReactNode }) => <QueryClientProvider client={client}>{children}</QueryClientProvider>
  return renderHook(({ r }) => useFlow('p', 'e', r), { wrapper, initialProps: { r: record } })
}

const advance = (ms: number) => act(() => vi.advanceTimersByTime(ms))

beforeEach(() => {
  vi.useFakeTimers()
  FakeEventSource.install()
})

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('useFlow', () => {
  it('live: gives a port its durable bytes, rate and movement, which lapse without an event', () => {
    const { result } = setup(run(0))
    const es = FakeEventSource.latest()
    act(() => es.open())
    expect(result.current.mode).toBe('live')
    act(() => es.emit('progress', progress(Date.now(), 0)))
    advance(1000)
    act(() => es.emit('progress', progress(Date.now(), 100000, 40000)))
    // The canvas draws durable; the record (the Output badge) carries released.
    expect(result.current.port('a', 'out')).toEqual({ bytes: 100000, rate: 100000, moving: true })
    expect(result.current.nodeMoving('a')).toBe(true)
    expect(result.current.record.nodes?.[0].ports?.[0].bytes).toBe(40000)
    advance(3100)
    expect(result.current.port('a', 'out')).toEqual({ bytes: 100000, rate: undefined, moving: false })
    expect(result.current.nodeMoving('a')).toBe(false)
    expect(result.current.record.nodes?.[0].ports?.[0].bytes).toBe(40000)
  })

  it('live: a server clock far behind the browser’s gives the same rate and movement', () => {
    const skew = 10 * 60 * 1000
    const { result } = setup(run(0))
    const es = FakeEventSource.latest()
    act(() => es.open())
    act(() => es.emit('progress', progress(Date.now() - skew, 0)))
    advance(1000)
    act(() => es.emit('progress', progress(Date.now() - skew, 100000)))
    expect(result.current.port('a', 'out')).toEqual({ bytes: 100000, rate: 100000, moving: true })
    advance(3100)
    expect(result.current.port('a', 'out')).toEqual({ bytes: 100000, rate: undefined, moving: false })
  })

  it('live: draws from the record until the first event, with nothing moving', () => {
    const { result } = setup(run(700))
    act(() => FakeEventSource.latest().open())
    expect(result.current.mode).toBe('live')
    expect(result.current.port('a', 'out')).toEqual({ bytes: 700, rate: undefined, moving: false })
  })

  it('live: a counter that drops is not moving, has no rate and shows the new value', () => {
    const { result } = setup(run(0))
    const es = FakeEventSource.latest()
    act(() => es.open())
    act(() => es.emit('progress', progress(Date.now(), 0)))
    advance(1000)
    act(() => es.emit('progress', progress(Date.now(), 100000)))
    advance(1000)
    act(() => es.emit('progress', progress(Date.now(), 50)))
    expect(result.current.port('a', 'out')).toEqual({ bytes: 50, rate: undefined, moving: false })
  })

  it('fallback: the record read again moves a port, without a rate', () => {
    const { result, rerender } = setup(run(0))
    const es = FakeEventSource.latest()
    act(() => {
      es.readyState = FakeEventSource.CLOSED
      es.fail()
    })
    expect(result.current.mode).toBe('fallback')
    advance(5000)
    rerender({ r: run(500) })
    expect(result.current.port('a', 'out')).toEqual({ bytes: 500, rate: undefined, moving: true })
    expect(result.current.nodeMoving('a')).toBe(true)
    advance(9900)
    expect(result.current.port('a', 'out').moving).toBe(true)
    advance(200)
    expect(result.current.port('a', 'out')).toEqual({ bytes: 500, rate: undefined, moving: false })
  })

  it('starts over for another run', () => {
    const { result, rerender } = setup(run(0))
    act(() => {
      FakeEventSource.latest().readyState = FakeEventSource.CLOSED
      FakeEventSource.latest().fail()
    })
    advance(1000)
    rerender({ r: run(500) })
    expect(result.current.port('a', 'out').moving).toBe(true)
    rerender({ r: run(900, { uid: 'uid-2' }) })
    expect(result.current.port('a', 'out')).toEqual({ bytes: 900, rate: undefined, moving: false })
  })

  it('a finished run opens no stream and nothing moves', () => {
    const { result, rerender } = setup(run(0, { phase: 'succeeded', final: true, live: false }))
    expect(FakeEventSource.instances).toHaveLength(0)
    advance(1000)
    rerender({ r: run(900, { phase: 'succeeded', final: true, live: false }) })
    expect(result.current.port('a', 'out')).toEqual({ bytes: 900, rate: undefined, moving: false })
    expect(result.current.nodeMoving('a')).toBe(false)
    expect(vi.getTimerCount()).toBe(0)
  })

  it('stops its timer on unmount', () => {
    const { unmount } = setup(run(0))
    expect(vi.getTimerCount()).toBeGreaterThan(0)
    unmount()
    expect(vi.getTimerCount()).toBe(0)
  })
})
