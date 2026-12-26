import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, renderHook } from '@testing-library/react'
import { createElement, type ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { useLiveRun } from './liveRun'
import { keys } from './queries'
import { FakeEventSource } from '../test/server'
import type { LiveProgress } from './types'

function setup() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  const wrapper = ({ children }: { children: ReactNode }) => createElement(QueryClientProvider, { client }, children)
  return { client, wrapper }
}

const progress: LiveProgress = { at: 1000, nodes: { a: { inputBytes: 5, ports: { out: { durable: 10, released: 8, sealed: false } } } } }

beforeEach(() => {
  FakeEventSource.install()
})

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

describe('useLiveRun', () => {
  it('opens the run live stream', () => {
    const { wrapper } = setup()
    const { result } = renderHook(() => useLiveRun('p', 'e', 'u', true), { wrapper })
    expect(FakeEventSource.instances).toHaveLength(1)
    expect(FakeEventSource.latest().url).toBe(new URL('api/envs/p/e/runs/u/live', document.baseURI).href)
    expect(result.current).toEqual({ mode: 'fallback', progress: null, ended: false })
  })

  it('opens nothing when not enabled', () => {
    const { wrapper } = setup()
    const { result } = renderHook(() => useLiveRun('p', 'e', 'u', false), { wrapper })
    expect(FakeEventSource.instances).toHaveLength(0)
    expect(result.current.mode).toBe('fallback')
  })

  it('is live once open and returns the newest progress', () => {
    const { wrapper } = setup()
    const { result } = renderHook(() => useLiveRun('p', 'e', 'u', true), { wrapper })
    const es = FakeEventSource.latest()
    act(() => es.open())
    expect(result.current.mode).toBe('live')
    act(() => es.emit('progress', progress))
    expect(result.current.progress).toEqual(progress)
    const next = { ...progress, at: 2000 }
    act(() => es.emit('progress', next))
    expect(result.current.progress).toEqual(next)
  })

  it('on end closes, marks ended and invalidates the run', async () => {
    const { client, wrapper } = setup()
    client.setQueryData(keys.run('p', 'e', 'u'), { phase: 'Running' })
    const { result } = renderHook(() => useLiveRun('p', 'e', 'u', true), { wrapper })
    const es = FakeEventSource.latest()
    act(() => es.open())
    act(() => es.emit('progress', progress))
    await act(async () => es.send('end', '{}'))
    expect(es.readyState).toBe(FakeEventSource.CLOSED)
    expect(result.current).toEqual({ mode: 'fallback', progress: null, ended: true })
    expect(client.getQueryState(keys.run('p', 'e', 'u'))?.isInvalidated).toBe(true)
  })

  it('on a server error closes and falls back', () => {
    const { wrapper } = setup()
    const { result } = renderHook(() => useLiveRun('p', 'e', 'u', true), { wrapper })
    const es = FakeEventSource.latest()
    act(() => es.open())
    act(() => es.emit('progress', progress))
    act(() => es.emit('error', { error: 'gave up' }))
    expect(es.readyState).toBe(FakeEventSource.CLOSED)
    expect(result.current).toEqual({ mode: 'fallback', progress: null, ended: false })
  })

  it('on a closed connection falls back and makes no second stream', () => {
    const { wrapper } = setup()
    const { result } = renderHook(() => useLiveRun('p', 'e', 'u', true), { wrapper })
    const es = FakeEventSource.latest()
    act(() => {
      es.readyState = FakeEventSource.CLOSED
      es.fail()
    })
    expect(result.current.mode).toBe('fallback')
    expect(FakeEventSource.instances).toHaveLength(1)
  })

  it('while the browser reconnects falls back, then is live again on open', () => {
    const { wrapper } = setup()
    const { result } = renderHook(() => useLiveRun('p', 'e', 'u', true), { wrapper })
    const es = FakeEventSource.latest()
    act(() => es.open())
    act(() => es.emit('progress', progress))
    act(() => {
      es.readyState = FakeEventSource.CONNECTING
      es.fail()
    })
    expect(result.current).toEqual({ mode: 'fallback', progress: null, ended: false })
    expect(es.readyState).not.toBe(FakeEventSource.CLOSED)
    act(() => es.open())
    expect(result.current.mode).toBe('live')
    expect(result.current.progress).toBeNull()
    expect(FakeEventSource.instances).toHaveLength(1)
  })

  it('closes on unmount', () => {
    const { wrapper } = setup()
    const { unmount } = renderHook(() => useLiveRun('p', 'e', 'u', true), { wrapper })
    const es = FakeEventSource.latest()
    unmount()
    expect(es.readyState).toBe(FakeEventSource.CLOSED)
  })

  it('closes when disabled', () => {
    const { wrapper } = setup()
    const { result, rerender } = renderHook(({ on }) => useLiveRun('p', 'e', 'u', on), { wrapper, initialProps: { on: true } })
    const es = FakeEventSource.latest()
    act(() => es.open())
    rerender({ on: false })
    expect(es.readyState).toBe(FakeEventSource.CLOSED)
    expect(result.current.mode).toBe('fallback')
  })
})
