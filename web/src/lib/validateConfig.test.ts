import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, renderHook } from '@testing-library/react'
import { createElement, type ReactNode } from 'react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { useValidateConfig, VALIDATE_DEBOUNCE_MS } from './queries'
import { mockFetch, type MockAnswer } from '../test/server'

function setup() {
  const client = new QueryClient({ defaultOptions: { queries: { retry: false }, mutations: { retry: false } } })
  const wrapper = ({ children }: { children: ReactNode }) => createElement(QueryClientProvider, { client }, children)
  return { client, wrapper }
}

const tick = (ms: number) => act(() => vi.advanceTimersByTimeAsync(ms))
const path = 'POST /api/rills/http/1.2.0/validate'

beforeEach(() => {
  vi.useFakeTimers()
})

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('useValidateConfig', () => {
  it('is 500 ms', () => {
    expect(VALIDATE_DEBOUNCE_MS).toBe(500)
  })

  it('posts {config} 500 ms after the last change and returns the errors', async () => {
    const f = mockFetch({ [path]: { body: { valid: false, errors: [{ path: '/url', message: 'required: url' }], truncated: true } } })
    const { wrapper } = setup()
    const { result, rerender } = renderHook(({ c }) => useValidateConfig('http@1.2.0', c), { wrapper, initialProps: { c: { a: 1 } as unknown } })
    expect(result.current.pending).toBe(true)
    await tick(300)
    rerender({ c: { a: 2 } })
    await tick(300)
    expect(f.callsTo(path)).toHaveLength(0)
    await tick(200)
    expect(f.callsTo(path)).toHaveLength(1)
    const req = f.callsTo(path)[0]
    expect(JSON.parse(req.body!)).toEqual({ config: { a: 2 } })
    expect(req.headers.get('Content-Type')).toBe('application/json')
    await tick(0)
    expect(result.current).toEqual({ errors: [{ path: '/url', message: 'required: url' }], truncated: true, pending: false, failed: false })
  })

  it('does not post again for an equal config', async () => {
    const f = mockFetch({ [path]: { body: { valid: true, errors: [] } } })
    const { wrapper } = setup()
    const { rerender } = renderHook(({ c }) => useValidateConfig('http@1.2.0', c), { wrapper, initialProps: { c: { a: 1 } as unknown } })
    await tick(600)
    rerender({ c: { a: 1 } })
    await tick(600)
    expect(f.callsTo(path)).toHaveLength(1)
  })

  it('ignores an older answer that arrives after a newer request', async () => {
    const answers: ((a: MockAnswer) => void)[] = []
    mockFetch({ [path]: () => new Promise<MockAnswer>((resolve) => answers.push(resolve)) })
    const { wrapper } = setup()
    const { result, rerender } = renderHook(({ c }) => useValidateConfig('http@1.2.0', c), { wrapper, initialProps: { c: { v: 1 } as unknown } })
    await tick(500)
    rerender({ c: { v: 2 } })
    await tick(500)
    expect(answers).toHaveLength(2)
    await act(async () => answers[1]({ body: { valid: false, errors: [{ path: '', message: 'new' }] } }))
    await tick(0)
    expect(result.current.errors).toEqual([{ path: '', message: 'new' }])
    await act(async () => answers[0]({ body: { valid: false, errors: [{ path: '', message: 'old' }] } }))
    await tick(0)
    expect(result.current.errors).toEqual([{ path: '', message: 'new' }])
    expect(result.current.pending).toBe(false)
  })

  it('makes no request without a rill or a version', async () => {
    const f = mockFetch({})
    const { wrapper } = setup()
    const { result } = renderHook(() => useValidateConfig(undefined, { a: 1 }), { wrapper })
    renderHook(() => useValidateConfig('http', { a: 1 }), { wrapper })
    await tick(1000)
    expect(f.calls).toHaveLength(0)
    expect(result.current).toEqual({ errors: [], truncated: false, pending: false, failed: false })
  })

  it.each([400, 404, 500])('a %i answer gives failed and no errors', async (status) => {
    mockFetch({ [path]: { status, body: { error: 'config nests too deep: not checked' } } })
    const { wrapper } = setup()
    const { result } = renderHook(() => useValidateConfig('http@1.2.0', { a: 1 }), { wrapper })
    await tick(500)
    await tick(0)
    expect(result.current).toEqual({ errors: [], truncated: false, pending: false, failed: true })
  })

  it('a network failure gives failed and no errors', async () => {
    mockFetch({
      [path]: () => {
        throw new TypeError('offline')
      },
    })
    const { wrapper } = setup()
    const { result } = renderHook(() => useValidateConfig('http@1.2.0', { a: 1 }), { wrapper })
    await tick(500)
    await tick(0)
    expect(result.current).toEqual({ errors: [], truncated: false, pending: false, failed: true })
  })

  it('keeps nothing in the caches and puts the config in no key', async () => {
    mockFetch({ [path]: { body: { valid: true, errors: [] } } })
    const { client, wrapper } = setup()
    const secret = 's3cret-config-value'
    const { result } = renderHook(() => useValidateConfig('http@1.2.0', { token: secret }), { wrapper })
    await tick(500)
    await tick(0)
    expect(result.current.pending).toBe(false)
    await tick(10)
    expect(client.getMutationCache().getAll()).toHaveLength(0)
    for (const q of client.getQueryCache().getAll()) {
      expect(JSON.stringify(q.queryKey)).not.toContain(secret)
      expect(JSON.stringify(q.state.data ?? null)).not.toContain(secret)
    }
  })
  it.each([
    ['no body', undefined],
    ['errors not an array', { valid: false, errors: 'x' }],
    ['valid false with no errors', { valid: false, errors: [] }],
    ['not an object', [1]],
  ])('an answer with %s gives failed', async (_, body) => {
    mockFetch({ [path]: { body } })
    const { wrapper } = setup()
    const { result } = renderHook(() => useValidateConfig('http@1.2.0', { a: 1 }), { wrapper })
    await tick(500)
    await tick(0)
    expect(result.current).toEqual({ errors: [], truncated: false, pending: false, failed: true })
  })
})
