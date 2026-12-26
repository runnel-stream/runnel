import { cleanup, renderHook, waitFor } from '@testing-library/react'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { useScan } from './scan'
import type { ScanCandidate } from './types'
import { mockFetch } from '../test/server'

afterEach(() => {
  cleanup()
  vi.unstubAllGlobals()
})

const progress = (repository: string) => `event: progress\ndata: ${JSON.stringify({ repository, tags: 2, ms: 7, error: '' })}\n\n`

const candidate: ScanCandidate = {
  repository: 'runnel-stream/csv',
  tag: 'v1.2.0',
  version: 'v1.2.0',
  image: 'ghcr.io/runnel-stream/csv@sha256:aa',
  name: 'csv',
  network: false,
  size: 2048,
  installed: false,
}

// openStreams stubs fetch with event-stream answers that send chunks and
// then stay open, as a scan still running does. Each call's url and
// signal are kept.
function openStreams(chunks: string[]) {
  const calls: { url: string; signal?: AbortSignal }[] = []
  const enc = new TextEncoder()
  vi.stubGlobal(
    'fetch',
    vi.fn(async (input: string, init?: RequestInit) => {
      calls.push({ url: String(input), signal: init?.signal ?? undefined })
      const signal = init?.signal
      return {
        ok: true,
        status: 200,
        statusText: '',
        headers: new Headers({ 'Content-Type': 'text/event-stream' }),
        body: new ReadableStream<Uint8Array>({
          start(c) {
            for (const chunk of chunks) c.enqueue(enc.encode(chunk))
            signal?.addEventListener('abort', () => c.error(new DOMException('aborted', 'AbortError')))
          },
        }),
      }
    }),
  )
  return calls
}

describe('useScan', () => {
  it('appends progress, then the result sets the candidates and done', async () => {
    const f = mockFetch({
      'POST /api/registries/r/scan': { stream: [progress('a'), progress('b'), `event: result\ndata: ${JSON.stringify({ registry: 'r', candidates: [candidate] })}\n\n`] },
    })
    const { result } = renderHook(() => useScan('r', false, 0))
    expect(result.current.status).toBe('scanning')
    await waitFor(() => expect(result.current.status).toBe('done'))
    expect(result.current.progress.map((p) => p.repository)).toEqual(['a', 'b'])
    expect(result.current.candidates).toEqual([candidate])
    expect(result.current.error).toBeUndefined()
    expect(f.calls.map((c) => c.url.pathname + c.url.search)).toEqual(['/api/registries/r/scan'])
  })

  it('an error event fails the scan with its text', async () => {
    const text = 'scan of registry r did not finish within 2m0s: name fewer repositories in its repositories, or hide some'
    mockFetch({ 'POST /api/registries/r/scan': { stream: [progress('a'), `event: error\ndata: ${JSON.stringify({ error: text })}\n\n`] } })
    const { result } = renderHook(() => useScan('r', false, 0))
    await waitFor(() => expect(result.current.status).toBe('failed'))
    expect(result.current.error).toBe(text)
    expect(result.current.progress).toHaveLength(1)
  })

  it('a 404 answer fails the scan with its text', async () => {
    mockFetch({ 'POST /api/registries/r/scan': { status: 404, body: { error: 'registry r does not exist' } } })
    const { result } = renderHook(() => useScan('r', false, 0))
    await waitFor(() => expect(result.current.status).toBe('failed'))
    expect(result.current.error).toBe('registry r does not exist')
  })

  it('a stream that ends after progress only is stopped', async () => {
    mockFetch({ 'POST /api/registries/r/scan': { stream: [progress('a')] } })
    const { result } = renderHook(() => useScan('r', false, 0))
    await waitFor(() => expect(result.current.status).toBe('stopped'))
    expect(result.current.progress.map((p) => p.repository)).toEqual(['a'])
    expect(result.current.error).toBeUndefined()
  })

  it('changing allTags aborts the scan and starts one with ?allTags=1, from nothing', async () => {
    const calls = openStreams([progress('a')])
    const { result, rerender } = renderHook(({ all }) => useScan('my reg', all, 0), { initialProps: { all: false } })
    await waitFor(() => expect(result.current.progress).toHaveLength(1))
    rerender({ all: true })
    expect(calls[0].signal?.aborted).toBe(true)
    expect(result.current).toEqual({ status: 'scanning', progress: [], candidates: [] })
    await waitFor(() => expect(calls).toHaveLength(2))
    expect(new URL(calls[0].url).pathname).toBe('/api/registries/my%20reg/scan')
    expect(new URL(calls[0].url).search).toBe('')
    expect(new URL(calls[1].url).search).toBe('?allTags=1')
    expect(calls[1].signal?.aborted).toBe(false)
  })

  it('a new run starts a new scan', async () => {
    mockFetch({ 'POST /api/registries/r/scan': { stream: [progress('a')] } })
    const { result, rerender } = renderHook(({ run }) => useScan('r', false, run), { initialProps: { run: 0 } })
    await waitFor(() => expect(result.current.status).toBe('stopped'))
    rerender({ run: 1 })
    expect(result.current.status).toBe('scanning')
    await waitFor(() => expect(result.current.status).toBe('stopped'))
    expect(result.current.progress).toHaveLength(1)
  })

  it('unmount aborts the scan', async () => {
    const calls = openStreams([progress('a')])
    const { result, unmount } = renderHook(() => useScan('r', false, 0))
    await waitFor(() => expect(result.current.progress).toHaveLength(1))
    unmount()
    expect(calls).toHaveLength(1)
    expect(calls[0].signal?.aborted).toBe(true)
  })
})
