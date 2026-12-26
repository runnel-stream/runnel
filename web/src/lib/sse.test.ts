import { afterEach, describe, expect, it, vi, type Mock } from 'vitest'
import { ApiError } from './api'
import { postEventStream } from './sse'
import { mockFetch } from '../test/server'

afterEach(() => {
  vi.unstubAllGlobals()
})

// byteStream stubs fetch with an event-stream answer whose body sends
// chunks as given, bytes and all, then closes, or stays open when open is
// set (a stream still waiting for the server).
function byteStream(chunks: (string | Uint8Array)[], open = false) {
  const enc = new TextEncoder()
  const fn = vi.fn(async () => ({
    ok: true,
    status: 200,
    statusText: '',
    headers: new Headers({ 'Content-Type': 'text/event-stream' }),
    body: new ReadableStream<Uint8Array>({
      start(c) {
        for (const chunk of chunks) c.enqueue(typeof chunk === 'string' ? enc.encode(chunk) : chunk)
        if (!open) c.close()
      },
    }),
  }))
  vi.stubGlobal('fetch', fn)
  return fn
}

describe('postEventStream', () => {
  it('delivers events in order, also when a frame is split across chunks', async () => {
    mockFetch({ 'POST /api/registries/r/scan': { stream: ['event: progress\ndata: {"repository":"a","tags":2,', '"ms":5,"error":""}\n\nevent: result\ndata: {"registry":"r","candidates":[]}\n\n'] } })
    const got: [string, unknown][] = []
    await postEventStream('api/registries/r/scan', { event: (n, d) => got.push([n, d]) })
    expect(got).toEqual([['progress', { repository: 'a', tags: 2, ms: 5, error: '' }], ['result', { registry: 'r', candidates: [] }]])
  })

  it('sends Content-Type application/json and no body', async () => {
    const f = mockFetch({ 'POST /api/registries/r/scan': { stream: ['event: result\ndata: {"registry":"r","candidates":[]}\n\n'] } })
    await postEventStream('api/registries/r/scan', { event: () => {} })
    expect(f.calls).toHaveLength(1)
    expect(f.calls[0].method).toBe('POST')
    expect(f.calls[0].headers.get('Content-Type')).toBe('application/json')
    expect(f.calls[0].body).toBeUndefined()
  })

  it('rejects with the JSON error of a non-2xx answer', async () => {
    mockFetch({ 'POST /api/registries/r/scan': { status: 404, body: { error: 'registry r does not exist' } } })
    const event = vi.fn()
    const err = await postEventStream('api/registries/r/scan', { event }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(ApiError)
    expect((err as ApiError).status).toBe(404)
    expect((err as ApiError).message).toBe('registry r does not exist')
    expect(event).not.toHaveBeenCalled()
  })

  it('rejects with the plain text of a 415', async () => {
    mockFetch({ 'POST /api/registries/r/scan': { status: 415, body: 'unsupported media type: application/json only\n' } })
    const err = await postEventStream('api/registries/r/scan', { event: () => {} }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(ApiError)
    expect((err as ApiError).status).toBe(415)
    expect((err as ApiError).message).toBe('unsupported media type: application/json only')
  })

  it('resolves when the stream ends without a terminal event', async () => {
    mockFetch({ 'POST /api/registries/r/scan': { stream: ['event: progress\ndata: {"repository":"a","tags":1,"ms":3,"error":""}\n\n'] } })
    const got: [string, unknown][] = []
    await expect(postEventStream('api/registries/r/scan', { event: (n, d) => got.push([n, d]) })).resolves.toBeUndefined()
    expect(got).toEqual([['progress', { repository: 'a', tags: 1, ms: 3, error: '' }]])
  })

  it('stops reading when aborted', async () => {
    mockFetch({
      'POST /api/registries/r/scan': {
        stream: [
          'event: progress\ndata: {"repository":"a","tags":1,"ms":3,"error":""}\n\n',
          'event: progress\ndata: {"repository":"b","tags":1,"ms":3,"error":""}\n\n',
          'event: result\ndata: {"registry":"r","candidates":[]}\n\n',
        ],
      },
    })
    const ac = new AbortController()
    const got: string[] = []
    const err = await postEventStream(
      'api/registries/r/scan',
      {
        event: (n, d) => {
          got.push(`${n} ${(d as { repository?: string }).repository}`)
          ac.abort()
        },
      },
      { signal: ac.signal },
    ).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(DOMException)
    expect((err as DOMException).name).toBe('AbortError')
    expect(got).toEqual(['progress a'])
  })

  it('rejects when a data line is not JSON', async () => {
    mockFetch({ 'POST /api/registries/r/scan': { stream: ['event: progress\ndata: {"repository":"a","tags":1,"ms":3,"error":""}\n\n', 'event: result\ndata: not json\n\n'] } })
    const got: string[] = []
    const err = await postEventStream('api/registries/r/scan', { event: (n) => got.push(n) }).catch((e: unknown) => e)
    expect(err).toBeInstanceOf(ApiError)
    expect((err as ApiError).status).toBe(0)
    expect(got).toEqual(['progress'])
  })

  it('joins a multi-byte character split across two chunks', async () => {
    const bytes = new TextEncoder().encode('event: progress\ndata: {"repository":"café","tags":1,"ms":3,"error":""}\n\n')
    // Cut between the two bytes of "é".
    const cut = bytes.indexOf(0xc3) + 1
    byteStream([bytes.slice(0, cut), bytes.slice(cut)])
    const got: unknown[] = []
    await postEventStream('api/registries/r/scan', { event: (_, d) => got.push(d) })
    expect(got).toEqual([{ repository: 'café', tags: 1, ms: 3, error: '' }])
  })

  it('reads CRLF and lone CR line endings, also a CRLF split across chunks', async () => {
    byteStream([
      'event: progress\r\ndata: {"repository":"a","tags":1,"ms":3,"error":""}\r\n\r\n',
      'event: progress\rdata: {"repository":"b","tags":1,"ms":3,"error":""}\r\r',
      // The CR ends one chunk and its LF starts the next: one line ending.
      'event: result\r',
      '\ndata: {"registry":"r","candidates":[]}\r\n\r',
      '\n',
    ])
    const got: [string, unknown][] = []
    await postEventStream('api/registries/r/scan', { event: (n, d) => got.push([n, d]) })
    expect(got).toEqual([
      ['progress', { repository: 'a', tags: 1, ms: 3, error: '' }],
      ['progress', { repository: 'b', tags: 1, ms: 3, error: '' }],
      ['result', { registry: 'r', candidates: [] }],
    ])
  })

  it('drops a last frame not ended by a blank line, and resolves', async () => {
    byteStream(['event: progress\ndata: {"repository":"a","tags":1,"ms":3,"error":""}\n\n', 'event: result\ndata: {"registry":"r","candidates":[]}\n'])
    const got: string[] = []
    await expect(postEventStream('api/registries/r/scan', { event: (n) => got.push(n) })).resolves.toBeUndefined()
    expect(got).toEqual(['progress'])
  })

  it('rejects with an AbortError when aborted while a read waits', async () => {
    byteStream(['event: progress\ndata: {"repository":"a","tags":1,"ms":3,"error":""}\n\n'], true)
    const ac = new AbortController()
    const got: string[] = []
    const call = postEventStream('api/registries/r/scan', { event: (n) => got.push(n) }, { signal: ac.signal }).catch((e: unknown) => e)
    await vi.waitFor(() => expect(got).toEqual(['progress']))
    ac.abort()
    const err = await call
    expect(err).toBeInstanceOf(DOMException)
    expect((err as DOMException).name).toBe('AbortError')
  })

  it("makes the request with credentials 'same-origin'", async () => {
    const fn = byteStream(['event: result\ndata: {"registry":"r","candidates":[]}\n\n'])
    await postEventStream('api/registries/r/scan', { event: () => {} })
    expect(fn).toHaveBeenCalledTimes(1)
    const init = (fn as Mock).mock.calls[0][1] as RequestInit
    expect(init.credentials).toBe('same-origin')
  })
})
