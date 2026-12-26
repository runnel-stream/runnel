// Test doubles for the console API: a fetch mock answering from a route
// table, and a fake EventSource. Neither touches the network.
import { vi } from 'vitest'

export interface MockRequest {
  method: string
  url: URL
  headers: Headers
  body: string | undefined
  // signal is the request's abort signal, for a route that holds its
  // answer back.
  signal?: AbortSignal
}

export interface MockAnswer {
  status?: number
  body?: unknown
  // headers are sent with the answer, besides its content type.
  headers?: Record<string, string>
  // stream, instead of body, sends an event stream: each string is one
  // chunk of the body, read through response.body.
  stream?: string[]
}

// A route answers with a MockAnswer, or with a function of the request
// that returns one or a promise of one (an answer a test holds back). A
// function that throws makes the fetch reject. A body that is a string is
// sent as is, a Uint8Array as bytes (application/octet-stream); anything
// else as JSON.
export type Route = MockAnswer | ((req: MockRequest) => MockAnswer | Promise<MockAnswer>)

export interface FetchMock {
  calls: MockRequest[]
  // callsTo counts the calls whose method and path (and query, when the
  // key has one) match key, written as a route key.
  callsTo(key: string): MockRequest[]
}

// response is an answer whose body resolves at once: a real Response reads
// its body through streams, which fake timers can leave pending.
function response(status: number, text: string, extra?: Record<string, string>): Response {
  const bytes = new TextEncoder().encode(text)
  return {
    ok: status >= 200 && status < 300,
    status,
    statusText: '',
    headers: new Headers({ ...(text ? { 'Content-Type': 'application/json' } : {}), ...extra }),
    text: () => Promise.resolve(text),
    json: () => Promise.resolve(JSON.parse(text)),
    arrayBuffer: () => Promise.resolve(bytes.buffer),
  } as Response
}

// bytesResponse is an answer whose body is bytes.
function bytesResponse(status: number, bytes: Uint8Array, extra?: Record<string, string>): Response {
  const copy = bytes.slice()
  return {
    ok: status >= 200 && status < 300,
    status,
    statusText: '',
    headers: new Headers({ 'Content-Type': 'application/octet-stream', ...extra }),
    text: () => Promise.resolve(new TextDecoder().decode(copy)),
    arrayBuffer: () => Promise.resolve(copy.buffer),
  } as Response
}

// streamResponse is an event-stream answer whose body is a ReadableStream
// holding chunks, one read each, then closed.
function streamResponse(status: number, chunks: string[]): Response {
  const enc = new TextEncoder()
  const body = new ReadableStream<Uint8Array>({
    start(c) {
      for (const chunk of chunks) c.enqueue(enc.encode(chunk))
      c.close()
    },
  })
  return {
    ok: status >= 200 && status < 300,
    status,
    statusText: '',
    headers: new Headers({ 'Content-Type': 'text/event-stream' }),
    body,
    text: () => Promise.resolve(chunks.join('')),
  } as Response
}

function matches(key: string, req: MockRequest): boolean {
  const [method, target] = key.split(' ', 2)
  if (method !== req.method) return false
  return target.includes('?') ? target === req.url.pathname + req.url.search : target === req.url.pathname
}

// mockFetch replaces fetch with one that answers from routes, keyed
// "METHOD /path" (the query is ignored) or "METHOD /path?query" (matched
// exactly). A request no route matches is answered 599 so that a test
// sees it. Every request is recorded.
export function mockFetch(routes: Record<string, Route>): FetchMock {
  const calls: MockRequest[] = []
  const fn = vi.fn(async (input: RequestInfo | URL, init?: RequestInit) => {
    const url = new URL(typeof input === 'string' ? input : input instanceof URL ? input.href : input.url)
    const req: MockRequest = {
      method: (init?.method ?? 'GET').toUpperCase(),
      url,
      headers: new Headers(init?.headers),
      body: typeof init?.body === 'string' ? init.body : undefined,
      signal: init?.signal ?? undefined,
    }
    calls.push(req)
    if (init?.signal?.aborted) throw new DOMException('aborted', 'AbortError')
    const key = Object.keys(routes).find((k) => matches(k, req))
    if (key === undefined) {
      return response(599, JSON.stringify({ error: `no mock for ${req.method} ${url.pathname}${url.search}` }))
    }
    const route = routes[key]
    const answer = typeof route === 'function' ? await route(req) : route
    const status = answer.status ?? 200
    if (answer.stream) return streamResponse(status, answer.stream)
    if (ArrayBuffer.isView(answer.body)) return bytesResponse(status, answer.body as Uint8Array, answer.headers)
    if (answer.body === undefined || status === 204) return response(status, '', answer.headers)
    return response(status, typeof answer.body === 'string' ? answer.body : JSON.stringify(answer.body), answer.headers)
  })
  vi.stubGlobal('fetch', fn)
  return { calls, callsTo: (key) => calls.filter((c) => matches(key, c)) }
}

// FakeEventSource stands in for EventSource: a test drives it with open,
// emit and fail. Every instance made is kept in FakeEventSource.instances.
export class FakeEventSource {
  static readonly CONNECTING = 0
  static readonly OPEN = 1
  static readonly CLOSED = 2
  static instances: FakeEventSource[] = []

  readonly url: string
  readyState = FakeEventSource.CONNECTING
  private listeners = new Map<string, Set<(e: MessageEvent) => void>>()

  constructor(url: string | URL) {
    this.url = String(url)
    FakeEventSource.instances.push(this)
  }

  addEventListener(type: string, fn: (e: MessageEvent) => void) {
    let set = this.listeners.get(type)
    if (!set) this.listeners.set(type, (set = new Set()))
    set.add(fn)
  }

  removeEventListener(type: string, fn: (e: MessageEvent) => void) {
    this.listeners.get(type)?.delete(fn)
  }

  close() {
    this.readyState = FakeEventSource.CLOSED
  }

  private dispatch(type: string, data?: string) {
    const e = new MessageEvent(type, { data })
    for (const fn of this.listeners.get(type) ?? []) fn(e)
  }

  // open signals the connection made.
  open() {
    this.readyState = FakeEventSource.OPEN
    this.dispatch('open')
  }

  // emit sends a named event whose data is v as JSON.
  emit(event: string, v: unknown) {
    this.dispatch(event, JSON.stringify(v))
  }

  // send sends a named event whose data is text as it is.
  send(event: string, text: string) {
    this.dispatch(event, text)
  }

  // fail signals a connection error.
  fail() {
    this.dispatch('error')
  }

  // latest is the newest instance.
  static latest(): FakeEventSource {
    const es = FakeEventSource.instances.at(-1)
    if (!es) throw new Error('no EventSource made')
    return es
  }

  // install puts the fake on globalThis, forgetting earlier instances.
  static install() {
    FakeEventSource.instances = []
    vi.stubGlobal('EventSource', FakeEventSource)
  }
}
