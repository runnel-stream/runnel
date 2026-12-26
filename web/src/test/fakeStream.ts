// A fake stream behind the console's byte range route, for mockFetch: it
// answers `…/bytes?offset&limit` as the read API does (the bytes, Runnel-
// Released, Runnel-Sealed, Runnel-Head-End, 410 {trimmed}, 416) and lets a
// test write to it, seal it and trim it while a viewer reads.
import type { MockAnswer, MockRequest, Route } from './server'

export interface FakeStreamOptions {
  data?: string | Uint8Array
  // trimmed is the trim point: nothing below it is readable but the head.
  trimmed?: number
  // head is the end of a kept head: [0, head) stays readable below the
  // trim point.
  head?: number
  sealed?: boolean
}

export interface FakeStream {
  // route answers the byte range route; give it to mockFetch under
  // streamBytesKey(target).
  route: Route
  // reads holds the offset of every read asked, in order.
  reads: number[]
  readonly data: Uint8Array
  readonly released: number
  readonly sealed: boolean
  append(data: string | Uint8Array): void
  seal(): void
  // trimTo moves the trim point to n, keeping a head of head bytes (none
  // by default).
  trimTo(n: number, head?: number): void
  // answerNext answers the next reads with these answers, one each, in
  // place of the stream's (a 503 or a 404, say). They are never held.
  answerNext(...answers: MockAnswer[]): void
  // hold holds every answer from now (or those of the reads when picks)
  // until the function it returns is called; the held answers are then
  // given as the stream stands.
  hold(when?: (offset: number, limit: number) => boolean): () => void
}

// streamBytesKey is the mockFetch route key of a target's byte range
// route.
export function streamBytesKey(t: { project: string; env: string; run: string; node: string; port: string }): string {
  const s = encodeURIComponent
  return `GET /api/envs/${s(t.project)}/${s(t.env)}/runs/${s(t.run)}/streams/${s(t.node)}/${s(t.port)}/bytes`
}

const enc = new TextEncoder()
const bytesOf = (d: string | Uint8Array) => (typeof d === 'string' ? enc.encode(d) : d)

export function fakeStream(opts: FakeStreamOptions = {}): FakeStream {
  let data = bytesOf(opts.data ?? '')
  let trimmed = opts.trimmed ?? 0
  let head = opts.head ?? 0
  let sealed = opts.sealed ?? false
  const queued: MockAnswer[] = []
  let held: Promise<void> | null = null
  let holds: (offset: number, limit: number) => boolean = () => true

  function answer(req: MockRequest): MockAnswer {
    const queuedAnswer = queued.shift()
    if (queuedAnswer) return queuedAnswer
    const offset = Number(req.url.searchParams.get('offset') ?? 0)
    const limit = Number(req.url.searchParams.get('limit') ?? 262144)
    const released = data.length
    if (offset > released) return { status: 416, body: { error: `offset ${offset} is beyond ${released}` } }
    const headers: Record<string, string> = { 'Runnel-Released': String(released), 'Runnel-Sealed': String(sealed) }
    if (offset < head && head < trimmed) {
      const end = Math.min(offset + limit, head)
      if (end < offset + limit) headers['Runnel-Head-End'] = String(end)
      return { body: data.slice(offset, end), headers }
    }
    if (offset < trimmed && offset < released) return { status: 410, body: { error: 'trimmed', trimmed } }
    return { body: data.slice(offset, Math.min(offset + limit, released)), headers }
  }

  const s: FakeStream = {
    reads: [],
    route: async (req) => {
      const offset = Number(req.url.searchParams.get('offset') ?? 0)
      s.reads.push(offset)
      if (held && queued.length === 0 && holds(offset, Number(req.url.searchParams.get('limit') ?? 262144))) await held
      return answer(req)
    },
    get data() {
      return data
    },
    get released() {
      return data.length
    },
    get sealed() {
      return sealed
    },
    append(d) {
      const b = bytesOf(d)
      const next = new Uint8Array(data.length + b.length)
      next.set(data)
      next.set(b, data.length)
      data = next
    },
    seal() {
      sealed = true
    },
    trimTo(n, h = 0) {
      trimmed = n
      head = h
    },
    answerNext(...answers) {
      queued.push(...answers)
    },
    hold(when = () => true) {
      holds = when
      let release = () => {}
      held = new Promise<void>((r) => (release = r))
      return () => {
        held = null
        release()
      }
    },
  }
  return s
}
