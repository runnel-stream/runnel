// useStreamWindow holds a window of consecutive lines of a run's stream,
// read by byte range a page at a time: it moves through the stream on
// request, follows a live one, and keeps at most maxWindowPages pages.
// Range reads are not cacheable by key, so it does not use TanStack Query:
// its state lives in a controller and is published as snapshots.
import { useEffect, useMemo, useSyncExternalStore } from 'react'
import { ApiError, requestBytes } from './api'
import { runPath, seg } from './queries'
import { decodeLines, pageBytes, type StreamLine } from './streamLines'

export const maxWindowPages = 32

export interface StreamTarget {
  project: string
  env: string
  run: string
  node: string
  port: string
}

export type Gap =
  | { kind: 'trimmed-start'; to: number } // no head is kept: nothing below `to`
  | { kind: 'trimmed-middle'; from?: number; to: number } // a head is kept; it ends at `from` (absent until a forward read met it), the stream resumes at `to`

export interface StreamWindow {
  lines: StreamLine[] // consecutive lines of the window, in stream order
  start: number // offset of lines[0] (or of the window when empty)
  end: number // offset after the last line held
  released: number // the stream's readable end, as last heard
  sealed: boolean
  first: number // first readable offset: 0, or the trim point when there is no kept head
  gap?: Gap // known gap, once met
  gapIndex?: number // index in `lines` before which a trimmed-middle divider sits, when inside the window
  status: 'loading' | 'ready' | 'gone' | 'error'
  error?: unknown
  following: boolean
  atStart: boolean // start === first
  atEnd: boolean // the last forward read reached `released`: an unfinished last line held back still counts as at the end
  loadBefore(): void // one page before `start`; no-op when atStart or already loading
  loadAfter(): void // one page after `end`; no-op when atEnd or already loading
  jumpTo(offset: number): void // drop the window, begin at the first whole line at or after offset
  jumpToEnd(): void // begin one page before `released`
  setFollowing(on: boolean): void // on: jumpToEnd if not atEnd
  retry(): void
}

// The most bytes the window holds.
const maxWindowBytes = maxWindowPages * pageBytes

// Polling of a live stream: while following, and otherwise.
const followMs = 1000
const watchMs = 3000

// A 503 is asked again after busyMs, up to busyTries asks in all.
const busyMs = 1000
const busyTries = 5

// After the run ends, a stream not yet known sealed is polled at most
// endPolls more times, so that its last lines and its seal are seen.
const endPolls = 10

// Background polls that fail one after another before the error is shown.
const pollTries = 5

// While following, a window further than catchUpPages pages behind the
// end begins again at the end; nearer, it reads on at once.
const catchUpPages = 4

// The most reads one move makes (a trim point met, a stream replaced)
// before it gives up: a bound, so that a stream changing under it cannot
// make it loop.
const maxHops = 6

type Read =
  | { kind: 'bytes'; offset: number; bytes: Uint8Array; released: number; sealed: boolean; headEnd?: number }
  | { kind: 'trimmed'; to: number } // 410
  | { kind: 'beyond' } // 416

type Reader = (offset: number, limit?: number) => Promise<Read>

type Op = 'jump' | 'before' | 'after' | 'poll'

// Stale is thrown out of a move that a newer one replaced.
const stale = Symbol('stale')

class StreamController {
  private target: StreamTarget | null
  private live = false
  private visible = true
  private disposed = true
  private listeners = new Set<() => void>()
  private snap: StreamWindow

  // The window.
  private lines: StreamLine[] = []
  private start = 0
  private end = 0
  // readEnd is the offset after the bytes the last forward read gave: past
  // end by an unfinished last line held back.
  private readEnd = 0
  // endAtLineStart says end begins a line (else a forward read skips to
  // the next one).
  private endAtLineStart = true
  private released = 0
  private releasedKnown = false
  private sealed = false
  private first = 0
  private gap?: Gap
  // headKept says whether the stream keeps a head below its trim point:
  // unknown until a trim point is met.
  private headKept?: boolean
  private status: StreamWindow['status'] = 'loading'
  private error?: unknown
  private following = false

  private cur: { ctrl: AbortController; op: Op } | null = null
  private timer: ReturnType<typeof setTimeout> | null = null
  // endLeft is the polls left after the run ended (see endPolls).
  private endLeft = 0
  // pollFails counts background polls failed in a row.
  private pollFails = 0

  constructor(target: StreamTarget | null) {
    this.target = target
    this.snap = this.snapshot()
  }

  subscribe = (fn: () => void) => {
    this.listeners.add(fn)
    return () => void this.listeners.delete(fn)
  }

  getSnapshot = () => this.snap

  setOpts(live: boolean, visible: boolean) {
    if (live === this.live && visible === this.visible) return
    // The run ended while viewed: poll on until the seal is heard.
    if (this.live && !live) this.endLeft = endPolls
    this.live = live
    this.visible = visible
    if (!this.disposed) this.schedule()
  }

  // open starts reading: at the end, following, for a live stream; else at
  // the start.
  open() {
    this.disposed = false
    if (!this.target) return
    this.following = this.live
    if (this.live) this.moveToEnd()
    else this.move(0, true)
  }

  // dispose aborts what is in flight and stops polling; open starts again.
  dispose() {
    this.disposed = true
    this.cur?.ctrl.abort()
    this.cur = null
    this.clearTimer()
  }

  // --- actions ---

  loadBefore = () => {
    if (this.cur || this.atStart() || this.status !== 'ready') return
    // At a trim point above a kept head whose end is not known: nothing to
    // read before it (jumpTo(0) reads the head).
    if (this.gap?.kind === 'trimmed-middle' && this.start === this.gap.to && this.gap.from === undefined) return
    // The window gives up its end as it grows at the start: it no longer
    // follows.
    this.following = false
    this.run('before', (read) => this.before(read))
  }

  loadAfter = () => {
    if (this.cur || this.atEnd() || this.status !== 'ready') return
    this.run('after', (read) => this.after(read))
  }

  jumpTo = (offset: number) => {
    this.following = false
    this.move(Math.max(0, offset), false)
  }

  jumpToEnd = () => this.moveToEnd()

  setFollowing = (on: boolean) => {
    if (on === this.following) return
    this.following = on
    if (on && !this.atEnd()) {
      this.moveToEnd()
      return
    }
    // Off: an append in flight stops at once.
    if (!on && this.cur?.op === 'poll') {
      this.cur.ctrl.abort()
      this.cur = null
    }
    this.schedule()
    this.emit()
  }

  retry = () => {
    if (this.following) this.moveToEnd()
    else this.move(this.start, true)
  }

  // --- moves ---

  private move(offset: number, lineStart: boolean) {
    this.run('jump', (read) => this.jump(read, offset, lineStart))
  }

  private moveToEnd() {
    this.run('jump', (read) => this.toEnd(read))
  }

  // run makes op the one move in flight, aborting any other, and settles
  // its outcome.
  private run(op: Op, body: (read: Reader) => Promise<void>) {
    if (this.disposed || !this.target) return
    this.cur?.ctrl.abort()
    this.clearTimer()
    const mine = { ctrl: new AbortController(), op }
    this.cur = mine
    if (op === 'jump') {
      this.clear()
      this.status = 'loading'
      this.error = undefined
      this.emit()
    }
    const live = () => this.cur === mine && !this.disposed
    const read = async (offset: number, limit = pageBytes) => {
      const r = await this.fetch(offset, limit, mine.ctrl.signal)
      if (!live()) throw stale
      return r
    }
    body(read).then(
      () => {
        if (!live()) return
        this.cur = null
        this.pollFails = 0
        if (this.status === 'loading') this.status = 'ready'
        this.schedule()
        this.emit()
      },
      (e: unknown) => {
        if (!live() || e === stale) return
        this.cur = null
        if (e instanceof DOMException && e.name === 'AbortError') return
        // A background poll that fails keeps the window and tries again at
        // the next tick, until it has failed pollTries times in a row; a
        // 404 (or a 410 without a trim point) is not tried again, nor is a
        // poll after the run ended when none is left (stopping then would
        // leave a stale window that says nothing). Pages a following poll
        // appended before the failing read are shown at once.
        const kept = e instanceof ApiError && (e.status === 404 || e.status === 410)
        const lastEndPoll = !this.live && this.endLeft <= 0
        if (op === 'poll' && !kept && !lastEndPoll && ++this.pollFails < pollTries) {
          this.schedule()
          this.emit()
          return
        }
        this.pollFails = 0
        this.status = e instanceof ApiError && e.status === 404 ? 'gone' : 'error'
        this.error = e
        this.emit()
      },
    )
  }

  // fetch reads limit bytes at offset, asking again after a 503.
  private async fetch(offset: number, limit: number, signal: AbortSignal): Promise<Read> {
    const t = this.target!
    const path = `${runPath(t.project, t.env, t.run)}/streams/${seg(t.node)}/${seg(t.port)}/bytes?offset=${offset}&limit=${limit}`
    for (let tries = 1; ; tries++) {
      try {
        const { bytes, headers } = await requestBytes(path, { signal })
        const head = headers.get('Runnel-Head-End')
        return {
          kind: 'bytes',
          offset,
          bytes,
          released: Number(headers.get('Runnel-Released') ?? offset + bytes.length),
          sealed: headers.get('Runnel-Sealed') === 'true',
          headEnd: head === null ? undefined : Number(head),
        }
      } catch (e) {
        if (!(e instanceof ApiError)) throw e
        if (e.status === 410) {
          const to = (e.body as { trimmed?: unknown } | undefined)?.trimmed
          if (typeof to === 'number') return { kind: 'trimmed', to }
        }
        if (e.status === 416) return { kind: 'beyond' }
        if (e.status === 503 && tries < busyTries) {
          await sleep(busyMs, signal)
          continue
        }
        throw e
      }
    }
  }

  // jump begins the window at the first whole line at or after offset
  // (lineStart: offset is known to begin one). The window is replaced when
  // the answer comes.
  private async jump(read: Reader, offset: number, lineStart: boolean) {
    let o = offset
    let atLine = lineStart || o <= this.first
    for (let hop = 0; hop < maxHops; hop++) {
      if (o <= this.first) {
        o = this.first
        atLine = true
      }
      // A line begins at o when the byte before it is a newline: read from
      // there and skip to the first one.
      const at = atLine ? o : o - 1
      const r = await read(at)
      if (r.kind === 'trimmed') {
        await this.trim(read, at, r.to)
        o = r.to
        atLine = true
        continue
      }
      if (r.kind === 'beyond') return this.toEnd(read)
      this.place(at)
      this.append(r, atLine)
      return
    }
    throw new Error('the stream keeps changing under the viewer')
  }

  // toEnd begins the window one page before released. The window is
  // replaced when the answer comes.
  private async toEnd(read: Reader) {
    // floor is a trim point met on the way: nothing below it is read again.
    let floor = 0
    for (let hop = 0; hop < maxHops; hop++) {
      // Not knowing the end, ask for it with no bytes first.
      const probe = !this.releasedKnown
      const p = this.past(Math.max(floor, probe ? this.first : Math.max(this.first, this.released - pageBytes)))
      const r = await read(p, probe ? 0 : pageBytes)
      if (r.kind === 'trimmed') {
        await this.trim(read, p, r.to)
        floor = r.to
        continue
      }
      if (r.kind === 'beyond') {
        // The stream is shorter than heard: replaced. Learn it again.
        this.first = 0
        this.gap = undefined
        this.headKept = undefined
        this.releasedKnown = false
        floor = 0
        continue
      }
      this.hear(r)
      // A probe, or an answer short of a stream that grew past a page
      // since: now that its end is known, read its last page.
      if ((probe && r.released > p) || (p + r.bytes.length < r.released && p < r.released - pageBytes)) continue
      this.place(p)
      this.append(r, p === this.first || this.isGapTo(p))
      return
    }
    throw new Error('the stream keeps changing under the viewer')
  }

  // after reads the page at end and appends its lines.
  private async after(read: Reader) {
    for (let hop = 0; hop < maxHops; hop++) {
      const r = await read(this.end)
      if (r.kind === 'beyond') return this.toEnd(read)
      if (r.kind === 'trimmed') {
        const g = this.gap
        const from = g?.kind === 'trimmed-middle' ? g.from : undefined
        const to = g?.to
        await this.trim(read, this.end, r.to)
        // The end of a kept head: the window holds the head up to end, and
        // the stream resumes at the trim point. Not when the head's end is
        // known to be elsewhere, nor when the window lies past a trim point
        // met before (the head ends below it).
        const headEnd =
          this.headKept && this.lines.length > 0 && r.to > this.end && (from !== undefined ? from === this.end : to === undefined || this.start < to)
        if (headEnd) {
          this.gap = { kind: 'trimmed-middle', from: this.end, to: r.to }
          this.end = this.readEnd = r.to
          this.endAtLineStart = true
          continue
        }
        // Trimmed while open (the trim overtook the window), or a head's
        // end recorded where it is not: begin again at the trim point.
        return this.jump(read, r.to, true)
      }
      this.append(r, this.endAtLineStart)
      return
    }
    throw new Error('the stream keeps changing under the viewer')
  }

  // before reads the page before start and prepends its lines.
  private async before(read: Reader) {
    for (let hop = 0; hop < maxHops; hop++) {
      // The page ends at start, or at the kept head's end when the window
      // begins at the gap; it never spans the gap.
      const g = this.gap
      const b = g?.kind === 'trimmed-middle' && this.start === g.to ? g.from : this.start
      if (b === undefined) return // the head's end is not known: nothing to read
      let p = Math.max(this.first, b - pageBytes)
      if (g?.kind === 'trimmed-middle' && b >= g.to) p = Math.max(p, g.to)
      const r = await read(p)
      if (r.kind === 'beyond') return this.toEnd(read)
      if (r.kind === 'trimmed') {
        const from = g?.kind === 'trimmed-middle' ? g.from : undefined
        await this.trim(read, p, r.to)
        // Trimmed while open (the window's start is gone), or a head's end
        // recorded where it is not: begin again at the trim point.
        if (r.to > this.start || (from !== undefined && p < from)) return this.jump(read, r.to, true)
        // Trimmed up to the window's start: nothing before it, or the head
        // (whose end is not known) before it.
        if (r.to === this.start) return
        continue
      }
      this.hear(r)
      const bytes = r.bytes.subarray(0, b - p)
      if (bytes.length < b - p) {
        // The answer ended early: the read API does that only at the end of
        // a kept head, so a head is kept and ends there. The trim point
        // after it is the answer of a read at its end.
        const h = p + bytes.length
        const t = await read(h)
        // Else the stream changed under the window: begin again at start.
        if (t.kind !== 'trimmed') return this.jump(read, this.start, true)
        this.headKept = true
        this.first = 0
        this.gap = { kind: 'trimmed-middle', from: h, to: t.to }
        if (t.to > this.start) return this.jump(read, t.to, true)
        continue
      }
      // The page ends where the window (or the kept head) does: a line
      // start, so its last piece is whole.
      let { lines } = decodeLines(bytes, p, { atLineStart: p === this.first || this.isGapTo(p), final: true })
      let start = lines[0]?.offset ?? p
      if (lines.length === 0) {
        // One line longer than the page: show its end as a cut line, from
        // the first whole character on.
        let skip = 0
        while (skip < 3 && skip < bytes.length && (bytes[skip] & 0xc0) === 0x80) skip++
        lines = decodeLines(bytes.subarray(skip), p + skip, { atLineStart: true, final: true }).lines.map((l) => ({ ...l, offset: p, size: l.size + skip, cut: true }))
        start = p
      }
      this.lines = [...lines, ...this.lines]
      this.start = start
      this.cap('end')
      return
    }
    throw new Error('the stream keeps changing under the viewer')
  }

  // poll reads at end: while following, or when the window is at the end,
  // it appends what came; otherwise it only hears released and sealed,
  // asking for no bytes. Following ends the tick at the end its first
  // answer heard: further behind than catchUpPages pages it begins again
  // at the end, nearer it reads on at once, one page after another.
  private async poll(read: Reader) {
    if (this.following) {
      await this.after(read)
      const goal = this.released
      for (let hop = 0; this.readEnd < goal && hop < maxHops; hop++) {
        if (goal - this.end > catchUpPages * pageBytes) return this.toEnd(read)
        await this.after(read)
      }
      return
    }
    if (this.atEnd()) return this.after(read)
    const r = await read(this.end, 0)
    if (r.kind === 'bytes') this.hear(r)
  }

  // --- the window's state ---

  private clear() {
    this.lines = []
  }

  // place empties the window at offset, for a move's answer.
  private place(offset: number) {
    this.clear()
    this.start = this.end = this.readEnd = offset
    this.endAtLineStart = true
  }

  // trim learns from a 410 for a read at `at`: the trim point is to, and
  // whether a head is kept below it, asked once of the stream (a read of
  // nothing at 0 answers when a head is kept, else 410). first and gap
  // follow: with a head kept, first is 0 and the gap is a trimmed middle
  // (its head end kept unless the read was below it, which proves it
  // false); else first is the trim point.
  private async trim(read: Reader, at: number, to: number) {
    if (at === 0) this.headKept = false
    else if (this.headKept === undefined) this.headKept = (await read(0, 0)).kind === 'bytes'
    if (this.headKept) {
      const g = this.gap
      const from = g?.kind === 'trimmed-middle' && g.from !== undefined && at >= g.from ? g.from : undefined
      this.first = 0
      this.gap = from === undefined ? { kind: 'trimmed-middle', to } : { kind: 'trimmed-middle', from, to }
    } else {
      this.first = to
      this.gap = { kind: 'trimmed-start', to }
    }
  }

  // past moves an offset inside the known gap after a kept head to the
  // gap's end, the first offset readable after it.
  private past(offset: number): number {
    const g = this.gap
    return g?.kind === 'trimmed-middle' && g.from !== undefined && offset >= g.from && offset < g.to ? g.to : offset
  }

  private isGapTo(offset: number): boolean {
    return this.gap?.kind === 'trimmed-middle' && this.gap.to === offset
  }

  private hear(r: Extract<Read, { kind: 'bytes' }>) {
    this.released = r.released
    this.releasedKnown = true
    this.sealed = r.sealed
  }

  // append decodes a forward read at end and appends its lines.
  private append(r: Extract<Read, { kind: 'bytes' }>, atLineStart: boolean) {
    this.hear(r)
    const len = r.bytes.length
    const stop = r.offset + len
    // An answer that ends before the stream does without a reason (the
    // read API ends one early only at the end of a kept head), or one that
    // reaches the end of a sealed stream, has nothing after it: its last
    // piece is a line.
    const final = r.headEnd !== undefined || (len < pageBytes && stop < r.released) || (r.sealed && stop === r.released)
    const { lines, next } = decodeLines(r.bytes, r.offset, { atLineStart, final })
    if (this.lines.length === 0 && lines.length > 0) this.start = lines[0].offset
    this.lines = lines.length > 0 ? [...this.lines, ...lines] : this.lines
    this.end = next
    if (this.lines.length === 0) this.start = next
    this.readEnd = stop
    // next begins a line when it holds back an unfinished one, or follows a
    // newline (or the end of everything); else it is inside a line.
    this.endAtLineStart = len === 0 ? atLineStart : next < stop || final || r.bytes[len - 1] === 0x0a
    this.cap('start')
  }

  // held is the bytes the window spans, less a gap inside it.
  private held(): number {
    const g = this.gap
    const inside = g?.kind === 'trimmed-middle' && g.from !== undefined && this.start <= g.from && this.end >= g.to
    return this.end - this.start - (inside ? g.to - g.from! : 0)
  }

  // cap drops whole lines from side until the window holds at most
  // maxWindowBytes.
  private cap(side: 'start' | 'end') {
    let i = 0
    let n = this.lines.length
    while (n - i > 1 && this.held() > maxWindowBytes) {
      if (side === 'start') this.start = this.lines[++i].offset
      else {
        this.end = this.readEnd = this.lines[--n].offset
        this.endAtLineStart = true
      }
    }
    if (i > 0 || n < this.lines.length) this.lines = this.lines.slice(i, n)
  }

  private atStart(): boolean {
    const g = this.gap
    return this.start <= this.first || (g?.kind === 'trimmed-middle' && this.start === g.to && g.from !== undefined && g.from <= this.first)
  }

  private atEnd(): boolean {
    return this.releasedKnown && this.readEnd >= this.released
  }

  // --- polling ---

  private schedule() {
    this.clearTimer()
    if (this.disposed || this.cur || this.status !== 'ready' || !this.visible) return
    // A sealed stream writes no more. An ended run's stream is polled
    // until it is sealed, at most endPolls times.
    if (this.sealed || (!this.live && this.endLeft <= 0)) return
    this.timer = setTimeout(
      () => {
        this.timer = null
        if (!this.live) this.endLeft--
        this.run('poll', (read) => this.poll(read))
      },
      this.following ? followMs : watchMs,
    )
  }

  private clearTimer() {
    if (this.timer !== null) clearTimeout(this.timer)
    this.timer = null
  }

  // --- snapshots ---

  private emit() {
    this.snap = this.snapshot()
    for (const fn of this.listeners) fn()
  }

  private snapshot(): StreamWindow {
    const g = this.gap
    let gapIndex: number | undefined
    if (g?.kind === 'trimmed-middle' && this.lines.length > 0 && this.start <= g.to && this.end >= g.to) {
      const i = this.lines.findIndex((l) => l.offset >= g.to)
      gapIndex = i < 0 ? this.lines.length : i
    }
    return {
      lines: this.lines,
      start: this.start,
      end: this.end,
      released: this.released,
      sealed: this.sealed,
      first: this.first,
      gap: g,
      gapIndex,
      status: this.status,
      error: this.error,
      following: this.following,
      atStart: this.atStart(),
      atEnd: this.atEnd(),
      loadBefore: this.loadBefore,
      loadAfter: this.loadAfter,
      jumpTo: this.jumpTo,
      jumpToEnd: this.jumpToEnd,
      setFollowing: this.setFollowing,
      retry: this.retry,
    }
  }
}

// sleep waits ms, or rejects with an AbortError when signal aborts.
function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal.aborted) return reject(new DOMException('aborted', 'AbortError'))
    const t = setTimeout(() => {
      signal.removeEventListener('abort', abort)
      resolve()
    }, ms)
    const abort = () => {
      clearTimeout(t)
      reject(new DOMException('aborted', 'AbortError'))
    }
    signal.addEventListener('abort', abort, { once: true })
  })
}

// useStreamWindow reads target's stream into a window of lines. live says
// the run may still write (the window opens at the end, following, and
// polls); visible says the window is on screen (it polls only then). A
// new target starts a new window; the old one's requests are aborted.
export function useStreamWindow(target: StreamTarget | null, opts: { live: boolean; visible: boolean }): StreamWindow {
  const key = target ? JSON.stringify([target.project, target.env, target.run, target.node, target.port]) : ''
  // A target is a new object each render: the window is the key's.
  const ctl = useMemo(() => new StreamController(target), [key])
  const { live, visible } = opts
  useEffect(() => ctl.setOpts(live, visible), [ctl, live, visible])
  useEffect(() => {
    ctl.open()
    return () => ctl.dispose()
  }, [ctl])
  return useSyncExternalStore(ctl.subscribe, ctl.getSnapshot)
}
