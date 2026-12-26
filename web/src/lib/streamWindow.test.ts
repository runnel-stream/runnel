import { act, cleanup, renderHook } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'
import { fakeStream, streamBytesKey, type FakeStream } from '../test/fakeStream'
import { mockFetch, type MockRequest, type Route } from '../test/server'
import { pageBytes } from './streamLines'
import { maxWindowPages, useStreamWindow, type StreamTarget } from './streamWindow'

const target: StreamTarget = { project: 'p', env: 'dev', run: 'uid-1', node: 'src', port: 'rows' }
const enc = (s: string) => new TextEncoder().encode(s)
const size = (s: string) => enc(s).length

// tick advances fake time by ms, letting promises settle between timers.
const tick = (ms = 0) => act(() => vi.advanceTimersByTimeAsync(ms))

// source is text of whole lines of varied length, some with é, at least
// total bytes long, its lines numbered from `from`.
function source(total: number, from = 0): string {
  let s = ''
  let n = 0
  for (let i = from; n < total; i++) {
    const line = `line ${i} ${'é'.repeat(i % 5)}${'x'.repeat((i * 37) % 900)}\n`
    s += line
    n += size(line)
  }
  return s
}

// answer is what route answers req.
const answer = (route: Route, req: MockRequest) => (typeof route === 'function' ? route(req) : route)

const linesOf = (s: string) => s.split('\n').slice(0, s.endsWith('\n') ? -1 : undefined)

// threePages is a stream of three pages and more whose lines straddle the
// page ends; the é of one line has its first byte at the end of the first
// page and its second at the start of the next.
function threePages(): string {
  const a = source(pageBytes - 2000)
  const straddle = 'p'.repeat(pageBytes - 1 - size(a)) + 'é straddles\n'
  const s = a + straddle + source(2 * pageBytes + 5000, 100000)
  expect(enc(s)[pageBytes - 1]).toBe(0xc3)
  return s
}

function setup(s: FakeStream, opts = { live: false, visible: true }, routes: Record<string, Route> = {}) {
  const f = mockFetch({ [streamBytesKey(target)]: s.route, ...routes })
  const h = renderHook((p: { target: StreamTarget | null; opts: { live: boolean; visible: boolean } }) => useStreamWindow(p.target, p.opts), {
    initialProps: { target: target as StreamTarget | null, opts },
  })
  const w = () => h.result.current
  const texts = () => w().lines.map((l) => l.text)
  return { f, h, w, texts }
}

// walk calls step until done holds, at most limit times.
async function walk(step: () => void, done: () => boolean, limit = 100) {
  for (let i = 0; i < limit && !done(); i++) {
    act(step)
    await tick()
  }
  expect(done()).toBe(true)
}

beforeEach(() => {
  vi.useFakeTimers()
})

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('useStreamWindow', () => {
  it('opens a finished run at the start', async () => {
    const data = source(3 * pageBytes)
    const s = fakeStream({ data, sealed: true })
    const { f, w, texts } = setup(s)
    expect(w().status).toBe('loading')
    await tick()
    expect(w().status).toBe('ready')
    expect(texts().slice(0, 3)).toEqual(linesOf(data).slice(0, 3))
    expect(w()).toMatchObject({ start: 0, first: 0, atStart: true, atEnd: false, following: false, released: size(data), sealed: true })
    expect(f.calls[0].url.pathname + f.calls[0].url.search).toBe(`/api/envs/p/dev/runs/uid-1/streams/src/rows/bytes?offset=0&limit=${pageBytes}`)
  })

  it('opens a live run at the end, following, and appends what is written', async () => {
    const data = source(3 * pageBytes)
    const s = fakeStream({ data })
    const { w, texts } = setup(s, { live: true, visible: true })
    await tick()
    expect(w()).toMatchObject({ status: 'ready', following: true, atEnd: true, atStart: false })
    expect(texts().at(-1)).toBe(linesOf(data).at(-1))
    expect(w().start).toBeGreaterThan(size(data) - pageBytes - 1)
    s.append('x\n')
    await tick(1000)
    expect(texts().at(-1)).toBe('x')
    expect(w().end).toBe(size(data) + 2)
  })

  it('walks forward with no line lost or doubled, a split é whole', async () => {
    const data = threePages()
    const s = fakeStream({ data, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    act(() => w().loadAfter())
    await tick()
    act(() => w().loadAfter())
    await tick()
    const want = linesOf(data)
    expect(texts()).toEqual(want.slice(0, texts().length))
    expect(texts().filter((t) => t.endsWith('pé straddles'))).toHaveLength(1)
    await walk(() => w().loadAfter(), () => w().atEnd)
    expect(texts()).toEqual(want)
    expect(texts().join('\n')).not.toMatch(/�|base64:/)
    expect(w().end).toBe(size(data))
  })

  it('walks back from the end to the start with every line once, in order', async () => {
    const data = threePages()
    const s = fakeStream({ data, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    act(() => w().jumpToEnd())
    await tick()
    expect(w().atEnd).toBe(true)
    expect(w().start).toBeGreaterThan(0)
    await walk(() => w().loadBefore(), () => w().atStart)
    expect(texts()).toEqual(linesOf(data))
    expect(w().start).toBe(0)
  })

  it('jumps to the first whole line at or after an offset, never the partial one', async () => {
    const data = source(2 * pageBytes)
    const lines = linesOf(data)
    const s = fakeStream({ data, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    const at10 = size(lines.slice(0, 10).join('\n') + '\n') // line 10 begins here
    act(() => w().jumpTo(at10 + 3))
    await tick()
    expect(texts()[0]).toBe(lines[11])
    expect(w().start).toBe(at10 + size(lines[10]) + 1)
    act(() => w().jumpTo(at10))
    await tick()
    expect(texts()[0]).toBe(lines[10])
    expect(w()).toMatchObject({ start: at10, atStart: false, following: false })
  })

  it('keeps the window to its cap and brings dropped lines back', async () => {
    const data = source(40 * pageBytes)
    const lines = linesOf(data)
    const s = fakeStream({ data, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    for (let i = 0; i < 40; i++) {
      act(() => w().loadAfter())
      await tick()
    }
    expect(w().end - w().start).toBeLessThanOrEqual(maxWindowPages * pageBytes)
    expect(w().start).toBeGreaterThan(0)
    const firstHeld = lines.indexOf(texts()[0])
    expect(texts()).toEqual(lines.slice(firstHeld, firstHeld + texts().length))
    act(() => w().loadBefore())
    await tick()
    const back = lines.indexOf(texts()[0])
    expect(back).toBeLessThan(firstHeld)
    expect(texts()).toEqual(lines.slice(back, back + texts().length))
    expect(w().end - w().start).toBeLessThanOrEqual(maxWindowPages * pageBytes)
  })

  it('holds back an unfinished last line until its newline, or the seal', async () => {
    const s = fakeStream({ data: 'a\nbb' })
    const { w, texts } = setup(s, { live: true, visible: true })
    await tick()
    expect(texts()).toEqual(['a'])
    expect(w().atEnd).toBe(true)
    await tick(1000)
    expect(texts()).toEqual(['a'])
    s.append('\ncc')
    await tick(1000)
    expect(texts()).toEqual(['a', 'bb'])
    s.seal()
    await tick(1000)
    expect(texts()).toEqual(['a', 'bb', 'cc'])
    expect(w()).toMatchObject({ sealed: true, end: 7 })
  })

  it('opens at the trim point when the start is trimmed with no head', async () => {
    const data = source(2 * pageBytes)
    const lines = linesOf(data)
    const t = size(lines.slice(0, 50).join('\n') + '\n')
    const s = fakeStream({ data, trimmed: t, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    expect(texts()[0]).toBe(lines[50])
    expect(w()).toMatchObject({ status: 'ready', start: t, first: t, atStart: true, gap: { kind: 'trimmed-start', to: t } })
    expect(w().gapIndex).toBeUndefined()
    act(() => w().loadBefore())
    await tick()
    expect(s.reads).toHaveLength(2) // 0, then t
  })

  it('shows a kept head, a divider at the join, then the stream from the trim point', async () => {
    const data = 'h1\nh2\n' + 'gone\n'.repeat(100) + 'r1\nr2\n'
    const t = size(data) - 6
    const s = fakeStream({ data, head: 6, trimmed: t, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    expect(texts()).toEqual(['h1', 'h2'])
    expect(w().first).toBe(0)
    await walk(() => w().loadAfter(), () => w().atEnd)
    expect(texts()).toEqual(['h1', 'h2', 'r1', 'r2'])
    expect(w().gap).toEqual({ kind: 'trimmed-middle', from: 6, to: t })
    expect(w().gapIndex).toBe(2)
  })

  it('walks back from the end across a known kept head', async () => {
    const rest = source(pageBytes + 1000)
    const data = 'h1\nh2\n' + 'gone\n'.repeat(10) + rest
    const t = size(data) - size(rest)
    const s = fakeStream({ data, head: 6, trimmed: t, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    await walk(() => w().loadAfter(), () => w().gap !== undefined)
    act(() => w().jumpToEnd())
    await tick()
    expect(w().start).toBeGreaterThan(t)
    await walk(() => w().loadBefore(), () => w().atStart)
    expect(texts()).toEqual(['h1', 'h2', ...linesOf(rest)])
    expect(w().gapIndex).toBe(2)
    expect(w().status).toBe('ready')
  })

  it('finds the end of a kept head that falls on a page boundary', async () => {
    // Whole lines, then one the head's end cuts: its piece is a line of
    // its own before the divider.
    let head = ''
    for (let i = 0; size(head) < pageBytes + 100; i++) head += `head ${i} ${'y'.repeat((i * 31) % 700)}\n`
    const all = enc(head + 'gone\n'.repeat(1000) + 'r1\nr2\n')
    expect(all[pageBytes - 1]).not.toBe(0x0a)
    const t = all.length - 6
    const s = fakeStream({ data: all, head: pageBytes, trimmed: t, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    await walk(() => w().loadAfter(), () => w().atEnd)
    const headText = linesOf(new TextDecoder().decode(all.slice(0, pageBytes)))
    expect(texts()).toEqual([...headText, 'r1', 'r2'])
    expect(w().gap).toEqual({ kind: 'trimmed-middle', from: pageBytes, to: t })
    expect(w().gapIndex).toBe(headText.length)
  })

  it('moves to the trim point when trimmed while open, with no loop and no error', async () => {
    const data = threePages()
    const lines = linesOf(data)
    const s = fakeStream({ data, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    act(() => w().jumpToEnd())
    await tick()
    const n = size(lines.slice(0, lines.length - 3).join('\n') + '\n')
    expect(n).toBeGreaterThan(w().start)
    s.trimTo(n)
    const before = s.reads.length
    act(() => w().loadBefore())
    await tick()
    await tick(10_000)
    expect(w()).toMatchObject({ status: 'ready', start: n, first: n, atStart: true, gap: { kind: 'trimmed-start', to: n } })
    expect(texts()).toEqual(lines.slice(-3))
    // The page before start, the head probe, the trim point.
    expect(s.reads.length - before).toBeLessThanOrEqual(3)
  })

  it('jumps below the trim point to the trim point', async () => {
    const data = source(2 * pageBytes)
    const lines = linesOf(data)
    const s = fakeStream({ data, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    const t = size(lines.slice(0, 20).join('\n') + '\n')
    s.trimTo(t)
    act(() => w().jumpTo(5))
    await tick()
    expect(texts()[0]).toBe(lines[20])
    expect(w()).toMatchObject({ status: 'ready', first: t, gap: { kind: 'trimmed-start', to: t } })
  })

  describe('a trim point met while open', () => {
    const probeKey = `${streamBytesKey(target)}?offset=0&limit=0`

    it('with no head kept: moves to the trim point and loads nothing before it', async () => {
      const data = source(3 * pageBytes)
      const lines = linesOf(data)
      const s = fakeStream({ data })
      const { f, w, texts } = setup(s, { live: true, visible: true })
      await tick()
      act(() => w().jumpTo(size(data) >> 1))
      await tick()
      expect(w()).toMatchObject({ following: false, atEnd: false })
      const n = size(lines.slice(0, lines.length - 3).join('\n') + '\n')
      expect(n).toBeGreaterThan(w().end)
      s.trimTo(n)
      act(() => w().loadAfter())
      await tick()
      // The end asked when it opened, and whether a head is kept.
      expect(f.callsTo(probeKey)).toHaveLength(2)
      act(() => w().loadBefore())
      await tick()
      expect(w()).toMatchObject({ status: 'ready', start: n, first: n, atStart: true, gap: { kind: 'trimmed-start', to: n } })
      expect(texts()).toEqual(lines.slice(-3))
      const reads = s.reads.length
      act(() => w().loadBefore())
      await tick()
      expect(s.reads.length).toBe(reads)
    })

    it('with a head kept, opened at the end: stops at the trim point until the head is read from 0', async () => {
      const rest = source(2 * pageBytes)
      // More gone than a page: no backward page reaches the head.
      const data = 'h1\nh2\n' + 'gone\n'.repeat(60000) + rest
      const t = size(data) - size(rest)
      const s = fakeStream({ data, head: 6, trimmed: t })
      const { f, w, texts } = setup(s, { live: true, visible: true })
      await tick()
      act(() => w().setFollowing(false))
      await walk(() => w().loadBefore(), () => w().start === t)
      expect(w().gap).toEqual({ kind: 'trimmed-middle', to: t })
      expect(w()).toMatchObject({ status: 'ready', gapIndex: 0, first: 0, atStart: false })
      expect(texts()).toEqual(linesOf(rest).slice(0, texts().length))
      const reads = s.reads.length
      act(() => w().loadBefore())
      await tick()
      expect(s.reads.length).toBe(reads)
      act(() => w().jumpTo(0))
      await tick()
      expect(texts()).toEqual(['h1', 'h2'])
      await walk(() => w().loadAfter(), () => w().lines.length > 2)
      expect(w().gap).toEqual({ kind: 'trimmed-middle', from: 6, to: t })
      expect(w().gapIndex).toBe(2)
      expect(texts()).toEqual(['h1', 'h2', ...linesOf(rest).slice(0, texts().length - 2)])
      // The end asked when it opened, and whether a head is kept, once.
      expect(f.callsTo(probeKey)).toHaveLength(2)
    })

    it('with a head kept, opened at the end: a backward page that reaches the head finds its end', async () => {
      const rest = source(2 * pageBytes)
      const data = 'h1\nh2\n' + 'gone\n'.repeat(10) + rest
      const t = size(data) - size(rest)
      const s = fakeStream({ data, head: 6, trimmed: t })
      const { w, texts } = setup(s, { live: true, visible: true })
      await tick()
      act(() => w().setFollowing(false))
      await walk(() => w().loadBefore(), () => w().atStart)
      expect(texts()).toEqual(['h1', 'h2', ...linesOf(rest)])
      expect(w().gap).toEqual({ kind: 'trimmed-middle', from: 6, to: t })
      expect(w()).toMatchObject({ status: 'ready', gapIndex: 2, first: 0, start: 0 })
    })

    it('with a head kept and the trim overtaking a window past it: corrects a head end recorded wrongly', async () => {
      const rest = source(3 * pageBytes)
      const lines = linesOf(rest)
      const data = 'h1\nh2\n' + 'gone\n'.repeat(10) + rest
      const t = size(data) - size(rest)
      const s = fakeStream({ data, head: 6, trimmed: t })
      const { w, texts } = setup(s, { live: true, visible: true })
      await tick()
      act(() => w().jumpTo(t + pageBytes))
      await tick()
      const n = t + size(lines.slice(0, lines.length - 3).join('\n') + '\n')
      expect(n).toBeGreaterThan(w().end)
      s.trimTo(n, 6)
      act(() => w().loadAfter())
      await tick()
      act(() => w().loadBefore())
      await tick()
      expect(w()).toMatchObject({ status: 'ready', start: n, first: 0, atStart: false, gapIndex: 0 })
      expect(w().gap).toEqual({ kind: 'trimmed-middle', to: n })
      expect(texts()).toEqual(lines.slice(-3))
      const reads = s.reads.length
      act(() => w().loadBefore())
      await tick()
      expect(s.reads.length).toBe(reads)
    })

    it('keeps the window when following turns off while a poll moves to the trim point', async () => {
      const data = source(3 * pageBytes)
      const lines = linesOf(data)
      const s = fakeStream({ data })
      const { w, texts } = setup(s, { live: true, visible: true })
      await tick()
      const held = texts()
      const { start, end } = w()
      const n = size(data) + 4
      s.append('new\nmore\n')
      s.trimTo(n)
      const release = s.hold((o) => o === n)
      await tick(1000)
      expect(s.reads.at(-1)).toBe(n)
      act(() => w().setFollowing(false))
      expect(w()).toMatchObject({ status: 'ready', start, end, following: false })
      expect(texts()).toEqual(held)
      release()
      await tick()
      expect(texts()).toEqual(held)
      expect(held.at(-1)).toBe(lines.at(-1))
    })
  })

  it('shows the end of a line longer than a page as text when the page begins inside a character', async () => {
    const data = 'é'.repeat(3 * (pageBytes >> 1)) + '\nend\n'
    const s = fakeStream({ data, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    act(() => w().jumpToEnd())
    await tick()
    expect(texts()).toEqual(['end'])
    act(() => w().loadBefore())
    await tick()
    const cut = w().lines[0]
    expect(cut.cut).toBe(true)
    expect(cut.offset).toBe(w().start)
    expect(cut.text).toMatch(/^é+$/)
    expect(texts()[1]).toBe('end')
  })

  describe('failures', () => {
    it('is gone on a 404', async () => {
      const s = fakeStream({ data: 'a\n' })
      s.answerNext({ status: 404, body: { error: 'no stream' } })
      const { w } = setup(s)
      await tick()
      expect(w().status).toBe('gone')
    })

    it('asks again after a 503, five times in all, then errs', async () => {
      const s = fakeStream({ data: 'a\n', sealed: true })
      s.answerNext(...Array.from({ length: 5 }, () => ({ status: 503, body: { error: 'busy' } })))
      const { w, texts } = setup(s)
      await tick()
      expect(s.reads).toHaveLength(1)
      await tick(999)
      expect(s.reads).toHaveLength(1)
      await tick(1)
      expect(s.reads).toHaveLength(2)
      await tick(3000)
      expect(s.reads).toHaveLength(5)
      expect(w().status).toBe('error')
      await tick(10_000)
      expect(s.reads).toHaveLength(5)
      act(() => w().retry())
      await tick()
      expect(w().status).toBe('ready')
      expect(texts()).toEqual(['a'])
    })

    it('recovers from two 503s', async () => {
      const s = fakeStream({ data: 'a\n', sealed: true })
      s.answerNext({ status: 503 }, { status: 503 })
      const { w, texts } = setup(s)
      await tick(2000)
      expect(w().status).toBe('ready')
      expect(texts()).toEqual(['a'])
    })

    it('errs at once on any other failure', async () => {
      const s = fakeStream({ data: 'a\n' })
      s.answerNext({ status: 500, body: { error: 'boom' } })
      const { w } = setup(s)
      await tick()
      expect(w().status).toBe('error')
      expect((w().error as Error).message).toBe('boom')
      expect(s.reads).toHaveLength(1)
    })
  })

  it.each([
    ['not live', { live: false, visible: true }, false],
    ['sealed', { live: true, visible: true }, true],
    ['not visible', { live: true, visible: false }, false],
  ])('does not poll when %s', async (_, opts, sealed) => {
    const s = fakeStream({ data: 'a\nb\n', sealed })
    setup(s, opts)
    await tick()
    // Live, it opens at the end: the end asked, then the page read.
    const reads = opts.live ? 2 : 1
    expect(s.reads).toHaveLength(reads)
    await tick(10_000)
    expect(s.reads).toHaveLength(reads)
  })

  it('starts polling when it becomes visible', async () => {
    const s = fakeStream({ data: 'a\n' })
    const { h, texts } = setup(s, { live: true, visible: false })
    await tick()
    s.append('b\n')
    await tick(5000)
    expect(texts()).toEqual(['a'])
    h.rerender({ target, opts: { live: true, visible: true } })
    await tick(1000)
    expect(texts()).toEqual(['a', 'b'])
  })

  it('when not following and away from the end, only hears the end every 3 s', async () => {
    const data = source(3 * pageBytes)
    const s = fakeStream({ data })
    const { w, texts } = setup(s, { live: true, visible: true })
    await tick()
    act(() => w().jumpTo(0))
    await tick()
    expect(w()).toMatchObject({ following: false, atEnd: false })
    const held = texts()
    const reads = s.reads.length
    s.append('new\n')
    await tick(2999)
    expect(s.reads.length).toBe(reads)
    await tick(1)
    expect(s.reads.length).toBe(reads + 1)
    expect(w().released).toBe(size(data) + 4)
    expect(texts()).toEqual(held)
  })

  it('when not following but at the end, appends every 3 s', async () => {
    const s = fakeStream({ data: 'a\n' })
    const { w, texts } = setup(s, { live: true, visible: true })
    await tick()
    act(() => w().setFollowing(false))
    s.append('b\n')
    await tick(1000)
    expect(texts()).toEqual(['a'])
    await tick(2000)
    expect(texts()).toEqual(['a', 'b'])
  })

  it('follows a fast writer within the cap, and stops appending as soon as following is off', async () => {
    const s = fakeStream({ data: 'start\n' })
    const { w, texts } = setup(s, { live: true, visible: true })
    await tick()
    let n = 0
    for (let sec = 0; sec < 20; sec++) {
      const chunk = source(3 * pageBytes, n)
      n += linesOf(chunk).length
      s.append(chunk)
      await tick(1000)
      expect(w().end - w().start).toBeLessThanOrEqual(maxWindowPages * pageBytes)
    }
    await tick(1000)
    expect(w()).toMatchObject({ following: true, atEnd: true })
    expect(texts().at(-1)).toBe(`line ${n - 1} ${'é'.repeat((n - 1) % 5)}${'x'.repeat(((n - 1) * 37) % 900)}`)
    act(() => w().setFollowing(false))
    s.append(source(3 * pageBytes, n))
    const reads = s.reads.length
    const held = texts()
    await tick(2900)
    expect(s.reads.length).toBe(reads)
    expect(texts()).toEqual(held)
  })

  it('stops an append in flight when following turns off', async () => {
    const s = fakeStream({ data: 'a\n' })
    const { w, texts } = setup(s, { live: true, visible: true })
    await tick()
    const release = s.hold()
    s.append('b\n')
    await tick(1000)
    expect(s.reads).toHaveLength(3)
    act(() => w().setFollowing(false))
    release()
    await tick()
    expect(texts()).toEqual(['a'])
  })

  it('aborts on a target change and ignores a late answer for the old target', async () => {
    const other = { ...target, run: 'uid-2' }
    const a = fakeStream({ data: 'old\n', sealed: true })
    const b = fakeStream({ data: 'new\n', sealed: true })
    const release = a.hold()
    const { f, h, texts } = setup(a, { live: false, visible: true }, { [streamBytesKey(other)]: b.route })
    await tick()
    expect(a.reads).toHaveLength(1)
    h.rerender({ target: other, opts: { live: false, visible: true } })
    await tick()
    expect(f.calls[0].signal?.aborted).toBe(true)
    expect(texts()).toEqual(['new'])
    release()
    await tick()
    expect(texts()).toEqual(['new'])
  })

  it('makes no request without a target', async () => {
    const s = fakeStream({ data: 'a\n' })
    const { f, h } = setup(s)
    h.rerender({ target: null, opts: { live: true, visible: true } })
    await tick(10_000)
    expect(f.calls).toHaveLength(1)
    expect(h.result.current.lines).toEqual([])
  })

  it('jumps to the end when following turns on away from it', async () => {
    const data = source(3 * pageBytes)
    const s = fakeStream({ data })
    const { w, texts } = setup(s, { live: true, visible: true })
    await tick()
    act(() => w().jumpTo(0))
    await tick()
    expect(w().atEnd).toBe(false)
    act(() => w().setFollowing(true))
    await tick()
    expect(w()).toMatchObject({ following: true, atEnd: true })
    expect(texts().at(-1)).toBe(linesOf(data).at(-1))
  })

  describe('a run that ends while viewed', () => {
    it('polls on until the stream is sealed, and shows its last lines', async () => {
      const s = fakeStream({ data: 'a\n' })
      const { h, w, texts } = setup(s, { live: true, visible: true })
      await tick()
      s.append('b\n')
      h.rerender({ target, opts: { live: false, visible: true } })
      await tick(1000)
      expect(texts()).toEqual(['a', 'b'])
      expect(w().sealed).toBe(false)
      s.append('c\n')
      s.seal()
      await tick(1000)
      expect(texts()).toEqual(['a', 'b', 'c'])
      expect(w().sealed).toBe(true)
      const reads = s.reads.length
      await tick(30_000)
      expect(s.reads.length).toBe(reads)
    })

    it('stops after ten more polls when the seal never comes', async () => {
      const s = fakeStream({ data: 'a\n' })
      const { h } = setup(s, { live: true, visible: true })
      await tick()
      const reads = s.reads.length
      h.rerender({ target, opts: { live: false, visible: true } })
      await tick(60_000)
      expect(s.reads.length).toBe(reads + 10)
    })

    it('polls on when shown again after the run ended while hidden', async () => {
      const s = fakeStream({ data: 'a\n' })
      const { h, w, texts } = setup(s, { live: true, visible: true })
      await tick()
      h.rerender({ target, opts: { live: true, visible: false } })
      await tick()
      h.rerender({ target, opts: { live: false, visible: false } })
      s.append('b\n')
      s.seal()
      await tick(10_000)
      expect(texts()).toEqual(['a'])
      h.rerender({ target, opts: { live: false, visible: true } })
      await tick(1000)
      expect(texts()).toEqual(['a', 'b'])
      expect(w().sealed).toBe(true)
    })
  })

  describe('reads that only hear the end', () => {
    const limits = (f: { calls: { url: URL }[] }) => f.calls.map((c) => c.url.searchParams.get('limit'))

    it('a poll away from the end asks for no bytes', async () => {
      const data = source(3 * pageBytes)
      const s = fakeStream({ data })
      const { f, w } = setup(s, { live: true, visible: true })
      await tick()
      act(() => w().jumpTo(0))
      await tick()
      const n = f.calls.length
      s.append('new\n')
      await tick(3000)
      expect(f.calls.length).toBe(n + 1)
      expect(limits(f).at(-1)).toBe('0')
      expect(w().released).toBe(size(data) + 4)
    })

    it('opening at the end asks for the end with no bytes, then reads the last page', async () => {
      const data = source(3 * pageBytes)
      const s = fakeStream({ data })
      const { f, texts } = setup(s, { live: true, visible: true })
      await tick()
      expect(limits(f)).toEqual(['0', String(pageBytes)])
      expect(f.calls[0].url.searchParams.get('offset')).toBe('0')
      expect(texts().at(-1)).toBe(linesOf(data).at(-1))
    })

    it('a short stream opened at the end is read whole', async () => {
      const s = fakeStream({ data: 'a\nb\n' })
      const { texts, w } = setup(s, { live: true, visible: true })
      await tick()
      expect(texts()).toEqual(['a', 'b'])
      expect(w()).toMatchObject({ atStart: true, atEnd: true })
    })
  })

  describe('a failed poll', () => {
    it('keeps the window and follows on, trying again at the next tick', async () => {
      const s = fakeStream({ data: 'a\n' })
      const { w, texts } = setup(s, { live: true, visible: true })
      await tick()
      s.append('b\n')
      s.answerNext({ status: 500, body: { error: 'boom' } })
      await tick(1000)
      expect(w()).toMatchObject({ status: 'ready', following: true })
      expect(texts()).toEqual(['a'])
      await tick(1000)
      expect(texts()).toEqual(['a', 'b'])
    })

    it('shows the error after five failed polls in a row', async () => {
      const s = fakeStream({ data: 'a\n' })
      const { w, texts } = setup(s, { live: true, visible: true })
      await tick()
      s.answerNext(...Array.from({ length: 5 }, () => ({ status: 500, body: { error: 'boom' } })))
      await tick(4000)
      expect(w().status).toBe('ready')
      expect(texts()).toEqual(['a'])
      await tick(1000)
      expect(w().status).toBe('error')
    })

    it('shows the pages a following poll appended before a later read of the tick failed', async () => {
      const s = fakeStream({ data: 'start\n' })
      let failNth = 0
      let n = 0
      const route: Route = (req) => (failNth > 0 && ++n === failNth ? { status: 500, body: { error: 'boom' } } : answer(s.route, req))
      const { w, texts } = setup(s, { live: true, visible: true }, { [streamBytesKey(target)]: route })
      await tick()
      const chunk = source(2 * pageBytes + 1000)
      s.append(chunk)
      failNth = 2 // the tick's second read
      await tick(1000)
      expect(w()).toMatchObject({ status: 'ready', following: true })
      expect(texts().length).toBeGreaterThan(1)
      expect(texts()).toEqual(['start', ...linesOf(chunk)].slice(0, texts().length))
    })

    it('shows the error when the polls after the run ended run out on a failure', async () => {
      const s = fakeStream({ data: 'a\n' })
      let polls = 0
      let counting = false
      // Of the ten polls after the run ended, the last two fail.
      const route: Route = (req) => (counting && ++polls > 8 ? { status: 500, body: { error: 'boom' } } : answer(s.route, req))
      const { h, w } = setup(s, { live: true, visible: true }, { [streamBytesKey(target)]: route })
      await tick()
      counting = true
      h.rerender({ target, opts: { live: false, visible: true } })
      await tick(60_000)
      expect(polls).toBe(10)
      expect(w().status).toBe('error')
      expect((w().error as Error).message).toBe('boom')
    })

    it('a user\'s own move that fails shows the error at once', async () => {
      const data = source(3 * pageBytes)
      const s = fakeStream({ data, sealed: true })
      const { w } = setup(s)
      await tick()
      s.answerNext({ status: 500, body: { error: 'boom' } })
      act(() => w().loadAfter())
      await tick()
      expect(w().status).toBe('error')
    })
  })

  describe('following a writer faster than a page a tick', () => {
    it('ends each tick at the end, without waiting for another', async () => {
      const s = fakeStream({ data: 'start\n' })
      const { w, texts } = setup(s, { live: true, visible: true })
      await tick()
      const chunk = source(2 * pageBytes + 1000)
      s.append(chunk)
      await tick(1000)
      expect(w()).toMatchObject({ following: true, atEnd: true, end: s.released })
      expect(texts()).toEqual(['start', ...linesOf(chunk)])
      // No read was put off to a later tick.
      const reads = s.reads.length
      await tick(999)
      expect(s.reads.length).toBe(reads)
    })

    it('jumps to the end when more than four pages behind', async () => {
      const s = fakeStream({ data: 'start\n' })
      const { w, texts } = setup(s, { live: true, visible: true })
      await tick()
      const chunk = source(10 * pageBytes)
      s.append(chunk)
      const reads = s.reads.length
      await tick(1000)
      expect(w()).toMatchObject({ following: true, atEnd: true, end: s.released })
      expect(s.reads.length - reads).toBeLessThanOrEqual(3)
      expect(w().end - w().start).toBeLessThanOrEqual(maxWindowPages * pageBytes)
      // The window's lines are the source's last lines, none skipped.
      const all = linesOf(chunk)
      const shown = texts()
      expect(all.slice(all.length - shown.length)).toEqual(shown)
      expect(w().lines[0].offset).toBe(w().start)
    })
  })

  it('jumps to the end on a 416', async () => {
    const data = source(3 * pageBytes)
    const s = fakeStream({ data, sealed: true })
    const { w, texts } = setup(s)
    await tick()
    s.answerNext({ status: 416, body: { error: 'beyond' } })
    act(() => w().loadAfter())
    await tick()
    expect(w()).toMatchObject({ status: 'ready', atEnd: true })
    expect(texts().at(-1)).toBe(linesOf(data).at(-1))
  })
})
