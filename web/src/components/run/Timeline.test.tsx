import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, render, screen, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, describe, expect, it, vi } from 'vitest'
import { formatTime } from '../../lib/format'
import { keys } from '../../lib/queries'
import type { RunRecord, Span } from '../../lib/types'
import { mockFetch, type Route } from '../../test/server'
import { Timeline } from './Timeline'

function record(over: Partial<RunRecord> = {}): RunRecord {
  return {
    v: 1,
    uid: 'uid-1',
    name: 'etl-abc',
    namespace: 'p-dev',
    pipeline: 'etl',
    phase: 'succeeded',
    startedBy: { via: 'console' },
    startedAt: '2026-12-14T10:00:00Z',
    endedAt: '2026-12-14T10:01:40Z',
    recordedAt: '2026-12-14T10:01:40Z',
    nodes: [
      { id: 'fetch', phase: 'succeeded', attempt: 1, restarts: 0, startedAt: '2026-12-14T10:00:00Z', endedAt: '2026-12-14T10:00:50Z' },
      { id: 'shape', phase: 'failed', attempt: 1, restarts: 0, startedAt: '2026-12-14T10:00:50Z', endedAt: '2026-12-14T10:01:40Z' },
      { id: 'store', phase: 'pending', attempt: 0, restarts: 0 },
    ],
    final: true,
    full: true,
    ...over,
  }
}

// A node's bar from the record: its first attempt, not parallel.
const bar = (id: string) => screen.getByTestId(`bar-attempt:${id}:-1:1`) as HTMLElement
const style = (id: string) => bar(id).style
const spansPath = 'GET /api/envs/p/dev/runs/uid-1/spans'

// show renders the Timeline of r with the spans route answering as given
// (no spans by default), and waits for that answer.
async function show(r: RunRecord, route: Route = { body: { spans: [], truncated: false } }) {
  const f = mockFetch({ [spansPath]: route })
  const client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  render(
    <QueryClientProvider client={client}>
      <Timeline project="p" env="dev" record={r} />
    </QueryClientProvider>,
  )
  const flush = () =>
    act(async () => {
      if (vi.isFakeTimers()) await vi.advanceTimersByTimeAsync(0)
      else await new Promise((ok) => setTimeout(ok, 0))
    })
  // The answer is in the cache, then reaches the component a tick later
  // (the query client notifies on a timer).
  const done = () => client.getQueryState(keys.spans('p', 'dev', 'uid-1'))?.fetchStatus === 'idle' && f.callsTo(spansPath).length > 0
  for (let i = 0; i < 50 && !done(); i++) await flush()
  expect(done()).toBe(true)
  await flush()
  await flush()
  return f
}

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe('Timeline', () => {
  it('draws one bar per started node on a shared axis', async () => {
    const f = await show(record())
    expect(f.callsTo(spansPath)).toHaveLength(1)
    expect(style('fetch').left).toBe('0%')
    expect(style('fetch').width).toBe('50%')
    expect(style('shape').left).toBe('50%')
    expect(style('shape').width).toBe('50%')
    expect(bar('shape').className).toMatch(/bg-red/)
    // A node that never started has a row but no bar.
    expect(screen.getByText('store')).toBeInTheDocument()
    expect(screen.queryByTestId('bar-attempt:store:-1:1')).not.toBeInTheDocument()
    expect(screen.queryByTestId('bar-attempt:store:-1:0')).not.toBeInTheDocument()
  })

  it('grows a running node’s bar to now while the run is live', async () => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date('2026-12-14T10:00:10Z'))
    const live = record({
      phase: 'running',
      endedAt: undefined,
      final: false,
      nodes: [
        { id: 'fetch', phase: 'succeeded', attempt: 1, restarts: 0, startedAt: '2026-12-14T10:00:00Z', endedAt: '2026-12-14T10:00:05Z' },
        { id: 'shape', phase: 'running', attempt: 1, restarts: 0, startedAt: '2026-12-14T10:00:05Z' },
      ],
    })
    await show({ ...live, live: true } as RunRecord)
    expect(style('fetch').width).toBe('50%')
    expect(style('shape').width).toBe('50%')
    await act(() => vi.advanceTimersByTimeAsync(10_000))
    expect(style('fetch').width).toBe('25%')
    expect(style('shape').width).toBe('75%')
  })

  it('says when no node has started', async () => {
    await show(record({ nodes: [] }))
    expect(screen.getByText('No node has started yet.')).toBeInTheDocument()
  })

  it('says when the record holds no node times though nodes have run', async () => {
    const r = record({
      nodes: [
        { id: 'fetch', phase: 'succeeded', attempt: 1, restarts: 0 },
        { id: 'store', phase: 'pending', attempt: 0, restarts: 0 },
      ],
    })
    await show(r)
    expect(screen.getByText('This run’s record holds no node times.')).toBeInTheDocument()
    expect(screen.queryByText('No node has started yet.')).not.toBeInTheDocument()
  })

  it('draws the run, its attempts and their sessions from the spans', async () => {
    await show(record(), { body: { spans: traced(), truncated: false } })
    const rows = screen.getAllByRole('button').map((b) => b.getAttribute('data-row'))
    expect(rows).toEqual(['run', 'attempt:fetch:-1:1', 'session:S1', 'session:S2', 'attempt:shape:-1:1', 'waiting:store'])
    // The failed attempt is red and says why.
    const shape = screen.getByTestId('bar-attempt:shape:-1:1')
    expect(shape.className).toMatch(/bg-red/)
    expect(within(row('attempt:shape:-1:1')).getByText('oom')).toBeInTheDocument()
    expect(screen.getByTestId('bar-run').className).toMatch(/bg-red/)
  })

  it('names each row once, and shows an error type only on a failed row', async () => {
    const spans = traced()
    spans[1] = { ...spans[1], status: { code: 'unset' }, attrs: { ...spans[1].attrs, 'error.type': 'odd' } }
    await show(record({ phase: 'cancelled' }), { body: { spans: [{ ...spans[0], status: { code: 'unset' } }, ...spans.slice(1)], truncated: false } })
    const shape = row('attempt:shape:-1:1')
    expect(shape).toHaveAttribute('aria-label', expect.stringMatching(/^shape, Failed, 50s, oom$/))
    expect(screen.getByTestId('bar-attempt:shape:-1:1')).toHaveAttribute('aria-hidden', 'true')
    expect(within(row('attempt:fetch:-1:1')).queryByText('odd')).not.toBeInTheDocument()
    expect(row('attempt:fetch:-1:1').getAttribute('aria-label')).not.toMatch(/odd/)
    // A cancelled run is not green; a span with no status takes its
    // node's phase from the record: fetch succeeded.
    expect(screen.getByTestId('bar-run').className).not.toMatch(/bg-emerald|bg-red/)
    expect(screen.getByTestId('bar-attempt:fetch:-1:1').className).toMatch(/bg-emerald/)
  })

  it('keeps the axis labels inside the axis, on one line', async () => {
    await show(record())
    const ticks = Array.from(document.querySelectorAll<HTMLElement>('[data-tick]'))
    expect(ticks).toHaveLength(5)
    expect(ticks.every((t) => t.className.includes('whitespace-nowrap'))).toBe(true)
    expect(ticks[0].className).toMatch(/\bleft-0\b/)
    expect(ticks[4].className).toMatch(/\bright-0\b/)
    expect(ticks[4].style.left).toBe('')
  })

  it('opens a row’s details beside the bars, and closes them', async () => {
    const user = userEvent.setup()
    await show(record(), { body: { spans: traced(), truncated: false } })
    expect(screen.queryByRole('complementary')).not.toBeInTheDocument()
    await user.click(row('attempt:shape:-1:1'))
    const details = screen.getByRole('complementary', { name: 'Span details' })
    expect(within(details).getByText('Error')).toBeInTheDocument()
    expect(within(details).getByText('OOMKilled <b>x</b>')).toBeInTheDocument()
    expect(within(details).getByText('error.type')).toBeInTheDocument()
    expect(within(details).getByText('reason')).toBeInTheDocument()
    expect(within(details).getByText('<img src=x onerror=alert(1)>')).toBeInTheDocument()
    expect(details.querySelector('img')).toBeNull()
    expect(details.querySelector('b')).toBeNull()
    // Events in time order, with their attributes.
    const events = within(details).getAllByTestId('span-event').map((e) => e.textContent)
    expect(events[0]).toMatch(/^.*pulled.*image.*busybox/)
    expect(events[1]).toMatch(/killed/)
    expect(row('attempt:shape:-1:1')).toHaveAttribute('aria-pressed', 'true')
    await user.click(within(details).getByRole('button', { name: 'Close details' }))
    expect(screen.queryByRole('complementary')).not.toBeInTheDocument()
  })

  it('says a record row has no span yet', async () => {
    const user = userEvent.setup()
    await show(record())
    await user.click(row('attempt:fetch:-1:1'))
    const details = screen.getByRole('complementary', { name: 'Span details' })
    expect(within(details).getByText('No span yet')).toBeInTheDocument()
    expect(within(details).getByText(formatTime('2026-12-14T10:00:00Z'))).toBeInTheDocument()
    expect(within(details).getByText(formatTime('2026-12-14T10:00:50Z'))).toBeInTheDocument()
  })

  it('shows the rest of an attempt’s sessions on a click of its more row', async () => {
    const user = userEvent.setup()
    const many = Array.from({ length: 7 }, (_, i) => sess(`M${i}`, 'A-fetch', i + 1))
    await show(record(), { body: { spans: [...traced().filter((s) => s.parentSpanId !== 'A-fetch'), ...many], truncated: false } })
    expect(screen.getAllByRole('button').filter((b) => b.getAttribute('data-row')?.startsWith('session:'))).toHaveLength(5)
    await user.click(screen.getByRole('button', { name: /2 more sessions/ }))
    expect(screen.getAllByRole('button').filter((b) => b.getAttribute('data-row')?.startsWith('session:'))).toHaveLength(7)
    expect(screen.queryByRole('button', { name: /more sessions/ })).not.toBeInTheDocument()
  })

  it('says when not every span is shown', async () => {
    await show(record(), { body: { spans: traced(), truncated: true } })
    expect(screen.getByText('Not every span is shown.')).toBeInTheDocument()
  })

  it('says no trace was kept for a run that ended long ago with no spans', async () => {
    await show(record())
    expect(screen.getByText('No trace was kept for this run.')).toBeInTheDocument()
  })

  it('says no trace was kept once the reads after the end are spent', async () => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date('2026-12-14T10:01:45Z'))
    await show(record())
    expect(screen.queryByText('No trace was kept for this run.')).not.toBeInTheDocument()
    await act(() => vi.advanceTimersByTimeAsync(31_000))
    expect(screen.getByText('No trace was kept for this run.')).toBeInTheDocument()
  })

  it('does not say no trace was kept while the run is live, or when a span is in', async () => {
    const live = record({ phase: 'running', endedAt: undefined, final: false })
    await show({ ...live, live: true } as RunRecord)
    expect(screen.queryByText('No trace was kept for this run.')).not.toBeInTheDocument()
    cleanup()
    vi.unstubAllGlobals()
    await show(record(), { body: { spans: [sess('S1', 'A-gone', 1)], truncated: false } })
    expect(screen.queryByText('No trace was kept for this run.')).not.toBeInTheDocument()
  })

  it('gives an ended record row with no end the same duration as its bar', async () => {
    vi.useFakeTimers({ shouldAdvanceTime: true })
    vi.setSystemTime(new Date('2026-12-14T12:00:00Z'))
    const user = userEvent.setup({ advanceTimers: vi.advanceTimersByTime })
    const r = record({
      phase: 'failed',
      nodes: [{ id: 'fetch', phase: 'failed', attempt: 1, restarts: 0, startedAt: '2026-12-14T10:01:00Z' }],
    })
    await show(r)
    await user.click(row('attempt:fetch:-1:1'))
    const details = screen.getByRole('complementary', { name: 'Span details' })
    expect(within(details).getByText('40s')).toBeInTheDocument()
  })

  it('draws a node’s sessions under its attempt when its attempt span is missing, not as a waiting row', async () => {
    const orphan: Span = { ...sess('O1', 'A-store', 60), attrs: { node: 'store', slot: -1, attempt: 1 } }
    await show(record(), { body: { spans: [orphan], truncated: false } })
    const rows = screen.getAllByRole('button').map((b) => b.getAttribute('data-row'))
    expect(rows).toContain('attempt:store:-1:1')
    expect(rows[rows.indexOf('attempt:store:-1:1') + 1]).toBe('session:O1')
    expect(rows).not.toContain('waiting:store')
  })

  it('draws the record’s rows when the spans cannot be read', async () => {
    const f = await show(record(), { status: 500, body: { error: 'boom' } })
    expect(f.callsTo(spansPath)).toHaveLength(1)
    expect(style('fetch').width).toBe('50%')
    expect(bar('shape').className).toMatch(/bg-red/)
    expect(screen.queryByText(/boom/)).not.toBeInTheDocument()
    expect(screen.queryByText(/Not every span/)).not.toBeInTheDocument()
    expect(screen.queryByText('No trace was kept for this run.')).not.toBeInTheDocument()
  })
})

const at = (s: number) => new Date(Date.parse('2026-12-14T10:00:00Z') + s * 1000).toISOString()

function row(key: string): HTMLElement {
  const b = screen.getAllByRole('button').find((x) => x.getAttribute('data-row') === key)
  if (!b) throw new Error(`no row ${key}`)
  return b
}

function sess(id: string, parent: string, s: number): Span {
  return { v: 1, traceId: 'T', spanId: id, parentSpanId: parent, name: 'session', start: at(s), end: at(s + 1), status: { code: 'ok' }, from: 'coordinator' }
}

// traced is a trace of record(): the run (failed), fetch with two
// sessions, and shape failed for lack of memory.
function traced(): Span[] {
  return [
    { v: 1, traceId: 'T', spanId: 'R', name: 'run', start: at(0), end: at(100), status: { code: 'error', message: 'node shape failed' }, attrs: { 'error.type': 'error' }, from: 'operator' },
    { v: 1, traceId: 'T', spanId: 'A-fetch', parentSpanId: 'R', name: 'node attempt', start: at(0), end: at(50), status: { code: 'ok' }, attrs: { node: 'fetch', slot: -1, attempt: 1 }, from: 'operator' },
    {
      v: 1,
      traceId: 'T',
      spanId: 'A-shape',
      parentSpanId: 'R',
      name: 'node attempt',
      start: at(50),
      end: at(100),
      status: { code: 'error', message: 'OOMKilled <b>x</b>' },
      attrs: { node: 'shape', slot: -1, attempt: 1, 'error.type': 'oom', reason: '<img src=x onerror=alert(1)>' },
      events: [
        { ts: at(90), name: 'killed', attrs: { signal: 9 } },
        { ts: at(55), name: 'pulled', attrs: { image: 'busybox' } },
      ],
      from: 'operator',
    },
    sess('S2', 'A-fetch', 20),
    sess('S1', 'A-fetch', 10),
  ]
}
