import { describe, expect, it } from 'vitest'
import { ms, traceRows } from './trace'
import type { RunRecord, Span } from './types'

function record(over: Partial<RunRecord> = {}): RunRecord {
  return {
    v: 1,
    uid: 'u',
    name: 'etl-abc',
    namespace: 'p-dev',
    pipeline: 'etl',
    phase: 'succeeded',
    startedBy: { via: 'console' },
    startedAt: '2026-12-14T10:00:00Z',
    endedAt: '2026-12-14T10:01:40Z',
    recordedAt: '2026-12-14T10:01:40Z',
    nodes: [
      { id: 'a', phase: 'succeeded', attempt: 1, restarts: 0, startedAt: '2026-12-14T10:00:00Z', endedAt: '2026-12-14T10:00:50Z' },
      { id: 'b', phase: 'failed', attempt: 1, restarts: 0, startedAt: '2026-12-14T10:00:50Z', endedAt: '2026-12-14T10:01:40Z' },
      { id: 'c', phase: 'pending', attempt: 0, restarts: 0 },
    ],
    final: true,
    full: true,
    ...over,
  }
}

const t = (s: number) => new Date(Date.parse('2026-12-14T10:00:00Z') + s * 1000).toISOString()

function span(over: Partial<Span> & { spanId: string }): Span {
  return { v: 1, traceId: 'T', name: 'session', start: t(0), end: t(1), status: { code: 'ok' }, from: 'coordinator', ...over }
}

function attempt(node: string, slot: number, n: number, from: number, to: number, over: Partial<Span> = {}): Span {
  return span({
    spanId: `A-${node}-${slot}-${n}`,
    parentSpanId: 'R',
    name: 'node attempt',
    start: t(from),
    end: t(to),
    attrs: { node, slot, attempt: n },
    from: 'operator',
    ...over,
  })
}

function sessions(parent: string, count: number): Span[] {
  return Array.from({ length: count }, (_, i) => span({ spanId: `S${i}`, parentSpanId: parent, start: t(i + 1), end: t(i + 2) }))
}

const none = new Set<string>()

describe('traceRows', () => {
  it('draws the run and each started node from the record when there are no spans', () => {
    const rows = traceRows(record(), [], none)
    expect(rows.map((r) => [r.key, r.kind, r.depth, r.label, r.phase])).toEqual([
      ['run', 'run', 0, 'etl-abc', 'succeeded'],
      ['attempt:a:-1:1', 'attempt', 1, 'a', 'succeeded'],
      ['attempt:b:-1:1', 'attempt', 1, 'b', 'failed'],
    ])
    expect(rows[0].start).toBe(Date.parse('2026-12-14T10:00:00Z'))
    expect(rows[0].end).toBe(Date.parse('2026-12-14T10:01:40Z'))
    expect(rows.every((r) => r.span === undefined)).toBe(true)
  })

  it('replaces a node’s record row with its attempt span', () => {
    const rows = traceRows(record(), [attempt('a', -1, 1, 0, 40)], none)
    const a = rows.filter((r) => r.key === 'attempt:a:-1:1')
    expect(a).toHaveLength(1)
    expect(a[0].span?.spanId).toBe('A-a--1-1')
    expect(a[0].end).toBe(Date.parse(t(40)))
    expect(rows.map((r) => r.key)).toEqual(['run', 'attempt:a:-1:1', 'attempt:b:-1:1'])
  })

  it('draws each attempt of a node, by start', () => {
    const r = record({ nodes: [{ id: 'a', phase: 'succeeded', attempt: 2, restarts: 1, startedAt: t(20), endedAt: t(40) }] })
    const rows = traceRows(r, [attempt('a', -1, 2, 20, 40), attempt('a', -1, 1, 0, 10, { status: { code: 'error' } })], none)
    expect(rows.map((x) => x.key)).toEqual(['run', 'attempt:a:-1:1', 'attempt:a:-1:2'])
    expect(rows[2].label).toBe('a · attempt 2')
  })

  it('labels a parallel node’s slot', () => {
    const rows = traceRows(record({ nodes: [] }), [attempt('a', 2, 1, 0, 10)], none)
    expect(rows[1].label).toBe('a · slot 2')
  })

  it('keeps a parallel node’s record row while it runs, and drops it once its slots’ spans are in', () => {
    const running = record({ nodes: [{ id: 'a', phase: 'running', attempt: 1, restarts: 0, startedAt: t(0) }], phase: 'running', endedAt: undefined })
    const slots = Array.from({ length: 12 }, (_, i) => attempt('a', i, 1, 1, 10 + i))
    expect(traceRows(running, slots.slice(0, 3), none).map((r) => r.key)).toEqual(['run', 'attempt:a:-1:1', 'attempt:a:0:1', 'attempt:a:1:1', 'attempt:a:2:1'])
    const ended = record({ nodes: [{ id: 'a', phase: 'succeeded', attempt: 1, restarts: 0, startedAt: t(0), endedAt: t(30) }] })
    const rows = traceRows(ended, slots, none)
    expect(rows).toHaveLength(13)
    expect(rows.some((r) => r.key === 'attempt:a:-1:1')).toBe(false)
    expect(rows[12].label).toBe('a · slot 11')
  })

  it('shows the first 5 sessions of an attempt and one row for the rest', () => {
    const rows = traceRows(record(), [attempt('a', -1, 1, 0, 40), ...sessions('A-a--1-1', 7)], none)
    const under = rows.slice(2, 8)
    expect(under.filter((r) => r.kind === 'session')).toHaveLength(5)
    expect(under.every((r) => r.depth === 2)).toBe(true)
    expect(under[0].span?.spanId).toBe('S0')
    expect(under[5]).toMatchObject({ kind: 'more', hidden: 2, label: '2 more sessions', depth: 2 })
    expect(rows[8].key).toBe('attempt:b:-1:1')
  })

  it('shows every session of an expanded attempt', () => {
    const rows = traceRows(record(), [attempt('a', -1, 1, 0, 40), ...sessions('A-a--1-1', 7)], new Set(['attempt:a:-1:1']))
    expect(rows.filter((r) => r.kind === 'session')).toHaveLength(7)
    expect(rows.some((r) => r.kind === 'more')).toBe(false)
  })

  it('lists a span whose parent is missing under the run', () => {
    const rows = traceRows(record({ nodes: [] }), [span({ spanId: 'S', parentSpanId: 'gone', start: t(5), end: t(6) })], none)
    expect(rows.map((r) => [r.kind, r.depth])).toEqual([
      ['run', 0],
      ['session', 1],
    ])
  })

  it('marks an error span failed, with its error type', () => {
    const rows = traceRows(record(), [attempt('b', -1, 1, 50, 100, { status: { code: 'error', message: 'killed' }, attrs: { node: 'b', slot: -1, attempt: 1, 'error.type': 'oom' } })], none)
    const b = rows.find((r) => r.key === 'attempt:b:-1:1')!
    expect(b.phase).toBe('failed')
    expect(b.errorType).toBe('oom')
    expect(b.span).toBeDefined()
  })

  it('keeps a running node’s record row, with no end, while it has no span', () => {
    const r = record({
      phase: 'running',
      endedAt: undefined,
      final: false,
      nodes: [
        { id: 'a', phase: 'succeeded', attempt: 1, restarts: 0, startedAt: t(0), endedAt: t(5) },
        { id: 'b', phase: 'running', attempt: 1, restarts: 0, startedAt: t(5) },
      ],
    })
    const rows = traceRows(r, [attempt('a', -1, 1, 0, 5)], none)
    const b = rows.find((x) => x.key === 'attempt:b:-1:1')!
    expect(b.span).toBeUndefined()
    expect(b.phase).toBe('running')
    expect(b.end).toBeUndefined()
    expect(rows[0].end).toBeUndefined()
  })

  it('draws the run from its span once there is one', () => {
    const run = span({ spanId: 'R', name: 'run', start: t(0), end: t(100), status: { code: 'error' }, attrs: { 'error.type': 'error' } })
    const rows = traceRows(record(), [run], none)
    expect(rows[0]).toMatchObject({ key: 'run', kind: 'run', phase: 'failed', errorType: 'error', label: 'etl-abc' })
    expect(rows[0].span?.spanId).toBe('R')
  })

  it('keeps one row per attempt key and per span id', () => {
    const first = attempt('a', -1, 1, 0, 10)
    const again = { ...attempt('a', -1, 1, 2, 12), spanId: 'A-dup' }
    const dupId = { ...first }
    const kid = span({ spanId: 'K', parentSpanId: 'A-dup', start: t(3), end: t(4) })
    const rows = traceRows(record({ nodes: [] }), [first, again, dupId, kid, kid], none)
    expect(rows.map((r) => r.key)).toEqual(['run', 'attempt:a:-1:1', 'session:K'])
    expect(rows[1].span?.spanId).toBe('A-a--1-1')
    expect(rows[2].depth).toBe(2)
  })

  it('lists a node attempt span with no node under the run, by its span id', () => {
    const odd = span({ spanId: 'X', parentSpanId: 'R', name: 'node attempt', start: t(1), end: t(2), attrs: {} })
    const odd2 = span({ spanId: 'Y', parentSpanId: 'R', name: 'node attempt', start: t(3), end: t(4) })
    const rows = traceRows(record({ nodes: [] }), [odd, odd2], none)
    expect(rows.map((r) => [r.key, r.depth])).toEqual([
      ['run', 0],
      ['span:X', 1],
      ['span:Y', 1],
    ])
  })

  it('shows the first 20 attempts of a node, every failed one, and one row for the rest', () => {
    const slots = Array.from({ length: 30 }, (_, i) =>
      attempt('a', i, 1, i + 1, i + 2, i === 24 ? { status: { code: 'error' }, attrs: { node: 'a', slot: i, attempt: 1, 'error.type': 'oom' } } : {}),
    )
    const r = record({ nodes: [{ id: 'a', phase: 'failed', attempt: 1, restarts: 0, startedAt: t(1), endedAt: t(40) }] })
    const rows = traceRows(r, slots, none)
    const shown = rows.filter((x) => x.kind === 'attempt')
    expect(shown).toHaveLength(21)
    expect(shown[20].key).toBe('attempt:a:24:1')
    expect(shown[20].phase).toBe('failed')
    const more = rows.filter((x) => x.kind === 'more')
    expect(more).toEqual([expect.objectContaining({ key: 'more:node:a', depth: 1, hidden: 9, label: '9 more attempts' })])
    expect(rows.at(-1)?.kind).toBe('more')
    const all = traceRows(r, slots, new Set(['node:a']))
    expect(all.filter((x) => x.kind === 'attempt')).toHaveLength(30)
    expect(all.some((x) => x.kind === 'more')).toBe(false)
  })

  it('colours a span with no status by its node and run, never green unless they succeeded', () => {
    const run = span({ spanId: 'R', name: 'run', start: t(0), end: t(100), status: { code: 'unset' } })
    const nodes = [
      { id: 'a', phase: 'running', attempt: 1, restarts: 0, startedAt: t(0) },
      { id: 'b', phase: 'succeeded', attempt: 1, restarts: 0, startedAt: t(50), endedAt: t(100) },
    ]
    const rows = traceRows(record({ phase: 'cancelled', nodes }), [run, attempt('a', -1, 1, 0, 50, { status: { code: 'unset' } }), attempt('b', -1, 1, 50, 100, { status: { code: 'unset' } })], none)
    expect(rows[0].phase).toBe('cancelled')
    // Ended with the run, which was cancelled: cancelled, not running.
    expect(rows[1].phase).toBe('cancelled')
    expect(rows[2].phase).toBe('succeeded')
    const ok = traceRows(record({ phase: 'succeeded' }), [{ ...run, status: { code: 'ok' as const } }], none)
    expect(ok[0].phase).toBe('succeeded')
  })

  it('draws the unset attempts and sessions of a succeeded run as succeeded', () => {
    const r = record({ nodes: [{ id: 'a', phase: 'succeeded', attempt: 1, restarts: 0, startedAt: t(0), endedAt: t(50) }] })
    const rows = traceRows(r, [attempt('a', -1, 1, 0, 50, { status: { code: 'unset' } }), span({ spanId: 'S', parentSpanId: 'A-a--1-1', status: { code: 'unset' } })], none)
    expect(rows.map((x) => [x.key, x.phase])).toEqual([
      ['run', 'succeeded'],
      ['attempt:a:-1:1', 'succeeded'],
      ['session:S', 'succeeded'],
    ])
  })

  it('draws an unset attempt stopped with a failed run as cancelled, not failed nor green', () => {
    for (const phase of ['running', 'cancelled']) {
      const r = record({
        phase: 'failed',
        nodes: [
          { id: 'b', phase: 'failed', attempt: 1, restarts: 0, startedAt: t(0), endedAt: t(100) },
          { id: 'drop', phase, attempt: 1, restarts: 0, startedAt: t(0), endedAt: phase === 'running' ? undefined : t(100) },
        ],
      })
      const rows = traceRows(r, [
        attempt('b', -1, 1, 0, 100, { status: { code: 'error' } }),
        attempt('drop', -1, 1, 0, 100, { status: { code: 'unset' } }),
        span({ spanId: 'S', parentSpanId: 'A-drop--1-1', status: { code: 'unset' } }),
      ], none)
      expect(rows.find((x) => x.key === 'attempt:drop:-1:1')?.phase).toBe('cancelled')
      expect(rows.find((x) => x.key === 'session:S')?.phase).toBe('cancelled')
      expect(rows.find((x) => x.key === 'attempt:b:-1:1')?.phase).toBe('failed')
    }
  })

  it('draws a retried node’s failed attempts failed, its last succeeded, and an earlier unset one neutral', () => {
    const r = record({ nodes: [{ id: 'a', phase: 'succeeded', attempt: 4, restarts: 3, startedAt: t(40), endedAt: t(50) }] })
    const spans = [1, 2, 3].map((n) => attempt('a', -1, n, n * 10 - 10, n * 10, { status: { code: 'error' } }))
    const rows = traceRows(r, [...spans, attempt('a', -1, 4, 30, 50, { status: { code: 'unset' } })], none)
    expect(rows.map((x) => x.phase)).toEqual(['succeeded', 'failed', 'failed', 'failed', 'succeeded'])
    // An unset attempt a later one replaced is neutral.
    const r2 = record({ nodes: [{ id: 'a', phase: 'succeeded', attempt: 2, restarts: 1, startedAt: t(10), endedAt: t(50) }] })
    const earlier = traceRows(r2, [attempt('a', -1, 1, 0, 10, { status: { code: 'unset' } }), attempt('a', -1, 2, 10, 50, { status: { code: 'unset' } })], none)
    expect(earlier.map((x) => x.phase)).toEqual(['succeeded', 'ended', 'succeeded'])
  })

  it('puts sessions whose attempt span is missing under their attempt, by node, slot and attempt', () => {
    const live = record({ phase: 'running', endedAt: undefined, final: false, nodes: [{ id: 'a', phase: 'running', attempt: 1, restarts: 0, startedAt: t(0) }] })
    const orphans = Array.from({ length: 30 }, (_, i) =>
      span({ spanId: `O${i}`, parentSpanId: `A-a-${i % 3}-1`, start: t(i + 1), end: t(i + 2), attrs: { node: 'a', slot: i % 3, attempt: 1 } }),
    )
    const rows = traceRows(live, orphans, none)
    const keys = rows.map((r) => r.key)
    expect(rows.filter((r) => r.depth === 1 && r.kind === 'session')).toHaveLength(0)
    for (const slot of [0, 1, 2]) {
      const k = `attempt:a:${slot}:1`
      const i = keys.indexOf(k)
      expect(i).toBeGreaterThan(0)
      expect(rows[i]).toMatchObject({ kind: 'attempt', depth: 1, label: `a · slot ${slot}` })
      expect(rows[i].span).toBeUndefined()
      expect(rows[i].phase).not.toMatch(/succeeded|failed/)
      expect(rows[i].start).toBe(Date.parse(t(slot + 1)))
      expect(rows[i].end).toBe(Date.parse(t(slot + 28 + 1)))
      expect(rows.slice(i + 1, i + 6).every((r) => r.kind === 'session' && r.depth === 2)).toBe(true)
      expect(rows[i + 6]).toMatchObject({ key: `more:${k}`, kind: 'more', hidden: 5, label: '5 more sessions' })
    }
    // The attempt spans arrive: the same rows, under the same keys.
    const withSpans = traceRows(live, [...[0, 1, 2].map((slot) => attempt('a', slot, 1, slot + 1, slot + 40)), ...orphans], none)
    expect(withSpans.map((r) => r.key).filter((k) => k !== 'attempt:a:-1:1')).toEqual(keys.filter((k) => k !== 'attempt:a:-1:1'))
    expect(withSpans.find((r) => r.key === 'attempt:a:0:1')?.span).toBeDefined()
  })

  it('puts a session whose attempt span is missing under its record row', () => {
    const live = record({ phase: 'running', endedAt: undefined, final: false, nodes: [{ id: 'a', phase: 'running', attempt: 1, restarts: 0, startedAt: t(0) }] })
    const s = span({ spanId: 'O', parentSpanId: 'A-a--1-1', start: t(1), end: t(2), attrs: { node: 'a', slot: -1, attempt: 1 } })
    const rows = traceRows(live, [s], none)
    expect(rows.map((r) => [r.key, r.depth])).toEqual([
      ['run', 0],
      ['attempt:a:-1:1', 1],
      ['session:O', 2],
    ])
    expect(rows[1].phase).toBe('running')
  })

  it('marks an attempt drawn from its sessions failed when one failed, and open while one is', () => {
    const r = record({ nodes: [] })
    const rows = traceRows(r, [
      span({ spanId: 'O1', start: t(1), end: t(2), attrs: { node: 'a', slot: 0, attempt: 1 } }),
      span({ spanId: 'O2', start: t(3), end: t(4), status: { code: 'error' }, attrs: { node: 'a', slot: 0, attempt: 1 } }),
      span({ spanId: 'O3', start: t(5), end: undefined, attrs: { node: 'a', slot: 1, attempt: 1 } }),
    ], none)
    expect(rows.find((x) => x.key === 'attempt:a:0:1')).toMatchObject({ phase: 'failed', start: Date.parse(t(1)), end: Date.parse(t(4)) })
    const open = rows.find((x) => x.key === 'attempt:a:1:1')!
    expect(open.end).toBeUndefined()
    expect(open.phase).not.toMatch(/succeeded|failed/)
  })

  it('collapses attempts drawn from sessions past 20 per node', () => {
    const many = Array.from({ length: 25 }, (_, i) => span({ spanId: `O${i}`, start: t(i + 1), end: t(i + 2), attrs: { node: 'a', slot: i, attempt: 1 } }))
    const rows = traceRows(record({ nodes: [] }), many, none)
    expect(rows.filter((x) => x.kind === 'attempt')).toHaveLength(20)
    expect(rows.find((x) => x.key === 'more:node:a')).toMatchObject({ hidden: 5, label: '5 more attempts' })
  })

  it('shows the first 5 spans with no node under the run and one row for the rest', () => {
    const odd = Array.from({ length: 8 }, (_, i) => span({ spanId: `X${i}`, parentSpanId: 'gone', start: t(i + 1), end: t(i + 2) }))
    const rows = traceRows(record({ nodes: [] }), odd, none)
    expect(rows.filter((r) => r.key.startsWith('span:'))).toHaveLength(5)
    expect(rows.at(-1)).toMatchObject({ key: 'more:loose', kind: 'more', depth: 1, hidden: 3, label: '3 more spans' })
    const all = traceRows(record({ nodes: [] }), odd, new Set(['loose']))
    expect(all.filter((r) => r.key.startsWith('span:'))).toHaveLength(8)
    expect(all.some((r) => r.kind === 'more')).toBe(false)
    expect(traceRows(record({ nodes: [] }), odd.slice(0, 6), none).at(-1)?.label).toBe('1 more span')
  })

  it('reads a time as milliseconds, or nothing', () => {
    expect(ms('2026-12-14T10:00:00Z')).toBe(Date.parse('2026-12-14T10:00:00Z'))
    expect(ms(undefined)).toBeUndefined()
    expect(ms('nope')).toBeUndefined()
  })
})
