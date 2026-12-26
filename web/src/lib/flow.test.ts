import { describe, expect, it } from 'vitest'
import { countersOfLive, countersOfRecord, fallbackWindowMs, FlowTracker, withLive, type Counters } from './flow'
import type { LiveProgress, RunRecord } from './types'

// port is the counters of one observation: node n, port out at v bytes.
const port = (v: number): Counters => ({ n: { ports: { out: v } } })

describe('FlowTracker.rate', () => {
  it('is bytes per second over the samples within the live window', () => {
    const t = new FlowTracker()
    t.observe(port(0), 0, 0)
    t.observe(port(100000), 1000, 1000)
    t.observe(port(300000), 2000, 2000)
    t.observe(port(600000), 3000, 3000)
    expect(t.rate('n', 'out')).toBe(200000)
    t.observe(port(600000), 9000, 9000)
    expect(t.rate('n', 'out')).toBeUndefined()
  })

  it('is undefined with one sample', () => {
    const t = new FlowTracker()
    t.observe(port(100), 0, 0)
    expect(t.rate('n', 'out')).toBeUndefined()
  })

  it('is undefined with two samples of the same time', () => {
    const t = new FlowTracker()
    t.observe(port(100), 1000, 0)
    t.observe(port(300), 1000, 500)
    expect(t.rate('n', 'out')).toBeUndefined()
  })

  it('is undefined for a port never seen', () => {
    expect(new FlowTracker().rate('n', 'out')).toBeUndefined()
  })

  it('uses the source clock, not the browser clock', () => {
    const t = new FlowTracker()
    t.observe(port(0), 0, 500_000)
    t.observe(port(1000), 1000, 500_100)
    expect(t.rate('n', 'out')).toBe(1000)
  })
})

describe('FlowTracker.portMoving', () => {
  it('is true within the window after a gain seen', () => {
    const t = new FlowTracker()
    t.observe(port(100), 0, 4000)
    t.observe(port(200), 1000, 5000)
    expect(t.portMoving('n', 'out', 7999, 3000)).toBe(true)
    expect(t.portMoving('n', 'out', 8001, 3000)).toBe(false)
    expect(fallbackWindowMs).toBe(10000)
    expect(t.portMoving('n', 'out', 14999, fallbackWindowMs)).toBe(true)
    expect(t.portMoving('n', 'out', 15001, fallbackWindowMs)).toBe(false)
  })

  it('does not count the first observation as movement', () => {
    const t = new FlowTracker()
    t.observe(port(500), 0, 5000)
    expect(t.portMoving('n', 'out', 5000, 3000)).toBe(false)
    expect(t.nodeMoving('n', 5000, 3000)).toBe(false)
  })

  it('takes a drop as a new start: no movement, no rate', () => {
    const t = new FlowTracker()
    t.observe(port(500), 0, 0)
    t.observe(port(100), 1000, 1000)
    expect(t.portMoving('n', 'out', 1000, 3000)).toBe(false)
    expect(t.rate('n', 'out')).toBeUndefined()
    t.observe(port(300), 2000, 2000)
    expect(t.rate('n', 'out')).toBe(200)
    expect(t.portMoving('n', 'out', 2000, 3000)).toBe(true)
  })

  it('takes a clock gone backwards as a new start: no rate until two new samples', () => {
    const t = new FlowTracker()
    t.observe(port(100), 10000, 10000)
    t.observe(port(200), 11000, 11000)
    t.observe(port(500), 500, 12000)
    expect(t.rate('n', 'out')).toBeUndefined()
    t.observe(port(700), 1500, 13000)
    expect(t.rate('n', 'out')).toBe(200)
  })

  it('forgets everything on reset', () => {
    const t = new FlowTracker()
    t.observe(port(0), 0, 0)
    t.observe(port(100), 1000, 1000)
    t.reset()
    expect(t.rate('n', 'out')).toBeUndefined()
    expect(t.portMoving('n', 'out', 1000, 3000)).toBe(false)
  })
})

describe('FlowTracker.nodeMoving', () => {
  it('is true when only inputBytes grew', () => {
    const t = new FlowTracker()
    t.observe({ n: { inputBytes: 10, ports: { out: 5 } } }, 0, 0)
    t.observe({ n: { inputBytes: 20, ports: { out: 5 } } }, 1000, 1000)
    expect(t.portMoving('n', 'out', 1000, 3000)).toBe(false)
    expect(t.nodeMoving('n', 1000, 3000)).toBe(true)
    expect(t.nodeMoving('n', 5000, 3000)).toBe(false)
  })

  it('is true when a port gained', () => {
    const t = new FlowTracker()
    t.observe(port(1), 0, 0)
    t.observe(port(2), 1000, 1000)
    expect(t.nodeMoving('n', 1000, 3000)).toBe(true)
    expect(t.nodeMoving('other', 1000, 3000)).toBe(false)
  })
})

function record(): RunRecord {
  return {
    v: 1, uid: 'u', name: 'r', namespace: 'p-e', pipeline: 'pl', phase: 'Running', startedBy: { via: 'console' },
    recordedAt: '2026-12-16T10:00:00Z', final: false, full: true,
    nodes: [
      { id: 'a', phase: 'Running', attempt: 1, restarts: 0, inputBytes: 1, lagBytes: 2, ports: [{ name: 'out', bytes: 10 }], batches: { committed: 1, running: 1, oldestRunningSeconds: 4 } },
      { id: 'b', phase: 'Running', attempt: 1, restarts: 0, ports: [{ name: 'out', bytes: 20 }] },
    ],
  }
}

const live: LiveProgress = {
  at: 5000,
  nodes: {
    a: {
      inputBytes: 100, lagBytes: 7,
      ports: { out: { durable: 900, released: 800, sealed: true }, extra: { durable: 1, released: 1, sealed: false } },
      parallel: { backlog: 3, committed: 5, running: 2, busy: [0], connected: [0, 1] },
    },
    c: { ports: { out: { durable: 1, released: 1, sealed: false } } },
  },
}

describe('withLive', () => {
  it('lays the live counters over the record', () => {
    const r = record()
    const got = withLive(r, live)
    const a = got.nodes![0]
    expect(a.inputBytes).toBe(100)
    expect(a.lagBytes).toBe(7)
    expect(a.ports).toEqual([{ name: 'out', bytes: 800, sealed: true }])
    expect(a.batches).toEqual({ committed: 5, running: 2, oldestRunningSeconds: 4 })
  })

  it('leaves a node the event lacks untouched and adds no node or port', () => {
    const r = record()
    const got = withLive(r, live)
    expect(got.nodes).toHaveLength(2)
    expect(got.nodes![1]).toBe(r.nodes![1])
    expect(got.nodes!.map((n) => n.id)).toEqual(['a', 'b'])
    expect(got.nodes![0].ports!.map((p) => p.name)).toEqual(['out'])
  })

  it('does not modify the record', () => {
    const r = record()
    withLive(r, live)
    expect(r).toEqual(record())
  })

  it('returns the same record for no live counters', () => {
    const r = record()
    expect(withLive(r, null)).toBe(r)
  })
})

describe('counters', () => {
  it('of a live event are the durable bytes', () => {
    expect(countersOfLive(live)).toEqual({
      a: { inputBytes: 100, ports: { out: 900, extra: 1 } },
      c: { inputBytes: undefined, ports: { out: 1 } },
    })
  })

  it('of a record are the port bytes', () => {
    expect(countersOfRecord(record())).toEqual({
      a: { inputBytes: 1, ports: { out: 10 } },
      b: { inputBytes: undefined, ports: { out: 20 } },
    })
  })
})
