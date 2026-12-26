import { describe, expect, it } from 'vitest'
import { formatBytes, formatRate } from './format'
import { nodeStatus, runEdges } from './runGraph'
import type { GraphEdge } from './graph'
import type { RunRecord } from './types'

function record(over: Partial<RunRecord>): RunRecord {
  return {
    v: 1,
    uid: 'uid-1',
    name: 'etl-abc',
    namespace: 'p-dev',
    pipeline: 'etl',
    phase: 'running',
    startedBy: { via: 'console' },
    recordedAt: '2026-12-14T10:00:00Z',
    final: false,
    full: true,
    ...over,
  }
}

const spec = {
  nodes: [{ id: 'fetch' }, { id: 'shape', parallel: { maxReplicas: 4 } }, { id: 'store' }, { id: 'audit' }],
  edges: [
    { from: 'fetch', to: 'shape' },
    { from: 'shape', port: 'rows', to: 'store' },
    { from: 'store', to: 'audit' },
  ],
}

describe('nodeStatus', () => {
  it('maps a running parallel node with its slots, attempt and restarts', () => {
    const s = nodeStatus(
      record({
        pipelineSpec: spec,
        nodes: [
          { id: 'fetch', phase: 'succeeded', attempt: 1, restarts: 0 },
          { id: 'shape', phase: 'running', attempt: 2, restarts: 3, replicas: 2 },
        ],
      }),
    )
    expect(s.fetch).toEqual({ phase: 'succeeded', attempt: 1, restarts: 0 })
    expect(s.shape).toEqual({ phase: 'running', attempt: 2, restarts: 3, slots: { ready: 2, total: 4 } })
    // A node the record does not list yet is pending.
    expect(s.store).toEqual({ phase: 'pending', attempt: 0, restarts: 0 })
  })

  it('gives a failed node the message of its last failure', () => {
    const s = nodeStatus(
      record({
        phase: 'failed',
        final: true,
        pipelineSpec: spec,
        nodes: [
          { id: 'fetch', phase: 'failed', attempt: 3, restarts: 2, lastFailure: { attempt: 3, exitCode: 1, reason: 'Error', message: 'connection refused', time: '2026-12-14T10:00:00Z' } },
        ],
      }),
    )
    expect(s.fetch).toEqual({ phase: 'failed', attempt: 3, restarts: 2, message: 'connection refused' })
  })

  it('falls back to the reason, then to the run’s message for its failed node', () => {
    const s = nodeStatus(
      record({
        phase: 'failed',
        final: true,
        message: 'node shape failed',
        failedNode: 'shape',
        pipelineSpec: spec,
        nodes: [
          { id: 'fetch', phase: 'failed', attempt: 1, restarts: 0, lastFailure: { attempt: 1, reason: 'OOMKilled', time: '2026-12-14T10:00:00Z' } },
          { id: 'shape', phase: 'failed', attempt: 1, restarts: 0 },
        ],
      }),
    )
    // The run's failed node is never cascaded, even below another failed
    // node; without the resolved topology every other failed node is.
    expect(s.shape).toEqual({ phase: 'failed', attempt: 1, restarts: 0, message: 'node shape failed' })
    expect(s.fetch).toMatchObject({ phase: 'cascaded', message: 'OOMKilled' })
  })

  it('marks cascaded the failed nodes below a failed node and the nodes a failed run never started', () => {
    const s = nodeStatus(
      record({
        phase: 'failed',
        final: true,
        failedNode: 'shape',
        pipelineSpec: spec,
        resolved: [
          { id: 'fetch', image: 'f:1' },
          { id: 'shape', image: 's:1', input: { node: 'fetch', port: 'output' } },
          { id: 'store', image: 's:1', input: { node: 'shape', port: 'rows' } },
          { id: 'audit', image: 'a:1', input: { node: 'store', port: 'output' } },
        ] as RunRecord['resolved'],
        nodes: [
          { id: 'fetch', phase: 'succeeded', attempt: 1, restarts: 0 },
          { id: 'shape', phase: 'failed', attempt: 1, restarts: 0 },
          { id: 'store', phase: 'failed', attempt: 1, restarts: 0 },
          { id: 'audit', phase: 'pending', attempt: 0, restarts: 0 },
        ],
      }),
    )
    expect(s.fetch.phase).toBe('succeeded')
    expect(s.shape.phase).toBe('failed')
    expect(s.store.phase).toBe('cascaded')
    expect(s.audit.phase).toBe('cascaded')
  })

  // The engine's case (internal/history/build_test.go, FailureClass): load
  // failed because fetch, upstream of it, failed, even though load's
  // failure was recorded first.
  const both = (over: Partial<RunRecord>) =>
    record({
      phase: 'failed',
      final: true,
      nodes: [
        { id: 'fetch', phase: 'failed', attempt: 1, restarts: 0, lastFailure: { attempt: 1, reason: 'OOMKilled', time: '2026-12-14T10:02:00Z' } },
        { id: 'load', phase: 'failed', attempt: 1, restarts: 0, lastFailure: { attempt: 1, reason: 'Error', time: '2026-12-14T10:01:00Z' } },
      ],
      ...over,
    })

  it('follows the resolved topology: the upstream failure is the run’s, the one below cascades', () => {
    const s = nodeStatus(
      both({ failedNode: 'fetch', resolved: [{ id: 'fetch', image: 'f:1' }, { id: 'load', image: 'l:1', input: { node: 'fetch', port: 'output' } }] as RunRecord['resolved'] }),
    )
    expect(s.fetch.phase).toBe('failed')
    expect(s.load.phase).toBe('cascaded')
  })

  it('without the topology, the first failure by time is the run’s and the others cascade', () => {
    expect(nodeStatus(both({ failedNode: 'load' }))).toMatchObject({ fetch: { phase: 'cascaded' }, load: { phase: 'failed' } })
    // No failed node named (the run has not ended): picked by time.
    expect(nodeStatus(both({ phase: 'running', final: false }))).toMatchObject({ fetch: { phase: 'cascaded' }, load: { phase: 'failed' } })
  })

  it('marks cancelled the nodes a cancelled run never started', () => {
    const s = nodeStatus(record({ phase: 'cancelled', final: true, pipelineSpec: spec, nodes: [{ id: 'fetch', phase: 'succeeded', attempt: 1, restarts: 0 }] }))
    expect(s.fetch.phase).toBe('succeeded')
    expect(s.shape.phase).toBe('cancelled')
  })

  it('marks cancelled a node a cancelled run left running, and stops its edges', () => {
    const r = record({
      phase: 'cancelled',
      final: true,
      pipelineSpec: spec,
      nodes: [
        { id: 'fetch', phase: 'succeeded', attempt: 1, restarts: 0 },
        { id: 'shape', phase: 'Running', attempt: 1, restarts: 0 },
        { id: 'store', phase: 'Backoff', attempt: 2, restarts: 1 },
      ],
    })
    const s = nodeStatus(r)
    expect(s.shape.phase).toBe('cancelled')
    expect(s.store.phase).toBe('cancelled')
    const out = runEdges([{ id: 'b', from: 'shape', port: 'rows', to: 'store' }], r, s)
    expect(out[0].animated).toBe(false)
  })

  it('marks cancelled a sibling still running when the run failed', () => {
    const s = nodeStatus(
      record({
        phase: 'failed',
        final: true,
        failedNode: 'fetch',
        pipelineSpec: spec,
        nodes: [
          { id: 'fetch', phase: 'failed', attempt: 1, restarts: 0 },
          { id: 'audit', phase: 'running', attempt: 1, restarts: 0 },
          { id: 'store', phase: 'weird', attempt: 1, restarts: 0 },
        ],
      }),
    )
    expect(s.fetch.phase).toBe('failed')
    expect(s.audit.phase).toBe('cancelled')
    expect(s.store.phase).toBe('cancelled')
    // A node the run never started still cascades.
    expect(s.shape.phase).toBe('cascaded')
  })

  it('keeps nodes of a record without a spec', () => {
    const s = nodeStatus(record({ nodes: [{ id: 'x', phase: 'Running', attempt: 1, restarts: 0 }] }))
    expect(s).toEqual({ x: { phase: 'Running', attempt: 1, restarts: 0 } })
  })
})

describe('runEdges', () => {
  const edges: GraphEdge[] = [
    { id: 'a', from: 'fetch', port: 'output', to: 'shape' },
    { id: 'b', from: 'shape', port: 'rows', to: 'store' },
  ]

  it('animates edges out of running nodes and labels them with their port’s bytes', () => {
    const r = record({
      pipelineSpec: spec,
      nodes: [
        { id: 'fetch', phase: 'succeeded', attempt: 1, restarts: 0, ports: [{ name: 'output', bytes: 1536, sealed: true }] },
        { id: 'shape', phase: 'running', attempt: 1, restarts: 0 },
      ],
    })
    const out = runEdges(edges, r, nodeStatus(r))
    expect(out[0]).toEqual({ ...edges[0], animated: false, label: '1.5 KB' })
    // No port record: no label.
    expect(out[1]).toEqual({ ...edges[1], animated: true, label: undefined })
  })

  it('animates edges out of a node backing off', () => {
    const r = record({ pipelineSpec: spec, nodes: [{ id: 'fetch', phase: 'backoff', attempt: 2, restarts: 1 }] })
    expect(runEdges(edges, r, nodeStatus(r))[0].animated).toBe(true)
  })

  describe('with a flow', () => {
    const r = record({
      pipelineSpec: spec,
      nodes: [
        { id: 'fetch', phase: 'running', attempt: 1, restarts: 0, ports: [{ name: 'output', bytes: 10 }] },
        { id: 'shape', phase: 'running', attempt: 1, restarts: 0 },
      ],
    })
    const flowOf = (p: { bytes?: number; rate?: number; moving: boolean }) => ({ port: () => p })

    it('labels a moving edge with its bytes and rate and animates it', () => {
      const out = runEdges(edges, r, nodeStatus(r), flowOf({ bytes: 1200000, rate: 340000, moving: true }))
      expect(out[0].label).toBe(`${formatBytes(1200000)} · ${formatRate(340000)}`)
      expect(out[0].animated).toBe(true)
    })

    it('neither animates nor shows a rate on an edge not moving, though its node runs', () => {
      const out = runEdges(edges, r, nodeStatus(r), flowOf({ bytes: 1200000, moving: false }))
      expect(out[0].label).toBe(formatBytes(1200000))
      expect(out[0].animated).toBe(false)
    })

    it('shows no rate of 0', () => {
      const out = runEdges(edges, r, nodeStatus(r), flowOf({ bytes: 1200000, rate: 0, moving: true }))
      expect(out[0].label).toBe(formatBytes(1200000))
      expect(out[0].animated).toBe(true)
    })

    it('has no label without bytes', () => {
      expect(runEdges(edges, r, nodeStatus(r), flowOf({ moving: false }))[0].label).toBeUndefined()
    })
  })
})
