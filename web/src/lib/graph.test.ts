import { describe, expect, it } from 'vitest'
import { buildEnvGraph, buildGraph, imageBase, nodeSize, portY, parseLayout, type StepNodeData } from './graph'
import type { Descriptor, GraphEnv, PipelineSpec } from './types'

const desc = (over: Partial<Descriptor> = {}): Descriptor => ({ name: 'x', version: '1.0.0', category: 'transform', ...over })

const byId = (nodes: StepNodeData[]) => Object.fromEntries(nodes.map((n) => [n.id, n]))

function overlap(a: StepNodeData, b: StepNodeData): boolean {
  const sa = nodeSize(a)
  const sb = nodeSize(b)
  return a.position.x < b.position.x + sb.width && b.position.x < a.position.x + sa.width && a.position.y < b.position.y + sb.height && b.position.y < a.position.y + sa.height
}

describe('buildGraph', () => {
  it('gives empty arrays for a pipeline without nodes', () => {
    expect(buildGraph({ nodes: [] }, {})).toEqual({ nodes: [], edges: [] })
    // A spec as the API may send it, without edges at all.
    expect(buildGraph({ nodes: [], edges: undefined }, {}, {})).toEqual({ nodes: [], edges: [] })
  })

  it('takes ports, title and category from the descriptor', () => {
    const spec: PipelineSpec = { nodes: [{ id: 'split', rill: 'splitter@1.2.0' }] }
    const d = desc({ title: 'Splitter', category: 'transform', input: { mediaType: 'application/x-ndjson' }, outputs: ['good', { name: 'bad', mediaType: 'text/plain' }] })
    const { nodes } = buildGraph(spec, { 'splitter@1.2.0': d })
    expect(nodes).toHaveLength(1)
    const n = nodes[0]
    expect(n).toMatchObject({ id: 'split', title: 'Splitter', category: 'transform', rill: 'splitter@1.2.0', missingRill: false })
    expect(n.input).toEqual({ name: 'input', mediaType: 'application/x-ndjson' })
    expect(n.outputs).toEqual([{ name: 'good' }, { name: 'bad', mediaType: 'text/plain' }])
  })

  it('gives a source no input and a descriptor without outputs the default port', () => {
    const spec: PipelineSpec = { nodes: [{ id: 'src', rill: 'gen@1.0.0' }, { id: 'map', rill: 'map@1.0.0' }] }
    const { nodes } = buildGraph(spec, { 'gen@1.0.0': desc({ category: 'source' }), 'map@1.0.0': desc({ input: {} }) })
    const n = byId(nodes)
    expect(n.src.input).toBeUndefined()
    expect(n.src.outputs).toEqual([{ name: 'output' }])
    expect(n.map.input).toEqual({ name: 'input' })
  })

  it('lets the node list its outputs over the descriptor, media types falling back to it', () => {
    const spec: PipelineSpec = { nodes: [{ id: 'route', rill: 'router@2.0.0', outputs: ['eu', { name: 'us', mediaType: 'text/csv' }] }] }
    const d = desc({ dynamicOutputs: true, outputs: [{ name: 'eu', mediaType: 'application/json' }] })
    const { nodes } = buildGraph(spec, { 'router@2.0.0': d })
    expect(nodes[0].outputs).toEqual([
      { name: 'eu', mediaType: 'application/json' },
      { name: 'us', mediaType: 'text/csv' },
    ])
  })

  it('draws a custom image with the ports its node declares', () => {
    const spec: PipelineSpec = {
      nodes: [
        { id: 'a', image: 'ghcr.io/acme/tools/extract:1.4' },
        { id: 'b', image: 'ghcr.io/acme/load@sha256:abc', input: { mediaType: 'text/csv' }, outputs: ['rows', 'rejects'] },
      ],
    }
    const { nodes } = buildGraph(spec, {})
    const n = byId(nodes)
    expect(n.a).toMatchObject({ title: 'extract:1.4', image: 'ghcr.io/acme/tools/extract:1.4', category: '', missingRill: false })
    expect(n.a.rill).toBeUndefined()
    // No descriptor and no input field, no edge in: no input. No outputs
    // declared and no edge out: no port drawn.
    expect(n.a.input).toBeUndefined()
    expect(n.a.outputs).toEqual([])
    expect(n.b.title).toBe('load')
    expect(n.b.input).toEqual({ name: 'input', mediaType: 'text/csv' })
    expect(n.b.outputs).toEqual([{ name: 'rows' }, { name: 'rejects' }])
  })

  it('draws for an image node without outputs only the ports its edges name', () => {
    const spec: PipelineSpec = {
      nodes: [
        { id: 'a', image: 'a:1' },
        { id: 'b', image: 'b:1' },
      ],
      edges: [{ from: 'a', port: 'rows', to: 'b' }],
    }
    const n = byId(buildGraph(spec, {}).nodes)
    expect(n.a.outputs).toEqual([{ name: 'rows' }])
    expect(n.b.outputs).toEqual([])
  })

  it('adds a port only an edge names, and an input an edge targets', () => {
    const spec: PipelineSpec = {
      nodes: [
        { id: 'a', image: 'a:1', outputs: ['main'] },
        { id: 'b', image: 'b:1' },
        { id: 'c', rill: 'sink@1.0.0' },
      ],
      edges: [
        { from: 'a', port: 'main', to: 'b' },
        { from: 'a', port: 'extra', to: 'c' },
      ],
    }
    const { nodes, edges } = buildGraph(spec, { 'sink@1.0.0': desc({ category: 'sink', input: {} }) })
    const n = byId(nodes)
    expect(n.a.outputs.map((p) => p.name)).toEqual(['main', 'extra'])
    // b is an image node with no input field: an edge into it gives it one.
    expect(n.b.input).toEqual({ name: 'input' })
    // A sink that names no outputs draws none.
    expect(n.c.outputs).toEqual([])
    expect(edges).toEqual([
      { id: 'a.main->b', from: 'a', port: 'main', to: 'b' },
      { id: 'a.extra->c', from: 'a', port: 'extra', to: 'c' },
    ])
  })

  it('reads an edge without a port from the default port', () => {
    const spec: PipelineSpec = {
      nodes: [
        { id: 'a', image: 'a:1' },
        { id: 'b', image: 'b:1' },
      ],
      edges: [{ from: 'a', to: 'b' }],
    }
    const { nodes, edges } = buildGraph(spec, {})
    expect(byId(nodes).a.outputs).toEqual([{ name: 'output' }])
    expect(edges).toEqual([{ id: 'a.output->b', from: 'a', port: 'output', to: 'b' }])
  })

  it('leaves out edges whose ends are not nodes, and keeps duplicate edges apart', () => {
    const spec: PipelineSpec = {
      nodes: [
        { id: 'a', image: 'a:1' },
        { id: 'b', image: 'b:1' },
      ],
      edges: [
        { from: 'a', to: 'b' },
        { from: 'a', to: 'b' },
        { from: 'ghost', to: 'b' },
        { from: 'a', to: 'nowhere' },
      ],
    }
    const { edges } = buildGraph(spec, {})
    expect(edges.map((e) => e.id)).toEqual(['a.output->b', 'a.output->b#2'])
  })

  it('still draws a node whose rill has no descriptor, marked missing', () => {
    const spec: PipelineSpec = {
      nodes: [
        { id: 'gone', rill: 'vanished@0.9.0' },
        { id: 'next', image: 'n:1' },
      ],
      edges: [{ from: 'gone', port: 'rows', to: 'next' }],
    }
    const { nodes, edges } = buildGraph(spec, { 'vanished@0.9.0': undefined })
    const n = byId(nodes)
    expect(n.gone).toMatchObject({ id: 'gone', title: 'vanished', category: '', rill: 'vanished@0.9.0', missingRill: true })
    // Its ports are unknown: only what the edges name is drawn.
    expect(n.gone.outputs).toEqual([{ name: 'rows' }])
    expect(n.gone.input).toBeUndefined()
    expect(edges).toHaveLength(1)
  })

  it('places nodes left to right with dagre, without overlap', () => {
    const spec: PipelineSpec = {
      nodes: [
        { id: 'a', image: 'a:1' },
        { id: 'b', image: 'b:1' },
        { id: 'c', image: 'c:1' },
        { id: 'd', image: 'd:1' },
      ],
      edges: [
        { from: 'a', to: 'b' },
        { from: 'a', to: 'c' },
        { from: 'b', to: 'd' },
      ],
    }
    const { nodes } = buildGraph(spec, {})
    const n = byId(nodes)
    expect(n.b.position.x).toBeGreaterThan(n.a.position.x)
    expect(n.d.position.x).toBeGreaterThan(n.b.position.x)
    for (const p of nodes) for (const q of nodes) if (p !== q) expect(overlap(p, q)).toBe(false)
  })

  it('keeps stored positions and places the others clear of them', () => {
    const spec: PipelineSpec = {
      nodes: [
        { id: 'a', image: 'a:1' },
        { id: 'b', image: 'b:1' },
        { id: 'c', image: 'c:1' },
      ],
      edges: [
        { from: 'a', to: 'b' },
        { from: 'b', to: 'c' },
      ],
    }
    // Where dagre would put the first node: a stored node sits there.
    const free = byId(buildGraph(spec, {}).nodes)
    const layout = { b: { x: free.a.position.x, y: free.a.position.y }, c: { x: 900, y: -300 }, stale: { x: 1, y: 1 } }
    const { nodes } = buildGraph(spec, {}, layout)
    const n = byId(nodes)
    expect(n.b.position).toEqual(layout.b)
    expect(n.c.position).toEqual(layout.c)
    expect(overlap(n.a, n.b)).toBe(false)
    expect(overlap(n.a, n.c)).toBe(false)
  })

  it('sizes a node by the ports of its fuller side', () => {
    const one = buildGraph({ nodes: [{ id: 'a', image: 'a:1', outputs: ['x'] }] }, {}).nodes[0]
    const both = buildGraph({ nodes: [{ id: 'a', image: 'a:1', input: {}, outputs: ['x'] }] }, {}).nodes[0]
    const three = buildGraph({ nodes: [{ id: 'a', image: 'a:1', input: {}, outputs: ['x', 'y', 'z'] }] }, {}).nodes[0]
    expect(nodeSize(one)).toEqual({ width: 240, height: 64 })
    expect(nodeSize(both)).toEqual({ width: 240, height: 64 })
    expect(nodeSize(three)).toEqual({ width: 240, height: 64 + 18 * 2 })
  })

  it('puts one port at the middle of the edge and more around it', () => {
    expect(portY(64, 0, 1)).toBe(32)
    expect([0, 1, 2].map((i) => portY(100, i, 3))).toEqual([32, 50, 68])
  })
})

describe('parseLayout', () => {
  it('reads the layout annotation', () => {
    expect(parseLayout({ 'runnel.stream/layout': '{"a":{"x":10,"y":-5.5},"b":{"x":0,"y":0}}' })).toEqual({ a: { x: 10, y: -5.5 }, b: { x: 0, y: 0 } })
  })

  it('treats a missing, unreadable or misshapen annotation as no layout', () => {
    expect(parseLayout(undefined)).toBeUndefined()
    expect(parseLayout({})).toBeUndefined()
    expect(parseLayout({ 'runnel.stream/layout': 'not json' })).toBeUndefined()
    expect(parseLayout({ 'runnel.stream/layout': '[1,2]' })).toBeUndefined()
    expect(parseLayout({ 'runnel.stream/layout': '"a"' })).toBeUndefined()
    expect(parseLayout({ 'runnel.stream/layout': 'null' })).toBeUndefined()
  })

  it('skips entries that are not points', () => {
    expect(parseLayout({ 'runnel.stream/layout': '{"a":{"x":1,"y":2},"b":{"x":"1","y":2},"c":5,"d":{"x":1},"e":null}' })).toEqual({ a: { x: 1, y: 2 } })
  })
})

describe('buildEnvGraph', () => {
  const env: GraphEnv = {
    name: 'dev',
    nodes: [
      { id: 'etl/read', kind: 'node', pipeline: 'etl', label: 'read', phase: 'idle', rill: 'http@1.0.0' },
      { id: 'etl/write', kind: 'node', pipeline: 'etl', label: 'write', phase: 'Running', image: 'w:1' },
      { id: 'solo/only', kind: 'node', pipeline: 'solo', label: 'only', phase: 'idle', image: 'o:1' },
      { id: 'queue/jobs', kind: 'queue', pipeline: 'etl', label: 'jobs', phase: 'idle' },
    ],
    edges: [
      { from: 'etl/read', to: 'etl/write' },
      { from: 'queue/jobs', to: 'etl/read' },
    ],
  }

  it('groups nodes by pipeline, with queues beside them', () => {
    const g = buildEnvGraph(env)
    const groups = g.nodes.filter((n) => n.type === 'pipeline')
    expect(groups.map((n) => n.id)).toEqual(['pipeline/etl', 'pipeline/solo'])
    const read = g.nodes.find((n) => n.id === 'etl/read')
    expect(read).toMatchObject({ type: 'envNode', parentId: 'pipeline/etl' })
    const queue = g.nodes.find((n) => n.id === 'queue/jobs')
    expect(queue).toMatchObject({ type: 'queue' })
    expect(queue?.parentId).toBeUndefined()
    // Parents come before their children, as React Flow needs.
    const order = g.nodes.map((n) => n.id)
    expect(order.indexOf('pipeline/etl')).toBeLessThan(order.indexOf('etl/read'))
    expect(g.edges.map((e) => `${e.source}->${e.target}`)).toEqual(['etl/read->etl/write', 'queue/jobs->etl/read'])
  })

  it('is empty for an environment with nothing in it', () => {
    expect(buildEnvGraph({ name: 'dev', nodes: [], edges: [] })).toEqual({ nodes: [], edges: [] })
  })
})

describe('imageBase', () => {
  it('is the last path segment without tag or digest', () => {
    expect(imageBase('ghcr.io/acme/shape:2.0')).toBe('shape')
    expect(imageBase('ghcr.io/acme/shape:2.0@sha256:abc')).toBe('shape')
    expect(imageBase('localhost:5000/load')).toBe('load')
    expect(imageBase('busybox')).toBe('busybox')
    expect(imageBase('')).toBe('image')
  })
})
