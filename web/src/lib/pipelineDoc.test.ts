import { describe, expect, it } from 'vitest'
import { deepFreeze } from '../test/freeze'
import { LAYOUT_KEY, readLayout } from './layout'
import { dnsLabelProblem } from './names'
import {
  addNode,
  autoLayout,
  connect,
  disconnect,
  emptyDoc,
  nextNodeId,
  removeNodes,
  renameNode,
  sameDoc,
  setLabels,
  setPositions,
  setSpecField,
  updateNode,
  type Doc,
} from './pipelineDoc'

// A document with every kind of field, including some the console does not
// know, to see them carried through.
function sample(): Doc {
  return deepFreeze({
    apiVersion: 'runnel.stream/v1alpha1',
    kind: 'Pipeline',
    metadata: {
      name: 'p',
      labels: { team: 'data' },
      annotations: { [LAYOUT_KEY]: '{"a":{"x":0,"y":0},"b":{"x":300,"y":0},"c":{"x":600,"y":0}}', note: 'keep' },
      futureMeta: 1,
    },
    spec: {
      params: { type: 'object' },
      nodes: [
        { id: 'a', rill: 'gen@1.0.0', config: { url: 'b' }, futureNode: true },
        { id: 'b', image: 'busybox', outputs: ['good', { name: 'bad', mediaType: 'text/plain' }] },
        { id: 'c', rill: 'sink@1.0.0' },
      ],
      edges: [
        { from: 'a', to: 'b', lagLimit: '1Gi', futureEdge: 'x' },
        { from: 'b', port: 'good', to: 'c' },
      ],
      retention: { afterEnd: '24h' },
      futureSpec: [1, 2],
    },
  } as unknown as Doc)
}

const result = (r: Doc | { error: string }): Doc => {
  if ('error' in r) throw new Error(`unexpected error: ${r.error}`)
  return r
}

describe('emptyDoc', () => {
  it('is a Pipeline with no nodes', () => {
    expect(emptyDoc('etl')).toEqual({ apiVersion: 'runnel.stream/v1alpha1', kind: 'Pipeline', metadata: { name: 'etl' }, spec: { nodes: [] } })
  })
})

describe('nextNodeId', () => {
  it('gives the base when it is free, else the first free -N', () => {
    const d = deepFreeze(emptyDoc('p'))
    expect(nextNodeId(d, 'http')).toBe('http')
    const taken = addNode(addNode(d, { id: 'http', image: 'x' }), { id: 'http-2', image: 'x' })
    expect(nextNodeId(taken, 'http')).toBe('http-3')
    const gap = addNode(d, { id: 'http', image: 'x' })
    expect(nextNodeId(gap, 'http')).toBe('http-2')
  })

  it('slugs a base that is not a DNS label', () => {
    const d = emptyDoc('p')
    expect(nextNodeId(d, 'My Rill')).toBe('my-rill')
    expect(nextNodeId(d, '  --Acme/HTTP_get--  ')).toBe('acme-http-get')
    expect(nextNodeId(d, '***')).toBe('node')
    expect(nextNodeId(d, '')).toBe('node')
  })

  it('keeps ids within the CRD limit of 32 characters, so at most 63', () => {
    const long = 'a'.repeat(80)
    const d = emptyDoc('p')
    const first = nextNodeId(d, long)
    expect(first).toBe('a'.repeat(32))
    const second = nextNodeId(addNode(d, { id: first, image: 'x' }), long)
    expect(second).toBe(`${'a'.repeat(30)}-2`)
    expect(dnsLabelProblem(second)).toBe('')
    // A cut that ends in "-" is trimmed.
    expect(nextNodeId(d, `${'a'.repeat(31)}-b`)).toBe('a'.repeat(31))
  })
})

describe('addNode', () => {
  it('appends the node and stores its position when given', () => {
    const d = sample()
    const out = addNode(d, { id: 'd', image: 'busybox' }, { x: 12.6, y: 7 })
    expect(out.spec.nodes.map((n) => n.id)).toEqual(['a', 'b', 'c', 'd'])
    expect(readLayout(out).d).toEqual({ x: 13, y: 7 })
    expect(readLayout(out).a).toEqual({ x: 0, y: 0 })
  })

  it('without a position leaves the layout alone', () => {
    const d = sample()
    const out = addNode(d, { id: 'd', image: 'busybox' })
    expect(out.metadata.annotations).toEqual(d.metadata.annotations)
  })

  it('refuses an id in use', () => {
    expect(() => addNode(sample(), { id: 'a', image: 'x' })).toThrow('A node named "a" already exists.')
  })
})

describe('removeNodes', () => {
  it('removes the nodes, the edges touching them and their layout entries', () => {
    const d = sample()
    const out = removeNodes(d, ['b'])
    expect(out.spec.nodes.map((n) => n.id)).toEqual(['a', 'c'])
    expect(out.spec.edges).toEqual([])
    expect(readLayout(out)).toEqual({ a: { x: 0, y: 0 }, c: { x: 600, y: 0 } })
    // Other nodes untouched, unknown fields kept.
    expect(out.spec.nodes[0]).toEqual(d.spec.nodes[0])
    expect(out.metadata.annotations!.note).toBe('keep')
  })

  it('keeps edges between nodes that stay', () => {
    const out = removeNodes(sample(), ['c'])
    expect(out.spec.edges).toEqual([{ from: 'a', to: 'b', lagLimit: '1Gi', futureEdge: 'x' }])
  })

  it('ignores unknown ids', () => {
    const d = sample()
    expect(sameDoc(removeNodes(d, ['zz']), d)).toBe(true)
  })
})

describe('renameNode', () => {
  it('renames the node; its edges and layout entry follow, nothing else', () => {
    const d = sample()
    const out = result(renameNode(d, 'b', 'mid'))
    expect(out.spec.nodes.map((n) => n.id)).toEqual(['a', 'mid', 'c'])
    expect(out.spec.nodes[1]).toEqual({ ...d.spec.nodes[1], id: 'mid' })
    expect(out.spec.edges).toEqual([
      { from: 'a', to: 'mid', lagLimit: '1Gi', futureEdge: 'x' },
      { from: 'mid', port: 'good', to: 'c' },
    ])
    expect(readLayout(out)).toEqual({ a: { x: 0, y: 0 }, mid: { x: 300, y: 0 }, c: { x: 600, y: 0 } })
    // Node a's config mentions "b": not a reference the console follows.
    expect(out.spec.nodes[0]).toEqual(d.spec.nodes[0])
  })

  it.each([
    ['after', '{"b":{"x":300,"y":0},"mid":{"x":9,"y":9}}'],
    ['before', '{"mid":{"x":9,"y":9},"b":{"x":300,"y":0}}'],
  ])('keeps the renamed node where it was over a stale layout entry of the new name (stale entry %s)', (_, layout) => {
    const d = deepFreeze({ ...sample(), metadata: { ...sample().metadata, annotations: { [LAYOUT_KEY]: layout } } })
    const out = result(renameNode(d, 'b', 'mid'))
    expect(readLayout(out)).toEqual({ mid: { x: 300, y: 0 } })
  })

  it('refuses a name in use', () => {
    expect(renameNode(sample(), 'a', 'b')).toEqual({ error: 'A node named "b" already exists.' })
  })

  it('refuses a name that is not a DNS label with the message of dnsLabelProblem', () => {
    expect(renameNode(sample(), 'a', 'Bad_Name')).toEqual({ error: dnsLabelProblem('Bad_Name') })
    expect(renameNode(sample(), 'a', '-x')).toEqual({ error: dnsLabelProblem('-x') })
    const long = 'a'.repeat(64)
    expect(renameNode(sample(), 'a', long)).toEqual({ error: dnsLabelProblem(long) })
  })

  it('refuses a label longer than the CRD allows a node id', () => {
    expect(renameNode(sample(), 'a', 'a'.repeat(33))).toEqual({ error: 'A node name has at most 32 characters (this is 33).' })
    expect('error' in renameNode(sample(), 'a', 'a'.repeat(32))).toBe(false)
  })

  it('refuses an empty name and an unknown node', () => {
    expect(renameNode(sample(), 'a', '')).toEqual({ error: 'A node needs a name.' })
    expect(renameNode(sample(), 'zz', 'y')).toEqual({ error: 'There is no node "zz".' })
  })

  it('a rename to the same name changes nothing', () => {
    const d = sample()
    const out = result(renameNode(d, 'a', 'a'))
    expect(sameDoc(out, d)).toBe(true)
  })
})

describe('updateNode', () => {
  it('replaces the node with what patch returns', () => {
    const d = sample()
    const out = updateNode(d, 'c', (n) => ({ ...n, nodeClass: 'big' }))
    expect(out.spec.nodes[2]).toEqual({ id: 'c', rill: 'sink@1.0.0', nodeClass: 'big' })
    expect(out.spec.nodes[0]).toBe(d.spec.nodes[0])
  })

  it('leaves the document as it is for an unknown id', () => {
    const d = sample()
    expect(sameDoc(updateNode(d, 'zz', (n) => ({ ...n, nodeClass: 'x' })), d)).toBe(true)
  })
})

describe('connect', () => {
  const free = () => deepFreeze({ ...emptyDoc('p'), spec: { nodes: [{ id: 'a', image: 'x' }, { id: 'b', image: 'x' }, { id: 'c', image: 'x' }] } })

  it('adds the edge, omitting port "output" (the engine reads an empty port as DefaultPort)', () => {
    const out = result(connect(free(), { from: 'a', port: 'output', to: 'b' }))
    expect(out.spec.edges).toEqual([{ from: 'a', to: 'b' }])
    const named = result(connect(free(), { from: 'a', port: 'rows', to: 'b', lagLimit: '0' }))
    expect(named.spec.edges).toEqual([{ from: 'a', port: 'rows', to: 'b', lagLimit: '0' }])
    const empty = result(connect(free(), { from: 'a', port: '', to: 'b' }))
    expect(empty.spec.edges).toEqual([{ from: 'a', to: 'b' }])
  })

  it('refuses a self edge', () => {
    expect(connect(free(), { from: 'a', to: 'a' })).toEqual({ error: 'A node cannot feed itself.' })
  })

  it('refuses an edge naming an unknown node', () => {
    expect(connect(free(), { from: 'zz', to: 'a' })).toEqual({ error: 'There is no node "zz".' })
    expect(connect(free(), { from: 'a', to: 'zz' })).toEqual({ error: 'There is no node "zz".' })
  })

  it('refuses a duplicate edge, "output" and no port being the same', () => {
    const d = result(connect(free(), { from: 'a', to: 'b' }))
    expect(connect(d, { from: 'a', to: 'b' })).toEqual({ error: 'This edge already exists.' })
    expect(connect(d, { from: 'a', port: 'output', to: 'b' })).toEqual({ error: 'This edge already exists.' })
  })

  it('refuses a second incoming edge: one input, one upstream', () => {
    const d = result(connect(free(), { from: 'a', to: 'c' }))
    expect(connect(d, { from: 'b', to: 'c' })).toEqual({ error: 'Node "c" already has an incoming edge.' })
    expect(connect(d, { from: 'a', port: 'other', to: 'c' })).toEqual({ error: 'Node "c" already has an incoming edge.' })
    // One output may feed several nodes.
    expect('error' in connect(d, { from: 'a', to: 'b' })).toBe(false)
  })

  it('refuses an edge that would close a cycle', () => {
    const d = result(connect(result(connect(free(), { from: 'a', to: 'b' })), { from: 'b', to: 'c' }))
    expect(connect(d, { from: 'c', to: 'a' })).toEqual({ error: 'This edge would form a cycle: a -> b -> c -> a.' })
  })
})

describe('disconnect', () => {
  it('removes the matching edge, "output" and no port being the same', () => {
    const d = sample()
    const out = disconnect(d, { from: 'a', port: 'output', to: 'b' })
    expect(out.spec.edges).toEqual([{ from: 'b', port: 'good', to: 'c' }])
    const out2 = disconnect(d, { from: 'b', port: 'good', to: 'c' })
    expect(out2.spec.edges).toEqual([d.spec.edges![0]])
  })

  it('leaves other edges alone', () => {
    const d = sample()
    expect(disconnect(d, { from: 'b', port: 'bad', to: 'c' }).spec.edges).toEqual(d.spec.edges)
  })
})

describe('setPositions', () => {
  it('merges positions into the layout', () => {
    const out = setPositions(sample(), { b: { x: 1.2, y: 2.8 } })
    expect(readLayout(out)).toEqual({ a: { x: 0, y: 0 }, b: { x: 1, y: 3 }, c: { x: 600, y: 0 } })
  })
})

describe('autoLayout', () => {
  it('places every node left to right along the edges', () => {
    const sizes = { a: { width: 240, height: 64 }, b: { width: 240, height: 100 }, c: { width: 240, height: 64 } }
    const l = readLayout(autoLayout(sample(), sizes))
    expect(Object.keys(l)).toEqual(['a', 'b', 'c'])
    expect(l.b.x).toBeGreaterThan(l.a.x + 240)
    expect(l.c.x).toBeGreaterThan(l.b.x + 240)
    for (const p of Object.values(l)) {
      expect(Number.isInteger(p.x)).toBe(true)
      expect(Number.isInteger(p.y)).toBe(true)
    }
  })

  it('works for nodes without a size and edges to unknown nodes', () => {
    const d = deepFreeze({ ...emptyDoc('p'), spec: { nodes: [{ id: 'a', image: 'x' }], edges: [{ from: 'a', to: 'gone' }] } })
    expect(Object.keys(readLayout(autoLayout(d, {})))).toEqual(['a'])
  })
})

describe('setSpecField', () => {
  it('sets and removes params and retention', () => {
    const d = sample()
    expect(setSpecField(d, 'retention', { trimConsumed: true }).spec.retention).toEqual({ trimConsumed: true })
    const noParams = setSpecField(d, 'params', undefined)
    expect('params' in noParams.spec).toBe(false)
    expect((noParams.spec as unknown as Record<string, unknown>).futureSpec).toEqual([1, 2])
  })
})

describe('setLabels', () => {
  it('replaces the labels; empty removes them', () => {
    const d = sample()
    expect(setLabels(d, { a: 'b' }).metadata.labels).toEqual({ a: 'b' })
    const none = setLabels(d, {})
    expect('labels' in none.metadata).toBe(false)
    expect(none.metadata.annotations).toEqual(d.metadata.annotations)
  })
})

describe('sameDoc', () => {
  it('is true for the same content with keys in another order', () => {
    const a = sample()
    const b = JSON.parse(JSON.stringify(a))
    const reordered: Doc = { spec: { ...b.spec, nodes: b.spec.nodes.map((n: Record<string, unknown>) => Object.fromEntries(Object.entries(n).reverse())) }, metadata: b.metadata, kind: b.kind, apiVersion: b.apiVersion }
    expect(sameDoc(a, reordered)).toBe(true)
  })

  it('is false when the layout changes', () => {
    const a = sample()
    expect(sameDoc(a, setPositions(a, { a: { x: 5, y: 5 } }))).toBe(false)
  })

  it('takes array order into account', () => {
    const a = sample()
    const b: Doc = { ...a, spec: { ...a.spec, nodes: [...a.spec.nodes].reverse() } }
    expect(sameDoc(a, b)).toBe(false)
  })

  it('treats a key holding undefined as absent, as JSON does', () => {
    const a = emptyDoc('p')
    const b: Doc = { ...a, spec: { ...a.spec, retention: undefined } }
    expect(sameDoc(a, b)).toBe(true)
  })
})

describe('edits do not mutate their input', () => {
  it('each edit returns a new object', () => {
    const d = sample()
    const edits: Doc[] = [
      addNode(d, { id: 'd', image: 'x' }, { x: 1, y: 1 }),
      removeNodes(d, ['a']),
      result(renameNode(d, 'a', 'z')),
      updateNode(d, 'a', (n) => ({ ...n, nodeClass: 'x' })),
      result(connect(removeNodes(d, ['b']), { from: 'a', to: 'c' })),
      disconnect(d, { from: 'a', to: 'b' }),
      setPositions(d, { a: { x: 9, y: 9 } }),
      autoLayout(d, {}),
      setSpecField(d, 'retention', undefined),
      setLabels(d, {}),
    ]
    for (const e of edits) expect(e).not.toBe(d)
    // deepFreeze would have made any write throw; the input is as it was.
    expect(sameDoc(d, sample())).toBe(true)
  })
})
