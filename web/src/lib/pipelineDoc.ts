// The pipeline document the canvas edits: a whole Pipeline object as it
// is saved to the Bundle, and its edits as pure functions. Every edit
// returns a new document and never changes its input; fields of the
// document, its nodes and its edges that the console does not know are
// carried through unchanged.
//
// The engine is the authority on what a valid pipeline is; the rules here
// that refuse an edit mirror its rules (internal/pipeline/resolve.go) and
// name the function they come from.
import { DEFAULT_PORT, NODE_BASE_HEIGHT, NODE_WIDTH } from './graph'
import { dagrePositions, readLayout, writeLayout, type Layout, type Point } from './layout'
import { dnsLabelProblem } from './names'
import type { Edge, PipelineNode, PipelineObject, PipelineSpec } from './types'

export { LAYOUT_KEY, LAYOUT_REMOVE, readLayout, writeLayout } from './layout'

export type Doc = PipelineObject
export type Pos = Point

// The CRD's MaxLength of a node id (api/v1alpha1 Node.ID); shorter than a
// DNS label's 63.
export const MAX_NODE_ID = 32

export function emptyDoc(name: string): Doc {
  return { apiVersion: 'runnel.stream/v1alpha1', kind: 'Pipeline', metadata: { name }, spec: { nodes: [] } }
}

// slug turns s into a DNS label of at most max characters; "node" when
// nothing of it is left.
function slug(s: string, max: number): string {
  const out = s
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .slice(0, max)
    .replace(/^-+|-+$/g, '')
  return out || 'node'
}

// nextNodeId is a free node id derived from base: base itself (as a DNS
// label), else base-2, base-3, …, cut so that it stays within MAX_NODE_ID.
export function nextNodeId(doc: Doc, base: string): string {
  const taken = new Set((doc.spec.nodes ?? []).map((n) => n.id))
  const first = slug(base, MAX_NODE_ID)
  if (!taken.has(first)) return first
  for (let i = 2; ; i++) {
    const suffix = `-${i}`
    const id = slug(first, MAX_NODE_ID - suffix.length) + suffix
    if (!taken.has(id)) return id
  }
}

function withSpec(doc: Doc, spec: PipelineSpec): Doc {
  return { ...doc, spec }
}

function hasNode(doc: Doc, id: string): boolean {
  return (doc.spec.nodes ?? []).some((n) => n.id === id)
}

// addNode appends node, at position at when given. An id in use is a bug of
// the caller (nextNodeId gives a free one) and throws.
export function addNode(doc: Doc, node: PipelineNode, at?: Pos): Doc {
  if (hasNode(doc, node.id)) throw new Error(`A node named "${node.id}" already exists.`)
  const out = withSpec(doc, { ...doc.spec, nodes: [...(doc.spec.nodes ?? []), node] })
  return at ? setPositions(out, { [node.id]: at }) : out
}

// removeNodes removes the nodes, the edges into and out of them, and their
// layout entries.
export function removeNodes(doc: Doc, ids: string[]): Doc {
  const gone = new Set(ids)
  const spec: PipelineSpec = { ...doc.spec, nodes: (doc.spec.nodes ?? []).filter((n) => !gone.has(n.id)) }
  if (doc.spec.edges) spec.edges = doc.spec.edges.filter((e) => !gone.has(e.from) && !gone.has(e.to))
  const out = withSpec(doc, spec)
  // writeLayout keeps only the nodes left in spec.nodes.
  return writeLayout(out, readLayout(doc))
}

// renameNode gives node from the id to. Its edges and its layout entry
// follow; nothing else does (config that mentions the old name is the
// program's business).
export function renameNode(doc: Doc, from: string, to: string): Doc | { error: string } {
  if (!hasNode(doc, from)) return { error: `There is no node "${from}".` }
  if (to === '') return { error: 'A node needs a name.' }
  const problem = dnsLabelProblem(to)
  if (problem) return { error: problem }
  if (to.length > MAX_NODE_ID) return { error: `A node name has at most ${MAX_NODE_ID} characters (this is ${to.length}).` }
  if (to === from) return { ...doc }
  if (hasNode(doc, to)) return { error: `A node named "${to}" already exists.` }

  const spec: PipelineSpec = {
    ...doc.spec,
    nodes: doc.spec.nodes.map((n) => (n.id === from ? { ...n, id: to } : n)),
  }
  if (doc.spec.edges) {
    spec.edges = doc.spec.edges.map((e) =>
      e.from === from || e.to === from ? { ...e, from: e.from === from ? to : e.from, to: e.to === from ? to : e.to } : e,
    )
  }
  // A stale entry under the new name (no node had it) never wins over the
  // renamed node's own position, whatever the order of the keys.
  const layout: Layout = {}
  for (const [id, p] of Object.entries(readLayout(doc))) if (id !== to) layout[id === from ? to : id] = p
  return writeLayout(withSpec(doc, spec), layout)
}

// updateNode replaces node id with patch(node); the document as it is (a
// copy) when there is no such node.
export function updateNode(doc: Doc, id: string, patch: (n: PipelineNode) => PipelineNode): Doc {
  return withSpec(doc, { ...doc.spec, nodes: (doc.spec.nodes ?? []).map((n) => (n.id === id ? patch(n) : n)) })
}

// portOf is the port an edge reads: an absent or empty port is
// DefaultPort (checkEdges: `if port == "" { port = DefaultPort }`).
function portOf(e: Pick<Edge, 'port'>): string {
  return e.port || DEFAULT_PORT
}

// connect adds edge e. It refuses what the engine would refuse whatever
// the nodes' images say; whether the port exists, whether `to` has an
// input at all and whether the media types fit need the descriptors, and
// are the caller's (see media.ts compatible). The port is stored only
// when it is not DefaultPort: the engine reads an absent port as
// DefaultPort (checkEdges), so the two are the same edge.
export function connect(doc: Doc, e: Edge): Doc | { error: string } {
  // checkEdges: `unknown node %q`.
  for (const id of [e.from, e.to]) if (!hasNode(doc, id)) return { error: `There is no node "${id}".` }
  // findCycle: a node feeding itself is a cycle of one.
  if (e.from === e.to) return { error: 'A node cannot feed itself.' }
  const edges = doc.spec.edges ?? []
  const port = portOf(e)
  if (edges.some((x) => x.from === e.from && portOf(x) === port && x.to === e.to)) return { error: 'This edge already exists.' }
  // checkEdges: `node %q already has an incoming edge` (one input, one
  // upstream).
  if (edges.some((x) => x.to === e.to)) return { error: `Node "${e.to}" already has an incoming edge.` }
  // findCycle: each node has at most one incoming edge, so walking
  // upstream from `from` reaches `to` exactly when the edge closes a cycle.
  const upstream = new Map(edges.map((x) => [x.to, x.from]))
  const path = [e.from]
  for (let n = upstream.get(e.from); n !== undefined && !path.includes(n); n = upstream.get(n)) {
    path.push(n)
    if (n === e.to) return { error: `This edge would form a cycle: ${[...path].reverse().join(' -> ')} -> ${e.to}.` }
  }

  const stored: Edge = { ...e }
  if (port === DEFAULT_PORT) delete stored.port
  return withSpec(doc, { ...doc.spec, edges: [...edges, stored] })
}

// disconnect removes the edges from e.from's port e.port to e.to (an
// absent port and DefaultPort being the same).
export function disconnect(doc: Doc, e: Pick<Edge, 'from' | 'port' | 'to'>): Doc {
  const port = portOf(e)
  const spec: PipelineSpec = { ...doc.spec }
  if (doc.spec.edges) spec.edges = doc.spec.edges.filter((x) => !(x.from === e.from && portOf(x) === port && x.to === e.to))
  return withSpec(doc, spec)
}

// setPositions sets the positions in p, keeping the others.
export function setPositions(doc: Doc, p: Record<string, Pos>): Doc {
  return writeLayout(doc, { ...readLayout(doc), ...p })
}

// autoLayout places every node by dagre, left to right, replacing the
// stored layout. sizes gives each card's size; a node without one gets a
// card's smallest.
export function autoLayout(doc: Doc, sizes: Record<string, { width: number; height: number }>): Doc {
  const nodes = (doc.spec.nodes ?? []).map((n) => ({ id: n.id, ...(sizes[n.id] ?? { width: NODE_WIDTH, height: NODE_BASE_HEIGHT }) }))
  const at = dagrePositions(nodes, doc.spec.edges ?? [])
  return writeLayout(doc, Object.fromEntries(at))
}

// setSpecField sets spec.params or spec.retention; undefined removes it.
export function setSpecField<K extends 'params' | 'retention'>(doc: Doc, k: K, v: PipelineSpec[K] | undefined): Doc {
  const spec: PipelineSpec = { ...doc.spec }
  if (v === undefined) delete spec[k]
  else spec[k] = v
  return withSpec(doc, spec)
}

// setLabels replaces the labels; an empty set removes them.
export function setLabels(doc: Doc, labels: Record<string, string>): Doc {
  const metadata = { ...doc.metadata, labels: { ...labels } }
  if (Object.keys(labels).length === 0) delete (metadata as { labels?: unknown }).labels
  return { ...doc, metadata }
}

// sameDoc compares two documents as JSON values: object key order and keys
// holding undefined do not count, array order does.
export function sameDoc(a: Doc, b: Doc): boolean {
  return sameValue(a, b)
}

function sameValue(a: unknown, b: unknown): boolean {
  if (a === b) return true
  if (typeof a !== 'object' || typeof b !== 'object' || a === null || b === null) return false
  if (Array.isArray(a) || Array.isArray(b)) {
    if (!Array.isArray(a) || !Array.isArray(b) || a.length !== b.length) return false
    return a.every((v, i) => sameValue(v, b[i]))
  }
  const ra = a as Record<string, unknown>
  const rb = b as Record<string, unknown>
  const ka = Object.keys(ra).filter((k) => ra[k] !== undefined)
  const kb = Object.keys(rb).filter((k) => rb[k] !== undefined)
  if (ka.length !== kb.length) return false
  return ka.every((k) => Object.prototype.hasOwnProperty.call(rb, k) && sameValue(ra[k], rb[k]))
}
