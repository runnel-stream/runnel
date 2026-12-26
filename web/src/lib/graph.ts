// The graph model of the canvas: a Pipeline's spec, with what each rill's
// descriptor says, turned into step cards and the edges between their
// ports, placed from the stored layout or by dagre. And the environment
// graph (GET /api/projects/{p}/graph) as pipeline boxes and queues.
import { Graph, layout as dagreLayout } from '@dagrejs/dagre'
import { NODE_SEP, dagrePositions, type Layout, type Point } from './layout'
import type { Descriptor, GraphEnv, GraphNode, Output, PipelineSpec, PipelineSpecNode } from './types'

// The layout annotation and its reader live in layout.ts; re-exported for
// phase 1's imports.
export { LAYOUT_ANNOTATION, parseLayout, type Layout, type Point } from './layout'

// The output port of a node that declares none, and the port an edge
// leaves from when it names none (pipeline.DefaultPort).
export const DEFAULT_PORT = 'output'

// The handle id of a node's input. A node has at most one input, and
// edges name no input port; this is the canvas's own name for it.
export const INPUT_PORT = 'input'

export interface Port {
  name: string
  mediaType?: string
}

// StepNodeData is one step card. category is the descriptor's (source,
// transform, sink); "" when there is no descriptor.
export interface StepNodeData {
  id: string
  title: string
  category: string
  rill?: string
  image?: string
  input?: Port
  outputs: Port[]
  // The node names a rill whose descriptor could not be read.
  missingRill: boolean
  // The card's top-left corner.
  position: Point
}

// GraphEdge joins output port `port` of node `from` to the input of node
// `to`. Run mode sets animated and label.
export interface GraphEdge {
  id: string
  from: string
  port: string
  to: string
  animated?: boolean
  label?: string
}

// Card geometry, shared with StepNode so that dagre sizes what is drawn.
export const NODE_WIDTH = 240
export const NODE_BASE_HEIGHT = 64
export const PORT_ROW = 18

// A card grows only for the ports beyond the first on its fuller side:
// one port a side sits at the middle of the card's edge.
export function nodeSize(n: Pick<StepNodeData, 'input' | 'outputs'>): { width: number; height: number } {
  const side = Math.max(n.outputs.length, n.input ? 1 : 0)
  return { width: NODE_WIDTH, height: NODE_BASE_HEIGHT + PORT_ROW * Math.max(0, side - 1) }
}

// The y of the centre of port i of the count ports on one side of a card
// of the given height, from the card's top: the middle of the edge for
// one port, PORT_ROW apart around the middle for more.
export function portY(height: number, i: number, count: number): number {
  return height / 2 + (i - (count - 1) / 2) * PORT_ROW
}

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v)
}

// portOf reads an outputs item; null for one without a name.
function portOf(o: Output): Port | null {
  if (typeof o === 'string') return o ? { name: o } : null
  if (!isObject(o) || typeof o.name !== 'string' || !o.name) return null
  return o.mediaType ? { name: o.name, mediaType: o.mediaType } : { name: o.name }
}

function portsOf(list: Output[] | undefined): Port[] {
  const out: Port[] = []
  for (const o of list ?? []) {
    const p = portOf(o)
    if (p && !out.some((q) => q.name === p.name)) out.push(p)
  }
  return out
}

// imageName is an image reference without its registry and repository
// path: "ghcr.io/acme/load:1.2" is "load:1.2"; a digest is dropped.
export function imageName(image: string): string {
  const noDigest = image.split('@')[0]
  return noDigest.slice(noDigest.lastIndexOf('/') + 1) || image
}

// imageBase is an image reference's last path segment without its tag
// or digest: "ghcr.io/acme/shape:2.0" is "shape"; "image" when nothing is
// left.
export function imageBase(image: string): string {
  const noDigest = image.split('@')[0]
  const last = noDigest.slice(noDigest.lastIndexOf('/') + 1)
  const colon = last.indexOf(':')
  return (colon >= 0 ? last.slice(0, colon) : last) || 'image'
}

// rillName is the name part of a <name>@<version> reference.
function rillName(ref: string): string {
  const at = ref.indexOf('@')
  return at > 0 ? ref.slice(0, at) : ref
}

// outputsOf follows the engine (resolveOutputs): the node's own outputs,
// else the descriptor's, else one DEFAULT_PORT; a port's media type is
// the node's, else that of the descriptor's port of the same name. Where
// the engine would refuse (dynamic outputs the node does not list) no
// port is drawn; nor for a sink that declares none, or a rill whose
// descriptor is missing (its ports are unknown). An image node that
// declares no outputs draws none either: the engine gives it
// DEFAULT_PORT, but a port no edge reads would only clutter its card, and
// the edges add the ports they name (DEFAULT_PORT among them).
function outputsOf(n: PipelineSpecNode, d: Descriptor | undefined, missing: boolean): Port[] {
  const own = portsOf(n.outputs)
  if (own.length > 0) {
    const fromDesc = portsOf(d?.outputs)
    return own.map((p) => {
      const media = p.mediaType || fromDesc.find((q) => q.name === p.name)?.mediaType
      return media ? { name: p.name, mediaType: media } : { name: p.name }
    })
  }
  if (missing) return []
  if (d) {
    if (d.dynamicOutputs) return []
    const declared = portsOf(d.outputs)
    if (declared.length > 0) return declared
    if (d.category === 'sink') return []
  }
  if (!n.rill) return []
  return [{ name: DEFAULT_PORT }]
}

// inputOf follows the engine: a source has no input; another rill has
// one; a node without a descriptor has one when it declares it or is
// parallel (and, below, when an edge targets it).
function inputOf(n: PipelineSpecNode, d: Descriptor | undefined): Port | undefined {
  const media = n.input?.mediaType || d?.input?.mediaType
  const port = (): Port => (media ? { name: INPUT_PORT, mediaType: media } : { name: INPUT_PORT })
  if (d) return d.category === 'source' ? undefined : port()
  return n.input || n.parallel ? port() : undefined
}

// buildGraph turns a pipeline spec into step cards and edges.
// descriptors is keyed by a node's rill reference; a reference with no
// descriptor (undefined, or no key) marks its node missingRill. layout
// gives stored positions; nodes without one are placed by dagre, left to
// right, clear of the stored ones.
export function buildGraph(
  spec: PipelineSpec,
  descriptors: Record<string, Descriptor | undefined>,
  layout?: Layout,
): { nodes: StepNodeData[]; edges: GraphEdge[] } {
  const nodes: StepNodeData[] = []
  const index = new Map<string, StepNodeData>()
  for (const n of spec.nodes ?? []) {
    if (!n.id || index.has(n.id)) continue
    const d = n.rill ? descriptors[n.rill] : undefined
    const missing = !!n.rill && !d
    const data: StepNodeData = {
      id: n.id,
      title: d?.title || (n.rill ? rillName(n.rill) : n.image ? imageName(n.image) : n.id),
      category: d?.category ?? '',
      input: inputOf(n, d),
      outputs: outputsOf(n, d, missing),
      missingRill: missing,
      position: { x: 0, y: 0 },
    }
    if (n.rill) data.rill = n.rill
    if (n.image) data.image = n.image
    nodes.push(data)
    index.set(n.id, data)
  }

  const edges: GraphEdge[] = []
  const seen = new Map<string, number>()
  for (const e of spec.edges ?? []) {
    const from = index.get(e.from)
    const to = index.get(e.to)
    if (!from || !to) continue
    const port = e.port || DEFAULT_PORT
    if (!from.outputs.some((p) => p.name === port)) from.outputs.push({ name: port })
    if (!to.input) to.input = { name: INPUT_PORT }
    const base = `${e.from}.${port}->${e.to}`
    const count = (seen.get(base) ?? 0) + 1
    seen.set(base, count)
    edges.push({ id: count === 1 ? base : `${base}#${count}`, from: e.from, port, to: e.to })
  }

  place(nodes, edges, layout)
  return { nodes, edges }
}

interface Rect {
  x: number
  y: number
  width: number
  height: number
}

function overlaps(a: Rect, b: Rect, gap: number): boolean {
  return a.x < b.x + b.width + gap && b.x < a.x + a.width + gap && a.y < b.y + b.height + gap && b.y < a.y + a.height + gap
}

// place sets each node's position: the stored one, else dagre's, moved
// down past any card it would cover.
function place(nodes: StepNodeData[], edges: GraphEdge[], layout: Layout | undefined) {
  const unplaced = nodes.filter((n) => !layout?.[n.id])
  const placed: Rect[] = []
  for (const n of nodes) {
    const p = layout?.[n.id]
    if (p) {
      n.position = { x: p.x, y: p.y }
      placed.push({ ...n.position, ...nodeSize(n) })
    }
  }
  if (unplaced.length === 0) return

  const at = dagrePositions(
    nodes.map((n) => ({ id: n.id, ...nodeSize(n) })),
    edges,
  )

  for (const n of unplaced) {
    const r: Rect = { ...at.get(n.id)!, ...nodeSize(n) }
    for (let hit = placed.find((q) => overlaps(r, q, NODE_SEP / 2)); hit; hit = placed.find((q) => overlaps(r, q, NODE_SEP / 2))) {
      r.y = hit.y + hit.height + NODE_SEP
    }
    n.position = { x: r.x, y: r.y }
    placed.push(r)
  }
}

// --- environment graph ---

export interface EnvNodeData extends Record<string, unknown> {
  node: GraphNode
}

export interface PipelineBoxData extends Record<string, unknown> {
  pipeline: string
  // How many nodes it has.
  nodes: number
}

// EnvFlowNode is a node of the environment graph as React Flow takes it:
// a pipeline box (type "pipeline"), a pipeline's node inside its box
// (type "envNode", position relative to the box) or a queue ("queue").
export type EnvFlowNode =
  | { id: string; type: 'pipeline'; position: Point; width: number; height: number; data: PipelineBoxData; parentId?: undefined }
  | { id: string; type: 'envNode'; position: Point; width: number; height: number; data: EnvNodeData; parentId: string }
  | { id: string; type: 'queue'; position: Point; width: number; height: number; data: EnvNodeData; parentId?: undefined }

export interface EnvFlowEdge {
  id: string
  source: string
  target: string
}

export const ENV_NODE_WIDTH = 168
export const ENV_NODE_HEIGHT = 44
const BOX_PAD = 16
const BOX_HEADER = 28

export function pipelineBoxId(pipeline: string): string {
  return `pipeline/${pipeline}`
}

// buildEnvGraph lays out an environment's graph: each pipeline's nodes
// left to right inside a box, and the boxes and queues left to right
// around them, a queue before the pipeline it feeds.
export function buildEnvGraph(env: GraphEnv): { nodes: EnvFlowNode[]; edges: EnvFlowEdge[] } {
  const byPipeline = new Map<string, GraphNode[]>()
  const queues: GraphNode[] = []
  for (const n of env.nodes) {
    if (n.kind === 'queue') queues.push(n)
    else (byPipeline.get(n.pipeline) ?? byPipeline.set(n.pipeline, []).get(n.pipeline)!).push(n)
  }
  const pipelineOf = new Map(env.nodes.filter((n) => n.kind !== 'queue').map((n) => [n.id, n.pipeline]))

  // Inside each box.
  const inner = new Map<string, { positions: Map<string, Point>; width: number; height: number }>()
  for (const [pipeline, members] of byPipeline) {
    const g = new Graph()
    g.setGraph({ rankdir: 'LR', ranksep: 48, nodesep: 20 })
    g.setDefaultEdgeLabel(() => ({}))
    for (const n of members) g.setNode(n.id, { width: ENV_NODE_WIDTH, height: ENV_NODE_HEIGHT })
    for (const e of env.edges) if (pipelineOf.get(e.from) === pipeline && pipelineOf.get(e.to) === pipeline) g.setEdge(e.from, e.to)
    dagreLayout(g)
    const positions = new Map<string, Point>()
    let width = 0
    let height = 0
    for (const n of members) {
      const c = g.node(n.id) as { x: number; y: number }
      const p = { x: BOX_PAD + c.x - ENV_NODE_WIDTH / 2, y: BOX_HEADER + c.y - ENV_NODE_HEIGHT / 2 }
      positions.set(n.id, p)
      width = Math.max(width, p.x + ENV_NODE_WIDTH + BOX_PAD)
      height = Math.max(height, p.y + ENV_NODE_HEIGHT + BOX_PAD)
    }
    inner.set(pipeline, { positions, width, height })
  }

  // The boxes and queues.
  const outer = new Graph()
  outer.setGraph({ rankdir: 'LR', ranksep: 64, nodesep: 32 })
  outer.setDefaultEdgeLabel(() => ({}))
  for (const [pipeline, box] of inner) outer.setNode(pipelineBoxId(pipeline), { width: box.width, height: box.height })
  for (const q of queues) outer.setNode(q.id, { width: ENV_NODE_WIDTH, height: ENV_NODE_HEIGHT })
  for (const e of env.edges) {
    const from = pipelineOf.has(e.from) ? pipelineBoxId(pipelineOf.get(e.from)!) : e.from
    const to = pipelineOf.has(e.to) ? pipelineBoxId(pipelineOf.get(e.to)!) : e.to
    if (from !== to && outer.hasNode(from) && outer.hasNode(to)) outer.setEdge(from, to)
  }
  dagreLayout(outer)
  const topLeft = (id: string, w: number, h: number): Point => {
    const c = outer.node(id) as { x: number; y: number }
    return { x: c.x - w / 2, y: c.y - h / 2 }
  }

  const nodes: EnvFlowNode[] = []
  for (const [pipeline, box] of inner) {
    const id = pipelineBoxId(pipeline)
    const members = byPipeline.get(pipeline)!
    nodes.push({ id, type: 'pipeline', position: topLeft(id, box.width, box.height), width: box.width, height: box.height, data: { pipeline, nodes: members.length } })
    for (const n of members) {
      nodes.push({ id: n.id, type: 'envNode', parentId: id, position: box.positions.get(n.id)!, width: ENV_NODE_WIDTH, height: ENV_NODE_HEIGHT, data: { node: n } })
    }
  }
  for (const q of queues) {
    nodes.push({ id: q.id, type: 'queue', position: topLeft(q.id, ENV_NODE_WIDTH, ENV_NODE_HEIGHT), width: ENV_NODE_WIDTH, height: ENV_NODE_HEIGHT, data: { node: q } })
  }
  const ids = new Set(env.nodes.map((n) => n.id))
  const edges = env.edges.filter((e) => ids.has(e.from) && ids.has(e.to)).map((e) => ({ id: `${e.from}->${e.to}`, source: e.from, target: e.to }))
  return { nodes, edges }
}
