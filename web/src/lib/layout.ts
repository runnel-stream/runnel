// Node positions of the canvas: the Pipeline annotation that keeps them,
// and dagre, which places nodes that have none. The engine ignores the
// annotation; the console API checks it (internal/console/api/bundle.go
// checkLayout): a JSON object {"<nodeId>": {"x": n, "y": n}}, each
// position exactly those two finite numbers, at most 64 KiB, "{}" meaning
// "remove the stored layout".
import { Graph, layout as dagreLayout } from '@dagrejs/dagre'
import type { PipelineObject } from './types'

// The Pipeline annotation that keeps the canvas's node positions
// (names.AnnotationLayout).
export const LAYOUT_KEY = 'runnel.stream/layout'

// The phase 1 name of LAYOUT_KEY.
export const LAYOUT_ANNOTATION = LAYOUT_KEY

// The most bytes (UTF-8) the annotation's value may have
// (names.MaxLayoutBytes).
export const MAX_LAYOUT_BYTES = 65536

// The annotation value that makes the console API drop a stored layout. A
// bundle write without the annotation keeps the stored one, so a save that
// means to remove it sends this.
export const LAYOUT_REMOVE = '{}'

export interface Point {
  x: number
  y: number
}

export type Layout = Record<string, Point>

// parseLayout reads the layout annotation. An absent annotation, one that
// is not JSON or not an object gives undefined; entries that are not
// {x, y} with finite numbers are skipped.
export function parseLayout(annotations: Record<string, string> | undefined): Layout | undefined {
  const raw = annotations?.[LAYOUT_KEY]
  if (typeof raw !== 'string') return undefined
  let v: unknown
  try {
    v = JSON.parse(raw)
  } catch {
    return undefined
  }
  if (!isObject(v)) return undefined
  const out: Layout = {}
  for (const [id, p] of Object.entries(v)) {
    if (isObject(p) && isFiniteNumber(p.x) && isFiniteNumber(p.y)) out[id] = { x: p.x, y: p.y }
  }
  return out
}

// readLayout is the document's stored layout; empty when it has none or
// the annotation cannot be read.
export function readLayout(doc: PipelineObject): Layout {
  return parseLayout(doc.metadata.annotations) ?? {}
}

// writeLayout stores l in the document's annotation: positions rounded to
// integers, only for nodes of spec.nodes and in their order. An empty
// result removes the annotation (and annotations, when nothing else is
// left). When the value would exceed MAX_LAYOUT_BYTES, positions are
// dropped from the end of spec.nodes until it fits; those nodes are placed
// by dagre when the document is drawn.
export function writeLayout(doc: PipelineObject, l: Layout): PipelineObject {
  const enc = new TextEncoder()
  const entries: { id: string; p: Point; bytes: number }[] = []
  const seen = new Set<string>()
  for (const n of doc.spec.nodes ?? []) {
    const q = l[n.id]
    if (seen.has(n.id) || !q || !isFiniteNumber(q.x) || !isFiniteNumber(q.y)) continue
    seen.add(n.id)
    // +0 turns a -0 from Math.round into 0.
    const p = { x: Math.round(q.x) + 0, y: Math.round(q.y) + 0 }
    entries.push({ id: n.id, p, bytes: enc.encode(`${JSON.stringify(n.id)}:${JSON.stringify(p)}`).length })
  }
  // "{" + entries joined by "," + "}".
  let total = 2
  let keep = 0
  for (const e of entries) {
    const next = total + e.bytes + (keep > 0 ? 1 : 0)
    if (next > MAX_LAYOUT_BYTES) break
    total = next
    keep++
  }
  const annotations = { ...doc.metadata.annotations }
  if (keep === 0) {
    delete annotations[LAYOUT_KEY]
  } else {
    const out: Layout = {}
    for (const e of entries.slice(0, keep)) out[e.id] = e.p
    annotations[LAYOUT_KEY] = JSON.stringify(out)
  }
  const metadata = { ...doc.metadata, annotations }
  if (Object.keys(annotations).length === 0) delete (metadata as { annotations?: unknown }).annotations
  return { ...doc, metadata }
}

// Dagre spacing of the pipeline canvas.
export const RANK_SEP = 80
export const NODE_SEP = 40

// dagrePositions lays the nodes out left to right along the edges and
// gives each node's top-left corner. Edges naming a node not in nodes are
// skipped.
export function dagrePositions(
  nodes: { id: string; width: number; height: number }[],
  edges: { from: string; to: string }[],
): Map<string, Point> {
  const g = new Graph()
  g.setGraph({ rankdir: 'LR', ranksep: RANK_SEP, nodesep: NODE_SEP })
  g.setDefaultEdgeLabel(() => ({}))
  for (const n of nodes) g.setNode(n.id, { width: n.width, height: n.height })
  for (const e of edges) if (g.hasNode(e.from) && g.hasNode(e.to)) g.setEdge(e.from, e.to)
  dagreLayout(g)
  const out = new Map<string, Point>()
  for (const n of nodes) {
    const c = g.node(n.id) as { x: number; y: number }
    // dagre gives centres.
    out.set(n.id, { x: c.x - n.width / 2, y: c.y - n.height / 2 })
  }
  return out
}

function isObject(v: unknown): v is Record<string, unknown> {
  return typeof v === 'object' && v !== null && !Array.isArray(v)
}

function isFiniteNumber(v: unknown): v is number {
  return typeof v === 'number' && Number.isFinite(v)
}
