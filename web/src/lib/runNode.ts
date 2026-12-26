// What a run record says of one of its nodes, for the node panel's tabs:
// its record, resolved entry and spec, its output ports, its slots, and
// whether its pod can be read.
import { isLive, phaseOf } from './phase'
import type { NodeRecord, PipelineSpecNode, ResolvedNode, RunDetail } from './types'

export interface RunNode {
  id: string
  // The node's record; none before the run reached it.
  record?: NodeRecord
  resolved?: ResolvedNode
  spec?: PipelineSpecNode
}

export function runNode(run: RunDetail, id: string): RunNode {
  return {
    id,
    record: run.nodes?.find((n) => n.id === id),
    resolved: run.resolved?.find((n) => n.id === id),
    spec: run.pipelineSpec?.nodes.find((n) => n.id === id),
  }
}

// nodePorts are the node's output port names: as resolved, else as its
// spec writes them, else as its record lists them.
export function nodePorts(n: RunNode): string[] {
  if (n.resolved?.outputs?.length) return n.resolved.outputs.map((o) => o.name)
  if (n.spec?.outputs?.length) return n.spec.outputs.map((o) => (typeof o === 'string' ? o : o.name))
  return (n.record?.ports ?? []).map((p) => p.name)
}

// nodeSlots is how many slots (replicas, "0", "1", …) a parallel node
// has; 0 for a node that is not parallel.
export function nodeSlots(n: RunNode): number {
  return n.resolved?.parallel?.maxReplicas ?? n.spec?.parallel?.maxReplicas ?? 0
}

// newestAttempt is the node's newest attempt (1-based); 0 when the record
// does not tell (not started, or a parallel node, whose attempts are per
// slot).
export function newestAttempt(n: RunNode): number {
  return Math.max(0, n.record?.attempt ?? 0)
}

// podLive reports whether the node's pod may be read: the run's Run
// exists and has not ended, and the node is running.
export function podLive(run: RunDetail, n: RunNode): boolean {
  return run.live && isLive(run.phase) && phaseOf(n.record?.phase) === 'running'
}

// nodeVersion is what the node panel's header names the node's version
// by, from its resolved entry: a rill's name and version ("mock 0.1.0"),
// else the image's tag, else the first 12 hex digits of its digest; title
// is the pinned image. Undefined without a resolved entry or anything to
// name.
export function nodeVersion(n: RunNode): { text: string; title: string } | undefined {
  const r = n.resolved
  if (!r) return undefined
  const title = r.image
  if (r.rill) {
    const at = r.rill.lastIndexOf('@')
    return { text: at > 0 ? `${r.rill.slice(0, at)} ${r.rill.slice(at + 1)}` : r.rill, title }
  }
  const at = r.image.indexOf('@')
  const name = at >= 0 ? r.image.slice(0, at) : r.image
  const digest = at >= 0 ? r.image.slice(at + 1) : ''
  // A tag follows the last colon after the last slash (a colon before it
  // is a registry's port).
  const colon = name.lastIndexOf(':')
  if (colon > name.lastIndexOf('/')) return { text: name.slice(colon + 1), title }
  const hex = digest.slice(digest.indexOf(':') + 1).match(/^[0-9a-f]+/)?.[0]
  return hex ? { text: hex.slice(0, 12), title } : undefined
}
