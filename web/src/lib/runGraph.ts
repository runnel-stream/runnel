// Run mode's view of the graph: what a run record says of each node,
// as the status its step card shows, and the edges decorated with what
// flows along them.
import type { StepStatus } from '../components/canvas/StepNode'
import { formatBytes, formatRate } from './format'
import type { GraphEdge } from './graph'
import { isActive, isFinal, phaseOf } from './phase'
import type { NodeRecord, RunRecord } from './types'
import type { Flow } from './useFlow'

// cascadedNodes is the set of failed nodes of a run that failed because
// of another, by the engine's rule (nodeClasses in
// internal/history/build.go): with the resolved topology, a failed node
// with a failed node upstream of it along its inputs; without it, every
// failed node but the run's failed node (record.failedNode, else the
// first by failure time). The run's failed node is never one.
function cascadedNodes(record: RunRecord): Set<string> {
  const nodes = record.nodes ?? []
  const failed = new Set(nodes.filter((n) => phaseOf(n.phase) === 'failed').map((n) => n.id))
  const out = new Set<string>()
  if (failed.size === 0) return out
  const resolved = record.resolved ?? []
  const topology = resolved.length > 0
  if (topology) {
    const upstream = new Map<string, string>()
    for (const r of resolved) if (r.input?.node) upstream.set(r.id, r.input.node)
    for (const id of failed) {
      const seen = new Set([id])
      for (let up = upstream.get(id); up !== undefined && !seen.has(up); up = upstream.get(up)) {
        seen.add(up)
        if (failed.has(up)) {
          out.add(id)
          break
        }
      }
    }
  }
  let root = record.failedNode && failed.has(record.failedNode) ? record.failedNode : ''
  if (!root) {
    let rootAt = 0
    for (const n of nodes) {
      if (!failed.has(n.id) || out.has(n.id)) continue
      const t = Date.parse(n.lastFailure?.time ?? '')
      const at = Number.isNaN(t) ? 0 : t
      if (!root || (at > 0 && (rootAt === 0 || at < rootAt))) [root, rootAt] = [n.id, at]
    }
  }
  if (!topology) for (const id of failed) if (id !== root) out.add(id)
  out.delete(root)
  return out
}

// nodeStatus is the status of every node of a run: the nodes of its
// recorded spec and any other node its record lists. A node the record
// does not list yet is pending. Two phases are the console's own:
//   - cascaded: a failed node that failed because of another
//     (cascadedNodes, the engine's rule), and a node a failed run ended
//     before starting;
//   - cancelled: a node a cancelled run ended before starting, and a
//     node still running, backing off or in no known phase when the run
//     ended, whatever its end. The operator writes only the run's own
//     fields when a run ends and deletes its pods, so such a node's
//     phase would stay Running for good.
// A parallel node's slots are its replicas of its spec's maxReplicas.
// The message is its last failure's, else, for the node the run failed
// at, the run's; a cascaded node keeps it (the node panel shows it).
export function nodeStatus(record: RunRecord): Record<string, StepStatus> {
  const spec = record.pipelineSpec
  const byId = new Map<string, NodeRecord>((record.nodes ?? []).map((n) => [n.id, n]))
  const ids = [...new Set([...(spec?.nodes ?? []).map((n) => n.id), ...byId.keys()])]
  const cascaded = cascadedNodes(record)

  const runPhase = phaseOf(record.phase)
  const ended = isFinal(record.phase)
  const out: Record<string, StepStatus> = {}
  for (const id of ids) {
    const n = byId.get(id)
    let phase = n?.phase || 'pending'
    const own = phaseOf(phase)
    if (own === 'failed' && cascaded.has(id)) phase = 'cascaded'
    else if (own === 'pending' && ended && runPhase === 'failed') phase = 'cascaded'
    else if (own === 'pending' && ended && runPhase === 'cancelled') phase = 'cancelled'
    else if ((own === 'running' || own === 'backoff' || own === 'unknown') && ended) phase = 'cancelled'

    const s: StepStatus = { phase, attempt: n?.attempt ?? 0, restarts: n?.restarts ?? 0 }
    const parallel = spec?.nodes.find((x) => x.id === id)?.parallel
    if (parallel && n?.replicas !== undefined) s.slots = { ready: n.replicas, total: parallel.maxReplicas }
    const message = n?.lastFailure?.message || n?.lastFailure?.reason || (record.failedNode === id ? record.message : undefined)
    if (message) s.message = message
    out[id] = s
  }
  return out
}

// runEdges sets on each edge whether it is animated and its label. Without
// flow: animated while its source node is running or backing off, labelled
// with the bytes the record has of its source port. With flow: animated
// while its source port moves, labelled with the flow's bytes and, while
// it moves, its rate.
export function runEdges(edges: GraphEdge[], record: RunRecord, status: Record<string, StepStatus>, flow?: Pick<Flow, 'port'>): GraphEdge[] {
  return edges.map((e) => {
    if (flow) {
      const p = flow.port(e.from, e.port)
      let label = p.bytes !== undefined ? formatBytes(p.bytes) : undefined
      if (label && p.moving && p.rate !== undefined && p.rate > 0) label += ' · ' + formatRate(p.rate)
      return { ...e, animated: p.moving, label }
    }
    const port = record.nodes?.find((n) => n.id === e.from)?.ports?.find((p) => p.name === e.port)
    return {
      ...e,
      animated: isActive(status[e.from]?.phase),
      label: port ? formatBytes(port.bytes) : undefined,
    }
  })
}
