// A run's flow in the browser: the rate of each port's bytes and whether
// a node or port moved lately, from successive observations of the
// counters (live events, or the run record read again in fallback).
import type { LiveProgress, NodeRecord, RunRecord } from './types'

// A port moves while it gained within liveWindowMs, or fallbackWindowMs
// when the counters come from the record read again (less often).
export const liveWindowMs = 3000
// The operator writes the record's counters every 5 s and the page reads
// the record every 3 s, so a gain can reach the page up to 8 s after the
// one before it; 2 s more is slack.
export const fallbackWindowMs = 10000

// Samples of a port older than this (by at) than its newest are dropped.
const keepMs = 10_000

// Counters of one observation: per node its input position and each port's bytes.
export type Counters = Record<string, { inputBytes?: number; ports: Record<string, number> }>

interface Sample { at: number; v: number }

interface PortTrack {
  samples: Sample[]
  // lastGain is the seen of the last observation in which the bytes grew.
  lastGain?: number
}

interface InputTrack { v: number; lastGain?: number }

export class FlowTracker {
  // Per node, per port.
  private ports = new Map<string, Map<string, PortTrack>>()
  private inputs = new Map<string, InputTrack>()

  // at: the source's clock (server ms for live, the record's read time in fallback); seen: the browser's clock at receipt.
  observe(c: Counters, at: number, seen: number): void {
    for (const [node, n] of Object.entries(c)) {
      if (typeof n.inputBytes === 'number') {
        const prev = this.inputs.get(node)
        const lastGain = prev && n.inputBytes > prev.v ? seen : prev && n.inputBytes === prev.v ? prev.lastGain : undefined
        this.inputs.set(node, { v: n.inputBytes, lastGain })
      }
      let ports = this.ports.get(node)
      if (!ports) this.ports.set(node, (ports = new Map()))
      for (const [name, v] of Object.entries(n.ports)) {
        const t = ports.get(name)
        if (!t) {
          ports.set(name, { samples: [{ at, v }] })
          continue
        }
        const last = t.samples.at(-1)
        if (last && at < last.at) {
          // A clock gone backwards starts the samples over, as a drop
          // does; this observation records no gain.
          t.samples = [{ at, v }]
          continue
        }
        if (last && v < last.v) {
          // A drop starts the port over: no gain, no negative rate.
          t.samples = [{ at, v }]
          t.lastGain = undefined
          continue
        }
        if (last && v > last.v) t.lastGain = seen
        t.samples.push({ at, v })
        t.samples = t.samples.filter((s) => s.at >= at - keepMs)
      }
    }
  }

  // Bytes per second of a port over the samples whose at is within liveWindowMs of the newest; undefined with fewer than two samples, a non-positive time span, or no gain.
  rate(node: string, port: string): number | undefined {
    const samples = this.ports.get(node)?.get(port)?.samples
    const newest = samples?.at(-1)
    if (!samples || !newest) return undefined
    const recent = samples.filter((s) => newest.at - s.at <= liveWindowMs)
    if (recent.length < 2) return undefined
    const first = recent[0]
    const span = newest.at - first.at
    const gain = newest.v - first.v
    if (span <= 0 || gain <= 0) return undefined
    return (gain * 1000) / span
  }

  portMoving(node: string, port: string, now: number, windowMs: number): boolean {
    return within(this.ports.get(node)?.get(port)?.lastGain, now, windowMs)
  }

  // Any port of the node gained, or its inputBytes grew, within windowMs before now.
  nodeMoving(node: string, now: number, windowMs: number): boolean {
    if (within(this.inputs.get(node)?.lastGain, now, windowMs)) return true
    for (const t of this.ports.get(node)?.values() ?? []) if (within(t.lastGain, now, windowMs)) return true
    return false
  }

  reset(): void {
    this.ports.clear()
    this.inputs.clear()
  }
}

// within reports whether a gain seen at gain is no more than windowMs before now.
function within(gain: number | undefined, now: number, windowMs: number): boolean {
  return gain !== undefined && now - gain <= windowMs
}

// countersOfLive: per node its input position and each port's durable bytes.
export function countersOfLive(p: LiveProgress): Counters {
  const c: Counters = {}
  for (const [id, n] of Object.entries(p.nodes)) {
    const ports: Record<string, number> = {}
    for (const [name, port] of Object.entries(n.ports ?? {})) ports[name] = port.durable
    c[id] = { inputBytes: n.inputBytes, ports }
  }
  return c
}

// countersOfRecord: per node its input position and each port's bytes.
export function countersOfRecord(r: RunRecord): Counters {
  const c: Counters = {}
  for (const n of r.nodes ?? []) {
    const ports: Record<string, number> = {}
    for (const p of n.ports ?? []) ports[p.name] = p.bytes
    c[n.id] = { inputBytes: n.inputBytes, ports }
  }
  return c
}

// The record with the live counters over it: per node inputBytes and lagBytes, per port bytes = released and sealed, batches.committed and batches.running of a parallel node. Nodes and ports the record lacks are not added. The record is not modified; null live returns it as is.
export function withLive<T extends RunRecord>(record: T, live: LiveProgress | null): T {
  if (!live || !record.nodes) return record
  const nodes = record.nodes.map((n): NodeRecord => {
    const l = live.nodes[n.id]
    if (!l) return n
    const out: NodeRecord = { ...n }
    if (l.inputBytes !== undefined) out.inputBytes = l.inputBytes
    if (l.lagBytes !== undefined) out.lagBytes = l.lagBytes
    if (n.ports) {
      out.ports = n.ports.map((p) => {
        const lp = l.ports?.[p.name]
        return lp ? { ...p, bytes: lp.released, sealed: lp.sealed } : p
      })
    }
    if (l.parallel) out.batches = { ...n.batches, committed: l.parallel.committed, running: l.parallel.running }
    return out
  })
  return { ...record, nodes }
}
