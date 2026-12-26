// Run and node phases, compared case-insensitively: history rows say
// "running", Kubernetes objects "Running". Node phases are those of
// v1alpha1.NodePhase (Pending, Running, Backoff, Succeeded, Failed;
// history.nodePhase lowercases them); backoff is a node waiting to try
// again after a failure, live like running. cascaded is the console's own.

export type Phase = 'pending' | 'running' | 'backoff' | 'succeeded' | 'failed' | 'cancelled' | 'cascaded' | 'unknown'

const known: ReadonlySet<string> = new Set(['pending', 'running', 'backoff', 'succeeded', 'failed', 'cancelled', 'cascaded'])
const final: ReadonlySet<Phase> = new Set(['succeeded', 'failed', 'cancelled', 'cascaded'])

// phaseOf is s as a Phase; "unknown" for an empty or unrecognised phase.
export function phaseOf(s: string | null | undefined): Phase {
  const p = (s ?? '').trim().toLowerCase()
  return known.has(p) ? (p as Phase) : 'unknown'
}

// phaseLabel is a phase as shown: "Running", "Backing off"; "Unknown"
// for one not recognised.
export function phaseLabel(s: string | null | undefined): string {
  const p = phaseOf(s)
  return p === 'backoff' ? 'Backing off' : p[0].toUpperCase() + p.slice(1)
}

// isActive reports whether a node in phase is at work or about to be
// again: running or backing off.
export function isActive(phase: string | null | undefined): boolean {
  const p = phaseOf(phase)
  return p === 'running' || p === 'backoff'
}

// isFinal reports whether a run in phase has ended.
export function isFinal(phase: string): boolean {
  return final.has(phaseOf(phase))
}

// isLive reports whether a run in phase has not ended: pending, running,
// or no phase yet (a Run just made).
export function isLive(phase: string): boolean {
  return !isFinal(phase)
}

// The fill of a phase's status bar or stripe (run header, timeline), in
// the palette of PhaseBadge; cascaded is fainter than cancelled.
const fills: Record<Phase, string> = {
  running: 'bg-sky-500',
  backoff: 'bg-sky-500/50',
  pending: 'bg-amber-500',
  succeeded: 'bg-emerald-500',
  failed: 'bg-red-500',
  cancelled: 'bg-muted-foreground/60',
  cascaded: 'bg-muted-foreground/30',
  unknown: 'bg-muted-foreground/60',
}

// phaseFill is the background class of a phase's bar.
export function phaseFill(phase: string | null | undefined): string {
  return fills[phaseOf(phase)]
}
