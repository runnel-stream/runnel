// A run's trace as rows for the Timeline: the run, its node attempts and
// their sessions, from the run's spans where it has them and from its
// record where it has not yet (a live run, or spans not yet written).
import { isFinal, phaseOf } from './phase'
import { nodeStatus } from './runGraph'
import type { RunRecord, Span } from './types'

export interface TraceRow {
  key: string
  kind: 'run' | 'attempt' | 'session' | 'more'
  depth: 0 | 1 | 2
  // The run's name; "node", "node · slot 2", "node · attempt 3" as
  // applies; "session"; "12 more sessions".
  label: string
  // For the bar's colour: the span's (failed when its status is error,
  // succeeded when ok; when unset, an attempt's node's or run's and a
  // session's attempt's, see attemptPhase) or the record's.
  phase: string
  // Milliseconds; end undefined while running.
  start?: number
  end?: number
  errorType?: string
  // Absent for a row drawn from the record.
  span?: Span
  // Kind more: how many rows it stands for.
  hidden?: number
}

// The sessions an attempt shows before a "more" row, unless expanded.
export const sessionsShown = 5
// The attempts a node shows before a "more" row (failed ones always
// show), unless its node key ("node:<id>") is expanded.
export const attemptsShown = 20
// The spans with no node listed under the run before a "more" row,
// unless "loose" is expanded.
export const looseShown = 5

// ms is a time as milliseconds since the epoch; undefined when it is
// empty or not a time.
export const ms = (t: string | undefined) => {
  const n = t ? Date.parse(t) : NaN
  return Number.isNaN(n) ? undefined : n
}

const num = (v: unknown, or: number) => (typeof v === 'number' && Number.isFinite(v) ? v : or)

// attemptKey is the key of a node attempt's row, the same whether it is
// drawn from the record or from its span.
export function attemptKey(node: string, slot: number, attempt: number): string {
  return `attempt:${node}:${slot}:${attempt}`
}

function attemptLabel(node: string, slot: number, attempt: number): string {
  return node + (slot >= 0 ? ` · slot ${slot}` : '') + (attempt > 1 ? ` · attempt ${attempt}` : '')
}

// spanPhase is a span's phase for its bar: failed when its status is
// error, succeeded when ok, and ended (a neutral tone) when unset.
function spanPhase(s: Span): string {
  return s.status.code === 'error' ? 'failed' : s.status.code === 'ok' ? 'succeeded' : 'ended'
}

// endedWith is the phase of a node whose span ended with no status when
// the run ended in phase: succeeded with a succeeded run, else cancelled
// (stopped with the run; a failed run's other nodes did not fail
// themselves); undefined while the run has not ended.
function endedWith(runPhase: string): string | undefined {
  const p = phaseOf(runPhase)
  if (p === 'succeeded') return 'succeeded'
  if (p === 'failed' || p === 'cancelled' || p === 'cascaded') return 'cancelled'
  return undefined
}

// attemptPhase is the phase of a node attempt span's bar. The engine sets
// only error, leaving every other span unset: an unset attempt that is its
// node's (and slot's) latest takes its node's phase from the record, or
// the run's (endedWith) where the record still has it pending or running
// but the span and the run have ended, or has no such node; an unset
// attempt a later one replaced is neutral (ended).
function attemptPhase(s: Span, latest: boolean, record: RunRecord): string {
  if (s.status.code !== 'unset') return spanPhase(s)
  if (!latest) return 'ended'
  const node = record.nodes?.find((n) => n.id === nodeOf(s))
  const p = phaseOf(node?.phase)
  if (node && p !== 'pending' && p !== 'running' && p !== 'backoff' && p !== 'unknown') return p
  const ended = isFinal(record.phase) && ms(s.end) !== undefined ? endedWith(record.phase) : undefined
  return ended ?? (node && p !== 'unknown' ? p : 'ended')
}

// sessionPhase is a session span's phase: unset takes its attempt's when
// that succeeded or was cancelled, else is neutral (ended).
function sessionPhase(s: Span, attempt: string): string {
  if (s.status.code !== 'unset') return spanPhase(s)
  const p = phaseOf(attempt)
  return p === 'succeeded' || p === 'cancelled' ? p : 'ended'
}

function errorType(s: Span): string | undefined {
  const t = s.attrs?.['error.type']
  return t === undefined || t === null || t === '' ? undefined : String(t)
}

function fromSpan(s: Span, key: string, kind: TraceRow['kind'], depth: TraceRow['depth'], label: string): TraceRow {
  return { key, kind, depth, label, phase: spanPhase(s), start: ms(s.start), end: ms(s.end), errorType: errorType(s), span: s }
}

const byStart = (a: { start?: number }, b: { start?: number }) => (a.start ?? Infinity) - (b.start ?? Infinity)

// nodeOf is a span's node attribute, or undefined when it has none.
function nodeOf(s: Span): string | undefined {
  const raw = s.attrs?.node
  return raw === undefined || raw === null || raw === '' ? undefined : String(raw)
}

// spanAttempt is the node, slot and attempt a span's attributes name.
function spanAttempt(s: Span, node: string): { node: string; slot: number; attempt: number; key: string } {
  const slot = num(s.attrs?.slot, -1)
  const attempt = num(s.attrs?.attempt, 0)
  return { node, slot, attempt, key: attemptKey(node, slot, attempt) }
}

// traceRows lays out a run's trace: the run row first (its run span, else
// its record; its colour the record's phase unless the span failed), then
// its attempts by start (one per node attempt span and key, and one from
// the record for each started node whose current attempt has no span),
// each followed by its sessions by start (the first 5 and a "more" row,
// unless its key is in expanded). A session whose attempt span is not
// here goes under the row of the attempt its attributes name (node, slot,
// attempt): the span's, else the record's, else one drawn from its
// sessions, all under the same key, so the row stays when the span comes.
// A node with more than 20 attempts shows the first 20, every failed one
// and a "more" row, unless "node:<id>" is in expanded. A span with no node
// is listed under the run, among the attempts: the first 5 and a "more"
// row, unless "loose" is in expanded.
export function traceRows(record: RunRecord, spans: Span[], expanded: ReadonlySet<string>): TraceRow[] {
  // One span per span id.
  const ids = new Set<string>()
  spans = spans.filter((s) => !ids.has(s.spanId) && !!ids.add(s.spanId))

  const runSpan = spans.find((s) => s.name === 'run')
  const run: TraceRow = runSpan
    ? { ...fromSpan(runSpan, 'run', 'run', 0, record.name), phase: runSpan.status.code === 'error' ? 'failed' : record.phase }
    : { key: 'run', kind: 'run', depth: 0, label: record.name, phase: record.phase, start: ms(record.startedAt), end: ms(record.endedAt) }

  // Attempts from their spans, the first per key; parent maps each attempt
  // span id (a duplicate's too) to the key of its row, for sessions.
  interface Item {
    row: TraceRow
    node?: string // absent for a span with no node
  }
  const attempts: Item[] = []
  const parent = new Map<string, string>()
  const byKey = new Set<string>()
  const slotted = new Set<string>() // nodes with a row of a slot (parallel)
  const loose: Item[] = []
  // The latest attempt of each node and slot, in the spans and the record.
  const latest = new Map<string, number>()
  const bump = (k: string, n: number) => latest.set(k, Math.max(latest.get(k) ?? 0, n))
  for (const n of record.nodes ?? []) if (ms(n.startedAt) !== undefined) bump(`${n.id}:-1`, n.attempt || 1)
  for (const s of spans) {
    const node = s.name === 'node attempt' ? nodeOf(s) : undefined
    if (node === undefined) continue
    const a = spanAttempt(s, node)
    bump(`${node}:${a.slot}`, a.attempt)
  }
  for (const s of spans) {
    if (s.name !== 'node attempt') continue
    const node = nodeOf(s)
    if (node === undefined) {
      loose.push({ row: fromSpan(s, `span:${s.spanId}`, 'attempt', 1, s.name) })
      continue
    }
    const a = spanAttempt(s, node)
    parent.set(s.spanId, a.key)
    if (byKey.has(a.key)) continue
    byKey.add(a.key)
    const row = fromSpan(s, a.key, 'attempt', 1, attemptLabel(node, a.slot, a.attempt))
    row.phase = attemptPhase(s, a.attempt >= (latest.get(`${node}:${a.slot}`) ?? 0), record)
    attempts.push({ row, node })
    if (a.slot >= 0) slotted.add(node)
  }

  // Sessions (and any other span) under the key of their attempt: their
  // parent's, else the one their attributes name. A span with no node
  // goes under the run.
  const children = new Map<string, Span[]>()
  const named = new Map<string, { node: string; slot: number; attempt: number }>()
  for (const s of spans) {
    if (s.name === 'node attempt' || s.name === 'run') continue
    let k = s.parentSpanId === undefined ? undefined : parent.get(s.parentSpanId)
    if (k === undefined) {
      const node = nodeOf(s)
      if (node === undefined) {
        loose.push({ row: fromSpan(s, `span:${s.spanId}`, 'session', 1, s.name) })
        continue
      }
      const a = spanAttempt(s, node)
      k = a.key
      if (!byKey.has(k)) {
        named.set(k, a)
        if (a.slot >= 0) slotted.add(node)
      }
    }
    const list = children.get(k) ?? []
    list.push(s)
    children.set(k, list)
  }

  // Each started node's current attempt, from the record, when no span
  // stands for it. A parallel node's slots have a span each, written as
  // each ends: its record row stays while the node runs, and goes once it
  // has ended and a slot's row is here.
  const status = nodeStatus(record)
  for (const n of record.nodes ?? []) {
    const start = ms(n.startedAt)
    if (start === undefined) continue
    const attempt = n.attempt || 1
    const key = attemptKey(n.id, -1, attempt)
    if (byKey.has(key)) continue
    if (slotted.has(n.id) && ms(n.endedAt) !== undefined) continue
    byKey.add(key)
    attempts.push({
      row: { key, kind: 'attempt', depth: 1, label: attemptLabel(n.id, -1, attempt), phase: status[n.id]?.phase ?? n.phase, start, end: ms(n.endedAt) },
      node: n.id,
    })
  }

  // An attempt with neither span nor record row, drawn from its sessions:
  // failed if one failed, else neutral; from the first start to the last
  // end, open while a session is.
  for (const [key, a] of named) {
    if (byKey.has(key)) continue
    const kids = children.get(key)!
    const starts = kids.map((s) => ms(s.start)).filter((v) => v !== undefined)
    const ends = kids.map((s) => ms(s.end))
    const open = ends.some((v) => v === undefined)
    attempts.push({
      row: {
        key,
        kind: 'attempt',
        depth: 1,
        label: attemptLabel(a.node, a.slot, a.attempt),
        phase: kids.some((s) => s.status.code === 'error') ? 'failed' : 'unknown',
        start: starts.length ? Math.min(...starts) : undefined,
        end: open ? undefined : Math.max(...(ends as number[])),
      },
      node: a.node,
    })
  }

  // A node with many attempts: the first by start, and every failed one.
  const perNode = new Map<string, Item[]>()
  for (const a of attempts) {
    const list = perNode.get(a.node!) ?? []
    list.push(a)
    perNode.set(a.node!, list)
  }
  const hidden = new Set<Item>()
  const moreAfter = new Map<Item, TraceRow>()
  for (const [node, list] of perNode) {
    if (list.length <= attemptsShown || expanded.has(`node:${node}`)) continue
    const sorted = [...list].sort((a, b) => byStart(a.row, b.row))
    sorted.forEach((a, i) => {
      if (i >= attemptsShown && phaseOf(a.row.phase) !== 'failed') hidden.add(a)
    })
    const n = sorted.filter((a) => hidden.has(a)).length
    const last = sorted.filter((a) => !hidden.has(a)).at(-1)!
    moreAfter.set(last, { key: `more:node:${node}`, kind: 'more', depth: 1, label: `${n} more ${n === 1 ? 'attempt' : 'attempts'}`, phase: 'unknown', hidden: n })
  }

  // Spans with no node: the first 5 by start, unless expanded.
  if (loose.length > looseShown && !expanded.has('loose')) {
    loose.sort((a, b) => byStart(a.row, b.row))
    const n = loose.length - looseShown
    for (const item of loose.slice(looseShown)) hidden.add(item)
    moreAfter.set(loose[looseShown - 1], { key: 'more:loose', kind: 'more', depth: 1, label: `${n} more ${n === 1 ? 'span' : 'spans'}`, phase: 'unknown', hidden: n })
  }

  const level1 = [...attempts, ...loose].filter((a) => !hidden.has(a))
  level1.sort((a, b) => byStart(a.row, b.row))

  const out: TraceRow[] = [run]
  for (const item of level1) {
    const { row } = item
    out.push(row)
    if (item.node !== undefined) {
      const kids = (children.get(row.key) ?? [])
        .map((s) => ({ ...fromSpan(s, `session:${s.spanId}`, 'session', 2, s.name), phase: sessionPhase(s, row.phase) }))
        .sort(byStart)
      const all = expanded.has(row.key) || kids.length <= sessionsShown
      out.push(...(all ? kids : kids.slice(0, sessionsShown)))
      if (!all) {
        const n = kids.length - sessionsShown
        out.push({ key: `more:${row.key}`, kind: 'more', depth: 2, label: `${n} more ${n === 1 ? 'session' : 'sessions'}`, phase: row.phase, hidden: n })
      }
    }
    const more = moreAfter.get(item)
    if (more) out.push(more)
  }
  return out
}
