import { X } from 'lucide-react'
import { useEffect, useMemo, useState, type ReactNode } from 'react'
import { formatDuration, formatTime } from '../../lib/format'
import { useNow } from '../../lib/now'
import { isLive, phaseFill, phaseLabel, phaseOf } from '../../lib/phase'
import { useSpans } from '../../lib/queries'
import { nodeStatus } from '../../lib/runGraph'
import { ms, traceRows, type TraceRow } from '../../lib/trace'
import type { RunRecord, Span } from '../../lib/types'
import { cn } from '../ui/cn'

interface TimelineProps {
  project: string
  env: string
  // A run's record; live when its Run has not ended (RunDetail.live).
  record: RunRecord & { live?: boolean }
}

// pct is part of whole as a CSS percentage, to two decimals.
function pct(part: number, whole: number): string {
  return `${Number(((part / whole) * 100).toFixed(2))}%`
}

const ticks = [0, 0.25, 0.5, 0.75, 1]
const columns = 'grid-cols-[12rem_1fr_4.5rem]'
const noSpans: Span[] = []
// A run ended this long ago has had its spans written, if it keeps any.
const spansWrittenMs = 30_000

// Timeline draws a run's trace as bars over time on one axis from the
// run's start: the run, each node attempt and its sessions, from the
// run's spans (useSpans) and, where a span is not written yet, from the
// record. A node that never started has a row but no bar. While the run
// is live, a row not ended runs to now and the axis grows with it; a run
// that has ended stops where its record does. A row clicked shows its
// span beside the bars. Span names, attributes and messages are written
// by pipelines: they are shown as text only.
export function Timeline({ project, env, record }: TimelineProps) {
  const live = !!record.live && isLive(record.phase)
  const now = useNow(live).getTime()
  const q = useSpans(project, env, record.uid, { live })
  // A failed read leaves the rows of the record: the trace is an addition.
  const spans = q.data?.spans ?? noSpans
  const [expanded, setExpanded] = useState<ReadonlySet<string>>(() => new Set())
  const [selected, setSelected] = useState<string | null>(null)

  const rows = useMemo(() => {
    const out = traceRows(record, spans, expanded)
    // Nodes with no attempt yet: a row each, with no bar.
    const ran = new Set<string>()
    for (const s of spans) {
      const node = s.attrs?.node
      if (node !== undefined && node !== null && node !== '') ran.add(String(node))
    }
    for (const n of record.nodes ?? []) if (ms(n.startedAt) !== undefined) ran.add(n.id)
    for (const [id, s] of Object.entries(nodeStatus(record))) {
      if (!ran.has(id)) out.push({ key: `waiting:${id}`, kind: 'attempt', depth: 1, label: id, phase: s.phase })
    }
    return out
  }, [record, spans, expanded])

  const current = selected === null ? undefined : rows.find((r) => r.key === selected)
  // A selected row that is gone (its run changed) drops the selection.
  useEffect(() => {
    if (selected !== null && !current) setSelected(null)
  }, [selected, current])

  const started = rows.filter((r) => r.kind !== 'run' && r.start !== undefined)
  if (started.length === 0) {
    // A node past pending with no time: the record does not carry node
    // times (records made before the operator recorded them).
    const ran = record.nodes?.some((n) => phaseOf(n.phase || 'pending') !== 'pending')
    return (
      <p className="flex h-full items-center justify-center p-4 text-xs text-muted-foreground">
        {ran ? 'This run’s record holds no node times.' : 'No node has started yet.'}
      </p>
    )
  }

  const stop = ms(record.endedAt) ?? ms(record.recordedAt) ?? now
  const endOf = (r: TraceRow) => r.end ?? (live ? now : stop)
  const timed = rows.filter((r) => r.start !== undefined)
  const from = Math.min(...timed.map((r) => r.start!))
  const to = Math.max(live ? now : stop, ...timed.map(endOf))
  const span = Math.max(to - from, 1)

  // The run has ended, its spans are read for the last time (or were read
  // well after the end), and it has none: an operator that keeps no spans,
  // or spans dropped. Not said when the last read failed: then it is not
  // known.
  const ended = ms(record.endedAt)
  const noTrace = !live && q.isSuccess && spans.length === 0 && (q.spent || (ended !== undefined && now - ended > spansWrittenMs))

  const open = (r: TraceRow) => {
    if (r.kind === 'more') {
      const attempt = r.key.slice('more:'.length)
      setExpanded((e) => new Set(e).add(attempt))
      return
    }
    setSelected((s) => (s === r.key ? null : r.key))
  }

  return (
    <div className="flex min-h-full text-xs">
      <div className="min-w-0 flex-1 px-3 py-2">
        <div className={cn('grid gap-x-3', columns)}>
          <div />
          <div aria-hidden className="relative h-5 border-b text-[10px] text-muted-foreground">
            {ticks.map((t) => (
              // The first label starts at the axis start and the last ends
              // at its end, so neither overflows; none wraps.
              <span
                key={t}
                data-tick={t}
                className={cn('absolute bottom-1 whitespace-nowrap tabular-nums', t === 0 ? 'left-0' : t === 1 ? 'right-0' : '-translate-x-1/2')}
                style={t === 0 || t === 1 ? undefined : { left: `${t * 100}%` }}
              >
                {formatDuration(from, from + span * t)}
              </span>
            ))}
          </div>
          <div />
        </div>
        {rows.map((r) => {
          const has = r.start !== undefined
          const end = has ? endOf(r) : undefined
          const length = has ? formatDuration(r.start!, end!) : r.kind === 'more' ? '' : '—'
          const failed = phaseOf(r.phase) === 'failed'
          return (
            <button
              key={r.key}
              type="button"
              data-row={r.key}
              aria-pressed={r.kind === 'more' ? undefined : selected === r.key}
              aria-label={r.kind === 'more' ? r.label : [r.label, phaseLabel(r.phase), has ? length : 'not started', failed && r.errorType].filter(Boolean).join(', ')}
              onClick={() => open(r)}
              className={cn(
                'grid w-full gap-x-3 rounded-sm text-left hover:bg-muted/60 focus-visible:bg-muted/60 focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring',
                columns,
                selected === r.key && 'bg-accent/60',
              )}
            >
              <span className="flex min-w-0 items-center gap-1.5 py-1" style={{ paddingLeft: `${r.depth * 0.75}rem` }}>
                <span className={cn('truncate', r.kind === 'more' ? 'text-muted-foreground underline-offset-2 hover:underline' : 'font-mono')} title={r.label}>
                  {r.label}
                </span>
                {failed && r.errorType && (
                  <span className="shrink-0 rounded bg-red-500/10 px-1 text-[10px] text-red-700 dark:text-red-300">
                    {r.errorType}
                  </span>
                )}
              </span>
              <span className="relative my-0.5 block rounded-sm bg-muted/50">
                {ticks.slice(1, -1).map((t) => (
                  <span key={t} aria-hidden className="absolute inset-y-0 w-px bg-border/70" style={{ left: `${t * 100}%` }} />
                ))}
                {has && (
                  <span
                    data-testid={`bar-${r.key}`}
                    aria-hidden
                    title={`${r.label} · ${phaseLabel(r.phase)} · ${formatTime(r.start!)} → ${r.end === undefined && live ? 'now' : formatTime(end!)} · ${length}`}
                    className={cn(
                      'absolute inset-y-0.5 block min-w-[2px] rounded-sm',
                      phaseFill(r.phase),
                      phaseOf(r.phase) === 'running' && 'opacity-80',
                      r.kind === 'session' && 'inset-y-1 opacity-70',
                    )}
                    style={{ left: pct(r.start! - from, span), width: pct(end! - r.start!, span) }}
                  />
                )}
              </span>
              <span className="py-1 text-right tabular-nums text-muted-foreground">{length}</span>
            </button>
          )
        })}
        {q.data?.truncated && <p className="px-1 pt-2 text-muted-foreground">Not every span is shown.</p>}
        {noTrace && <p className="px-1 pt-2 text-muted-foreground">No trace was kept for this run.</p>}
      </div>
      {current && <SpanDetails row={current} end={current.start === undefined ? undefined : endOf(current)} live={live} onClose={() => setSelected(null)} />}
    </div>
  )
}

// text is an attribute's value as text: a string as it is, anything else
// as JSON.
function text(v: unknown): string {
  if (typeof v === 'string') return v
  try {
    return JSON.stringify(v) ?? String(v)
  } catch {
    return String(v)
  }
}

const statusLabel = { unset: 'Unset', ok: 'Ok', error: 'Error' } as const

function Field({ name, children }: { name: string; children: ReactNode }) {
  return (
    <>
      <dt className="text-muted-foreground">{name}</dt>
      <dd className="min-w-0 break-words">{children}</dd>
    </>
  )
}

// SpanDetails shows one row's span: its times, status, attributes and
// events; a row from the record has no span yet, only its times. end is
// where the row's bar ends (now while it runs, else the run's end when the
// row has none), for its duration.
function SpanDetails({ row, end, live, onClose }: { row: TraceRow; end: number | undefined; live: boolean; onClose: () => void }) {
  const s = row.span
  const attrs = Object.entries(s?.attrs ?? {}).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
  const events = [...(s?.events ?? [])].sort((a, b) => (ms(a.ts) ?? 0) - (ms(b.ts) ?? 0))
  const running = row.end === undefined && live
  return (
    <aside aria-label="Span details" className="w-80 shrink-0 space-y-3 border-l px-3 py-2">
      <div className="flex items-start gap-2">
        <div className="min-w-0 flex-1">
          <p className="break-words font-mono font-medium">{row.label}</p>
          {s && <p className="break-words text-muted-foreground">{s.name}</p>}
        </div>
        <button type="button" aria-label="Close details" onClick={onClose} className="rounded-sm p-0.5 text-muted-foreground hover:bg-muted hover:text-foreground focus-visible:outline-none focus-visible:ring-1 focus-visible:ring-ring">
          <X className="size-3.5" aria-hidden />
        </button>
      </div>
      {!s && <p className="text-muted-foreground">No span yet</p>}
      <dl className="grid grid-cols-[5rem_1fr] gap-x-2 gap-y-1">
        <Field name="Start">{row.start === undefined ? '—' : formatTime(row.start)}</Field>
        <Field name="End">{row.end !== undefined ? formatTime(row.end) : running ? 'running' : '—'}</Field>
        <Field name="Duration">{row.start === undefined || end === undefined ? '—' : formatDuration(row.start, end)}</Field>
        {s && <Field name="Status">{statusLabel[s.status.code] ?? s.status.code}</Field>}
        {s?.status.message && <Field name="Message">{s.status.message}</Field>}
      </dl>
      {attrs.length > 0 && (
        <section>
          <h3 className="mb-1 font-medium">Attributes</h3>
          <dl className="grid grid-cols-[minmax(0,8rem)_1fr] gap-x-2 gap-y-1 font-mono">
            {attrs.map(([k, v]) => (
              <Field key={k} name={k}>
                {text(v)}
              </Field>
            ))}
          </dl>
        </section>
      )}
      {events.length > 0 && (
        <section>
          <h3 className="mb-1 font-medium">Events</h3>
          <ol className="space-y-1.5">
            {events.map((e, i) => (
              <li key={i} data-testid="span-event">
                <span className="tabular-nums text-muted-foreground">{formatTime(e.ts)}</span> <span className="font-mono">{e.name}</span>
                {Object.entries(e.attrs ?? {}).map(([k, v]) => (
                  <span key={k} className="block break-words pl-2 font-mono text-muted-foreground">
                    {k}={text(v)}
                  </span>
                ))}
              </li>
            ))}
          </ol>
        </section>
      )}
    </aside>
  )
}
