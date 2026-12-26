import { Search, X } from 'lucide-react'
import { useState, type FormEvent } from 'react'
import { runFilterPhases, type RunFilterPhase, type RunFilters } from '../../lib/queries'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'
import { Input } from '../ui/input'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select'

// The values startedBy may take: those parseRunFilter accepts (runs.go).
export const startedByValues = ['console', 'mcp', 'cli', 'queue', 'run', 'kubectl', 'cron'] as const

// RunFilterValues are the filters of a runs list as the query string
// holds them, under the API's parameter names; "" is no filter.
export interface RunFilterValues {
  phase: RunFilterPhase[]
  pipeline: string
  startedBy: string
  label: string[]
  q: string
  from: string
  to: string
}

export const noRunFilters: RunFilterValues = { phase: [], pipeline: '', startedBy: '', label: [], q: '', from: '', to: '' }

const filterParams = ['phase', 'pipeline', 'startedBy', 'label', 'q', 'from', 'to'] as const

const isPhase = (p: string): p is RunFilterPhase => (runFilterPhases as readonly string[]).includes(p)

// readRunFilters reads the filters from a query string. A phase or a
// startedBy the API would refuse is left out, so that a hand-edited
// link still lists runs.
export function readRunFilters(search: URLSearchParams): RunFilterValues {
  const phase: RunFilterPhase[] = []
  for (const v of search.getAll('phase')) {
    for (const p of v.split(',').map((x) => x.trim().toLowerCase())) {
      if (isPhase(p) && !phase.includes(p)) phase.push(p)
    }
  }
  const startedBy = search.get('startedBy') ?? ''
  return {
    phase,
    pipeline: search.get('pipeline') ?? '',
    startedBy: (startedByValues as readonly string[]).includes(startedBy) ? startedBy : '',
    label: search.getAll('label').filter(Boolean),
    q: search.get('q') ?? '',
    from: search.get('from') ?? '',
    to: search.get('to') ?? '',
  }
}

// writeRunFilters is search with its filters replaced by f; every other
// parameter (the hub's tab) is kept.
export function writeRunFilters(search: URLSearchParams, f: RunFilterValues): URLSearchParams {
  const out = new URLSearchParams(search)
  for (const p of filterParams) out.delete(p)
  for (const p of f.phase) out.append('phase', p)
  for (const l of f.label) out.append('label', l)
  for (const p of ['pipeline', 'startedBy', 'q', 'from', 'to'] as const) if (f[p]) out.set(p, f[p])
  return out
}

export function hasRunFilters(f: RunFilterValues): boolean {
  return filterParams.some((p) => (Array.isArray(f[p]) ? f[p].length > 0 : f[p] !== ''))
}

// toRunFilters is the request's share of f: its set filters only, so
// that equal filters make equal query keys.
export function toRunFilters(f: RunFilterValues): RunFilters {
  const r: RunFilters = {}
  if (f.phase.length) r.phase = f.phase
  if (f.label.length) r.label = f.label
  if (f.pipeline) r.pipeline = f.pipeline
  if (f.startedBy) r.startedBy = f.startedBy
  if (f.q) r.q = f.q
  if (f.from) r.from = f.from
  if (f.to) r.to = f.to
  return r
}

// --- dates ---
// The API takes from and to as RFC 3339 times; from is inclusive, to
// exclusive. A date input picks a local day: from is its first instant,
// to the first instant of the day after, so that the day itself counts.

const pad = (n: number) => String(n).padStart(2, '0')

function localDay(d: Date): string {
  return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}`
}

// dayTime is the RFC 3339 time of the start of local day day (YYYY-MM-DD),
// moved on by plus days; "" for no day.
export function dayTime(day: string, plus = 0): string {
  const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(day)
  if (!m) return ''
  return new Date(Number(m[1]), Number(m[2]) - 1, Number(m[3]) + plus).toISOString()
}

// dayOf is the local day (YYYY-MM-DD) a from time falls on, or, with end,
// the last day before a to time; "" when time is not one.
export function dayOf(time: string, end = false): string {
  const t = Date.parse(time)
  if (Number.isNaN(t)) return ''
  return localDay(new Date(end ? t - 1 : t))
}

const hour = 3600_000

// The presets of the date range: from that long ago until now.
export const rangePresets = [
  { label: '1 h', ms: hour },
  { label: '24 h', ms: 24 * hour },
  { label: '7 d', ms: 7 * 24 * hour },
] as const

// --- the bar ---

interface RunFilterBarProps {
  value: RunFilterValues
  onChange: (next: RunFilterValues) => void
  // The pipelines offered; the one filtered by is offered too, even when
  // it is not among them.
  pipelines: string[]
}

const anyValue = '__any'

// RunFilterBar is the row of filters above a runs list.
export function RunFilterBar({ value, onChange, pipelines }: RunFilterBarProps) {
  const set = (patch: Partial<RunFilterValues>) => onChange({ ...value, ...patch })
  const pipelineOptions = [...new Set([...pipelines, ...(value.pipeline ? [value.pipeline] : [])])].sort()

  const togglePhase = (p: RunFilterPhase) =>
    set({ phase: value.phase.includes(p) ? value.phase.filter((x) => x !== p) : runFilterPhases.filter((x) => x === p || value.phase.includes(x)) })

  return (
    <div className="space-y-2">
      <div className="flex flex-wrap items-center gap-2">
        <TextFilter
          key={`q:${value.q}`}
          label="Search runs"
          placeholder="Search name, pipeline or UID"
          initial={value.q}
          icon
          onCommit={(q) => q !== value.q && set({ q })}
          className="w-64"
        />

        <div role="group" aria-label="Phase" className="flex items-center rounded-md border bg-card p-0.5">
          {runFilterPhases.map((p) => {
            const on = value.phase.includes(p)
            return (
              <button
                key={p}
                type="button"
                aria-pressed={on}
                onClick={() => togglePhase(p)}
                className={cn(
                  'h-7 rounded px-2 text-xs capitalize transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring',
                  on ? 'bg-primary text-primary-foreground' : 'text-muted-foreground hover:bg-accent hover:text-accent-foreground',
                )}
              >
                {p}
              </button>
            )
          })}
        </div>

        <Select value={value.pipeline || anyValue} onValueChange={(v) => set({ pipeline: v === anyValue ? '' : v })}>
          <SelectTrigger aria-label="Pipeline" className="h-8 w-44 text-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={anyValue}>All pipelines</SelectItem>
            {pipelineOptions.map((p) => (
              <SelectItem key={p} value={p}>
                {p}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>

        <Select value={value.startedBy || anyValue} onValueChange={(v) => set({ startedBy: v === anyValue ? '' : v })}>
          <SelectTrigger aria-label="Started by" className="h-8 w-36 text-xs">
            <SelectValue />
          </SelectTrigger>
          <SelectContent>
            <SelectItem value={anyValue}>Started by anyone</SelectItem>
            {startedByValues.map((v) => (
              <SelectItem key={v} value={v}>
                {v}
              </SelectItem>
            ))}
          </SelectContent>
        </Select>

        <TextFilter
          key={`label:${value.label.length}`}
          label="Add label filter"
          placeholder="Label key=value"
          initial=""
          onCommit={(l) => l && !value.label.includes(l) && set({ label: [...value.label, l] })}
          clearOnCommit
          className="w-44"
        />
      </div>

      <div className="flex flex-wrap items-center gap-2 text-xs">
        <label className="flex items-center gap-1.5 text-muted-foreground">
          From
          <Input type="date" aria-label="From" value={dayOf(value.from)} onChange={(e) => set({ from: dayTime(e.target.value) })} className="h-8 w-36 text-xs" />
        </label>
        <label className="flex items-center gap-1.5 text-muted-foreground">
          To
          <Input type="date" aria-label="To" value={dayOf(value.to, true)} onChange={(e) => set({ to: dayTime(e.target.value, 1) })} className="h-8 w-36 text-xs" />
        </label>
        <div className="flex items-center gap-1">
          {rangePresets.map((p) => (
            <Button
              key={p.label}
              variant="outline"
              size="sm"
              aria-label={`Last ${p.label}`}
              onClick={() => set({ from: new Date(Date.now() - p.ms).toISOString(), to: '' })}
              className="h-8 px-2"
            >
              {p.label}
            </Button>
          ))}
        </div>

        {value.label.map((l) => (
          <span key={l} className="inline-flex items-center gap-1 rounded-md border bg-muted/50 py-0.5 pl-2 pr-1 font-mono text-[11px]">
            {l}
            <button
              type="button"
              aria-label={`Remove label ${l}`}
              onClick={() => set({ label: value.label.filter((x) => x !== l) })}
              className="rounded p-0.5 text-muted-foreground hover:bg-accent hover:text-foreground"
            >
              <X aria-hidden className="h-3 w-3" />
            </button>
          </span>
        ))}

        {hasRunFilters(value) && (
          <Button variant="ghost" size="sm" onClick={() => onChange(noRunFilters)} className="h-8 px-2">
            Clear filters
          </Button>
        )}
      </div>
    </div>
  )
}

interface TextFilterProps {
  label: string
  placeholder: string
  initial: string
  onCommit: (v: string) => void
  // Empty the field once its value is taken (a label is added as a chip).
  clearOnCommit?: boolean
  icon?: boolean
  className?: string
}

// TextFilter is a text field whose value is taken on Enter or when it
// loses focus, not on every key.
function TextFilter({ label, placeholder, initial, onCommit, clearOnCommit, icon, className }: TextFilterProps) {
  const [text, setText] = useState(initial)
  const commit = () => {
    onCommit(text.trim())
    if (clearOnCommit) setText('')
  }
  const onSubmit = (e: FormEvent) => {
    e.preventDefault()
    commit()
  }
  return (
    <form onSubmit={onSubmit} className={cn('relative', className)}>
      {icon && <Search aria-hidden className="absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />}
      <Input aria-label={label} placeholder={placeholder} value={text} onChange={(e) => setText(e.target.value)} onBlur={commit} className={cn('h-8 text-xs', icon && 'pl-8')} />
    </form>
  )
}
