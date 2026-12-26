// Small pieces the tabs of the node config panel share: a labelled text
// field that writes only what passes its check, a section heading and a
// warning line.
import { TriangleAlert } from 'lucide-react'
import { useEffect, useId, useRef, useState, type ReactNode } from 'react'
import { cn } from '../ui/cn'
import { Input } from '../ui/input'
import { Label } from '../ui/label'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../ui/select'
import type { Descriptor } from '../../lib/types'

export const textareaClass =
  'flex min-h-[4.5rem] w-full rounded-md border border-input bg-card px-3 py-2 font-mono text-xs shadow-sm placeholder:text-muted-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring/40 disabled:cursor-not-allowed disabled:opacity-50'

export interface CheckedTextProps {
  label: string
  // The value as the document holds it, as text.
  value: string
  // Called with the text typed when check finds no problem.
  onChange: (text: string) => void
  // The problem with text, "" when there is none.
  check?: (text: string) => string
  // The value text stands for, as the document will hold it: what the
  // field compares the next value with, so that its own write does not
  // reset what is being typed. The text itself by default.
  normalize?: (text: string) => string
  hint?: ReactNode
  placeholder?: string
  multiline?: boolean
  // The label is for screen readers only (rows of a list).
  hideLabel?: boolean
  mono?: boolean
  disabled?: boolean
  className?: string
}

const same = (t: string) => t

// CheckedText is a text field that writes on every keystroke whose text
// passes check; text that does not shows the problem under the field and
// is not written. A value changed elsewhere (undo, another field) replaces
// the text.
export function CheckedText({
  label,
  value,
  onChange,
  check,
  normalize = same,
  hint,
  placeholder,
  multiline,
  hideLabel,
  mono = true,
  disabled,
  className,
}: CheckedTextProps) {
  const id = useId()
  const [text, setText] = useState(value)
  const [problem, setProblem] = useState('')
  const sent = useRef(value)
  useEffect(() => {
    if (value === sent.current) return
    sent.current = value
    setText(value)
    setProblem('')
  }, [value])

  const edit = (t: string) => {
    setText(t)
    const p = check?.(t) ?? ''
    setProblem(p)
    if (p) return
    sent.current = normalize(t)
    onChange(t)
  }

  const describedBy = [problem && `${id}-e`, hint && `${id}-h`].filter(Boolean).join(' ') || undefined
  const common = {
    id,
    value: text,
    placeholder,
    disabled,
    'aria-invalid': problem ? true : undefined,
    'aria-describedby': describedBy,
  }
  return (
    <div className={cn('grid gap-1.5', className)}>
      <Label htmlFor={id} className={hideLabel ? 'sr-only' : undefined}>
        {label}
      </Label>
      {multiline ? (
        <textarea {...common} className={textareaClass} spellCheck={false} onChange={(e) => edit(e.target.value)} />
      ) : (
        <Input {...common} className={cn('h-8 text-xs', mono && 'font-mono')} spellCheck={false} autoComplete="off" onChange={(e) => edit(e.target.value)} />
      )}
      {problem && (
        <p id={`${id}-e`} className="text-[11px] text-destructive">
          {problem}
        </p>
      )}
      {hint && (
        <p id={`${id}-h`} className="text-[11px] text-muted-foreground">
          {hint}
        </p>
      )}
    </div>
  )
}

// Section is a titled group of fields.
export function Section({ title, action, children }: { title: string; action?: ReactNode; children: ReactNode }) {
  return (
    <section className="grid gap-3">
      <div className="flex min-h-7 items-center justify-between gap-2">
        <h3 className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">{title}</h3>
        {action}
      </div>
      {children}
    </section>
  )
}

// Warning is a line that something will not work as it stands.
export function Warning({ children }: { children: ReactNode }) {
  return (
    <p role="status" className="flex gap-2 rounded-md border border-amber-500/40 bg-amber-500/10 px-2.5 py-2 text-xs text-amber-800 dark:text-amber-300">
      <TriangleAlert aria-hidden className="mt-px h-3.5 w-3.5 shrink-0" />
      <span className="min-w-0 break-words">{children}</span>
    </p>
  )
}

// Muted is a line of quiet explanation.
export function Muted({ children }: { children: ReactNode }) {
  return <p className="text-xs text-muted-foreground">{children}</p>
}

// withField returns o with key set to v, or without key when v is
// undefined. o itself is not changed.
export function withField<T extends object, K extends keyof T>(o: T, key: K, v: T[K] | undefined): T {
  const out = { ...o }
  if (v === undefined) delete out[key]
  else out[key] = v
  return out
}

// RillState is what the panel knows of a node's program: a custom image;
// a rill whose descriptor is being read, could not be read (not
// installed), or was read.
export type RillState =
  | { kind: 'image' }
  | { kind: 'loading' }
  | { kind: 'missing' }
  | { kind: 'rill'; descriptor: Descriptor }

// missingNote is phase 1's note on a node whose rill is not installed.
export function missingNote(rill: string): string {
  return `Rill ${rill} is not installed, or cannot be read: its title and ports are unknown, and only the ports its edges name are drawn.`
}

// unset is the select choice that removes a field: not a value any field
// takes.
export const unset = '-'

// A choice of a LabelledSelect: its value, its text, and whether it can
// be picked.
export type SelectChoice = [value: string, text: string, disabled?: boolean]

export interface LabelledSelectProps {
  label: string
  value: string
  choices: SelectChoice[]
  onChange: (v: string) => void
  disabled?: boolean
  hint?: ReactNode
  // The label is for screen readers only (rows of a list).
  hideLabel?: boolean
  // Shown while value is "" (no choice yet).
  placeholder?: string
  mono?: boolean
  className?: string
}

// LabelledSelect is a labelled select of choices.
export function LabelledSelect({ label, value, choices, onChange, disabled, hint, hideLabel, placeholder, mono, className }: LabelledSelectProps) {
  const id = useId()
  return (
    <div className={cn('grid gap-1.5', className)}>
      <Label htmlFor={id} className={hideLabel ? 'sr-only' : undefined}>
        {label}
      </Label>
      <Select value={value} onValueChange={onChange} disabled={disabled}>
        <SelectTrigger id={id} className={cn('h-8 text-xs', mono && 'font-mono')} aria-describedby={hint ? `${id}-h` : undefined}>
          <SelectValue placeholder={placeholder} />
        </SelectTrigger>
        <SelectContent>
          {choices.map(([v, text, off]) => (
            <SelectItem key={v} value={v} disabled={off} className={cn('text-xs', mono && 'font-mono')}>
              {text}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
      {hint && (
        <p id={`${id}-h`} className="text-[11px] text-muted-foreground">
          {hint}
        </p>
      )}
    </div>
  )
}
