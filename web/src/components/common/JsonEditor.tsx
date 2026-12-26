import { lazy, Suspense } from 'react'
import { cn } from '../ui/cn'

export interface JsonEditorProps {
  value: string
  onChange?: (value: string) => void
  readOnly?: boolean
  // CSS height the editor starts at: "8rem".
  minHeight?: string
  // The editor's accessible name, and the ids of what describes it.
  label: string
  describedBy?: string
  invalid?: boolean
  className?: string
}

// Under Vitest the editor is a plain textarea: CodeMirror measures layout
// that jsdom does not have. Tests type into it like into any field.
const plain = import.meta.env.MODE === 'test'

// JsonEditor edits JSON text with highlighting, in the page's light or
// dark theme. The text is the caller's: it parses it.
export function JsonEditor(props: JsonEditorProps) {
  if (plain) return <PlainEditor {...props} />
  return (
    <Suspense fallback={<div aria-busy style={{ minHeight: props.minHeight ?? '6rem' }} className={cn('rounded-md border border-input bg-muted/30', props.className)} />}>
      <CodeEditor {...props} />
    </Suspense>
  )
}

const CodeEditor = lazy(() => import('./JsonEditorCode'))

function PlainEditor({ value, onChange, readOnly, minHeight = '6rem', label, describedBy, invalid, className }: JsonEditorProps) {
  return (
    <textarea
      aria-label={label}
      aria-describedby={describedBy}
      aria-invalid={invalid || undefined}
      value={value}
      readOnly={readOnly}
      onChange={(e) => onChange?.(e.target.value)}
      spellCheck={false}
      style={{ minHeight }}
      className={cn('w-full rounded-md border border-input bg-card p-2 font-mono text-xs', className)}
    />
  )
}
