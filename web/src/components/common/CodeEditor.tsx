import { Component, lazy, Suspense, type ReactNode } from 'react'
import type { CodeLang } from '../../lib/schema'
import { cn } from '../ui/cn'

export interface CodeEditorProps {
  value: string
  onChange?: (value: string) => void
  // sql, javascript and json are highlighted (the language packages are
  // in the editor's lazy chunk).
  lang: Exclude<CodeLang, 'text'>
  readOnly?: boolean
  placeholder?: string
  // The editor's accessible name, and the ids of what describes it.
  label: string
  describedBy?: string
  invalid?: boolean
  required?: boolean
  className?: string
}

// About 6 lines tall to start, growing to about 20, then scrolling.
export const codeMinHeight = '7rem'
export const codeMaxHeight = '22rem'

// Under Vitest the editor is a plain textarea: CodeMirror measures layout
// that jsdom does not have. Tests type into it like into any field.
const plain = import.meta.env.MODE === 'test'

// CodeEditor edits code (SQL, JavaScript, JSON) in a monospace editor with
// line wrapping, in the page's light or dark theme.
export function CodeEditor(props: CodeEditorProps) {
  if (plain) return <PlainEditor {...props} />
  return (
    <ChunkBoundary fallback={<PlainEditor {...props} />}>
      <Suspense fallback={<div aria-busy style={{ minHeight: codeMinHeight }} className={cn('rounded-md border border-input bg-muted/30', props.className)} />}>
        <Code {...props} />
      </Suspense>
    </ChunkBoundary>
  )
}

// ChunkBoundary shows fallback (the plain editor, with the same value and
// onChange) when its children throw: an editor chunk that fails to load
// leaves the field editable, not the page's error boundary.
export class ChunkBoundary extends Component<{ fallback: ReactNode; children: ReactNode }, { failed: boolean }> {
  state = { failed: false }
  static getDerivedStateFromError() {
    return { failed: true }
  }
  render() {
    return this.state.failed ? this.props.fallback : this.props.children
  }
}

const Code = lazy(() => import('./CodeEditorCode'))

function PlainEditor({ value, onChange, lang, readOnly, placeholder, label, describedBy, invalid, required, className }: CodeEditorProps) {
  return (
    <textarea
      aria-label={label}
      aria-describedby={describedBy}
      aria-invalid={invalid || undefined}
      aria-required={required || undefined}
      data-lang={lang}
      value={value}
      placeholder={placeholder}
      readOnly={readOnly}
      onChange={(e) => onChange?.(e.target.value)}
      spellCheck={false}
      style={{ minHeight: codeMinHeight }}
      className={cn('w-full rounded-md border border-input bg-card p-2 font-mono text-xs', className)}
    />
  )
}
