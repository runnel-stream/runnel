import { lazy, Suspense, useImperativeHandle, useRef, type KeyboardEvent, type Ref } from 'react'
import { cn } from '../ui/cn'

// SqlEditorHandle lets the page put text into the editor.
export interface SqlEditorHandle {
  // insert puts text at the cursor, in place of a selection.
  insert(text: string): void
}

export interface SqlEditorProps {
  value: string
  onChange(value: string): void
  // onRun is called on Ctrl+Enter (Cmd+Enter on a Mac).
  onRun(): void
  // The editor's accessible name.
  label: string
  ref?: Ref<SqlEditorHandle>
  className?: string
}

// Under Vitest the editor is a plain textarea: CodeMirror measures layout
// that jsdom does not have.
const plain = import.meta.env.MODE === 'test'

// SqlEditor edits SQL text with highlighting, in the page's light or dark
// theme. CodeMirror comes in a chunk of its own, loaded on first use.
export function SqlEditor(props: SqlEditorProps) {
  if (plain) return <PlainEditor {...props} />
  return (
    <Suspense fallback={<div aria-busy className={cn('min-h-[8rem] rounded-md border border-input bg-muted/30', props.className)} />}>
      <CodeEditor {...props} />
    </Suspense>
  )
}

const CodeEditor = lazy(() => import('./SqlEditorCode'))

function PlainEditor({ value, onChange, onRun, label, ref, className }: SqlEditorProps) {
  const box = useRef<HTMLTextAreaElement>(null)
  useImperativeHandle(ref, () => ({
    insert(text: string) {
      const el = box.current
      const start = el?.selectionStart ?? value.length
      const end = el?.selectionEnd ?? value.length
      onChange(value.slice(0, start) + text + value.slice(end))
    },
  }))
  const onKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if (e.key === 'Enter' && (e.ctrlKey || e.metaKey)) {
      e.preventDefault()
      onRun()
    }
  }
  return (
    <textarea
      ref={box}
      aria-label={label}
      value={value}
      onChange={(e) => onChange(e.target.value)}
      onKeyDown={onKeyDown}
      spellCheck={false}
      className={cn('min-h-[8rem] w-full rounded-md border border-input bg-card p-2 font-mono text-xs', className)}
    />
  )
}
