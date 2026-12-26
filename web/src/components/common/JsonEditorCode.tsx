import { json } from '@codemirror/lang-json'
import CodeMirror, { EditorView } from '@uiw/react-codemirror'
import { useMemo } from 'react'
import { cn } from '../ui/cn'
import { useDarkPage } from './useDarkPage'
import type { JsonEditorProps } from './JsonEditor'

// CodeEditor is JsonEditor's CodeMirror, in a chunk of its own: loaded
// the first time a JSON field is shown.
export default function CodeEditor({ value, onChange, readOnly, minHeight = '6rem', label, describedBy, invalid, className }: JsonEditorProps) {
  const dark = useDarkPage()
  // The editable surface carries the name and description, as an input
  // would.
  const extensions = useMemo(
    () => [
      json(),
      EditorView.lineWrapping,
      EditorView.contentAttributes.of({
        'aria-label': label,
        ...(describedBy && { 'aria-describedby': describedBy }),
        ...(invalid && { 'aria-invalid': 'true' }),
      }),
    ],
    [label, describedBy, invalid],
  )
  return (
    <CodeMirror
      value={value}
      onChange={onChange}
      readOnly={readOnly}
      editable={!readOnly}
      minHeight={minHeight}
      maxHeight="24rem"
      theme={dark ? 'dark' : 'light'}
      extensions={extensions}
      basicSetup={{ foldGutter: false, highlightActiveLine: !readOnly, highlightActiveLineGutter: !readOnly, autocompletion: false }}
      className={cn(
        'overflow-hidden rounded-md border border-input text-xs focus-within:ring-2 focus-within:ring-ring/40',
        invalid && 'border-destructive',
        className,
      )}
    />
  )
}
