import CodeMirror, { EditorView } from '@uiw/react-codemirror'
import { useMemo } from 'react'
import { cn } from '../ui/cn'
import { codeLanguage } from './codeLanguage'
import { codeMaxHeight, codeMinHeight, type CodeEditorProps } from './CodeEditor'
import { useDarkPage } from './useDarkPage'

// CodeEditor is the CodeEditor's CodeMirror, in a chunk of its own:
// loaded the first time a code field is shown.
export default function CodeEditor({ value, onChange, lang, readOnly, placeholder, label, describedBy, invalid, required, className }: CodeEditorProps) {
  const dark = useDarkPage()
  // The editable surface carries the name and description, as an input
  // would.
  const extensions = useMemo(
    () => [
      ...codeLanguage(lang),
      EditorView.lineWrapping,
      EditorView.contentAttributes.of({
        'aria-label': label,
        'data-lang': lang,
        ...(describedBy && { 'aria-describedby': describedBy }),
        ...(invalid && { 'aria-invalid': 'true' }),
        ...(required && { 'aria-required': 'true' }),
      }),
    ],
    [lang, label, describedBy, invalid, required],
  )
  return (
    <CodeMirror
      value={value}
      onChange={onChange}
      placeholder={placeholder}
      readOnly={readOnly}
      editable={!readOnly}
      minHeight={codeMinHeight}
      maxHeight={codeMaxHeight}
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
