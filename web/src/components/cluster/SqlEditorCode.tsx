import { sql } from '@codemirror/lang-sql'
import CodeMirror, { EditorView, keymap, Prec } from '@uiw/react-codemirror'
import { useEffect, useImperativeHandle, useMemo, useRef } from 'react'
import { cn } from '../ui/cn'
import { useDarkPage } from '../common/useDarkPage'
import type { SqlEditorProps } from './SqlEditor'

// CodeEditor is SqlEditor's CodeMirror, in a chunk of its own: loaded the
// first time the History tab is shown.
export default function CodeEditor({ value, onChange, onRun, label, ref, className }: SqlEditorProps) {
  const dark = useDarkPage()
  const view = useRef<EditorView | null>(null)
  // The key binding is made once; it calls the newest onRun.
  const run = useRef(onRun)
  useEffect(() => {
    run.current = onRun
  })
  useImperativeHandle(ref, () => ({
    insert(text: string) {
      const v = view.current
      if (!v) return onChange(value + text)
      v.dispatch(v.state.replaceSelection(text))
      v.focus()
    },
  }))
  const extensions = useMemo(
    () => [
      sql(),
      EditorView.lineWrapping,
      EditorView.contentAttributes.of({ 'aria-label': label }),
      Prec.highest(
        keymap.of([
          {
            key: 'Mod-Enter',
            run: () => {
              run.current()
              return true
            },
          },
        ]),
      ),
    ],
    [label],
  )
  return (
    <CodeMirror
      value={value}
      onChange={onChange}
      onCreateEditor={(v) => {
        view.current = v
      }}
      minHeight="8rem"
      maxHeight="20rem"
      theme={dark ? 'dark' : 'light'}
      extensions={extensions}
      basicSetup={{ foldGutter: false, autocompletion: false }}
      className={cn('overflow-hidden rounded-md border border-input text-xs focus-within:ring-2 focus-within:ring-ring/40', className)}
    />
  )
}
