import { javascript } from '@codemirror/lang-javascript'
import { json } from '@codemirror/lang-json'
import { sql } from '@codemirror/lang-sql'
import type { Extension } from '@uiw/react-codemirror'
import type { CodeEditorProps } from './CodeEditor'

// codeLanguage is the highlighting of a code field's language. It is
// imported only by CodeEditorCode, so the language packages stay in the
// editor's lazy chunk.
export function codeLanguage(lang: CodeEditorProps['lang']): Extension[] {
  switch (lang) {
    case 'sql':
      return [sql()]
    case 'json':
      return [json()]
    case 'javascript':
      return [javascript()]
    default:
      return []
  }
}
