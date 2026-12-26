import { useEffect, useId, useRef, useState } from 'react'
import { parseTyped } from '../../lib/json'
import { updateNode, type Doc } from '../../lib/pipelineDoc'
import { useValidateConfig } from '../../lib/queries'
import { containsSensitive, isRecord } from '../../lib/schema'
import type { PipelineNode } from '../../lib/types'
import { JsonEditor } from '../common/JsonEditor'
import { Loading } from '../common/Loading'
import { holdsSensitiveNote } from '../form/fields/JsonField'
import { ModeSwitch } from '../form/ModeSwitch'
import { SchemaForm } from '../form/SchemaForm'
import { Button } from '../ui/button'
import type { PanelChange } from './ConfigPanel'
import { missingNote, Muted, Section, Warning, type RillState } from './panelFields'

// The words of the whole-config JSON fallback: those of the form's own
// JSON fields (form/fields/JsonField.tsx).
const showLabel = 'Show and edit as JSON'
const jsonLabel = 'Config (JSON)'
const formModes = [
  ['form', 'Form'],
  ['json', 'JSON'],
] as const

interface ConfigTabProps {
  doc: Doc
  node: PipelineNode
  state: RillState
  onChange: PanelChange
}

// withConfig sets a node's config; undefined removes it.
function withConfig(n: PipelineNode, config: unknown): PipelineNode {
  const out = { ...n }
  if (config === undefined) delete out.config
  else out.config = config
  return out
}

// ConfigTab edits the node's config: through a form drawn from its rill's
// config schema, or as JSON. The server checks the config against the
// schema as it changes; its answer never blocks a save.
export function ConfigTab({ doc, node, state, onChange }: ConfigTabProps) {
  const schema = state.kind === 'rill' ? state.descriptor.configSchema : undefined
  const hasSchema = schema !== undefined && schema !== null
  const config = node.config
  // The form edits an object; any other config is edited as JSON.
  const formable = hasSchema && (config === undefined || isRecord(config))
  const [mode, setMode] = useState<'form' | 'json'>('form')
  // A schema with sensitive fields, or one not known for a rill, keeps the
  // whole config off the page until asked; not remembered past this mount.
  const guarded = (hasSchema && containsSensitive(schema)) || state.kind === 'missing'
  const [shown, setShown] = useState(false)
  const check = useValidateConfig(hasSchema ? node.rill : undefined, config)

  if (state.kind === 'loading') return <Loading label="Loading rill…" />

  const write = (v: unknown) => onChange(updateNode(doc, node.id, (n) => withConfig(n, v)), { history: 'merge' })
  const json = !formable || mode === 'json'
  const toggle = <ModeSwitch modes={formModes} value={mode} onChange={setMode} />

  return (
    <div className="grid gap-3">
      {state.kind === 'missing' && node.rill && <Warning>{missingNote(node.rill)}</Warning>}
      <Section title="Config" action={formable ? toggle : undefined}>
      {!json ? (
        <SchemaForm
          schema={schema}
          value={(config as Record<string, unknown> | undefined) ?? {}}
          errors={check.errors}
          onChange={(v) => write(Object.keys(v).length === 0 ? undefined : v)}
        />
      ) : guarded && !shown ? (
        <div className="flex items-center justify-between gap-2 rounded-md border border-dashed border-border px-3 py-2">
          <p className="text-[11px] text-muted-foreground">{holdsSensitiveNote}</p>
          <Button variant="outline" size="sm" onClick={() => setShown(true)}>
            {showLabel}
          </Button>
        </div>
      ) : (
        <>
          <WholeJson value={config} object={hasSchema} onChange={write} />
          {check.errors.length > 0 && (
            <ul aria-label="Config problems" className="grid gap-1 rounded-md border border-destructive/40 bg-destructive/5 p-2">
              {check.errors.map((e, i) => (
                <li key={i} className="whitespace-pre-wrap break-words text-[11px] text-destructive">
                  {e.path && <span className="mr-1 font-mono">{e.path}</span>}
                  {e.message}
                </li>
              ))}
            </ul>
          )}
        </>
      )}
      {hasSchema && <CheckLine pending={check.pending} failed={check.failed} truncated={check.truncated} />}
      {!hasSchema && state.kind === 'rill' && <Muted>This rill declares no config schema: the config is not checked before a run.</Muted>}
      </Section>
    </div>
  )
}

function CheckLine({ pending, failed, truncated }: { pending: boolean; failed: boolean; truncated: boolean }) {
  return (
    <div aria-live="polite" className="grid gap-1 text-[11px]">
      {pending && <p className="text-muted-foreground">Checking…</p>}
      {!pending && failed && <p className="text-muted-foreground">The config could not be checked.</p>}
      {!pending && truncated && <p className="text-muted-foreground">Only the first 100 problems are shown.</p>}
    </div>
  )
}

const textOf = (v: unknown) => (v === undefined ? '' : (JSON.stringify(v, null, 2) ?? ''))

// WholeJson edits the whole config as JSON text. Text that does not parse
// shows "Not valid JSON." and writes nothing; empty text removes the
// config. With object, the config must be a JSON object (the form edits
// one); else any JSON value is taken (Node.Config is free JSON).
function WholeJson({ value, object, onChange }: { value: unknown; object: boolean; onChange: (v: unknown) => void }) {
  const [text, setText] = useState(() => textOf(value))
  const [problem, setProblem] = useState('')
  const problemId = useId()
  const sent = useRef<unknown>(value)
  useEffect(() => {
    if (Object.is(value, sent.current)) return
    sent.current = value
    setText(textOf(value))
    setProblem('')
  }, [value])

  const edit = (t: string) => {
    setText(t)
    let v: unknown
    if (t.trim() !== '') {
      const r = parseTyped(t)
      if (!r.ok) {
        setProblem(r.error)
        return
      }
      v = r.value
      if (object && !isRecord(v)) {
        setProblem('The config must be a JSON object.')
        return
      }
    }
    setProblem('')
    sent.current = v
    onChange(v)
  }

  return (
    <div className="grid gap-1.5">
      <JsonEditor label={jsonLabel} value={text} onChange={edit} invalid={!!problem} describedBy={problem ? problemId : undefined} minHeight="14rem" />
      {problem && (
        <p id={problemId} className="text-[11px] text-destructive">
          {problem}
        </p>
      )}
    </div>
  )
}
