import { Plus, Trash2 } from 'lucide-react'
import { useRef, useState } from 'react'
import { secretKeyProblem } from '../../lib/names'
import { updateNode, type Doc } from '../../lib/pipelineDoc'
import { useCredentials, useSecrets } from '../../lib/queries'
import { isRecord } from '../../lib/schema'
import type { NodeNeed, PipelineNode } from '../../lib/types'
import { Button } from '../ui/button'
import { Input } from '../ui/input'
import type { PanelChange } from './ConfigPanel'
import { CheckedText, LabelledSelect, Muted, Section, unset, Warning, withField, type RillState, type SelectChoice } from './panelFields'

interface EnvironmentTabProps {
  project: string
  env: string
  doc: Doc
  node: PipelineNode
  state: RillState
  onChange: PanelChange
}

type EnvVar = Record<string, unknown>

// The kinds Node.Credentials takes as keys (its CEL rule).
const credentialKinds = ['gcp', 'aws', 'static']

// secretRefOf is the Secret and key an env var reads, when it reads one.
function secretRefOf(v: EnvVar): { name: string; key: string } | null {
  const from = v.valueFrom
  if (!isRecord(from) || !isRecord(from.secretKeyRef)) return null
  const r = from.secretKeyRef
  return { name: typeof r.name === 'string' ? r.name : '', key: typeof r.key === 'string' ? r.key : '' }
}

// otherSource names what an env var reads from other than a Secret
// (fieldRef, configMapKeyRef, …); null when it is a value or a Secret.
function otherSource(v: EnvVar): string | null {
  const from = v.valueFrom
  if (!isRecord(from) || isRecord(from.secretKeyRef)) return null
  return Object.keys(from).join(', ') || 'valueFrom'
}

// freeName is the first of VAR, VAR_2, … that no env var uses.
function freeName(vars: EnvVar[]): string {
  const taken = new Set(vars.map((v) => v.name))
  if (!taken.has('VAR')) return 'VAR'
  for (let i = 2; ; i++) if (!taken.has(`VAR_${i}`)) return `VAR_${i}`
}

// The env of a node that has none: one array, so that its identity holds
// across renders.
const NO_VARS: EnvVar[] = []

const keyProblem = (t: string) => (t === '' ? 'Type the key of the Secret to read.' : secretKeyProblem(t))

// EnvironmentTab edits the node's env vars (each a value or a key of a
// Secret made in the console) and the Credential it gets for each kind it
// needs. A Secret's values are never read: the console lists names only.
export function EnvironmentTab({ project, env, doc, node, state, onChange }: EnvironmentTabProps) {
  return (
    <div className="grid gap-6">
      <EnvVars project={project} env={env} doc={doc} node={node} onChange={onChange} />
      <Credentials project={project} doc={doc} node={node} state={state} onChange={onChange} />
    </div>
  )
}

function EnvVars({ project, env, doc, node, onChange }: Omit<EnvironmentTabProps, 'state'>) {
  const vars = (node.env ?? NO_VARS) as EnvVar[]
  const secrets = useSecrets(project, env)
  const names = secrets.data?.secrets ?? []

  // A stable key per row, so that a row's own state (a pending "From
  // Secret" choice) stays with its variable. The keys hold for the list
  // this tab last wrote; a list from anywhere else (an undo, a change
  // elsewhere, another node) gets new keys, and the rows start afresh.
  const counter = useRef(0)
  const fresh = (k: number) => Array.from({ length: k }, () => counter.current++)
  const [rows, setRows] = useState(() => ({ list: vars, ids: fresh(vars.length) }))
  let ids = rows.ids
  if (rows.list !== vars) {
    ids = fresh(vars.length)
    setRows({ list: vars, ids })
  }

  const setVars = (list: EnvVar[], nextIds: number[], history?: 'merge') => {
    const stored = list.length > 0 ? list : NO_VARS
    setRows({ list: stored, ids: nextIds })
    onChange(updateNode(doc, node.id, (n) => withField(n, 'env', list.length > 0 ? list : undefined)), history ? { history } : undefined)
  }

  return (
    <Section
      title="Environment variables"
      action={
        <Button variant="ghost" size="sm" className="h-7" onClick={() => setVars([...vars, { name: freeName(vars), value: '' }], [...ids, ...fresh(1)])}>
          <Plus />
          Add variable
        </Button>
      }
    >
      {vars.length === 0 && <Muted>None.</Muted>}
      <ul className="grid gap-3">
        {vars.map((v, i) => (
          <EnvVarRow
            key={ids[i]}
            n={i + 1}
            v={v}
            names={names}
            namesKnown={secrets.isSuccess}
            onChange={(next, history) => setVars(vars.map((x, j) => (j === i ? next : x)), ids, history)}
            onRemove={() => setVars(vars.filter((_, j) => j !== i), ids.filter((_, j) => j !== i))}
          />
        ))}
      </ul>
      <Muted>
        {secrets.isError
          ? 'The Secrets of this environment cannot be listed.'
          : 'A value from a Secret names the Secret and types its key: Secrets are listed by name only.'}
      </Muted>
    </Section>
  )
}

interface EnvVarRowProps {
  n: number
  v: EnvVar
  names: string[]
  namesKnown: boolean
  onChange: (v: EnvVar, history?: 'merge') => void
  onRemove: () => void
}

// withoutSource is v without its value and valueFrom.
function withoutSource(v: EnvVar): EnvVar {
  const rest = { ...v }
  delete rest.value
  delete rest.valueFrom
  return rest
}

// EnvVarRow is one env var. Switching a value to "From Secret" is held in
// the row until a Secret and a valid key are both chosen; until then the
// document keeps the value.
function EnvVarRow({ n, v, names, namesKnown, onChange, onRemove }: EnvVarRowProps) {
  const stored = secretRefOf(v)
  const other = otherSource(v)
  // Held per row; the parent's stable row keys keep it with its variable.
  const [pending, setPending] = useState<{ name: string; key: string } | null>(null)
  const ref = stored ?? pending

  const setSource = (source: string) => {
    if (source === 'secret') {
      if (!stored) setPending({ name: names[0] ?? '', key: '' })
      return
    }
    setPending(null)
    if (stored) onChange({ ...withoutSource(v), value: '' })
  }

  // setRef writes a Secret reference once it is whole; a pending one is
  // held until then.
  const setRef = (patch: Partial<{ name: string; key: string }>, history?: 'merge') => {
    if (stored) {
      const from = isRecord(v.valueFrom) ? v.valueFrom : {}
      const r = isRecord(from.secretKeyRef) ? from.secretKeyRef : {}
      onChange({ ...v, valueFrom: { ...from, secretKeyRef: { ...r, ...patch } } }, history)
      return
    }
    const next = { ...(pending ?? { name: '', key: '' }), ...patch }
    if (next.name !== '' && keyProblem(next.key) === '') {
      setPending(null)
      onChange({ ...withoutSource(v), valueFrom: { secretKeyRef: next } })
    } else setPending(next)
  }

  const secretChoices: SelectChoice[] = names.map((s) => [s, s])
  if (ref && ref.name && !names.includes(ref.name)) secretChoices.push([ref.name, ref.name])

  return (
    <li className="grid gap-2 rounded-md border p-2.5">
      <div className="flex items-start gap-2">
        <CheckedText
          className="flex-1"
          label={`Variable ${n} name`}
          hideLabel
          value={typeof v.name === 'string' ? v.name : ''}
          placeholder="NAME"
          check={(t) => (t === '' ? 'A variable needs a name.' : t.includes('=') ? 'A name cannot hold "=".' : '')}
          onChange={(t) => onChange({ ...v, name: t }, 'merge')}
        />
        {!other && (
          <LabelledSelect
            className="w-32"
            label={`Variable ${n} source`}
            hideLabel
            value={ref ? 'secret' : 'value'}
            choices={[
              ['value', 'Value'],
              ['secret', 'From Secret', names.length === 0 && !ref],
            ]}
            onChange={setSource}
          />
        )}
        <Button variant="ghost" size="icon" aria-label={`Remove variable ${n}`} onClick={onRemove}>
          <Trash2 />
        </Button>
      </div>
      {other ? (
        <Muted>{`Set from ${other} outside the console; kept as it is.`}</Muted>
      ) : ref ? (
        <>
          <div className="grid grid-cols-2 gap-2">
            <LabelledSelect
              label={`Variable ${n} Secret`}
              hideLabel
              mono
              placeholder="Secret"
              value={ref.name}
              choices={secretChoices}
              onChange={(name) => setRef({ name })}
            />
            <CheckedText label={`Variable ${n} key`} hideLabel value={ref.key} placeholder="key" check={keyProblem} onChange={(key) => setRef({ key }, 'merge')} />
          </div>
          {!stored && <Muted>Saved once a Secret and its key are set; until then the variable keeps its value.</Muted>}
          {namesKnown && ref.name !== '' && !names.includes(ref.name) && <Warning>Not a Secret made in the console.</Warning>}
        </>
      ) : (
        <Input
          aria-label={`Variable ${n} value`}
          className="h-8 font-mono text-xs"
          spellCheck={false}
          autoComplete="off"
          placeholder="value"
          value={typeof v.value === 'string' ? v.value : ''}
          onChange={(e) => onChange(withField({ ...v }, 'value', e.target.value), 'merge')}
        />
      )}
    </li>
  )
}

// Credentials picks, per credential kind the node needs (its rill's
// needs and its own, Node.Needs), the Credential it gets
// (Node.Credentials, keyed by kind); "Project default" removes the key.
// Only Credentials of the kind granted to the project are offered: the
// operator refuses any other (resolveCredentials in
// internal/operator/credentials.go).
function Credentials({ project, doc, node, state, onChange }: Omit<EnvironmentTabProps, 'env'>) {
  const creds = useCredentials()
  const descriptorNeeds = state.kind === 'rill' ? (state.descriptor.needs ?? []) : []
  const own = node.needs ?? []
  const kinds: string[] = []
  for (const k of [...descriptorNeeds.map((n) => n.kind), ...own.map((n) => n.kind), ...Object.keys(node.credentials ?? {})]) if (!kinds.includes(k)) kinds.push(k)
  // The node's own entry of a kind replaces its rill's (Node.Needs).
  const needOf = (kind: string): Pick<NodeNeed, 'kind' | 'optional'> | undefined => own.find((n) => n.kind === kind) ?? descriptorNeeds.find((n) => n.kind === kind)

  const set = (kind: string, name: string) =>
    onChange(
      updateNode(doc, node.id, (n) => {
        const map = { ...(n.credentials ?? {}) }
        if (name === unset) delete map[kind]
        else map[kind] = name
        return withField(n, 'credentials', Object.keys(map).length > 0 ? map : undefined)
      }),
    )

  return (
    <Section title="Credentials">
      {state.kind === 'missing' && <Muted>The rill is not installed: the credentials it needs are unknown.</Muted>}
      {state.kind === 'loading' && <Muted>Loading the rill’s needs…</Muted>}
      {kinds.length === 0 && state.kind !== 'missing' && state.kind !== 'loading' && <Muted>This node needs no credentials.</Muted>}
      {kinds.map((kind) => {
        const need = needOf(kind)
        const current = node.credentials?.[kind]
        const ofKind = (creds.data ?? []).filter((c) => c.kind === kind)
        const granted = ofKind.filter((c) => (c.projects ?? []).includes(project)).map((c) => c.name)
        const choices: SelectChoice[] = [[unset, 'Project default'], ...granted.map((name): SelectChoice => [name, name])]
        let problem = ''
        if (current && !granted.includes(current)) {
          const exists = ofKind.some((c) => c.name === current)
          choices.push([current, `${current} ${exists ? '(not granted to this project)' : '(not found)'}`])
          if (creds.isSuccess) {
            problem = exists
              ? `Credential ${current} is not granted to project ${project}: the pipeline will not be valid.`
              : `There is no ${kind} credential named ${current}: the pipeline will not be valid.`
          }
        }
        const note = !need ? 'Named by the node, though nothing it runs declares this kind.' : need.optional ? 'Optional.' : undefined
        return (
          <div key={kind} className="grid gap-1.5">
            <LabelledSelect
              label={`Credential for ${kind}`}
              value={current ?? unset}
              choices={choices}
              disabled={!credentialKinds.includes(kind)}
              hint={note}
              onChange={(name) => set(kind, name)}
            />
            {problem && <Warning>{problem}</Warning>}
          </div>
        )
      })}
      {creds.isError && <Muted>The credentials cannot be listed.</Muted>}
    </Section>
  )
}
