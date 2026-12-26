import { Plus, Trash2 } from 'lucide-react'
import { useId, useState } from 'react'
import { DEFAULT_PORT } from '../../lib/graph'
import { portNameProblem } from '../../lib/names'
import { disconnect, updateNode, type Doc } from '../../lib/pipelineDoc'
import type { Edge, Output, PipelineNode, PortSpec } from '../../lib/types'
import { ConfirmDialog } from '../common/ConfirmDialog'
import { Loading } from '../common/Loading'
import { Button } from '../ui/button'
import { Label } from '../ui/label'
import { Switch } from '../ui/switch'
import type { PanelChange } from './ConfigPanel'
import { CheckedText, missingNote, Muted, Section, Warning, withField, type RillState } from './panelFields'

interface PortsTabProps {
  doc: Doc
  node: PipelineNode
  state: RillState
  onChange: PanelChange
}

const nameOf = (o: Output): string => (typeof o === 'string' ? o : (o?.name ?? ''))
const mediaOf = (o: Output): string => (typeof o === 'string' ? '' : (o?.mediaType ?? ''))
const portOf = (e: Pick<Edge, 'port'>): string => e.port || DEFAULT_PORT

// PortsTab: a custom image declares its input and outputs here, and a rill
// with dynamic outputs its outputs (Node.Input, Node.Outputs); any other
// rill's ports are its descriptor's, listed as they are.
export function PortsTab({ doc, node, state, onChange }: PortsTabProps) {
  if (state.kind === 'loading') return <Loading label="Loading rill…" />
  if (state.kind === 'missing') return <Warning>{missingNote(node.rill ?? '')}</Warning>
  const d = state.kind === 'rill' ? state.descriptor : undefined
  // The input's media type: the node's own, else the descriptor's
  // (inputIfTargeted and its media in internal/pipeline/resolve.go).
  const inputMedia = d?.input ? node.input?.mediaType || d.input.mediaType || 'any' : undefined
  if (d && !d.dynamicOutputs) {
    // The node's own outputs win over the descriptor's; a port's media type
    // is its own, else the descriptor port's of that name (resolveOutputs).
    const own = (node.outputs ?? []).length > 0
    const listed = own ? (node.outputs ?? []) : (d.outputs ?? [])
    const descMedia = (name: string) => mediaOf((d.outputs ?? []).find((o) => nameOf(o) === name) ?? '')
    return (
      <div className="grid gap-5">
        <Section title="Input">
          <PortLine name="input" media={inputMedia} />
        </Section>
        <Section title="Outputs">
          {listed.length === 0 ? (
            <Muted>{d.category === 'sink' ? 'None: a sink writes no output.' : `One, "${DEFAULT_PORT}".`}</Muted>
          ) : (
            <ul className="grid gap-1.5">
              {listed.map((o, i) => (
                <li key={i}>
                  <PortLine name={nameOf(o)} media={mediaOf(o) || descMedia(nameOf(o)) || 'any'} />
                </li>
              ))}
            </ul>
          )}
        </Section>
        <Muted>{own ? 'The node lists these outputs itself; they replace the rill’s.' : 'The rill’s descriptor declares these ports.'}</Muted>
      </div>
    )
  }
  return (
    <div className="grid gap-5">
      {d ? (
        <Section title="Input">
          <PortLine name="input" media={inputMedia} />
        </Section>
      ) : (
        <InputEditor doc={doc} node={node} onChange={onChange} />
      )}
      <OutputsEditor doc={doc} node={node} onChange={onChange} dynamic={!!d} />
    </div>
  )
}

function PortLine({ name, media }: { name: string; media: string | undefined }) {
  if (media === undefined) return <Muted>None: a source reads no input.</Muted>
  return (
    <div className="flex items-baseline justify-between gap-3 rounded-md border px-2.5 py-1.5 text-xs">
      <span className="font-mono">{name}</span>
      <span className="truncate font-mono text-muted-foreground">{media}</span>
    </div>
  )
}

// InputEditor declares a custom image's input port: none, or one with an
// optional media type (PortSpec).
function InputEditor({ doc, node, onChange }: Omit<PortsTabProps, 'state'>) {
  const id = useId()
  const set = (input: PortSpec | undefined, history?: 'merge') =>
    onChange(updateNode(doc, node.id, (n) => withField(n, 'input', input)), history ? { history } : undefined)
  return (
    <Section title="Input">
      <div className="flex items-center gap-2">
        <Switch id={id} checked={!!node.input} onCheckedChange={(on) => set(on ? {} : undefined)} />
        <Label htmlFor={id}>Takes input</Label>
      </div>
      {node.input && (
        <CheckedText
          label="Input media type"
          value={node.input.mediaType ?? ''}
          placeholder="any"
          normalize={(t) => t.trim()}
          hint="Empty takes any media type."
          onChange={(t) => set(withField(node.input ?? {}, 'mediaType', t.trim() || undefined), 'merge')}
        />
      )}
    </Section>
  )
}

// freePort is the first of output, output-2, … that no port in names uses.
function freePort(names: string[]): string {
  if (!names.includes(DEFAULT_PORT)) return DEFAULT_PORT
  for (let i = 2; ; i++) if (!names.includes(`${DEFAULT_PORT}-${i}`)) return `${DEFAULT_PORT}-${i}`
}

// OutputsEditor edits the node's outputs list. An item keeps its form (a
// bare name, or {name, mediaType}) unless a media type is added to a bare
// name. A port name is a DNS label, unique on the node; renaming one moves
// the edges that read it, and removing one an edge reads asks first and
// removes the edge too.
function OutputsEditor({ doc, node, onChange, dynamic }: Omit<PortsTabProps, 'state'> & { dynamic: boolean }) {
  const outputs = node.outputs ?? []
  const names = outputs.map(nameOf)
  const edges = doc.spec.edges ?? []
  const [removing, setRemoving] = useState<string | null>(null)

  const setOutputs = (d: Doc, list: Output[]) => updateNode(d, node.id, (n) => withField(n, 'outputs', list.length > 0 ? list : undefined))
  const replace = (i: number, o: Output) => outputs.map((x, j) => (j === i ? o : x))

  const rename = (i: number, to: string) => {
    const from = names[i]
    const o = outputs[i]
    let next = setOutputs(doc, replace(i, typeof o === 'string' ? to : { ...o, name: to }))
    if (next.spec.edges) {
      next = {
        ...next,
        spec: {
          ...next.spec,
          edges: next.spec.edges.map((e) => {
            if (e.from !== node.id || portOf(e) !== from) return e
            const moved: Edge = { ...e, port: to }
            if (to === DEFAULT_PORT) delete moved.port
            return moved
          }),
        },
      }
    }
    onChange(next, { history: 'merge' })
  }

  const setMedia = (i: number, media: string) => {
    const o = outputs[i]
    const name = nameOf(o)
    let item: Output
    if (typeof o === 'string') item = media ? { name, mediaType: media } : o
    else item = withField(o, 'mediaType', media || undefined)
    onChange(setOutputs(doc, replace(i, item)), { history: 'merge' })
  }

  // remove takes the output named name, if it is still there, and the
  // edges that read it.
  const remove = (name: string) => {
    const i = names.indexOf(name)
    if (i < 0) return
    let next = setOutputs(doc, outputs.filter((_, j) => j !== i))
    for (const e of edges) if (e.from === node.id && portOf(e) === name) next = disconnect(next, e)
    onChange(next)
  }

  const users = (name: string) => edges.filter((e) => e.from === node.id && portOf(e) === name)
  const askRemove = (name: string) => (users(name).length > 0 ? setRemoving(name) : remove(name))

  const nameProblem = (i: number) => (t: string) => {
    const p = portNameProblem(t)
    if (p) return p
    if (names.some((n, j) => j !== i && n === t)) return `There is already an output named "${t}".`
    return ''
  }

  return (
    <Section
      title="Outputs"
      action={
        <Button variant="ghost" size="sm" className="h-7" onClick={() => onChange(setOutputs(doc, [...outputs, freePort(names)]))}>
          <Plus />
          Add output
        </Button>
      }
    >
      {outputs.length === 0 ? (
        dynamic ? (
          // resolveOutputs refuses a node of a rill with dynamic outputs that lists none.
          <Warning>This rill declares dynamic outputs: list at least one output, or the pipeline is not valid.</Warning>
        ) : (
          <Muted>{`None declared: the engine gives the node one output, "${DEFAULT_PORT}".`}</Muted>
        )
      ) : (
        <ul className="grid gap-2">
          {outputs.map((o, i) => (
            <li key={i} className="grid grid-cols-[1fr_1fr_auto] items-start gap-2">
              <CheckedText label={`Output ${i + 1} name`} hideLabel value={nameOf(o)} placeholder="name" check={nameProblem(i)} onChange={(t) => rename(i, t)} />
              <CheckedText
                label={`Output ${i + 1} media type`}
                hideLabel
                value={mediaOf(o)}
                placeholder="any"
                normalize={(t) => t.trim()}
                onChange={(t) => setMedia(i, t.trim())}
              />
              <Button variant="ghost" size="icon" aria-label={`Remove output ${nameOf(o)}`} onClick={() => askRemove(nameOf(o))}>
                <Trash2 />
              </Button>
            </li>
          ))}
        </ul>
      )}
      <ConfirmDialog
        open={removing !== null}
        onOpenChange={(open) => !open && setRemoving(null)}
        title={removing !== null ? `Remove output ${removing}?` : 'Remove output?'}
        body={
          removing !== null
            ? `${users(removing).length === 1 ? 'The edge' : 'The edges'} ${users(removing)
                .map((e) => `${e.from} → ${e.to}`)
                .join(', ')} ${users(removing).length === 1 ? 'reads' : 'read'} this output and will be removed too.`
            : ''
        }
        confirmLabel="Remove"
        destructive
        onConfirm={() => {
          if (removing !== null) remove(removing)
          setRemoving(null)
        }}
      />
    </Section>
  )
}
