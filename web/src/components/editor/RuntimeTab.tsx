import { useId } from 'react'
import { feedsParallel, NDJSON_MEDIA_TYPE } from '../../lib/media'
import { updateNode, type Doc } from '../../lib/pipelineDoc'
import { parseRillRef, useNodeClasses, useRills } from '../../lib/queries'
import type { Parallel, PipelineNode, ResourceRequirements } from '../../lib/types'
import { Label } from '../ui/label'
import { Switch } from '../ui/switch'
import type { PanelChange } from './ConfigPanel'
import { CheckedText, LabelledSelect, Muted, Section, unset, Warning, withField, type RillState, type SelectChoice } from './panelFields'

interface RuntimeTabProps {
  doc: Doc
  node: PipelineNode
  state: RillState
  // The media type the node's incoming edge carries, when known.
  incomingMedia?: string
  onChange: PanelChange
}

// RecoveryMode (api/v1alpha1/pipeline_types.go): its enum.
const recoveryModes = ['replay', 'checkpoint', 'atomic'] as const

// ProcessMode (pipeline_types.go): its enum.
const processModes = ['batch', 'worker'] as const

// A Kubernetes quantity (resource.Quantity): a decimal number and an
// optional suffix, binary (Ki … Ei), decimal (n u m k M G T P E) or an
// exponent. Resources and sizes are never negative, so no sign is taken.
const quantityRe = /^(\d+(\.\d*)?|\.\d+)([KMGTPE]i|[numkMGTPE]|[eE][+-]?\d+)?$/

const binary: Record<string, number> = { Ki: 2 ** 10, Mi: 2 ** 20, Gi: 2 ** 30, Ti: 2 ** 40, Pi: 2 ** 50, Ei: 2 ** 60 }
const decimal: Record<string, number> = { n: 1e-9, u: 1e-6, m: 1e-3, k: 1e3, M: 1e6, G: 1e9, T: 1e12, P: 1e15, E: 1e18 }

// quantityValue is the number a quantity stands for (bytes, for a size);
// null when q is not a quantity.
export function quantityValue(q: string): number | null {
  const m = quantityRe.exec(q)
  if (!m) return null
  const n = Number(m[1])
  const s = m[3] ?? ''
  if (s === '') return n
  if (s in binary) return n * binary[s]
  if (s in decimal) return n * decimal[s]
  return n * 10 ** Number(s.slice(1))
}

const notQuantity = 'Not a quantity: a number with an optional suffix, such as 500m, 2, 512Mi or 1G.'

const quantityProblem = (t: string) => (t.trim() === '' || quantityRe.test(t.trim()) ? '' : notQuantity)

// Parallel.BatchBytes: 4Ki to 64Mi (Resolve enforces it).
const minBatch = 4 * 2 ** 10
const maxBatch = 64 * 2 ** 20

// DurationPattern (pipeline_types.go), at most 64 characters (the
// markers of Parallel.BatchTimeout).
const durationRe = /^(0|([0-9]+(\.[0-9]+)?(ns|us|µs|μs|ms|s|m|h))+)$/

// wholeNumber reads t as a whole number from min to max; null otherwise.
function wholeNumber(t: string, min: number, max: number): number | null {
  if (!/^\d+$/.test(t.trim())) return null
  const n = Number(t.trim())
  return n >= min && n <= max ? n : null
}

// RuntimeTab edits how the node runs: its rill version (or, for a custom
// image, its image, command and args), node class, resources, recovery
// mode, start and parallel block.
export function RuntimeTab({ doc, node, state, incomingMedia, onChange }: RuntimeTabProps) {
  const set = (patch: (n: PipelineNode) => PipelineNode, history?: 'merge') =>
    onChange(updateNode(doc, node.id, patch), history ? { history } : undefined)
  const descriptor = state.kind === 'rill' ? state.descriptor : undefined
  const parallel = !!node.parallel || !!descriptor?.parallel

  return (
    <div className="grid gap-6">
      {node.rill ? <VersionSelect node={node} set={set} /> : <ImageFields node={node} set={set} />}
      <NodeClassSelect node={node} set={set} />
      <Resources node={node} set={set} />
      <Section title="Recovery">
        <LabelledSelect
          label="Recovery"
          value={node.recovery ?? unset}
          disabled={parallel && !node.recovery}
          onChange={(v) => set((n) => withField(n, 'recovery', v === unset ? undefined : v))}
          choices={[[unset, node.rill ? 'Rill default' : 'Image default'], ...withCurrent(recoveryModes, node.recovery).map((m): SelectChoice => [m, m])]}
          hint={parallel ? 'A parallel node has no recovery mode.' : 'How the node goes on after its pod dies.'}
        />
      </Section>
      <StartBlock node={node} parallel={parallel} set={set} />
      <ParallelBlock node={node} descriptorParallel={descriptor?.parallel} incomingMedia={incomingMedia} set={set} />
    </div>
  )
}

// StartBlock edits Node.StartAfterInput: the program then starts when the
// rows on the edge into the node have ended, and gets none of them. A
// parallel node cannot have it (Resolve refuses it); one that has it keeps
// the switch, to turn it off.
function StartBlock({ node, parallel, set }: { node: PipelineNode; parallel: boolean; set: Setter }) {
  const id = useId()
  const on = !!node.startAfterInput
  return (
    <Section title="Start">
      <div className="flex items-center gap-2">
        <Switch
          id={id}
          checked={on}
          disabled={parallel && !on}
          onCheckedChange={(v) => set((n) => withField(n, 'startAfterInput', v ? true : undefined))}
        />
        <Label htmlFor={id}>Start after input</Label>
      </div>
      <Muted>
        {parallel
          ? 'A parallel node takes its input as it comes.'
          : 'The program starts when the rows on the edge into this node have ended, and gets none of them: the edge then says "after".'}
      </Muted>
    </Section>
  )
}

type Setter = (patch: (n: PipelineNode) => PipelineNode, history?: 'merge') => void

// withCurrent is choices, with current added when it is set and not one
// of them (a value written elsewhere stays visible and selected).
function withCurrent(choices: readonly string[], current: string | undefined): string[] {
  return current && !choices.includes(current) ? [...choices, current] : [...choices]
}

// VersionSelect picks the rill version among the installed ones; the
// choice rewrites the node's rill reference.
function VersionSelect({ node, set }: { node: PipelineNode; set: Setter }) {
  const list = useRills()
  const ref = parseRillRef(node.rill ?? '')
  if (!ref) return <Warning>{`The rill reference "${node.rill}" is not <name>@<version>.`}</Warning>
  const installed = list.data?.find((r) => r.name === ref.name)?.versions ?? []
  // Newest first; the version written stays a choice even when it is not
  // installed.
  const versions = [...installed].reverse()
  const choices: SelectChoice[] = versions.map((v) => [v, v])
  if (!installed.includes(ref.version)) choices.push([ref.version, `${ref.version} (not installed)`])
  return (
    <Section title="Rill">
      <LabelledSelect
        label="Rill version"
        value={ref.version}
        choices={choices}
        onChange={(v) => set((n) => ({ ...n, rill: `${ref.name}@${v}` }))}
        hint={list.isError ? 'The installed versions cannot be read.' : `Rill ${ref.name}.`}
      />
    </Section>
  )
}

const lines = (list: string[] | undefined) => (list ?? []).join('\n')
// toLines reads one item per line; empty lines are dropped.
const toLines = (t: string) => t.split('\n').filter((l) => l !== '')
const linesNormal = (t: string) => toLines(t).join('\n')

// ImageFields edits a custom image node's image (Node.Image, at least one
// character), command and args (one item per line).
function ImageFields({ node, set }: { node: PipelineNode; set: Setter }) {
  const listField = (k: 'command' | 'args') => (t: string) => {
    const items = toLines(t)
    set((n) => withField(n, k, items.length > 0 ? items : undefined), 'merge')
  }
  return (
    <Section title="Image">
      <CheckedText
        label="Image"
        value={node.image ?? ''}
        placeholder="registry/repository:tag"
        check={(t) => (t.trim() === '' ? 'A custom image needs an image reference.' : '')}
        normalize={(t) => t.trim()}
        onChange={(t) => set((n) => ({ ...n, image: t.trim() }), 'merge')}
      />
      <CheckedText
        label="Command"
        multiline
        value={lines(node.command)}
        normalize={linesNormal}
        hint="One item per line; empty uses the image’s entrypoint."
        onChange={listField('command')}
      />
      <CheckedText label="Args" multiline value={lines(node.args)} normalize={linesNormal} hint="One item per line." onChange={listField('args')} />
    </Section>
  )
}

// NodeClassSelect picks the NodeClass the node runs on; the environment's
// default removes the field.
function NodeClassSelect({ node, set }: { node: PipelineNode; set: Setter }) {
  const classes = useNodeClasses()
  const names = (classes.data?.nodeClasses ?? []).map((c) => c.name)
  const choices: SelectChoice[] = [[unset, 'Environment default'], ...names.map((n): SelectChoice => [n, n])]
  if (node.nodeClass && !names.includes(node.nodeClass)) choices.push([node.nodeClass, `${node.nodeClass} (not found)`])
  return (
    <Section title="Node class">
      <LabelledSelect
        label="Node class"
        value={node.nodeClass ?? unset}
        choices={choices}
        onChange={(v) => set((n) => withField(n, 'nodeClass', v === unset ? undefined : v))}
        hint={classes.isError ? 'The node classes cannot be read.' : undefined}
      />
    </Section>
  )
}

type Bound = 'requests' | 'limits'

// withResource sets resources[bound][name] to q, removing what is left
// empty; other resources and claims are kept.
function withResource(r: ResourceRequirements | undefined, bound: Bound, name: string, q: string): ResourceRequirements | undefined {
  const inner = { ...(r?.[bound] ?? {}) }
  if (q === '') delete inner[name]
  else inner[name] = q
  const out = withField({ ...(r ?? {}) }, bound, Object.keys(inner).length > 0 ? inner : undefined)
  return Object.keys(out).length > 0 ? out : undefined
}

// Resources edits the cpu and memory requests and limits as quantities.
function Resources({ node, set }: { node: PipelineNode; set: Setter }) {
  const field = (label: string, bound: Bound, name: string) => (
    <CheckedText
      label={label}
      value={node.resources?.[bound]?.[name] ?? ''}
      placeholder={name === 'cpu' ? '500m' : '512Mi'}
      check={quantityProblem}
      normalize={(t) => t.trim()}
      onChange={(t) => set((n) => withField(n, 'resources', withResource(n.resources, bound, name, t.trim())), 'merge')}
    />
  )
  return (
    <Section title="Resources">
      <div className="grid grid-cols-2 gap-3">
        {field('CPU request', 'requests', 'cpu')}
        {field('CPU limit', 'limits', 'cpu')}
        {field('Memory request', 'requests', 'memory')}
        {field('Memory limit', 'limits', 'memory')}
      </div>
      <Muted>Empty takes the node class’s.</Muted>
    </Section>
  )
}

interface ParallelBlockProps {
  node: PipelineNode
  descriptorParallel?: Parallel
  incomingMedia?: string
  set: Setter
}

// ParallelBlock edits the node's inline Parallel block. Turning it on sets
// maxReplicas (an inline block must) and removes the recovery mode (a
// parallel node has none); the other fields left empty take the
// descriptor's value, else the default.
function ParallelBlock({ node, descriptorParallel, incomingMedia, set }: ParallelBlockProps) {
  const id = useId()
  const p = node.parallel
  const setField = <K extends keyof Parallel>(k: K, v: Parallel[K] | undefined) =>
    set((n) => (n.parallel ? { ...n, parallel: withField(n.parallel, k, v) } : n), 'merge')
  const toggle = (on: boolean) =>
    set((n) => {
      if (!on) return withField(n, 'parallel', undefined)
      return withField({ ...n, parallel: { maxReplicas: descriptorParallel?.maxReplicas ?? 2 } }, 'recovery', undefined)
    })
  const effective = !!p || !!descriptorParallel
  const warn = effective && !feedsParallel(incomingMedia)

  return (
    <Section title="Parallel">
      <div className="flex items-center gap-2">
        <Switch id={id} checked={!!p} onCheckedChange={toggle} />
        <Label htmlFor={id}>Parallel</Label>
      </div>
      {descriptorParallel && !p && (
        <Muted>{`The rill runs in parallel by itself, up to ${descriptorParallel.maxReplicas} replicas. Turn on to override its settings.`}</Muted>
      )}
      {warn && <Warning>{`The edge into this node carries ${incomingMedia}; a parallel node takes ${NDJSON_MEDIA_TYPE} records only.`}</Warning>}
      {p && (
        <div className="grid grid-cols-2 gap-3">
          <CheckedText
            label="Max replicas"
            value={String(p.maxReplicas ?? '')}
            check={(t) => (wholeNumber(t, 1, 64) === null ? 'A whole number from 1 to 64.' : '')}
            normalize={(t) => String(Number(t.trim()))}
            onChange={(t) => setField('maxReplicas', Number(t.trim()))}
          />
          <CheckedText
            label="Drain seconds"
            value={p.drainSeconds === undefined ? '' : String(p.drainSeconds)}
            placeholder="30"
            check={(t) => (t.trim() === '' || wholeNumber(t, 0, 3600) !== null ? '' : 'A whole number from 0 to 3600.')}
            normalize={(t) => (t.trim() === '' ? '' : String(Number(t.trim())))}
            onChange={(t) => setField('drainSeconds', t.trim() === '' ? undefined : Number(t.trim()))}
          />
          <CheckedText
            label="Batch bytes"
            value={p.batchBytes ?? ''}
            placeholder="1Mi"
            check={(t) => {
              if (t.trim() === '') return ''
              const v = quantityValue(t.trim())
              return v !== null && v >= minBatch && v <= maxBatch ? '' : 'A size from 4Ki to 64Mi, such as 1Mi.'
            }}
            normalize={(t) => t.trim()}
            onChange={(t) => setField('batchBytes', t.trim() || undefined)}
          />
          <CheckedText
            label="Scale at backlog"
            value={p.scaleAtBacklog ?? ''}
            placeholder="16 × batch bytes"
            check={(t) => {
              if (t.trim() === '') return ''
              const v = quantityValue(t.trim())
              if (v === null) return notQuantity
              const batch = p.batchBytes ? quantityValue(p.batchBytes) : null
              return batch !== null && v < batch ? 'At least the batch bytes.' : ''
            }}
            normalize={(t) => t.trim()}
            onChange={(t) => setField('scaleAtBacklog', t.trim() || undefined)}
          />
          <CheckedText
            label="Batch timeout"
            value={p.batchTimeout ?? ''}
            placeholder="0"
            check={(t) => (t.trim() === '' || (t.trim().length <= 64 && durationRe.test(t.trim())) ? '' : 'A duration such as 90s, 5m or 1h30m; 0 for no limit.')}
            normalize={(t) => t.trim()}
            onChange={(t) => setField('batchTimeout', t.trim() || undefined)}
          />
          <LabelledSelect
            label="Process"
            value={p.process ?? unset}
            choices={[[unset, 'Default'], ...withCurrent(processModes, p.process).map((m): SelectChoice => [m, m])]}
            onChange={(v) => setField('process', v === unset ? undefined : v)}
          />
          <LabelledSelect
            label="Announces ready"
            value={p.announcesReady === undefined ? unset : String(p.announcesReady)}
            choices={[
              [unset, 'Default'],
              ['true', 'Yes'],
              ['false', 'No'],
            ]}
            onChange={(v) => setField('announcesReady', v === unset ? undefined : v === 'true')}
            hint="Only with process worker."
          />
        </div>
      )}
    </Section>
  )
}
