// QueueDialog creates a Queue in an environment's Bundle, or edits one the
// Bundle holds. Every field follows api/v1alpha1/queue_types.go: its
// limits, its defaults (a field left empty is left out, so the CRD's
// default applies) and its duration pattern.
import { useQueryClient } from '@tanstack/react-query'
import { useState, type FormEvent } from 'react'
import { ApiError } from '../../lib/api'
import { dnsLabelProblem, durationProblem, durationSeconds } from '../../lib/names'
import { bundleQuery, queueObjectOf, usePutQueue } from '../../lib/queries'
import type { BundleWriteResult, QueueObject, QueueSpec } from '../../lib/types'
import { CheckedText, LabelledSelect, Section, unset, type SelectChoice } from '../editor/panelFields'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'

export const queueApiVersion = 'runnel.stream/v1alpha1'

// wholeProblem checks a whole number from min to max; "" when text is one
// (or empty).
function wholeProblem(min: number, max: number) {
  return (text: string): string => {
    if (text === '') return ''
    if (!/^[0-9]+$/.test(text)) return `A whole number, ${min} to ${max}.`
    const n = Number(text)
    if (n < min) return `At least ${min}.`
    if (n > max) return `At most ${max}.`
    return ''
  }
}

// The text fields of the form, each a spec field (backoff min and max
// are retryBackoff's).
type FieldKey = 'maxConcurrent' | 'maxAttempts' | 'maxRestarts' | 'itemTimeout' | 'min' | 'max' | 'keepFinished' | 'keepRuns'

interface FieldDef {
  label: string
  check: (text: string) => string
  // The CRD's default, shown while the field is empty.
  placeholder: string
  hint: string
}

const fields: Record<FieldKey, FieldDef> = {
  maxConcurrent: { label: 'Max concurrent', check: wholeProblem(0, 1000), placeholder: '1', hint: 'Runs in progress at once. Default 1; 0 to 1000.' },
  maxAttempts: { label: 'Max attempts', check: wholeProblem(1, 100), placeholder: '3', hint: 'Runs an item gets before it is set aside. Default 3; 1 to 100.' },
  maxRestarts: {
    label: 'Max restarts',
    check: wholeProblem(0, 1000),
    placeholder: '3',
    hint: 'Copied to every run: restarts allowed per node inside one run. Default 3; 0 to 1000.',
  },
  itemTimeout: {
    label: 'Item timeout',
    check: durationProblem,
    placeholder: '0s',
    hint: 'A run older than this is cancelled and counts as a failed attempt. Default 0s, no limit.',
  },
  min: { label: 'Backoff min', check: durationProblem, placeholder: '10s', hint: 'The wait after the first failure, doubled per failure. Default 10s.' },
  max: { label: 'Backoff max', check: durationProblem, placeholder: '10m', hint: 'The longest wait. Default 10m.' },
  keepFinished: { label: 'Keep finished items', check: durationProblem, placeholder: '720h', hint: 'How long a done, failed or dropped item is remembered. Default 720h.' },
  keepRuns: { label: 'Keep runs', check: durationProblem, placeholder: '24h', hint: 'How long the run of a finished attempt is kept. Default 24h.' },
}

const numberKeys = ['maxConcurrent', 'maxAttempts', 'maxRestarts'] as const
const durationKeys = ['itemTimeout', 'keepFinished', 'keepRuns'] as const

type Texts = Record<FieldKey, string>

// asText is a stored value as the form shows it; "" when there is none.
// A value of the wrong type shows as its JSON text, which the field's
// check then refuses.
function asText(v: unknown): string {
  if (v === undefined || v === null) return ''
  if (typeof v === 'string') return v
  if (typeof v === 'number' || typeof v === 'boolean') return String(v)
  return JSON.stringify(v)
}

// storedProblems are the problems of the texts a dialog opens with (a
// stored value out of range, or of the wrong type).
function storedProblems(t: Texts): Partial<Record<FieldKey, string>> {
  const out: Partial<Record<FieldKey, string>> = {}
  for (const k of Object.keys(fields) as FieldKey[]) {
    const p = fields[k].check(t[k])
    if (p) out[k] = p
  }
  return out
}

function textsOf(spec: QueueSpec): Texts {
  const b = spec.retryBackoff ?? {}
  return {
    maxConcurrent: asText(spec.maxConcurrent),
    maxAttempts: asText(spec.maxAttempts),
    maxRestarts: asText(spec.maxRestarts),
    itemTimeout: asText(spec.itemTimeout),
    min: asText(b.min),
    max: asText(b.max),
    keepFinished: asText(spec.keepFinished),
    keepRuns: asText(spec.keepRuns),
  }
}

// specOf is stored with the form's values: a field left empty is taken
// out, every field the form does not know is kept.
export function specOf(stored: QueueSpec, pipeline: string, t: Texts): QueueSpec {
  const spec: QueueSpec = { ...stored }
  if (pipeline) spec.pipelineRef = { ...stored.pipelineRef, name: pipeline }
  else delete spec.pipelineRef
  for (const k of numberKeys) {
    if (t[k] === '') delete spec[k]
    else spec[k] = Number(t[k])
  }
  for (const k of durationKeys) {
    if (t[k] === '') delete spec[k]
    else spec[k] = t[k]
  }
  const backoff = { ...stored.retryBackoff }
  for (const k of ['min', 'max'] as const) {
    if (t[k] === '') delete backoff[k]
    else backoff[k] = t[k]
  }
  if (Object.keys(backoff).length > 0) spec.retryBackoff = backoff
  else delete spec.retryBackoff
  return spec
}

// backoffProblem is the CRD's rule that retryBackoff.max is not less than
// min, each empty one taking its default; "" when it holds or a value is
// not a duration (its own field says so).
function backoffProblem(t: Texts): string {
  const min = t.min || fields.min.placeholder
  const max = t.max || fields.max.placeholder
  if (durationProblem(min) || durationProblem(max)) return ''
  if (durationSeconds(max) >= durationSeconds(min)) return ''
  const defaults = !t.min || !t.max ? ' (an empty min is 10s, an empty max 10m)' : ''
  return `Backoff max must not be less than min${defaults}.`
}

// mayNotHaveApplied reports whether a failed save may still have been
// written: the wait ran out (504) or the console was not reached.
function mayNotHaveApplied(e: unknown): boolean {
  return e instanceof ApiError && (e.status === 504 || e.status === 0)
}

interface QueueDialogProps {
  project: string
  env: string
  // The Queue to edit, as the Bundle holds it; none to create one.
  queue?: QueueObject
  // The names of the environment's queues, which a new one cannot take.
  existing: string[]
  // The names of the environment's pipelines.
  pipelines: string[]
  onClose: () => void
  // Called once a save has been applied, before onClose.
  onSaved: (name: string, res: BundleWriteResult) => void
}

export function QueueDialog({ project, env, queue, existing, pipelines, onClose, onSaved }: QueueDialogProps) {
  const client = useQueryClient()
  const put = usePutQueue()
  const stored = queue?.spec ?? {}
  const [name, setName] = useState(queue?.metadata.name ?? '')
  const [pipeline, setPipeline] = useState(asText(stored.pipelineRef?.name))
  const [texts, setTexts] = useState<Texts>(() => textsOf(stored))
  // The problems of the stored values, each shown until its field is
  // edited (the field then shows its own).
  const [opened, setOpened] = useState(() => storedProblems(textsOf(stored)))
  // The fields whose text does not pass its check (the text the form
  // holds is then the last that did, or the stored one).
  const [bad, setBad] = useState<Partial<Record<string, boolean>>>(() => Object.fromEntries(Object.keys(opened).map((k) => [k, true])))
  const [error, setError] = useState('')
  const [saving, setSaving] = useState(false)
  // Set once this dialog's own write of a new queue reached the Bundle:
  // the queue is then its own, and the name cannot change.
  const [written, setWritten] = useState(false)
  // Set when a save of a new queue could not reach the console: it may
  // have been written all the same.
  const [unsure, setUnsure] = useState(false)

  const creating = !queue && !written
  const nameProblem = (n: string) => {
    if (n === '') return 'A queue needs a name.'
    return dnsLabelProblem(n) || (existing.includes(n) ? `${env} already has a queue named ${n}.` : '')
  }
  const checked = (key: string, check: (t: string) => string) => (t: string) => {
    const p = check(t)
    setBad((b) => (!!b[key] === !!p ? b : { ...b, [key]: !!p }))
    setOpened((o) => (key in o ? Object.fromEntries(Object.entries(o).filter(([k]) => k !== key)) : o))
    return p
  }

  // The name the form holds passed its check when typed, but the list of
  // queues was read again since (a create whose answer was lost, say) and
  // has it now: the field says so, as Save is off for it.
  const nameTaken = creating && name !== '' && existing.includes(name) ? `${env} already has a queue named ${name}.` : ''

  const crossProblem = backoffProblem(texts)
  const blocked = Object.values(bad).some(Boolean) || !!crossProblem || (creating && !!nameProblem(name))

  const choices: SelectChoice[] = [[unset, 'None (items wait)'], ...pipelines.map((p): SelectChoice => [p, p])]
  if (pipeline && !pipelines.includes(pipeline)) choices.push([pipeline, `${pipeline} (not found)`])

  const save = async (e: FormEvent) => {
    e.preventDefault()
    if (saving || blocked) return
    setSaving(true)
    setError('')
    try {
      if (creating) {
        if (existing.includes(name)) {
          setError(`${env} already has a queue named ${name}.`)
          return
        }
        const b = await client.fetchQuery({ ...bundleQuery(project, env), staleTime: 0 })
        if (queueObjectOf(b, name)) {
          if (unsure) {
            setError(`A queue named "${name}" is in the bundle now, perhaps from your earlier save; it was not replaced.`)
            return
          }
          setError(`A queue named ${name} was added to the bundle meanwhile; it was not replaced. Close this and edit that queue instead.`)
          return
        }
      }
      const object: QueueObject = {
        ...queue,
        apiVersion: queue?.apiVersion ?? queueApiVersion,
        kind: 'Queue',
        metadata: queue ? queue.metadata : { name },
        spec: specOf(stored, pipeline, texts),
      }
      let res: BundleWriteResult
      try {
        res = await put.mutateAsync({ project, env, object })
      } catch (err) {
        if (err instanceof ApiError && err.status === 504) setWritten(true)
        if (err instanceof ApiError && err.status === 0) setUnsure(true)
        throw err
      }
      setWritten(true)
      if (!res.applied) {
        setError(`Not applied: ${res.message || 'the applier gave no reason.'}`)
        return
      }
      onSaved(name, res)
      onClose()
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err)
      setError(mayNotHaveApplied(err) ? `The change may not have been applied: ${msg}` : msg)
    } finally {
      setSaving(false)
    }
  }

  const text = (key: FieldKey, note?: string) => {
    const f = fields[key]
    return (
      <CheckedText
        label={f.label}
        value={texts[key]}
        onChange={(t) => setTexts((x) => ({ ...x, [key]: t }))}
        check={checked(key, f.check)}
        placeholder={f.placeholder}
        hint={
          <>
            {opened[key] && <span className="text-destructive">{opened[key]} </span>}
            {f.hint}
            {note && <> <span>{note}</span></>}
          </>
        }
        disabled={saving}
      />
    )
  }

  return (
    <Dialog open onOpenChange={(o) => !o && !saving && onClose()}>
      <DialogContent className="max-h-[90vh] max-w-xl overflow-y-auto">
        <form onSubmit={(e) => void save(e)} className="grid gap-5">
          <DialogHeader>
            <DialogTitle>{queue ? `Edit queue ${queue.metadata.name}` : 'New queue'}</DialogTitle>
            <DialogDescription>
              Each item pushed to the queue starts a run of its pipeline. Empty fields take their defaults. A change applies to attempts that start after it.
            </DialogDescription>
          </DialogHeader>

          <Section title="Queue">
            <CheckedText
              label="Name"
              value={name}
              onChange={setName}
              check={creating ? checked('name', nameProblem) : undefined}
              hint={nameTaken ? <span className="text-destructive">{nameTaken}</span> : undefined}
              placeholder="videos"
              disabled={!creating || saving}
            />
            <LabelledSelect
              label="Pipeline"
              value={pipeline || unset}
              choices={choices}
              onChange={(v) => setPipeline(v === unset ? '' : v)}
              disabled={saving}
              mono
              hint="Every item starts a run of this pipeline. With none, items wait until one is set."
            />
          </Section>

          <Section title="Runs">
            <div className="grid gap-3 sm:grid-cols-2">
              {text('maxConcurrent', texts.maxConcurrent !== '' && Number(texts.maxConcurrent) === 0 ? '0 pauses the queue.' : undefined)}
              {text('maxAttempts')}
              {text('itemTimeout')}
              {text('maxRestarts')}
            </div>
          </Section>

          <Section title="Retry backoff">
            <div className="grid gap-3 sm:grid-cols-2">
              {text('min')}
              {text('max')}
            </div>
            {crossProblem && <p className="text-[11px] text-destructive">{crossProblem}</p>}
          </Section>

          <Section title="Retention">
            <div className="grid gap-3 sm:grid-cols-2">
              {text('keepFinished')}
              {text('keepRuns')}
            </div>
          </Section>

          {error && (
            <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
              {error}
            </p>
          )}
          <DialogFooter>
            <Button variant="outline" type="button" onClick={onClose} disabled={saving}>
              Cancel
            </Button>
            <Button type="submit" disabled={saving || blocked}>
              Save
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}
