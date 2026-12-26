// NotifierDialog creates a Notifier in an environment's Bundle, or edits
// one the Bundle holds. Every field follows api/v1alpha1/notifier_types.go:
// its limits and its defaults (a field left empty is left out, so the
// CRD's default applies). No field takes a webhook URL or a signing key:
// the Notifier names a Secret set on the Secrets tab, and the keys in it.
import { useQueryClient } from '@tanstack/react-query'
import { useId, useState, type FormEvent, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { ApiError } from '../../lib/api'
import { dnsLabelProblem } from '../../lib/names'
import { bundleQuery, notifierObjectOf, seg, usePutNotifier, useSecrets } from '../../lib/queries'
import type { BundleWriteResult, NotifierObject, NotifierSpec } from '../../lib/types'
import { CheckedText, LabelledSelect, Section, type SelectChoice } from '../editor/panelFields'
import { Button } from '../ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { Input } from '../ui/input'
import { Label } from '../ui/label'
import { Switch } from '../ui/switch'

export const notifierApiVersion = 'runnel.stream/v1alpha1'

// The events a Notifier reports, in the order they are written, and the
// CRD's default.
export const notifierEvents = ['failed', 'succeeded'] as const
const defaultEvents = ['failed']

const eventLabels: Record<string, string> = { failed: 'Failed', succeeded: 'Succeeded' }

// secretKeyProblem is why text is not a key of a Secret; "" when it is
// one (or empty, the default). A URL, or anything with a "/" (so "://"
// too), is flagged first: it goes in the Secret, never in the Bundle.
export function secretKeyProblem(text: string): string {
  if (/^\s*https?:/i.test(text) || text.includes('/')) return 'Put the URL in the Secret, not here.'
  if (text === '') return ''
  if (text.length > 253) return 'At most 253 characters.'
  if (!/^[-._a-zA-Z0-9]+$/.test(text)) return 'Only letters, digits, "-", "_" and ".".'
  return ''
}

// The form's values, as text where the field is text.
export interface NotifierForm {
  events: string[]
  pipelines: string[]
  format: string
  secret: string
  urlKey: string
  signingKey: string
  suspend: boolean
}

function strings(v: unknown): string[] {
  return Array.isArray(v) ? v.filter((x): x is string => typeof x === 'string') : []
}

function text(v: unknown): string {
  return typeof v === 'string' ? v : ''
}

function formOf(spec: NotifierSpec): NotifierForm {
  return {
    events: spec.events === undefined ? defaultEvents : strings(spec.events),
    pipelines: strings(spec.pipelines),
    format: text(spec.format),
    secret: text(spec.secretRef?.name),
    urlKey: text(spec.secretRef?.urlKey),
    signingKey: text(spec.secretRef?.signingKey),
    suspend: spec.suspend === true,
  }
}

function sameList(a: string[], b: string[]): boolean {
  return a.length === b.length && a.every((x, i) => x === b[i])
}

// specOf is stored with the form's values: a field left empty is taken
// out, every field the form does not know is kept. events is written
// when it is not the default or the stored spec had it; the signing key
// only for format json; suspend only when on.
export function specOf(stored: NotifierSpec, f: NotifierForm): NotifierSpec {
  const spec: NotifierSpec = { ...stored }
  const set = <K extends keyof NotifierSpec>(k: K, v: NotifierSpec[K] | undefined) => {
    if (v === undefined) delete spec[k]
    else spec[k] = v
  }
  const events = notifierEvents.filter((e) => f.events.includes(e)) as string[]
  set('events', stored.events !== undefined || !sameList(events, defaultEvents) ? events : undefined)
  set('pipelines', f.pipelines.length > 0 ? f.pipelines : undefined)
  set('format', f.format || undefined)
  const ref: NonNullable<NotifierSpec['secretRef']> = { ...stored.secretRef, name: f.secret }
  if (f.urlKey) ref.urlKey = f.urlKey
  else delete ref.urlKey
  if (f.format === 'json' && f.signingKey) ref.signingKey = f.signingKey
  else delete ref.signingKey
  set('secretRef', ref)
  set('suspend', f.suspend ? true : undefined)
  return spec
}

// mayNotHaveApplied reports whether a failed save may still have been
// written: the wait ran out (504) or the console was not reached.
function mayNotHaveApplied(e: unknown): boolean {
  return e instanceof ApiError && (e.status === 504 || e.status === 0)
}

// keysNeeded says which keys the Secret must hold.
function keysNeeded(f: NotifierForm): string {
  const url = f.urlKey || 'url'
  if (f.format === 'json' && f.signingKey && !secretKeyProblem(f.signingKey)) return `The Secret needs the keys ${url} and ${f.signingKey}.`
  return `The Secret needs the key ${url}.`
}

interface NotifierDialogProps {
  project: string
  env: string
  // The Notifier to edit, as the Bundle holds it; none to create one.
  notifier?: NotifierObject
  // The object revision of notifier when it was read: an edit is written
  // only if the stored object still has it (If-Match).
  revision?: string
  // The names of the environment's notifiers, which a new one cannot take.
  existing: string[]
  // The names of the environment's pipelines.
  pipelines: string[]
  onClose: () => void
  // Called once a save has been applied, before onClose.
  onSaved: (name: string, res: BundleWriteResult) => void
}

export function NotifierDialog({ project, env, notifier, revision: openedRevision, existing, pipelines, onClose, onSaved }: NotifierDialogProps) {
  const client = useQueryClient()
  const put = usePutNotifier()
  const secrets = useSecrets(project, env)
  const stored = notifier?.spec ?? {}
  const [name, setName] = useState(notifier?.metadata.name ?? '')
  const [form, setForm] = useState<NotifierForm>(() => formOf(stored))
  const [error, setError] = useState('')
  const [saving, setSaving] = useState(false)
  // Set once this dialog's own write of a new notifier reached the
  // Bundle: the notifier is then its own, and the name cannot change.
  const [written, setWritten] = useState(false)
  // Set when a save of a new notifier could not reach the console: it may
  // have been written all the same.
  const [unsure, setUnsure] = useState(false)
  // The revision an edit is written against: the one the dialog opened
  // with, then that of this dialog's own last write.
  const [revision, setRevision] = useState(openedRevision)
  const [badName, setBadName] = useState(false)
  const ids = useId()

  const creating = !notifier && !written
  const nameProblem = (n: string) => {
    if (n === '') return 'A notifier needs a name.'
    return dnsLabelProblem(n) || (existing.includes(n) ? `${env} already has a notifier named ${n}.` : '')
  }
  const nameTaken = creating && name !== '' && existing.includes(name) ? `${env} already has a notifier named ${name}.` : ''

  const set = <K extends keyof NotifierForm>(k: K, v: NotifierForm[K]) => setForm((f) => ({ ...f, [k]: v }))
  const toggle = (k: 'events' | 'pipelines', v: string) => setForm((f) => ({ ...f, [k]: f[k].includes(v) ? f[k].filter((x) => x !== v) : [...f[k], v] }))

  const json = form.format === 'json'
  const urlKeyProblem = secretKeyProblem(form.urlKey)
  const signingKeyProblem = json ? secretKeyProblem(form.signingKey) : ''
  const noEvents = !notifierEvents.some((e) => form.events.includes(e))
  const blocked =
    (creating && (badName || !!nameProblem(name))) || !form.format || !form.secret || noEvents || !!urlKeyProblem || !!signingKeyProblem

  const names = secrets.data?.secrets ?? []
  const secretChoices: SelectChoice[] = names.map((s): SelectChoice => [s, s])
  if (form.secret && !names.includes(form.secret)) secretChoices.push([form.secret, secrets.isSuccess ? `${form.secret} (not found)` : form.secret])
  const formatChoices: SelectChoice[] = [
    ['slack', 'Slack'],
    ['json', 'JSON'],
  ]
  if (form.format && form.format !== 'slack' && form.format !== 'json') formatChoices.push([form.format, `${form.format} (unknown)`])
  const pipelineChoices = [...pipelines, ...form.pipelines.filter((p) => !pipelines.includes(p))]

  const save = async (e: FormEvent) => {
    e.preventDefault()
    if (saving || blocked) return
    setSaving(true)
    setError('')
    const meanwhile = unsure
      ? `A notifier named "${name}" is in the bundle now, perhaps from your earlier save; it was not replaced.`
      : `A notifier named ${name} was added to the bundle meanwhile; it was not replaced. Close this and edit that notifier instead.`
    try {
      if (creating) {
        if (existing.includes(name)) {
          setError(`${env} already has a notifier named ${name}.`)
          return
        }
        const b = await client.fetchQuery({ ...bundleQuery(project, env), staleTime: 0 })
        if (notifierObjectOf(b, name)) {
          setError(meanwhile)
          return
        }
      }
      const object: NotifierObject = {
        ...notifier,
        apiVersion: notifier?.apiVersion ?? notifierApiVersion,
        kind: 'Notifier',
        metadata: notifier ? notifier.metadata : { name },
        spec: specOf(stored, form),
      }
      let res: BundleWriteResult
      try {
        // A new notifier is written only if none of its name is stored
        // (If-None-Match: *); an edit, or a save after this dialog's own
        // write, only if the stored object still has the revision known.
        res = await put.mutateAsync({ project, env, object, precondition: creating ? null : revision })
      } catch (err) {
        if (err instanceof ApiError && err.status === 412 && creating) {
          setError(meanwhile)
          return
        }
        if (err instanceof ApiError && err.status === 412) {
          setError(`Notifier ${notifier?.metadata.name ?? name} changed elsewhere; close and reopen it to edit what is stored now.`)
          return
        }
        if (err instanceof ApiError && err.status === 504) {
          // The write stays; its answer carries the revision it got, so the
          // next save is checked against that, not the one it replaced.
          setWritten(true)
          const rev = (err.body as { objectRevision?: unknown } | undefined)?.objectRevision
          if (typeof rev === 'string' && rev) setRevision(rev)
        }
        if (err instanceof ApiError && err.status === 0) setUnsure(true)
        throw err
      }
      setWritten(true)
      if (res.objectRevision) setRevision(res.objectRevision)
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

  const secretsTab = `/projects/${seg(project)}/${seg(env)}?tab=secrets`
  return (
    <Dialog open onOpenChange={(o) => !o && !saving && onClose()}>
      <DialogContent className="max-h-[90vh] max-w-xl overflow-y-auto">
        <form onSubmit={(e) => void save(e)} className="grid gap-5">
          <DialogHeader>
            <DialogTitle>{notifier ? `Edit notifier ${notifier.metadata.name}` : 'New notifier'}</DialogTitle>
            <DialogDescription>
              Posts to a webhook when a run of this environment ends as chosen. The webhook URL is kept in a Secret, never here. Empty fields take
              their defaults.
            </DialogDescription>
          </DialogHeader>

          <Section title="Notifier">
            <CheckedText
              label="Name"
              value={name}
              onChange={setName}
              check={
                creating
                  ? (t) => {
                      const p = nameProblem(t)
                      setBadName(!!p)
                      return p
                    }
                  : undefined
              }
              hint={nameTaken ? <span className="text-destructive">{nameTaken}</span> : undefined}
              placeholder="ops"
              disabled={!creating || saving}
            />
            <LabelledSelect
              label="Format"
              value={form.format}
              choices={formatChoices}
              onChange={(v) => set('format', v)}
              placeholder="Choose a format"
              disabled={saving}
              hint="Slack: one line of text. JSON: the run's details; signed with HMAC-SHA256 when a signing key is set."
            />
          </Section>

          <Section title="When">
            <Checks legend="Events" hint={noEvents ? <span className="text-destructive">Check at least one event.</span> : 'A run a person cancels is never reported.'}>
              {notifierEvents.map((ev) => (
                <Check key={ev} id={`${ids}-ev-${ev}`} label={eventLabels[ev]} checked={form.events.includes(ev)} onToggle={() => toggle('events', ev)} disabled={saving} />
              ))}
            </Checks>
            <Checks legend="Pipelines" hint="None checked: every pipeline of the environment, those added later too.">
              {pipelineChoices.length === 0 && <span className="text-xs text-muted-foreground">This environment has no pipelines yet.</span>}
              {pipelineChoices.map((p) => (
                <Check
                  key={p}
                  id={`${ids}-p-${p}`}
                  label={pipelines.includes(p) ? p : `${p} (not found)`}
                  mono
                  checked={form.pipelines.includes(p)}
                  onToggle={() => toggle('pipelines', p)}
                  disabled={saving}
                />
              ))}
            </Checks>
          </Section>

          <Section title="Webhook">
            <LabelledSelect
              label="Secret"
              value={form.secret}
              choices={secretChoices}
              onChange={(v) => set('secret', v)}
              placeholder={secrets.isSuccess && names.length === 0 ? 'No Secrets in this environment' : 'Choose a Secret'}
              disabled={saving}
              mono
              hint={
                <>
                  {secrets.isError && 'The Secrets of this environment cannot be listed. '}
                  Create it on the{' '}
                  {/* A new tab, so this dialog and what is typed in it stay; the
                      Secrets are read again when this window has focus again. */}
                  <Link to={secretsTab} target="_blank" rel="noopener noreferrer" className="underline underline-offset-2 hover:text-foreground">
                    Secrets tab (opens in a new tab)
                  </Link>{' '}
                  with the webhook URL under the key below. {keysNeeded(form)}
                </>
              }
            />
            <div className="grid gap-3 sm:grid-cols-2">
              <KeyField label="URL key" value={form.urlKey} onChange={(t) => set('urlKey', t)} placeholder="url" hint="The key of the webhook URL in the Secret. Default url." disabled={saving} />
              {json && (
                <KeyField
                  label="Signing key"
                  value={form.signingKey}
                  onChange={(t) => set('signingKey', t)}
                  placeholder="signing-key"
                  hint="The key of the signing secret in the Secret; empty sends unsigned JSON."
                  disabled={saving}
                />
              )}
            </div>
            <div className="flex items-center gap-2">
              <Switch
                id={`${ids}-suspend`}
                checked={form.suspend}
                onCheckedChange={(c) => set('suspend', c)}
                disabled={saving}
                aria-describedby={`${ids}-suspend-h`}
              />
              <Label htmlFor={`${ids}-suspend`}>Paused</Label>
              <span id={`${ids}-suspend-h`} className="text-[11px] text-muted-foreground">Nothing is reported while paused; resuming does not catch up.</span>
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

// KeyField is a text field for a key of the Secret, checked as one; its
// text is the form's value as typed, so a flagged text stays in view and
// keeps Save off.
function KeyField({ label, value, onChange, placeholder, hint, disabled }: { label: string; value: string; onChange: (t: string) => void; placeholder: string; hint: string; disabled?: boolean }) {
  const id = useId()
  const problem = secretKeyProblem(value)
  const describedBy = [problem && `${id}-e`, `${id}-h`].filter(Boolean).join(' ')
  return (
    <div className="grid gap-1.5">
      <Label htmlFor={id}>{label}</Label>
      <Input
        id={id}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        placeholder={placeholder}
        disabled={disabled}
        spellCheck={false}
        autoComplete="off"
        aria-invalid={problem ? true : undefined}
        aria-describedby={describedBy}
        className="h-8 font-mono text-xs"
      />
      {problem && (
        <p id={`${id}-e`} className="text-[11px] text-destructive">
          {problem}
        </p>
      )}
      <p id={`${id}-h`} className="text-[11px] text-muted-foreground">
        {hint}
      </p>
    </div>
  )
}

// Checks is a group of checkboxes under a legend, with a hint below.
function Checks({ legend, hint, children }: { legend: string; hint: ReactNode; children: ReactNode }) {
  const id = useId()
  return (
    <fieldset className="grid gap-1.5" aria-describedby={`${id}-h`}>
      <legend className="mb-1.5 text-sm font-medium leading-none">{legend}</legend>
      <div className="flex flex-wrap gap-x-4 gap-y-1.5">{children}</div>
      <p id={`${id}-h`} className="text-[11px] text-muted-foreground">
        {hint}
      </p>
    </fieldset>
  )
}

function Check({ id, label, checked, onToggle, disabled, mono }: { id: string; label: string; checked: boolean; onToggle: () => void; disabled?: boolean; mono?: boolean }) {
  return (
    <div className="flex items-center gap-2 text-xs">
      <input id={id} type="checkbox" checked={checked} onChange={onToggle} disabled={disabled} className="h-3.5 w-3.5 accent-primary" />
      <label htmlFor={id} className={mono ? 'font-mono' : undefined}>
        {label}
      </label>
    </div>
  )
}
