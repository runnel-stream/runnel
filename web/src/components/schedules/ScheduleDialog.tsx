// ScheduleDialog creates a Schedule in an environment's Bundle, or edits
// one the Bundle holds. Every field follows api/v1alpha1/schedule_types.go:
// its limits and its defaults (a field left empty is left out, so the
// CRD's default applies). The cron is checked by the console, not here:
// its preview under the field shows the next fire times or the
// operator's message.
import { useQueryClient } from '@tanstack/react-query'
import { useEffect, useId, useMemo, useState, type FormEvent, type ReactNode } from 'react'
import { ApiError } from '../../lib/api'
import { parseTyped } from '../../lib/json'
import { dnsLabelProblem, durationProblem, durationSeconds } from '../../lib/names'
import { bundleQuery, scheduleObjectOf, usePutSchedule, useSchedulePreview } from '../../lib/queries'
import { timeZoneChoices, zonedTime } from '../../lib/schedule'
import type { BundleWriteResult, ScheduleObject, ScheduleSpec } from '../../lib/types'
import { JsonEditor } from '../common/JsonEditor'
import { CheckedText, LabelledSelect, Section, type SelectChoice } from '../editor/panelFields'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../ui/dialog'
import { Input } from '../ui/input'
import { Label } from '../ui/label'
import { Switch } from '../ui/switch'

export const scheduleApiVersion = 'runnel.stream/v1alpha1'

// How long the dialog waits after the last change of the cron or the
// time zone before it asks for a preview.
export const PREVIEW_DEBOUNCE_MS = 300

// startingDeadlineProblem is the CRD's rule for startingDeadline: a
// duration from 1m to 24h; "" when text is one (or empty).
export function startingDeadlineProblem(text: string): string {
  const p = durationProblem(text)
  if (p || text === '') return p
  const s = durationSeconds(text)
  if (s < 60) return 'At least 1m.'
  if (s > 24 * 3600) return 'At most 24h.'
  return ''
}

// maxRestartsProblem: a whole number from 0 to 1000.
function maxRestartsProblem(text: string): string {
  if (text === '') return ''
  if (!/^[0-9]+$/.test(text)) return 'A whole number, 0 to 1000.'
  if (Number(text) > 1000) return 'At most 1000.'
  return ''
}

// paramsProblem: the params are a JSON object, or empty.
function paramsProblem(text: string): string {
  if (text.trim() === '') return ''
  const r = parseTyped(text)
  if (!r.ok) return r.error
  const v = r.value
  return typeof v === 'object' && v !== null && !Array.isArray(v) ? '' : 'Params must be a JSON object.'
}

// asText is a stored value as the form shows it; "" when there is none. A
// value of the wrong type shows as its JSON text, which the field's check
// then refuses.
function asText(v: unknown): string {
  if (v === undefined || v === null) return ''
  if (typeof v === 'string') return v
  if (typeof v === 'number' || typeof v === 'boolean') return String(v)
  return JSON.stringify(v)
}

// The form's values, as text where the field is text.
export interface ScheduleForm {
  pipeline: string
  cron: string
  timeZone: string
  params: string
  overlap: string
  startingDeadline: string
  maxRestarts: string
  suspend: boolean
}

function formOf(spec: ScheduleSpec): ScheduleForm {
  return {
    pipeline: asText(spec.pipelineRef?.name),
    cron: asText(spec.cron),
    timeZone: asText(spec.timeZone),
    params: spec.params === undefined || spec.params === null ? '' : JSON.stringify(spec.params, null, 2),
    overlap: typeof spec.overlap === 'string' ? spec.overlap : '',
    startingDeadline: asText(spec.startingDeadline),
    maxRestarts: asText(spec.maxRestarts),
    suspend: spec.suspend === true,
  }
}

// specOf is stored with the form's values: a field left empty is taken
// out, every field the form does not know is kept. overlap is written
// when it is Allow or the stored spec had one; suspend only when on.
export function specOf(stored: ScheduleSpec, f: ScheduleForm): ScheduleSpec {
  const spec: ScheduleSpec = { ...stored }
  const set = <K extends keyof ScheduleSpec>(k: K, v: ScheduleSpec[K] | undefined) => {
    if (v === undefined) delete spec[k]
    else spec[k] = v
  }
  set('pipelineRef', f.pipeline ? { ...stored.pipelineRef, name: f.pipeline } : undefined)
  set('cron', f.cron.trim() || undefined)
  set('timeZone', f.timeZone.trim() || undefined)
  set('params', f.params.trim() ? (JSON.parse(f.params) as Record<string, unknown>) : undefined)
  const overlap = f.overlap || 'Skip'
  set('overlap', overlap !== 'Skip' || stored.overlap !== undefined ? overlap : undefined)
  set('startingDeadline', f.startingDeadline || undefined)
  set('maxRestarts', f.maxRestarts === '' ? undefined : Number(f.maxRestarts))
  set('suspend', f.suspend ? true : undefined)
  return spec
}

// useDebouncedAsk is the cron and time zone, PREVIEW_DEBOUNCE_MS after
// the last change of either.
function useDebouncedAsk(cron: string, timeZone: string): { cron: string; timeZone: string } {
  const [v, setV] = useState({ cron, timeZone })
  useEffect(() => {
    const t = setTimeout(() => setV((old) => (old.cron === cron && old.timeZone === timeZone ? old : { cron, timeZone })), PREVIEW_DEBOUNCE_MS)
    return () => clearTimeout(t)
  }, [cron, timeZone])
  return v
}

// zoneRefusal reports whether a preview's refusal is of the time zone
// (internal/schedule's "unknown time zone …"), not of the cron.
function zoneRefusal(message: string): boolean {
  return /^unknown time zone\b/.test(message)
}

// mayNotHaveApplied reports whether a failed save may still have been
// written: the wait ran out (504) or the console was not reached.
function mayNotHaveApplied(e: unknown): boolean {
  return e instanceof ApiError && (e.status === 504 || e.status === 0)
}

interface ScheduleDialogProps {
  project: string
  env: string
  // The Schedule to edit, as the Bundle holds it; none to create one.
  schedule?: ScheduleObject
  // The object revision of schedule when it was read: an edit is written
  // only if the stored object still has it (If-Match).
  revision?: string
  // The names of the environment's schedules, which a new one cannot take.
  existing: string[]
  // The names of the environment's pipelines.
  pipelines: string[]
  onClose: () => void
  // Called once a save has been applied, before onClose.
  onSaved: (name: string, res: BundleWriteResult) => void
}

export function ScheduleDialog({ project, env, schedule, revision: openedRevision, existing, pipelines, onClose, onSaved }: ScheduleDialogProps) {
  const client = useQueryClient()
  const put = usePutSchedule()
  const stored = schedule?.spec ?? {}
  const [name, setName] = useState(schedule?.metadata.name ?? '')
  const [form, setForm] = useState<ScheduleForm>(() => formOf(stored))
  const [error, setError] = useState('')
  const [saving, setSaving] = useState(false)
  // Set once this dialog's own write of a new schedule reached the
  // Bundle: the schedule is then its own, and the name cannot change.
  const [written, setWritten] = useState(false)
  // Set when a save of a new schedule could not reach the console: it may
  // have been written all the same.
  const [unsure, setUnsure] = useState(false)
  // The revision an edit is written against: the one the dialog opened
  // with, then that of this dialog's own last write.
  const [revision, setRevision] = useState(openedRevision)
  // The text fields whose text does not pass its check (the form then
  // holds the last text that did, or the stored one); a stored value that
  // does not pass is flagged from the start.
  const [bad, setBad] = useState<Partial<Record<string, boolean>>>(() => ({
    startingDeadline: !!startingDeadlineProblem(asText(stored.startingDeadline)),
    maxRestarts: !!maxRestartsProblem(asText(stored.maxRestarts)),
  }))
  const checked = (key: string, check: (t: string) => string) => (t: string) => {
    const p = check(t)
    setBad((b) => (!!b[key] === !!p ? b : { ...b, [key]: !!p }))
    return p
  }
  const zones = useMemo(timeZoneChoices, [])
  const ids = useId()

  const creating = !schedule && !written
  const nameProblem = (n: string) => {
    if (n === '') return 'A schedule needs a name.'
    return dnsLabelProblem(n) || (existing.includes(n) ? `${env} already has a schedule named ${n}.` : '')
  }
  const nameTaken = creating && name !== '' && existing.includes(name) ? `${env} already has a schedule named ${name}.` : ''

  const set = <K extends keyof ScheduleForm>(k: K, v: ScheduleForm[K]) => setForm((f) => ({ ...f, [k]: v }))

  // The preview of what the form holds, once typing pauses.
  const cron = form.cron.trim()
  const timeZone = form.timeZone.trim()
  const asked = useDebouncedAsk(cron, timeZone)
  const preview = useSchedulePreview(asked.cron, asked.timeZone)
  const previewError = preview.data && 'error' in preview.data ? preview.data.error : ''
  const previewTimes = preview.data && 'times' in preview.data ? preview.data.times : null
  const zoneError = zoneRefusal(previewError) ? previewError : ''
  const cronError = zoneError ? '' : previewError
  // The preview is not yet of what the form holds: typing has not paused,
  // or its answer has not come back.
  const previewBehind = asked.cron !== cron || asked.timeZone !== timeZone || preview.isFetching

  const paramsBad = paramsProblem(form.params)
  const blocked =
    Object.values(bad).some(Boolean) ||
    !!paramsBad ||
    (creating && !!nameProblem(name)) ||
    !form.pipeline ||
    cron === '' ||
    !!previewError ||
    previewBehind

  const pipelineChoices: SelectChoice[] = pipelines.map((p): SelectChoice => [p, p])
  if (form.pipeline && !pipelines.includes(form.pipeline)) pipelineChoices.push([form.pipeline, `${form.pipeline} (not found)`])

  const save = async (e: FormEvent) => {
    e.preventDefault()
    if (saving || blocked) return
    setSaving(true)
    setError('')
    try {
      if (creating) {
        if (existing.includes(name)) {
          setError(`${env} already has a schedule named ${name}.`)
          return
        }
        const b = await client.fetchQuery({ ...bundleQuery(project, env), staleTime: 0 })
        if (scheduleObjectOf(b, name)) {
          if (unsure) {
            setError(`A schedule named "${name}" is in the bundle now, perhaps from your earlier save; it was not replaced.`)
            return
          }
          setError(`A schedule named ${name} was added to the bundle meanwhile; it was not replaced. Close this and edit that schedule instead.`)
          return
        }
      }
      const object: ScheduleObject = {
        ...schedule,
        apiVersion: schedule?.apiVersion ?? scheduleApiVersion,
        kind: 'Schedule',
        metadata: schedule ? schedule.metadata : { name },
        spec: specOf(stored, form),
      }
      let res: BundleWriteResult
      try {
        // A new schedule is written only if none of its name is stored
        // (If-None-Match: *); an edit, or a save after this dialog's own
        // write, only if the stored object still has the revision known.
        res = await put.mutateAsync({ project, env, object, precondition: creating ? null : revision })
      } catch (err) {
        if (err instanceof ApiError && err.status === 412 && creating) {
          setError(
            unsure
              ? `A schedule named "${name}" is in the bundle now, perhaps from your earlier save; it was not replaced.`
              : `A schedule named ${name} was added to the bundle meanwhile; it was not replaced. Close this and edit that schedule instead.`,
          )
          return
        }
        if (err instanceof ApiError && err.status === 412) {
          setError(`Schedule ${schedule?.metadata.name ?? name} changed elsewhere; close and reopen it to edit what is stored now.`)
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

  const tzId = `${ids}-tz`
  const paramsHint = `${ids}-params`
  return (
    <Dialog open onOpenChange={(o) => !o && !saving && onClose()}>
      <DialogContent className="max-h-[90vh] max-w-xl overflow-y-auto">
        <form onSubmit={(e) => void save(e)} className="grid gap-5">
          <DialogHeader>
            <DialogTitle>{schedule ? `Edit schedule ${schedule.metadata.name}` : 'New schedule'}</DialogTitle>
            <DialogDescription>
              Starts a run of its pipeline at each time of its cron, in its time zone. Empty fields take their defaults. A change of the cron or the
              time zone never fires for a time before it.
            </DialogDescription>
          </DialogHeader>

          <Section title="Schedule">
            <CheckedText
              label="Name"
              value={name}
              onChange={setName}
              check={creating ? checked('name', nameProblem) : undefined}
              hint={nameTaken ? <span className="text-destructive">{nameTaken}</span> : undefined}
              placeholder="nightly"
              disabled={!creating || saving}
            />
            <LabelledSelect
              label="Pipeline"
              value={form.pipeline}
              choices={pipelineChoices}
              onChange={(v) => set('pipeline', v)}
              placeholder="Choose a pipeline"
              disabled={saving}
              mono
              hint="Every fire starts a run of this pipeline."
            />
          </Section>

          <Section title="When">
            <div className="grid gap-3 sm:grid-cols-2">
              <CheckedText
                label="Cron"
                value={form.cron}
                onChange={(t) => set('cron', t)}
                placeholder="0 2 * * *"
                hint={
                  cronError ? (
                    <span className="text-destructive">{cronError}</span>
                  ) : (
                    'Five fields: minute, hour, day of month, month, day of week.'
                  )
                }
                disabled={saving}
              />
              <div className="grid gap-1.5">
                <Label htmlFor={tzId}>Time zone</Label>
                <Input
                  id={tzId}
                  value={form.timeZone}
                  onChange={(e) => set('timeZone', e.target.value)}
                  list={zones.length > 0 ? `${tzId}-list` : undefined}
                  placeholder="UTC"
                  className="h-8 font-mono text-xs"
                  spellCheck={false}
                  autoComplete="off"
                  disabled={saving}
                  aria-invalid={zoneError ? true : undefined}
                  aria-describedby={zoneError ? `${tzId}-e ${tzId}-h` : `${tzId}-h`}
                />
                {zones.length > 0 && (
                  <datalist id={`${tzId}-list`}>
                    {zones.map((z) => (
                      <option key={z} value={z} />
                    ))}
                  </datalist>
                )}
                {zoneError && (
                  <p id={`${tzId}-e`} className="text-[11px] text-destructive">
                    {zoneError}
                  </p>
                )}
                <p id={`${tzId}-h`} className="text-[11px] text-muted-foreground">
                  An IANA name such as Europe/Berlin. Default UTC.
                </p>
              </div>
            </div>
            <div aria-live="polite">
              <Preview cron={asked.cron} pending={preview.isFetching} times={previewTimes} failure={preview.isError ? preview.error.message : ''} timeZone={asked.timeZone} />
            </div>
          </Section>

          <Section title="Runs">
            <div className="grid gap-1.5">
              <JsonEditor
                label="Params (JSON)"
                value={form.params}
                onChange={(t) => set('params', t)}
                minHeight="5rem"
                invalid={!!paramsBad}
                describedBy={paramsHint}
              />
              <p id={paramsHint} className={cn('whitespace-pre-wrap break-words text-[11px]', paramsBad ? 'text-destructive' : 'text-muted-foreground')}>
                {paramsBad || 'A JSON object passed to every run; empty for none.'}
              </p>
            </div>
            <div className="grid gap-3 sm:grid-cols-2">
              <LabelledSelect
                label="Overlap"
                value={form.overlap || 'Skip'}
                choices={[
                  ['Skip', 'Skip'],
                  ['Allow', 'Allow'],
                ]}
                onChange={(v) => set('overlap', v)}
                disabled={saving}
                hint="Skip: no new run while the last one has not ended. Default Skip."
              />
              <CheckedText
                label="Starting deadline"
                value={form.startingDeadline}
                onChange={(t) => set('startingDeadline', t)}
                check={checked('startingDeadline', startingDeadlineProblem)}
                placeholder="10m"
                hint={<Hint stored={startingDeadlineProblem(form.startingDeadline)}>A fire later than this is skipped. Default 10m; 1m to 24h.</Hint>}
                disabled={saving}
              />
              <CheckedText
                label="Max restarts"
                value={form.maxRestarts}
                onChange={(t) => set('maxRestarts', t)}
                check={checked('maxRestarts', maxRestartsProblem)}
                placeholder="3"
                hint={<Hint stored={maxRestartsProblem(form.maxRestarts)}>Copied to every run: restarts allowed per node inside one run. 0 to 1000.</Hint>}
                disabled={saving}
              />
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
              <span id={`${ids}-suspend-h`} className="text-[11px] text-muted-foreground">Nothing fires while paused; resuming does not catch up.</span>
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

// Hint is a field's hint, after the problem of a stored value the field
// has not replaced yet (a value of the wrong type or out of range).
function Hint({ stored, children }: { stored: string; children: ReactNode }) {
  return (
    <>
      {stored && <span className="text-destructive">{stored} </span>}
      {children}
    </>
  )
}

// Preview lists the next fire times the console computed, in the zone
// they were asked for. A refusal shows under the cron or time zone field
// instead.
function Preview({ cron, pending, times, failure, timeZone }: { cron: string; pending: boolean; times: string[] | null; failure: string; timeZone: string }) {
  if (cron === '') return null
  if (failure) return <p className="text-[11px] text-muted-foreground">The preview cannot be read: {failure}</p>
  if (!times) return pending ? <p className="text-[11px] text-muted-foreground">Reading the next fire times…</p> : null
  return (
    <div className="grid gap-1">
      <p className="text-[11px] font-medium text-muted-foreground">Next fire times</p>
      <ul aria-label="Next fire times" className="grid gap-0.5 font-mono text-xs tabular-nums">
        {times.map((t) => (
          <li key={t}>{zonedTime(t, timeZone)}</li>
        ))}
      </ul>
    </div>
  )
}
