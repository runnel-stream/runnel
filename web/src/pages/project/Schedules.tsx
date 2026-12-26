import { CalendarClock, Pause, Pencil, Play, Plus, Trash2, Zap } from 'lucide-react'
import { useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { ConfirmDialog } from '../../components/common/ConfirmDialog'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { PhaseBadge } from '../../components/common/PhaseBadge'
import { ScheduleDialog } from '../../components/schedules/ScheduleDialog'
import { Button } from '../../components/ui/button'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table'
import { useToast } from '../../components/ui/toast'
import { Tooltip } from '../../components/ui/tooltip'
import { ApiError, refusal } from '../../lib/api'
import { scheduleObjectOf, scheduleRevisionOf, seg, useBundle, useDeleteSchedule, usePutSchedule, useStartRun } from '../../lib/queries'
import { skipReasons, zonedTime } from '../../lib/schedule'
import type { BundleSpecView, BundleWriteResult, ScheduleObject, ScheduleView } from '../../lib/types'
import { EnvNotReady, isReady, useReadyEnv, type TabProps } from './envState'

// What the schedule dialog is open for, and the delete confirm; each holds
// the project and environment it was opened in (at), as on the Queues tab.
// An edit holds the object revision the Schedule had when Edit was
// clicked, so the dialog writes it only if it is still that object.
type Editing = { at: string; kind: 'new' } | { at: string; kind: 'edit'; schedule: ScheduleObject; revision?: string }
type Deleting = { at: string; name: string }

// Schedules lists the environment's Schedules with their next and last
// fire, pauses, resumes and runs one now, and creates, edits and deletes
// the Schedules its Bundle holds. A Schedule of the Bundle that is not
// live is listed after the live ones, marked Not applied.
export function Schedules({ project, env }: TabProps) {
  const view = useReadyEnv(project.name, env)
  const bundle = useBundle(isReady(env) ? project.name : undefined, env.name)
  const [editing, setEditing] = useState<Editing | null>(null)
  const [deleting, setDeleting] = useState<Deleting | null>(null)
  const { toast } = useToast()
  const at = `${project.name}/${env.name}`

  if (!isReady(env)) return <EnvNotReady env={env} />
  if (view.isPending) return <Loading label="Loading schedules…" />
  // A failed read again keeps what was read (and an open dialog): the
  // error replaces the page only when nothing was read.
  if (view.isError && !view.data) return <ErrorState title="Schedules cannot be read" error={view.error} onRetry={() => void view.refetch()} />

  const schedules = view.data.schedules ?? []
  const live = new Set(schedules.map((s) => s.name))
  const notLive = bundleSchedules(bundle.data).filter((s) => !live.has(s.metadata.name))
  const newButton = (
    <Button size="sm" className="h-7" onClick={() => setEditing({ at, kind: 'new' })}>
      <Plus />
      New schedule
    </Button>
  )
  const dialogs = (
    <>
      {editing?.at === at && (
        <ScheduleDialog
          project={project.name}
          env={env.name}
          schedule={editing.kind === 'edit' ? editing.schedule : undefined}
          revision={editing.kind === 'edit' ? editing.revision : undefined}
          existing={[...live, ...notLive.map((s) => s.metadata.name)]}
          pipelines={view.data.pipelines.map((p) => p.name)}
          onClose={() => setEditing(null)}
          onSaved={(name: string, res: BundleWriteResult) => toast({ title: `Schedule "${name}" saved in ${env.name}.`, description: res.message || undefined })}
        />
      )}
      {deleting?.at === at && <DeleteScheduleDialog project={project.name} env={env.name} name={deleting.name} onClose={() => setDeleting(null)} />}
    </>
  )
  if (schedules.length === 0 && notLive.length === 0) {
    return (
      <>
        <EmptyState icon={CalendarClock} title="No schedules" body={`Schedules applied to ${env.name} show here, with their next and last fire.`} action={newButton} />
        {dialogs}
      </>
    )
  }

  // What a row's actions act on: the Schedule as the Bundle holds it, or
  // why they cannot.
  const managed = (name: string): { schedule?: ScheduleObject; note?: string } => {
    if (bundle.isPending) return {}
    if (bundle.isError) return { note: 'The bundle cannot be read.' }
    const schedule = scheduleObjectOf(bundle.data, name)
    return schedule ? { schedule } : { note: "Not managed by this environment's bundle." }
  }
  const actions = (schedule: ScheduleObject | undefined) =>
    schedule
      ? {
          onEdit: () => setEditing({ at, kind: 'edit', schedule, revision: scheduleRevisionOf(bundle.data, schedule.metadata.name) }),
          onDelete: () => setDeleting({ at, name: schedule.metadata.name }),
        }
      : {}
  const applyMessage = (name: string) => view.data.bundle.objects.find((o) => o.kind === 'Schedule' && o.name === name)?.message ?? ''

  const total = schedules.length + notLive.length
  // The dialogs sit where they sit beside the empty state, so a dialog that
  // is open when the first row arrives keeps its state.
  return (
    <>
      <div className="space-y-3">
        <div className="flex items-center justify-between gap-2">
          <p className="text-xs text-muted-foreground">
            {total} {total === 1 ? 'schedule' : 'schedules'}. Each starts a run of its pipeline at the times of its cron, in its time zone.
          </p>
          {newButton}
        </div>
        <div className="rounded-lg border bg-card">
          <Table className="text-xs">
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Pipeline</TableHead>
                <TableHead>Schedule</TableHead>
                <TableHead>Next</TableHead>
                <TableHead>Last run</TableHead>
                <TableHead>State</TableHead>
                <TableHead>Last skip</TableHead>
                <TableHead className="w-0">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {schedules.map((s) => {
                const m = managed(s.name)
                return (
                  <ScheduleRow
                    key={s.name}
                    project={project.name}
                    env={env.name}
                    schedule={s}
                    stored={m.schedule}
                    revision={scheduleRevisionOf(bundle.data, s.name)}
                    note={m.note}
                    {...actions(m.schedule)}
                  />
                )
              })}
              {notLive.map((s) => (
                <NotAppliedRow key={s.metadata.name} schedule={s} message={applyMessage(s.metadata.name)} {...actions(s)} />
              ))}
            </TableBody>
          </Table>
        </div>
      </div>
      {dialogs}
    </>
  )
}

// bundleSchedules are the Schedules the Bundle holds, in its order.
function bundleSchedules(bundle: BundleSpecView | undefined): ScheduleObject[] {
  return (bundle?.objects ?? []).filter((o): o is ScheduleObject => {
    const name = (o as { metadata?: { name?: unknown } } | null)?.metadata?.name
    return typeof name === 'string' && scheduleObjectOf(bundle, name) === o
  })
}

// Explained is text with a longer message in a tooltip; the message is
// also in the page for screen readers.
function Explained({ children, message, className }: { children: ReactNode; message: string; className?: string }) {
  if (!message) return <span className={className}>{children}</span>
  return (
    <Tooltip label={<span className="block max-w-xs whitespace-pre-wrap break-words">{message}</span>}>
      <span tabIndex={0} className={`cursor-help underline decoration-dotted underline-offset-2 ${className ?? ''}`}>
        {children}
        <span className="sr-only">: {message}</span>
      </span>
    </Tooltip>
  )
}

// pipelineOf is the pipeline a stored Schedule names; "" when none.
function pipelineOf(stored: ScheduleObject | undefined): string {
  const p = stored?.spec?.pipelineRef?.name
  return typeof p === 'string' ? p : ''
}

// paramsOf is a stored Schedule's params when they are a JSON object.
function paramsOf(stored: ScheduleObject | undefined): Record<string, unknown> | undefined {
  const p = stored?.spec?.params
  return p && typeof p === 'object' && !Array.isArray(p) ? p : undefined
}

interface ScheduleRowProps {
  project: string
  env: string
  schedule: ScheduleView
  // The Schedule as the Bundle holds it, and its object revision.
  stored?: ScheduleObject
  revision?: string
  // Why the actions that write or run are off: no stored object.
  note?: string
  onEdit?: () => void
  onDelete?: () => void
}

function ScheduleRow({ project, env, schedule: s, stored, revision, note, onEdit, onDelete }: ScheduleRowProps) {
  const put = usePutSchedule()
  const start = useStartRun()
  const { toast } = useToast()
  const base = `/projects/${seg(project)}/${seg(env)}`

  // Pause or resume is decided by the stored object (what is written),
  // not by the applied state, which may lag behind it.
  const storedPaused = stored?.spec?.suspend === true
  // Pause or resume: the stored object with spec.suspend toggled, only if
  // it is still the object read (If-Match).
  const toggle = async () => {
    if (!stored) return
    const pausing = !storedPaused
    const spec = { ...stored.spec }
    if (pausing) spec.suspend = true
    else delete spec.suspend
    try {
      const r = await put.mutateAsync({ project, env, object: { ...stored, spec }, precondition: revision })
      toast(
        r.applied
          ? { title: `Schedule "${s.name}" ${pausing ? 'paused' : 'resumed'} in ${env}.` }
          : { title: `Schedule "${s.name}" not applied in ${env}.`, description: r.message || 'The applier gave no reason.', variant: 'destructive' },
      )
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e)
      if (e instanceof ApiError && e.status === 412) {
        toast({ title: `Schedule "${s.name}" changed elsewhere; reopen it and try again.`, variant: 'destructive' })
      } else if (refusal(e)) {
        toast({ title: `Schedule "${s.name}" was not ${pausing ? 'paused' : 'resumed'}.`, description: msg, variant: 'destructive' })
      } else {
        toast({ title: `Schedule "${s.name}" may not have been ${pausing ? 'paused' : 'resumed'} in ${env}.`, description: msg, variant: 'destructive' })
      }
    }
  }

  // Run now: a run of the stored Schedule's pipeline with its params,
  // started from the console as any other. Without a stored object (the
  // Bundle not read, or not holding it) there is nothing to run.
  const pipeline = pipelineOf(stored)
  const runNow = () => {
    if (!stored || !pipeline) return
    start.mutate(
      { project, env, pipeline, params: paramsOf(stored) },
      {
        onSuccess: (a) => {
          start.reset()
          toast({ title: `Run ${a.name} started` })
        },
        onError: (e) => {
          start.reset()
          toast({ title: `A run of ${pipeline} was not started.`, description: e.message, variant: 'destructive' })
        },
      },
    )
  }

  const state = !s.ready ? (
    <Explained message={s.message || 'waiting for the operator'} className="text-amber-700 dark:text-amber-300">
      Not ready
    </Explained>
  ) : s.suspend ? (
    <span className="text-muted-foreground">Paused</span>
  ) : (
    <span className="text-emerald-700 dark:text-emerald-300">Active</span>
  )
  const skip = s.lastSkipped
  const reason = note || (stored && !pipeline ? 'The stored schedule names no pipeline.' : '')
  return (
    <TableRow>
      <TableCell className="max-w-[14rem] font-mono font-medium">
        <span className="block truncate" title={s.name}>
          {s.name}
        </span>
      </TableCell>
      <TableCell className="max-w-[12rem] font-mono text-muted-foreground">
        <span className="block truncate" title={s.pipeline}>
          {s.pipeline}
        </span>
      </TableCell>
      <TableCell className="whitespace-nowrap font-mono">
        <span className="block">{s.cron}</span>
        <span className="block text-[11px] text-muted-foreground">{s.timeZone || 'UTC'}</span>
      </TableCell>
      <TableCell aria-label="Next" className="whitespace-nowrap tabular-nums">
        {s.ready && !s.suspend && s.nextScheduleTime ? zonedTime(s.nextScheduleTime, s.timeZone) : <span className="text-muted-foreground">—</span>}
      </TableCell>
      <TableCell className="whitespace-nowrap">
        {s.lastRun ? (
          <span className="inline-flex max-w-[16rem] items-center gap-2">
            <Link to={`${base}/runs/${seg(s.lastRun.name)}`} title={s.lastRun.name} className="min-w-0 truncate font-mono hover:underline">
              {s.lastRun.name}
            </Link>
            <PhaseBadge phase={s.lastRun.phase || 'Pending'} />
          </span>
        ) : (
          <span className="text-muted-foreground">—</span>
        )}
      </TableCell>
      <TableCell className="whitespace-nowrap">{state}</TableCell>
      <TableCell aria-label="Last skip" className="whitespace-nowrap tabular-nums">
        {skip ? (
          <Explained message={skip.message}>
            {zonedTime(skip.time, s.timeZone)} · {skipReasons[skip.reason] ?? skip.reason}
          </Explained>
        ) : (
          <span className="text-muted-foreground">—</span>
        )}
      </TableCell>
      <TableCell>
        <div className="flex items-center justify-end gap-1">
          <Button
            variant="outline"
            size="sm"
            className="h-7"
            aria-label={`${storedPaused ? 'Resume' : 'Pause'} ${s.name}`}
            disabled={!stored || put.isPending}
            onClick={() => void toggle()}
          >
            {storedPaused ? <Play /> : <Pause />}
            {storedPaused ? 'Resume' : 'Pause'}
          </Button>
          <Button variant="outline" size="sm" className="h-7" aria-label={`Run ${s.name} now`} disabled={!pipeline || start.isPending} onClick={runNow}>
            <Zap />
            Run now
          </Button>
          <EditDelete name={s.name} onEdit={onEdit} onDelete={onDelete} />
        </div>
        {reason && <p className="mt-1 whitespace-nowrap text-right text-[11px] text-muted-foreground">{reason}</p>}
      </TableCell>
    </TableRow>
  )
}

function EditDelete({ name, onEdit, onDelete }: { name: string; onEdit?: () => void; onDelete?: () => void }) {
  return (
    <>
      <Tooltip label="Edit">
        <Button variant="ghost" size="icon" className="h-7 w-7" aria-label={`Edit ${name}`} disabled={!onEdit} onClick={onEdit}>
          <Pencil />
        </Button>
      </Tooltip>
      <Tooltip label="Delete">
        <Button
          variant="ghost"
          size="icon"
          className="h-7 w-7 text-muted-foreground hover:text-destructive"
          aria-label={`Delete ${name}`}
          disabled={!onDelete}
          onClick={onDelete}
        >
          <Trash2 />
        </Button>
      </Tooltip>
    </>
  )
}

// NotAppliedRow is a Schedule of the Bundle that is not live, with the
// applier's message for it.
function NotAppliedRow({ schedule, message, onEdit, onDelete }: { schedule: ScheduleObject; message: string; onEdit?: () => void; onDelete?: () => void }) {
  const name = schedule.metadata.name
  const spec = schedule.spec ?? {}
  const pipeline = spec.pipelineRef?.name
  const dash = <span className="text-muted-foreground">—</span>
  return (
    <TableRow>
      <TableCell className="max-w-[14rem] font-mono font-medium">
        <span className="block truncate" title={name}>
          {name}
        </span>
      </TableCell>
      <TableCell className="max-w-[12rem] font-mono text-muted-foreground">
        <span className="block truncate" title={typeof pipeline === 'string' ? pipeline : undefined}>
          {typeof pipeline === 'string' ? pipeline : ''}
        </span>
      </TableCell>
      <TableCell className="whitespace-nowrap font-mono">
        <span className="block">{typeof spec.cron === 'string' ? spec.cron : ''}</span>
        <span className="block text-[11px] text-muted-foreground">{typeof spec.timeZone === 'string' && spec.timeZone ? spec.timeZone : 'UTC'}</span>
      </TableCell>
      <TableCell>{dash}</TableCell>
      <TableCell>{dash}</TableCell>
      <TableCell className="max-w-[16rem]">
        <span className="block">
          <span className="text-amber-700 dark:text-amber-300">Not applied</span>
          {message && <span className="block whitespace-pre-wrap break-words text-[11px] text-muted-foreground">{message}</span>}
        </span>
      </TableCell>
      <TableCell>{dash}</TableCell>
      <TableCell>
        <div className="flex items-center justify-end gap-1">
          <EditDelete name={name} onEdit={onEdit} onDelete={onDelete} />
        </div>
      </TableCell>
    </TableRow>
  )
}

// DeleteScheduleDialog asks before a schedule is removed from the
// environment's bundle, saying that its runs are kept, then removes it
// and says how the applier took it.
function DeleteScheduleDialog({ project, env, name, onClose }: { project: string; env: string; name: string; onClose: () => void }) {
  const del = useDeleteSchedule()
  const { toast } = useToast()

  const remove = async () => {
    try {
      const r = await del.mutateAsync({ project, env, name })
      toast(
        r.applied
          ? { title: `Schedule "${name}" deleted in ${env}.` }
          : { title: `Schedule "${name}" removed from the bundle of ${env}.`, description: r.message || 'The applier has not removed it yet.' },
      )
    } catch (e) {
      if (refusal(e)) throw e
      throw new Error(`Schedule "${name}" may not have been deleted in ${env}: ${e instanceof Error ? e.message : String(e)}`)
    }
  }

  return (
    <ConfirmDialog
      title={`Delete schedule "${name}"?`}
      body={
        <p>
          It is removed from the environment's bundle, and the applier deletes it from {env}: no more runs start from it. Its runs are kept, those in
          progress too, and stay in the run history.
        </p>
      }
      confirmLabel="Delete"
      destructive
      onConfirm={remove}
      open
      onOpenChange={(o) => !o && onClose()}
    />
  )
}
