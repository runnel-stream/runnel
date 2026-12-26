import { BellRing, Loader2, Pause, Pencil, Play, Plus, Send, Trash2 } from 'lucide-react'
import { useRef, useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { NotifierDialog } from '../../components/alerts/NotifierDialog'
import { ConfirmDialog } from '../../components/common/ConfirmDialog'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { Button } from '../../components/ui/button'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table'
import { useToast } from '../../components/ui/toast'
import { Tooltip } from '../../components/ui/tooltip'
import { ApiError, refusal } from '../../lib/api'
import { formatTime } from '../../lib/format'
import { notifierObjectOf, notifierRevisionOf, seg, useBundle, useDeleteNotifier, usePutNotifier, useTestNotifier } from '../../lib/queries'
import type { BundleSpecView, BundleWriteResult, NotifierDelivery, NotifierObject, NotifierView } from '../../lib/types'
import { EnvNotReady, isReady, useReadyEnv, type TabProps } from './envState'

// What the notifier dialog is open for, and the delete confirm; each
// holds the project and environment it was opened in (at), as on the
// Schedules tab. An edit holds the object revision the Notifier had when
// Edit was clicked, so the dialog writes it only if it is still that
// object.
type Editing = { at: string; kind: 'new' } | { at: string; kind: 'edit'; notifier: NotifierObject; revision?: string }
type Deleting = { at: string; name: string }

// Alerts lists the environment's Notifiers with their last delivery and
// counts, sends test deliveries, pauses and resumes them, and creates,
// edits and deletes the Notifiers its Bundle holds. A Notifier of the
// Bundle that is not live is listed after the live ones, marked Not
// applied.
export function Alerts({ project, env }: TabProps) {
  const view = useReadyEnv(project.name, env)
  const bundle = useBundle(isReady(env) ? project.name : undefined, env.name)
  const [editing, setEditing] = useState<Editing | null>(null)
  const [deleting, setDeleting] = useState<Deleting | null>(null)
  const { toast } = useToast()
  const at = `${project.name}/${env.name}`

  if (!isReady(env)) return <EnvNotReady env={env} />
  if (view.isPending) return <Loading label="Loading notifiers…" />
  // A failed read again keeps what was read (and an open dialog): the
  // error replaces the page only when nothing was read.
  if (view.isError && !view.data) return <ErrorState title="Notifiers cannot be read" error={view.error} onRetry={() => void view.refetch()} />

  const notifiers = view.data.notifiers ?? []
  const live = new Set(notifiers.map((n) => n.name))
  const notLive = bundleNotifiers(bundle.data).filter((n) => !live.has(n.metadata.name))
  const newButton = (
    <Button size="sm" className="h-7" onClick={() => setEditing({ at, kind: 'new' })}>
      <Plus />
      New notifier
    </Button>
  )
  const dialogs = (
    <>
      {editing?.at === at && (
        <NotifierDialog
          project={project.name}
          env={env.name}
          notifier={editing.kind === 'edit' ? editing.notifier : undefined}
          revision={editing.kind === 'edit' ? editing.revision : undefined}
          existing={[...live, ...notLive.map((n) => n.metadata.name)]}
          pipelines={view.data.pipelines.map((p) => p.name)}
          onClose={() => setEditing(null)}
          onSaved={(name: string, res: BundleWriteResult) => toast({ title: `Notifier "${name}" saved in ${env.name}.`, description: res.message || undefined })}
        />
      )}
      {deleting?.at === at && <DeleteNotifierDialog project={project.name} env={env.name} name={deleting.name} onClose={() => setDeleting(null)} />}
    </>
  )
  if (notifiers.length === 0 && notLive.length === 0) {
    return (
      <>
        <EmptyState
          icon={BellRing}
          title="No notifiers"
          body={`Notifiers applied to ${env.name} show here, with their last delivery. Each posts to a webhook when a run ends.`}
          action={newButton}
        />
        {dialogs}
      </>
    )
  }

  // What a row's actions act on: the Notifier as the Bundle holds it, or
  // why they cannot.
  const managed = (name: string): { notifier?: NotifierObject; note?: string } => {
    if (bundle.isPending) return {}
    if (bundle.isError) return { note: 'The bundle cannot be read.' }
    const notifier = notifierObjectOf(bundle.data, name)
    return notifier ? { notifier } : { note: "Not managed by this environment's bundle." }
  }
  const actions = (notifier: NotifierObject | undefined) =>
    notifier
      ? {
          onEdit: () => setEditing({ at, kind: 'edit', notifier, revision: notifierRevisionOf(bundle.data, notifier.metadata.name) }),
          onDelete: () => setDeleting({ at, name: notifier.metadata.name }),
        }
      : {}
  const applyMessage = (name: string) => view.data.bundle.objects.find((o) => o.kind === 'Notifier' && o.name === name)?.message ?? ''

  const total = notifiers.length + notLive.length
  // The dialogs sit where they sit beside the empty state, so a dialog that
  // is open when the first row arrives keeps its state.
  return (
    <>
      <div className="space-y-3">
        <div className="flex items-center justify-between gap-2">
          <p className="text-xs text-muted-foreground">
            {total} {total === 1 ? 'notifier' : 'notifiers'}. Each posts to the webhook in its Secret when a run of its pipelines ends as chosen.
          </p>
          {newButton}
        </div>
        <div className="rounded-lg border bg-card">
          <Table className="text-xs">
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Events</TableHead>
                <TableHead>Pipelines</TableHead>
                <TableHead>Format</TableHead>
                <TableHead>Last delivery</TableHead>
                <TableHead>Counts</TableHead>
                <TableHead>State</TableHead>
                <TableHead className="w-0">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {notifiers.map((n) => {
                const m = managed(n.name)
                return (
                  <NotifierRow
                    key={n.name}
                    project={project.name}
                    env={env.name}
                    notifier={n}
                    stored={m.notifier}
                    revision={notifierRevisionOf(bundle.data, n.name)}
                    note={m.note}
                    {...actions(m.notifier)}
                  />
                )
              })}
              {notLive.map((n) => (
                <NotAppliedRow key={n.metadata.name} notifier={n} message={applyMessage(n.metadata.name)} {...actions(n)} />
              ))}
            </TableBody>
          </Table>
        </div>
      </div>
      {dialogs}
    </>
  )
}

// bundleNotifiers are the Notifiers the Bundle holds, in its order.
function bundleNotifiers(bundle: BundleSpecView | undefined): NotifierObject[] {
  return (bundle?.objects ?? []).filter((o): o is NotifierObject => {
    const name = (o as { metadata?: { name?: unknown } } | null)?.metadata?.name
    return typeof name === 'string' && notifierObjectOf(bundle, name) === o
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

// formatText is how a format reads: Slack, or JSON (signed when the
// Notifier names a signing key).
function formatText(format: string, signingKey: string | undefined): string {
  if (format === 'slack') return 'Slack'
  if (format === 'json') return signingKey ? 'JSON · signed' : 'JSON'
  return format
}

// Truncated is one line of text cut to its cell, the whole text in a
// title.
function Truncated({ text, className }: { text: string; className?: string }) {
  return (
    <span className={`block truncate ${className ?? ''}`} title={text}>
      {text}
    </span>
  )
}

const dash = <span className="text-muted-foreground">—</span>

// LastDelivery reads "<time> · delivered · 204" or "<time> · not
// delivered · <message>", with the run it reported (linked) or "test".
function LastDelivery({ base, d }: { base: string; d: NotifierDelivery }) {
  const outcome = d.delivered ? `delivered${d.httpStatus ? ` · ${d.httpStatus}` : ''}` : 'not delivered'
  return (
    <span className="block max-w-[14rem]">
      <span className="flex items-center gap-1 whitespace-nowrap tabular-nums">
        <span>{formatTime(d.time)}</span>
        <span className="text-muted-foreground">{' · '}</span>
        {d.run ? (
          <Link to={`${base}/runs/${seg(d.run)}`} title={d.run} className="min-w-0 truncate font-mono hover:underline">
            {d.run}
          </Link>
        ) : (
          <span className="text-muted-foreground">{d.event || 'test'}</span>
        )}
      </span>
      <span className="flex min-w-0 items-center gap-1 whitespace-nowrap">
        <span className={d.delivered ? 'text-emerald-700 dark:text-emerald-300' : 'text-amber-700 dark:text-amber-300'}>{outcome}</span>
        {!d.delivered && d.message && (
          <>
            <span className="text-muted-foreground">{' · '}</span>
            <Truncated text={d.message} className="min-w-0 text-muted-foreground" />
          </>
        )}
      </span>
    </span>
  )
}

interface NotifierRowProps {
  project: string
  env: string
  notifier: NotifierView
  // The Notifier as the Bundle holds it, and its object revision.
  stored?: NotifierObject
  revision?: string
  // Why the actions that write are off: no stored object.
  note?: string
  onEdit?: () => void
  onDelete?: () => void
}

function NotifierRow({ project, env, notifier: n, stored, revision, note, onEdit, onDelete }: NotifierRowProps) {
  const put = usePutNotifier()
  const test = useTestNotifier()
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
          ? { title: `Notifier "${n.name}" ${pausing ? 'paused' : 'resumed'} in ${env}.` }
          : { title: `Notifier "${n.name}" not applied in ${env}.`, description: r.message || 'The applier gave no reason.', variant: 'destructive' },
      )
    } catch (e) {
      const msg = e instanceof Error ? e.message : String(e)
      if (e instanceof ApiError && e.status === 412) {
        toast({ title: `Notifier "${n.name}" changed elsewhere; reopen it and try again.`, variant: 'destructive' })
      } else if (refusal(e)) {
        toast({ title: `Notifier "${n.name}" was not ${pausing ? 'paused' : 'resumed'}.`, description: msg, variant: 'destructive' })
      } else {
        toast({ title: `Notifier "${n.name}" may not have been ${pausing ? 'paused' : 'resumed'} in ${env}.`, description: msg, variant: 'destructive' })
      }
    }
  }

  // Send test: one test delivery per click, made by the operator; the
  // button stays off until the answer comes (the operator serves at most
  // one test per 5 s per Notifier, one caller at a time). A paused
  // Notifier can be tested; one the Bundle does not manage cannot. The
  // ref holds off a second click before isPending shows.
  const sending = useRef(false)
  const sendTest = () => {
    if (!stored || sending.current || test.isPending) return
    sending.current = true
    test.mutate(
      { project, env, name: n.name },
      {
        onSuccess: (a) => {
          if (a?.pending) toast({ title: 'Test asked for; the result shows in Last delivery.' })
          else if (a?.delivered) toast({ title: `Test delivered (${a.httpStatus ?? 0})` })
          else toast({ title: `Test not delivered: ${a?.message || 'no reason given'}`, variant: 'destructive' })
        },
        onError: (e) => {
          // A refusal (busy, superseded, too many) or no answer at all: the
          // server's message says which; with no answer the test may still
          // have been sent.
          const unanswered = e instanceof ApiError && e.status === 0
          toast({
            title: `No answer to the test of notifier "${n.name}".`,
            description: unanswered ? `${e.message}. It may have been sent; Last delivery shows it if it was.` : e.message,
            variant: 'destructive',
          })
        },
        onSettled: () => {
          sending.current = false
        },
      },
    )
  }

  // The Ready message is never empty once the operator reported, Ready or
  // not: it is shown only as the reason for Not ready.
  const state = !n.ready ? (
    <Explained message={n.message || 'waiting for the operator'} className="text-amber-700 dark:text-amber-300">
      Not ready
    </Explained>
  ) : n.suspend ? (
    <span className="text-muted-foreground">Paused</span>
  ) : (
    <span className="text-emerald-700 dark:text-emerald-300">Active</span>
  )
  const pipelines = n.pipelines.length > 0 ? n.pipelines.join(', ') : 'all'
  return (
    <TableRow>
      <TableCell className="max-w-[14rem] font-mono font-medium">
        <Truncated text={n.name} />
      </TableCell>
      <TableCell aria-label="Events" className="whitespace-nowrap">
        {n.events.join(', ')}
      </TableCell>
      <TableCell aria-label="Pipelines" className="max-w-[12rem] font-mono text-muted-foreground">
        <Truncated text={pipelines} />
      </TableCell>
      <TableCell aria-label="Format" className="whitespace-nowrap">
        {formatText(n.format, n.signingKey)}
      </TableCell>
      <TableCell aria-label="Last delivery">{n.lastDelivery ? <LastDelivery base={base} d={n.lastDelivery} /> : dash}</TableCell>
      <TableCell aria-label="Counts" className="whitespace-nowrap tabular-nums">
        <span title={`${n.delivered} delivered, ${n.failed} not delivered`}>
          {n.delivered} / {n.failed}
        </span>
      </TableCell>
      <TableCell className="whitespace-nowrap">{state}</TableCell>
      <TableCell>
        <div className="flex items-center justify-end gap-1">
          <Button variant="outline" size="sm" className="h-7" aria-label={`Send test to ${n.name}`} disabled={!stored || test.isPending} onClick={sendTest}>
            {test.isPending ? <Loader2 aria-hidden className="animate-spin" /> : <Send />}
            {test.isPending ? 'Sending…' : 'Send test'}
          </Button>
          <Button
            variant="outline"
            size="sm"
            className="h-7"
            aria-label={`${storedPaused ? 'Resume' : 'Pause'} ${n.name}`}
            disabled={!stored || put.isPending}
            onClick={() => void toggle()}
          >
            {storedPaused ? <Play /> : <Pause />}
            {storedPaused ? 'Resume' : 'Pause'}
          </Button>
          <EditDelete name={n.name} onEdit={onEdit} onDelete={onDelete} />
        </div>
        {note && <p className="mt-1 whitespace-nowrap text-right text-[11px] text-muted-foreground">{note}</p>}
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

// NotAppliedRow is a Notifier of the Bundle that is not live, with the
// applier's message for it.
function NotAppliedRow({ notifier, message, onEdit, onDelete }: { notifier: NotifierObject; message: string; onEdit?: () => void; onDelete?: () => void }) {
  const name = notifier.metadata.name
  const spec = notifier.spec ?? {}
  const events = Array.isArray(spec.events) ? spec.events.filter((e) => typeof e === 'string').join(', ') : 'failed'
  const pipelines = Array.isArray(spec.pipelines) && spec.pipelines.length > 0 ? spec.pipelines.filter((p) => typeof p === 'string').join(', ') : 'all'
  const format = typeof spec.format === 'string' ? formatText(spec.format, typeof spec.secretRef?.signingKey === 'string' ? spec.secretRef.signingKey : undefined) : ''
  return (
    <TableRow>
      <TableCell className="max-w-[14rem] font-mono font-medium">
        <Truncated text={name} />
      </TableCell>
      <TableCell className="whitespace-nowrap">{events}</TableCell>
      <TableCell className="max-w-[12rem] font-mono text-muted-foreground">
        <Truncated text={pipelines} />
      </TableCell>
      <TableCell className="whitespace-nowrap">{format}</TableCell>
      <TableCell>{dash}</TableCell>
      <TableCell>{dash}</TableCell>
      <TableCell className="max-w-[16rem]">
        <span className="block">
          <span className="text-amber-700 dark:text-amber-300">Not applied</span>
          {message && <span className="block whitespace-pre-wrap break-words text-[11px] text-muted-foreground">{message}</span>}
        </span>
      </TableCell>
      <TableCell>
        <div className="flex items-center justify-end gap-1">
          <EditDelete name={name} onEdit={onEdit} onDelete={onDelete} />
        </div>
      </TableCell>
    </TableRow>
  )
}

// DeleteNotifierDialog asks before a notifier is removed from the
// environment's bundle, saying that its Secret is kept, then removes it
// and says how the applier took it.
function DeleteNotifierDialog({ project, env, name, onClose }: { project: string; env: string; name: string; onClose: () => void }) {
  const del = useDeleteNotifier()
  const { toast } = useToast()

  const remove = async () => {
    try {
      const r = await del.mutateAsync({ project, env, name })
      toast(
        r.applied
          ? { title: `Notifier "${name}" deleted in ${env}.` }
          : { title: `Notifier "${name}" removed from the bundle of ${env}.`, description: r.message || 'The applier has not removed it yet.' },
      )
    } catch (e) {
      if (refusal(e)) throw e
      throw new Error(`Notifier "${name}" may not have been deleted in ${env}: ${e instanceof Error ? e.message : String(e)}`)
    }
  }

  return (
    <ConfirmDialog
      title={`Delete notifier "${name}"?`}
      body={
        <p>
          It is removed from the environment's bundle, and the applier deletes it from {env}: no more runs are reported through it, and deliveries
          still being retried are dropped. Its Secret is kept.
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
