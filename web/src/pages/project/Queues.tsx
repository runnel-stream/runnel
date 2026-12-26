import { Inbox, Pencil, Plus, Trash2, Upload } from 'lucide-react'
import { useState, type FormEvent } from 'react'
import { ConfirmDialog } from '../../components/common/ConfirmDialog'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { JsonEditor } from '../../components/common/JsonEditor'
import { Loading } from '../../components/common/Loading'
import { QueueDialog } from '../../components/queues/QueueDialog'
import { Button } from '../../components/ui/button'
import { cn } from '../../components/ui/cn'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle } from '../../components/ui/dialog'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table'
import { useToast } from '../../components/ui/toast'
import { Tooltip } from '../../components/ui/tooltip'
import { refusal } from '../../lib/api'
import { formatDuration } from '../../lib/format'
import { parseTyped } from '../../lib/json'
import { queueObjectOf, useBundle, useDeleteQueue, usePushItems } from '../../lib/queries'
import type { BundleSpecView, BundleWriteResult, PushResult, QueueObject, QueueView } from '../../lib/types'
import { EnvNotReady, isReady, useReadyEnv, type TabProps } from './envState'

// The counts of a queue, in the order of the columns.
const counts = [
  { key: 'waiting', label: 'Waiting', tone: 'text-amber-700 dark:text-amber-300' },
  { key: 'retrying', label: 'Retrying', tone: 'text-amber-700 dark:text-amber-300' },
  { key: 'running', label: 'Running', tone: 'text-sky-700 dark:text-sky-300' },
  { key: 'done', label: 'Done', tone: 'text-emerald-700 dark:text-emerald-300' },
  { key: 'failed', label: 'Failed', tone: 'text-red-700 dark:text-red-300' },
] as const

// What the queue dialog is open for: a new queue, or one of the Bundle's;
// and the delete confirm. Each holds the project and environment it was
// opened in (at), and is shown only while they are the current ones, so
// that a route change never points it at another environment.
type Editing = { at: string; kind: 'new' } | { at: string; kind: 'edit'; queue: QueueObject }
type Deleting = { at: string; name: string }

// Queues lists the environment's queues with their item counts, pushes
// items to one, and creates, edits and deletes the queues its Bundle
// holds. A queue of the Bundle that is not live (its apply failed, or has
// not happened yet) is listed after the live ones, marked Not applied.
export function Queues({ project, env }: TabProps) {
  const view = useReadyEnv(project.name, env)
  const bundle = useBundle(isReady(env) ? project.name : undefined, env.name)
  const [pushTo, setPushTo] = useState<string | null>(null)
  const [editing, setEditing] = useState<Editing | null>(null)
  const [deleting, setDeleting] = useState<Deleting | null>(null)
  const { toast } = useToast()
  const at = `${project.name}/${env.name}`

  if (!isReady(env)) return <EnvNotReady env={env} />
  if (view.isPending) return <Loading label="Loading queues…" />
  // A failed read again keeps what was read (and an open dialog): the
  // error replaces the page only when nothing was read.
  if (view.isError && !view.data) return <ErrorState title="Queues cannot be read" error={view.error} onRetry={() => void view.refetch()} />

  const queues = view.data.queues
  const live = new Set(queues.map((q) => q.name))
  const notLive = bundleQueues(bundle.data).filter((q) => !live.has(q.metadata.name))
  const newButton = (
    <Button size="sm" className="h-7" onClick={() => setEditing({ at, kind: 'new' })}>
      <Plus />
      New queue
    </Button>
  )
  const dialogs = (
    <>
      {editing?.at === at && (
        <QueueDialog
          project={project.name}
          env={env.name}
          queue={editing.kind === 'edit' ? editing.queue : undefined}
          existing={[...live, ...notLive.map((q) => q.metadata.name)]}
          pipelines={view.data.pipelines.map((p) => p.name)}
          onClose={() => setEditing(null)}
          onSaved={(name: string, res: BundleWriteResult) => toast({ title: `Queue "${name}" saved in ${env.name}.`, description: res.message || undefined })}
        />
      )}
      {deleting?.at === at && <DeleteQueueDialog project={project.name} env={env.name} name={deleting.name} onClose={() => setDeleting(null)} />}
    </>
  )
  if (queues.length === 0 && notLive.length === 0) {
    return (
      <>
        <EmptyState icon={Inbox} title="No queues" body={`Queues applied to ${env.name} show here, with their items.`} action={newButton} />
        {dialogs}
      </>
    )
  }

  // What a row's Edit and Delete act on: the Queue as the Bundle holds
  // it, or why they cannot.
  const managed = (name: string): { queue?: QueueObject; note?: string } => {
    if (bundle.isPending) return {}
    if (bundle.isError) return { note: 'The bundle cannot be read.' }
    const queue = queueObjectOf(bundle.data, name)
    return queue ? { queue } : { note: "Not managed by this environment's bundle." }
  }
  const actions = (queue: QueueObject | undefined) =>
    queue ? { onEdit: () => setEditing({ at, kind: 'edit', queue }), onDelete: () => setDeleting({ at, name: queue.metadata.name }) } : {}
  const applyMessage = (name: string) => view.data.bundle.objects.find((o) => o.kind === 'Queue' && o.name === name)?.message ?? ''

  const total = queues.length + notLive.length
  // The dialogs sit where they sit beside the empty state, so a dialog that
  // is open when the first row arrives keeps its state.
  return (
    <>
      <div className="space-y-3">
        <div className="flex items-center justify-between gap-2">
          <p className="text-xs text-muted-foreground">
            {total} {total === 1 ? 'queue' : 'queues'}. Each item a queue takes starts a run of its pipeline.
          </p>
          {newButton}
        </div>
        <div className="rounded-lg border bg-card">
          <Table className="text-xs">
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Pipeline</TableHead>
                <TableHead>State</TableHead>
                {counts.map((c) => (
                  <TableHead key={c.key} className="text-right">
                    {c.label}
                  </TableHead>
                ))}
                <TableHead className="text-right">Oldest waiting</TableHead>
                <TableHead className="w-0">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {queues.map((q) => {
                const m = managed(q.name)
                return <QueueRow key={q.name} queue={q} note={m.note} onPush={() => setPushTo(q.name)} {...actions(m.queue)} />
              })}
              {notLive.map((q) => (
                <NotAppliedRow key={q.metadata.name} queue={q} message={applyMessage(q.metadata.name)} {...actions(q)} />
              ))}
            </TableBody>
          </Table>
        </div>
        {pushTo && <PushDialog project={project.name} env={env.name} queue={pushTo} onClose={() => setPushTo(null)} />}
      </div>
      {dialogs}
    </>
  )
}

// bundleQueues are the Queues the Bundle holds, in its order.
function bundleQueues(bundle: BundleSpecView | undefined): QueueObject[] {
  return (bundle?.objects ?? []).filter((o): o is QueueObject => {
    const name = (o as { metadata?: { name?: unknown } } | null)?.metadata?.name
    return typeof name === 'string' && queueObjectOf(bundle, name) === o
  })
}

interface RowActionsProps {
  name: string
  // Why Edit and Delete are off, when they are for a reason.
  note?: string
  // Push is offered only for a live queue.
  onPush?: () => void
  // Edit and Delete are offered for a queue the Bundle holds.
  onEdit?: () => void
  onDelete?: () => void
}

function RowActions({ name, note, onPush, onEdit, onDelete }: RowActionsProps) {
  return (
    <TableCell>
      <div className="flex items-center justify-end gap-1">
        {onPush && (
          <Button variant="outline" size="sm" className="h-7" aria-label={`Push items to ${name}`} onClick={onPush}>
            <Upload />
            Push
          </Button>
        )}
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
      </div>
      {note && <p className="mt-1 whitespace-nowrap text-right text-[11px] text-muted-foreground">{note}</p>}
    </TableCell>
  )
}

interface QueueRowProps {
  queue: QueueView
  note?: string
  onPush: () => void
  onEdit?: () => void
  onDelete?: () => void
}

function QueueRow({ queue: q, note, onPush, onEdit, onDelete }: QueueRowProps) {
  const s = q.status
  return (
    <TableRow>
      <TableCell className="font-mono font-medium">{q.name}</TableCell>
      <TableCell className="font-mono text-muted-foreground">{q.pipeline}</TableCell>
      <TableCell className="max-w-[16rem]">
        {s.ready ? (
          <span className="text-emerald-700 dark:text-emerald-300">Ready</span>
        ) : (
          <span className="block">
            <span className="text-amber-700 dark:text-amber-300">Not ready</span>
            {s.message && <span className="block whitespace-pre-wrap break-words text-[11px] text-muted-foreground">{s.message}</span>}
          </span>
        )}
      </TableCell>
      {counts.map((c) => {
        const n = s[c.key]
        return (
          <TableCell key={c.key} aria-label={c.label} className={cn('text-right tabular-nums', n > 0 ? c.tone : 'text-muted-foreground')}>
            {n.toLocaleString()}
          </TableCell>
        )
      })}
      <TableCell className="whitespace-nowrap text-right tabular-nums">
        {s.waiting > 0 && s.oldestWaitingSeconds > 0 ? formatDuration(0, s.oldestWaitingSeconds * 1000) : '—'}
      </TableCell>
      <RowActions name={q.name} note={note} onPush={onPush} onEdit={onEdit} onDelete={onDelete} />
    </TableRow>
  )
}

// NotAppliedRow is a Queue of the Bundle that is not live, with the
// applier's message for it.
function NotAppliedRow({ queue, message, onEdit, onDelete }: { queue: QueueObject; message: string; onEdit?: () => void; onDelete?: () => void }) {
  const name = queue.metadata.name
  const pipeline = queue.spec?.pipelineRef?.name
  return (
    <TableRow>
      <TableCell className="font-mono font-medium">{name}</TableCell>
      <TableCell className="font-mono text-muted-foreground">{typeof pipeline === 'string' ? pipeline : ''}</TableCell>
      <TableCell className="max-w-[16rem]">
        <span className="block">
          <span className="text-amber-700 dark:text-amber-300">Not applied</span>
          {message && <span className="block whitespace-pre-wrap break-words text-[11px] text-muted-foreground">{message}</span>}
        </span>
      </TableCell>
      {counts.map((c) => (
        <TableCell key={c.key} aria-label={c.label} className="text-right text-muted-foreground">
          —
        </TableCell>
      ))}
      <TableCell className="text-right text-muted-foreground">—</TableCell>
      <RowActions name={name} onEdit={onEdit} onDelete={onDelete} />
    </TableRow>
  )
}

// DeleteQueueDialog asks before a queue is removed from the environment's
// bundle, saying what goes with it (docs/guide/queues.md, "Declaring a
// queue"), then removes it and says how the applier took it.
function DeleteQueueDialog({ project, env, name, onClose }: { project: string; env: string; name: string; onClose: () => void }) {
  const del = useDeleteQueue()
  const { toast } = useToast()

  const remove = async () => {
    try {
      const r = await del.mutateAsync({ project, env, name })
      toast(
        r.applied
          ? { title: `Queue "${name}" deleted in ${env}.` }
          : { title: `Queue "${name}" removed from the bundle of ${env}.`, description: r.message || 'The applier has not removed it yet.' },
      )
    } catch (e) {
      if (refusal(e)) throw e
      throw new Error(`Queue "${name}" may not have been deleted in ${env}: ${e instanceof Error ? e.message : String(e)}`)
    }
  }

  return (
    <ConfirmDialog
      title={`Delete queue "${name}"?`}
      body={
        <>
          <p>
            It is removed from the environment's bundle, and the applier deletes it from {env}. Its runs are deleted with it, those in progress too
            (their pods stop), and how they ended is not reported.
          </p>
          <p className="mt-2">Later, its items, waiting or finished, are deleted from the object store.</p>
        </>
      }
      confirmLabel="Delete"
      destructive
      onConfirm={remove}
      open
      onOpenChange={(o) => !o && onClose()}
    />
  )
}

// At most this many items go in one push (the API's limit).
const maxItems = 100

const template = `[
  { "key": "item-1", "data": {} }
]`

interface Item {
  key?: string
  data: unknown
}

// itemsOf reads the editor's text as the items of a push, or says what is
// wrong with it.
function itemsOf(text: string): { items: Item[] } | { error: string } {
  const parsed = parseTyped(text)
  if (!parsed.ok) return { error: parsed.error }
  const v = parsed.value
  if (!Array.isArray(v)) return { error: 'Items must be a JSON array of {"key", "data"}.' }
  if (v.length === 0 || v.length > maxItems) return { error: `A push has 1 to ${maxItems} items, not ${v.length}.` }
  const items: Item[] = []
  for (const [i, it] of v.entries()) {
    const n = i + 1
    if (typeof it !== 'object' || it === null || Array.isArray(it)) return { error: `Item ${n} is not an object.` }
    const extra = Object.keys(it).filter((k) => k !== 'key' && k !== 'data')
    if (extra.length > 0) return { error: `Item ${n} has ${extra.join(', ')}; only key and data are allowed.` }
    const { key, data } = it as { key?: unknown; data?: unknown }
    if (key !== undefined && typeof key !== 'string') return { error: `Item ${n}: key must be a string.` }
    if (data === undefined || data === null) return { error: `Item ${n} has no data.` }
    items.push(key === undefined ? { data } : { key, data })
  }
  return { items }
}

// PushDialog pushes items, written as JSON, to a queue and shows what
// became of each.
function PushDialog({ project, env, queue, onClose }: { project: string; env: string; queue: string; onClose: () => void }) {
  const [text, setText] = useState(template)
  const [problem, setProblem] = useState('')
  const push = usePushItems()

  const submit = (e: FormEvent) => {
    e.preventDefault()
    const r = itemsOf(text)
    if ('error' in r) {
      setProblem(r.error)
      return
    }
    setProblem('')
    push.mutate({ project, env, queue, items: r.items })
  }

  const results = push.data?.results
  return (
    <Dialog open onOpenChange={(o) => !o && !push.isPending && onClose()}>
      <DialogContent className="max-w-2xl">
        <form onSubmit={submit} className="grid gap-4">
          <DialogHeader>
            <DialogTitle>Push items to {queue}</DialogTitle>
            <DialogDescription>
              A JSON array of items, each {'{"key", "data"}'}. The key names the item (an item whose key the queue holds already is not added
              again); data becomes the params of its run.
            </DialogDescription>
          </DialogHeader>
          <div className="grid gap-1.5">
            <JsonEditor
              label="Items (JSON)"
              value={text}
              onChange={setText}
              minHeight="10rem"
              invalid={!!problem}
              describedBy={problem ? 'push-items-problem' : undefined}
            />
            {problem && (
              <p id="push-items-problem" className="whitespace-pre-wrap break-words text-[11px] text-destructive">
                {problem}
              </p>
            )}
          </div>
          {push.error && (
            <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
              {push.error.message}
            </p>
          )}
          {results && <Results results={results} />}
          <DialogFooter>
            <Button variant="outline" onClick={onClose} disabled={push.isPending}>
              Close
            </Button>
            <Button type="submit" disabled={push.isPending}>
              <Upload />
              Push
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

const resultTone: Record<string, string> = {
  created: 'text-emerald-700 dark:text-emerald-300',
  exists: 'text-muted-foreground',
  busy: 'text-amber-700 dark:text-amber-300',
  error: 'text-destructive',
}

function Results({ results }: { results: PushResult[] }) {
  const tally = new Map<string, number>()
  for (const r of results) tally.set(r.result, (tally.get(r.result) ?? 0) + 1)
  return (
    <div className="space-y-2">
      <p role="status" className="text-xs">
        {results.length} {results.length === 1 ? 'item' : 'items'}: {[...tally].map(([k, n]) => `${n} ${k}`).join(', ')}
      </p>
      <div className="max-h-56 overflow-y-auto rounded-md border">
        <Table aria-label="Push results" className="text-xs">
          <TableHeader>
            <TableRow>
              <TableHead className="w-10 text-right">#</TableHead>
              <TableHead>Item</TableHead>
              <TableHead>Result</TableHead>
              <TableHead>Detail</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {results.map((r, i) => (
              <TableRow key={i}>
                <TableCell className="text-right tabular-nums text-muted-foreground">{i + 1}</TableCell>
                <TableCell className="font-mono">{r.id || '—'}</TableCell>
                <TableCell className={resultTone[r.result] ?? ''}>{r.result}</TableCell>
                <TableCell className={cn('whitespace-pre-wrap break-words', r.error ? 'text-destructive' : 'text-muted-foreground')}>
                  {r.error || r.state || ''}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>
    </div>
  )
}
