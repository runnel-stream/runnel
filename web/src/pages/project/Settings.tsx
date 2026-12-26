import { useQueryClient } from '@tanstack/react-query'
import { Layers, Plus, Square, Trash2 } from 'lucide-react'
import { useState, type FormEvent, type ReactNode } from 'react'
import { Link, useNavigate } from 'react-router-dom'
import { ConfirmDialog } from '../../components/common/ConfirmDialog'
import { EmptyState } from '../../components/common/EmptyState'
import { PhaseBadge } from '../../components/common/PhaseBadge'
import { Button } from '../../components/ui/button'
import { Dialog, DialogContent, DialogDescription, DialogFooter, DialogHeader, DialogTitle, DialogTrigger } from '../../components/ui/dialog'
import { Input } from '../../components/ui/input'
import { Label } from '../../components/ui/label'
import { Select, SelectContent, SelectItem, SelectTrigger, SelectValue } from '../../components/ui/select'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table'
import { useToast } from '../../components/ui/toast'
import { dnsLabelProblem } from '../../lib/names'
import { keys, useAddEnvironment, useDeleteProject, useNodeClasses, useRemoveEnvironment, useStopRun } from '../../lib/queries'
import type { EnvSummary, LiveRun } from '../../lib/types'
import type { TabProps } from './envState'

const seg = encodeURIComponent

// Settings: the project's environments (add, remove, and the live runs a
// removal waits for) and deleting the project.
export function Settings({ project }: TabProps) {
  const envs = project.environments
  const waiting = envs.filter((e) => e.phase === 'Removing' && (e.liveRuns?.length ?? 0) > 0)

  return (
    <div className="space-y-8">
      <section aria-labelledby="settings-envs" className="space-y-3">
        <div className="flex items-center justify-between">
          <div>
            <h2 id="settings-envs" className="text-sm font-semibold">
              Environments
            </h2>
            <p className="text-xs text-muted-foreground">Each environment is a namespace of its own, with its bundle, runs and secrets.</p>
          </div>
          <AddEnvironment project={project.name} taken={envs.map((e) => e.name)} />
        </div>
        {envs.length === 0 ? (
          <EmptyState icon={Layers} title="No environments" body="Add one to apply pipelines and start runs." />
        ) : (
          <div className="rounded-lg border bg-card">
            <Table className="text-xs">
              <TableHeader>
                <TableRow>
                  <TableHead>Name</TableHead>
                  <TableHead>Namespace</TableHead>
                  <TableHead>Phase</TableHead>
                  <TableHead>Node class</TableHead>
                  <TableHead>Message</TableHead>
                  <TableHead className="w-0">
                    <span className="sr-only">Actions</span>
                  </TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {envs.map((e) => (
                  <EnvRow key={e.name} project={project.name} env={e} />
                ))}
              </TableBody>
            </Table>
          </div>
        )}
      </section>

      {waiting.map((e) => (
        <LiveRuns key={e.name} project={project.name} env={e} />
      ))}

      <section aria-labelledby="settings-danger" className="space-y-3">
        <h2 id="settings-danger" className="text-sm font-semibold text-destructive">
          Danger zone
        </h2>
        <div className="flex items-center justify-between gap-4 rounded-lg border border-destructive/30 bg-card px-4 py-3">
          <div>
            <p className="text-sm font-medium">Delete this project</p>
            <p className="text-xs text-muted-foreground">Every environment is removed, as above, then the project.</p>
          </div>
          <DeleteProject project={project.name} envs={envs} />
        </div>
      </section>
    </div>
  )
}

function EnvRow({ project, env: e }: { project: string; env: EnvSummary }) {
  const remove = useRemoveEnvironment()
  const { toast } = useToast()
  const removing = e.phase === 'Removing'
  return (
    <TableRow>
      <TableCell className="font-mono font-medium">
        <Link to={`/projects/${seg(project)}/${seg(e.name)}`} className="hover:underline">
          {e.name}
        </Link>
      </TableCell>
      <TableCell className="font-mono text-muted-foreground">{e.namespace || '—'}</TableCell>
      <TableCell>
        <PhaseBadge phase={e.phase || 'Creating'} />
      </TableCell>
      <TableCell className="font-mono">{e.nodeClass || <span className="font-sans text-muted-foreground">None</span>}</TableCell>
      <TableCell className="max-w-[24rem] whitespace-pre-wrap break-words text-muted-foreground">{e.message || '—'}</TableCell>
      <TableCell>
        <ConfirmDialog
          title={`Remove environment ${e.name}?`}
          body={
            <ul className="list-disc space-y-1 pl-4">
              <li>Its bundle is emptied, so the applier removes its pipelines and queues.</li>
              <li>Runnel then waits for its runs to end, however long, and never stops them itself; this page lists them, with Stop.</li>
              <li>Last, namespace {e.namespace || '(its namespace)'} is deleted with everything in it, secrets included.</li>
            </ul>
          }
          confirmLabel={`Remove ${e.name}`}
          destructive
          onConfirm={async () => {
            await remove.mutateAsync({ project, env: e.name })
            toast({ title: `Removing environment ${e.name}` })
          }}
          trigger={
            <Button variant="ghost" size="sm" className="h-7 text-muted-foreground hover:text-destructive" disabled={removing} aria-label={`Remove ${e.name}`}>
              <Trash2 />
              Remove
            </Button>
          }
        />
      </TableCell>
    </TableRow>
  )
}

// The node class choice meaning "none named": not a DNS label, so no
// class can be called that.
const noClass = '-'

// The longest namespace name; an environment's is <project>-<env>.
const maxNamespace = 63

function AddEnvironment({ project, taken }: { project: string; taken: string[] }) {
  const [open, setOpen] = useState(false)
  const [name, setName] = useState('')
  const [nodeClass, setNodeClass] = useState(noClass)
  const add = useAddEnvironment()
  const classes = useNodeClasses()
  const { toast } = useToast()

  const n = name.trim()
  let problem = dnsLabelProblem(n)
  if (!problem && n && taken.includes(n)) problem = `Project ${project} has an environment ${n} already.`
  if (!problem && n && project.length + 1 + n.length > maxNamespace) {
    problem = `Its namespace ${project}-${n} would be longer than ${maxNamespace} characters.`
  }
  const canAdd = !!n && !problem && !add.isPending

  const onOpenChange = (o: boolean) => {
    if (add.isPending) return
    setOpen(o)
    if (o) {
      setName('')
      setNodeClass(noClass)
      add.reset()
    }
  }

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (!canAdd) return
    add.mutate(
      { project, name: n, ...(nodeClass !== noClass && { nodeClass }) },
      {
        onSuccess: () => {
          setOpen(false)
          toast({ title: `Adding environment ${n}`, description: 'It takes writes once Ready, usually within a minute.' })
        },
      },
    )
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogTrigger asChild>
        <Button size="sm">
          <Plus />
          Add environment
        </Button>
      </DialogTrigger>
      <DialogContent className="max-w-sm">
        <form onSubmit={submit} className="grid gap-4">
          <DialogHeader>
            <DialogTitle>Add environment</DialogTitle>
            <DialogDescription>A new namespace for project {project}, with an empty bundle.</DialogDescription>
          </DialogHeader>
          <div className="grid gap-1.5">
            <Label htmlFor="add-env-name">Name</Label>
            <Input
              id="add-env-name"
              value={name}
              onChange={(e) => setName(e.target.value)}
              placeholder="staging"
              autoFocus
              required
              spellCheck={false}
              aria-invalid={!!problem}
              aria-describedby={problem ? 'add-env-name-problem' : undefined}
            />
            {problem && (
              <p id="add-env-name-problem" className="text-[11px] text-destructive">
                {problem}
              </p>
            )}
          </div>
          <div className="grid gap-1.5">
            <Label htmlFor="add-env-class">Node class</Label>
            <Select value={nodeClass} onValueChange={setNodeClass}>
              <SelectTrigger id="add-env-class">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value={noClass}>None</SelectItem>
                {(classes.data?.nodeClasses ?? []).map((c) => (
                  <SelectItem key={c.name} value={c.name}>
                    {c.name}
                  </SelectItem>
                ))}
              </SelectContent>
            </Select>
            {classes.isError && <p className="text-[11px] text-muted-foreground">Node classes cannot be read: {classes.error.message}</p>}
          </div>
          {add.error && (
            <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
              {add.error.message}
            </p>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => onOpenChange(false)} disabled={add.isPending}>
              Cancel
            </Button>
            <Button type="submit" disabled={!canAdd}>
              Add
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

// LiveRuns lists the live runs of an environment being removed: the
// removal waits for them to end, and Runnel never stops them itself.
// Each can be stopped, or all at once; the list follows the project's
// events until it is empty.
function LiveRuns({ project, env }: { project: string; env: EnvSummary }) {
  const runs: LiveRun[] = env.liveRuns ?? []
  const stop = useStopRun()
  const client = useQueryClient()
  const { toast } = useToast()
  // Runs asked to stop from this card.
  const [asked, setAsked] = useState<ReadonlySet<string>>(new Set())
  const headingId = `live-runs-${env.name}`

  const stopOne = async (run: string) => {
    const a = await stop.mutateAsync({ project, env: env.name, run })
    setAsked((s) => new Set(s).add(run))
    void client.invalidateQueries({ queryKey: keys.projects() })
    toast({ title: `Run ${run}`, description: a.message })
  }

  const stopAll = async () => {
    const failed: string[] = []
    for (const r of runs) {
      try {
        await stopOne(r.name)
      } catch (e) {
        failed.push(`${r.name}: ${e instanceof Error ? e.message : String(e)}`)
      }
    }
    if (failed.length > 0) throw new Error(`Not stopped: ${failed.join('; ')}`)
  }

  return (
    <section aria-labelledby={headingId} className="space-y-3">
      <div className="flex items-center justify-between">
        <div>
          <h2 id={headingId} className="text-sm font-semibold">
            Live runs of {env.name}
          </h2>
          <p className="text-xs text-muted-foreground">
            Environment {env.name} is being removed. Its namespace is deleted once these runs have ended; Runnel never stops them itself.
          </p>
        </div>
        <ConfirmDialog
          title={`Stop all ${runs.length} runs of ${env.name}?`}
          body={
            <>
              <p>Their pods are stopped and each run ends Cancelled: {runs.map((r) => r.name).join(', ')}.</p>
              <p className="mt-2">The removal of {env.name} then goes on.</p>
            </>
          }
          confirmLabel="Stop all runs"
          destructive
          onConfirm={stopAll}
          trigger={
            <Button variant="destructive" size="sm">
              <Square />
              Stop all
            </Button>
          }
        />
      </div>
      <div className="rounded-lg border border-amber-500/30 bg-card">
        <Table className="text-xs">
          <TableHeader>
            <TableRow>
              <TableHead>Run</TableHead>
              <TableHead>Pipeline</TableHead>
              <TableHead>Phase</TableHead>
              <TableHead className="w-0">
                <span className="sr-only">Actions</span>
              </TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {runs.map((r) => (
              <TableRow key={r.name}>
                <TableCell className="font-mono">{r.name}</TableCell>
                <TableCell className="font-mono text-muted-foreground">{r.pipeline}</TableCell>
                <TableCell>
                  <span className="inline-flex items-center gap-2">
                    <PhaseBadge phase={r.phase || 'Pending'} />
                    {asked.has(r.name) && <span className="text-[11px] text-muted-foreground">stopping…</span>}
                  </span>
                </TableCell>
                <TableCell>
                  <ConfirmDialog
                    title={`Stop run ${r.name}?`}
                    body="Its pods are stopped and the run ends Cancelled. This cannot be undone."
                    confirmLabel={`Stop ${r.name}`}
                    destructive
                    onConfirm={() => stopOne(r.name)}
                    trigger={
                      <Button variant="ghost" size="sm" className="h-7 text-muted-foreground hover:text-destructive" aria-label={`Stop ${r.name}`} disabled={asked.has(r.name)}>
                        <Square />
                        Stop
                      </Button>
                    }
                  />
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>
    </section>
  )
}

// DeleteProject deletes the project once its name is typed.
function DeleteProject({ project, envs }: { project: string; envs: EnvSummary[] }) {
  const [open, setOpen] = useState(false)
  const [typed, setTyped] = useState('')
  const del = useDeleteProject()
  const navigate = useNavigate()
  const { toast } = useToast()
  const matches = typed === project

  const onOpenChange = (o: boolean) => {
    if (del.isPending) return
    setOpen(o)
    setTyped('')
    del.reset()
  }

  const submit = (e: FormEvent) => {
    e.preventDefault()
    if (!matches || del.isPending) return
    del.mutate(
      { name: project },
      {
        onSuccess: () => {
          setOpen(false)
          toast({ title: `Deleting project ${project}` })
          navigate('/projects')
        },
      },
    )
  }

  return (
    <Dialog open={open} onOpenChange={onOpenChange}>
      <DialogTrigger asChild>
        <Button variant="destructive" size="sm">
          <Trash2 />
          Delete project
        </Button>
      </DialogTrigger>
      <DialogContent>
        <form onSubmit={submit} className="grid gap-4">
          <DialogHeader>
            <DialogTitle>Delete project {project}?</DialogTitle>
            <DialogDescription asChild>
              <div className="space-y-2">
                <Lines>
                  <li>Every environment ({envs.map((e) => e.name).join(', ') || 'none'}) is removed: its bundle emptied, so its pipelines and queues go.</li>
                  <li>Runnel waits for the runs to end, however long.</li>
                  <li>Then each namespace is deleted with everything in it, secrets included, and last the project.</li>
                </Lines>
              </div>
            </DialogDescription>
          </DialogHeader>
          <div className="grid gap-1.5">
            <Label htmlFor="delete-project-name">
              Type <span className="font-mono">{project}</span> to confirm
            </Label>
            <Input id="delete-project-name" value={typed} onChange={(e) => setTyped(e.target.value)} autoComplete="off" spellCheck={false} className="font-mono" />
          </div>
          {del.error && (
            <p role="alert" className="whitespace-pre-wrap break-words text-xs text-destructive">
              {del.error.message}
            </p>
          )}
          <DialogFooter>
            <Button variant="outline" onClick={() => onOpenChange(false)} disabled={del.isPending}>
              Cancel
            </Button>
            <Button type="submit" variant="destructive" disabled={!matches || del.isPending}>
              Delete {project}
            </Button>
          </DialogFooter>
        </form>
      </DialogContent>
    </Dialog>
  )
}

function Lines({ children }: { children: ReactNode }) {
  return <ul className="list-disc space-y-1 pl-4">{children}</ul>
}
