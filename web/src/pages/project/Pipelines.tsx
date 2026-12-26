import { Copy, ExternalLink, GitBranch, Play, Plus, Search, Trash2 } from 'lucide-react'
import { useQueryClient } from '@tanstack/react-query'
import { useId, useMemo, useState } from 'react'
import { Link } from 'react-router-dom'
import { DeletePipelineDialog } from '../../components/common/DeletePipelineDialog'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { PhaseBadge } from '../../components/common/PhaseBadge'
import { RunDialog } from '../../components/common/RunDialog'
import { CopyToEnvDialog, NOT_VALID_TO_COPY } from '../../components/editor/CopyToEnvDialog'
import { NewPipelineDialog } from '../../components/editor/NewPipelineDialog'
import { Button } from '../../components/ui/button'
import { Input } from '../../components/ui/input'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table'
import { Tooltip } from '../../components/ui/tooltip'
import { formatAgo, formatTime } from '../../lib/format'
import { pipelineQuery } from '../../lib/queries'
import type { PipelineView, RunView } from '../../lib/types'
import { EnvNotReady, isReady, useReadyEnv, type TabProps } from './envState'

const seg = encodeURIComponent

// Pipelines lists the environment's pipelines: validity, size and last
// run, with open, run, copy to another environment and delete; and makes new ones.
export function Pipelines({ project, env }: TabProps) {
  const view = useReadyEnv(project.name, env)
  const [filter, setFilter] = useState('')
  const [running, setRunning] = useState<string | null>(null)
  const [copying, setCopying] = useState<string | null>(null)
  const client = useQueryClient()

  // The newest run of each pipeline, from the environment's newest runs.
  const lastRun = useMemo(() => {
    const m = new Map<string, RunView>()
    for (const r of view.data?.runs ?? []) if (!m.has(r.pipeline)) m.set(r.pipeline, r)
    return m
  }, [view.data])

  if (!isReady(env)) return <EnvNotReady env={env} />
  if (view.isPending) return <Loading label="Loading pipelines…" />
  if (view.isError) return <ErrorState title="Pipelines cannot be read" error={view.error} onRetry={() => void view.refetch()} />

  const all = view.data.pipelines
  const newPipeline = (
    <NewPipelineDialog
      project={project.name}
      env={env.name}
      existing={all.map((p) => p.name)}
      trigger={
        <Button size="sm">
          <Plus />
          New pipeline
        </Button>
      }
    />
  )
  if (all.length === 0) {
    return <EmptyState icon={GitBranch} title="No pipelines" body={`Pipelines applied to ${env.name} show here.`} action={newPipeline} />
  }
  const needle = filter.trim().toLowerCase()
  const shown = needle ? all.filter((p) => p.name.toLowerCase().includes(needle)) : all
  const base = `/projects/${seg(project.name)}/${seg(env.name)}`

  return (
    <div className="space-y-3">
      <div className="flex items-center gap-3">
        <div className="relative w-64">
          <Search aria-hidden className="absolute left-2.5 top-1/2 h-3.5 w-3.5 -translate-y-1/2 text-muted-foreground" />
          <Input aria-label="Filter pipelines" placeholder="Filter pipelines" value={filter} onChange={(e) => setFilter(e.target.value)} className="h-8 pl-8 text-xs" />
        </div>
        <span className="text-xs text-muted-foreground">
          {shown.length === all.length ? `${all.length} ${all.length === 1 ? 'pipeline' : 'pipelines'}` : `${shown.length} of ${all.length}`}
        </span>
        <div className="ml-auto">{newPipeline}</div>
      </div>

      {shown.length === 0 ? (
        <p className="rounded-lg border border-dashed py-10 text-center text-sm text-muted-foreground">No pipeline matches “{filter.trim()}”.</p>
      ) : (
        <div className="rounded-lg border bg-card">
          <Table className="text-xs">
            <TableHeader>
              <TableRow>
                <TableHead>Name</TableHead>
                <TableHead>Status</TableHead>
                <TableHead className="text-right">Nodes</TableHead>
                <TableHead>Last run</TableHead>
                <TableHead className="w-0">
                  <span className="sr-only">Actions</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {shown.map((p) => (
                <PipelineRow key={p.name} base={base} project={project.name} env={env.name} pipeline={p} last={lastRun.get(p.name)} onRun={() => setRunning(p.name)} onCopy={() => setCopying(p.name)} />
              ))}
            </TableBody>
          </Table>
        </div>
      )}

      {copying && (
        <CopyToEnvDialog
          key={copying}
          project={project.name}
          env={env.name}
          name={copying}
          open
          onOpenChange={(o) => !o && setCopying(null)}
          load={async () => (await client.fetchQuery({ ...pipelineQuery(project.name, env.name, copying), staleTime: 0 })).object}
        />
      )}
      {running && <RunDialog project={project.name} env={env.name} pipeline={running} open onOpenChange={(o) => !o && setRunning(null)} />}
    </div>
  )
}

interface RowProps {
  base: string
  project: string
  env: string
  pipeline: PipelineView
  last?: RunView
  onRun: () => void
  onCopy: () => void
}

function PipelineRow({ base, project, env, pipeline: p, last, onRun, onCopy }: RowProps) {
  const canvas = `${base}/pipelines/${seg(p.name)}`
  // Only a valid pipeline is copied, as on the canvas; one not judged yet
  // (no message) may be.
  const copyBlocked = !p.valid && p.message ? NOT_VALID_TO_COPY : undefined
  const copyWhy = useId()

  return (
    <TableRow>
      <TableCell className="font-mono font-medium">
        <Link to={canvas} className="hover:underline">
          {p.name}
        </Link>
      </TableCell>
      <TableCell className="max-w-[28rem]">
        <Validity pipeline={p} />
      </TableCell>
      <TableCell className="text-right tabular-nums">{p.nodes.length}</TableCell>
      <TableCell>
        {last ? (
          <Link to={`${base}/runs/${seg(last.name)}`} className="inline-flex items-center gap-2 hover:underline">
            <PhaseBadge phase={last.phase} />
            <span className="text-muted-foreground" title={formatTime(last.start)}>
              {last.start ? formatAgo(last.start) : 'not started'}
            </span>
          </Link>
        ) : (
          <span className="text-muted-foreground">Never run</span>
        )}
      </TableCell>
      <TableCell>
        <div className="flex items-center justify-end gap-1">
          <Tooltip label={`Open ${p.name}`}>
            <Button asChild variant="ghost" size="icon" className="h-7 w-7">
              <Link to={canvas} aria-label={`Open ${p.name}`}>
                <ExternalLink />
              </Link>
            </Button>
          </Tooltip>
          <Tooltip label={`Run ${p.name}`}>
            <Button variant="ghost" size="icon" className="h-7 w-7" aria-label={`Run ${p.name}`} onClick={onRun}>
              <Play />
            </Button>
          </Tooltip>
          <Tooltip label={copyBlocked ?? 'Copy to environment…'}>
            <span className="inline-flex">
              <Button
                variant="ghost"
                size="icon"
                className="h-7 w-7"
                aria-label={`Copy ${p.name} to environment…`}
                aria-describedby={copyBlocked ? copyWhy : undefined}
                disabled={copyBlocked !== undefined}
                onClick={onCopy}
              >
                <Copy />
              </Button>
            </span>
          </Tooltip>
          {copyBlocked && (
            <span id={copyWhy} className="sr-only">
              {copyBlocked}
            </span>
          )}
          <DeletePipelineDialog
            project={project}
            env={env}
            name={p.name}
            trigger={
              <Button variant="ghost" size="icon" className="h-7 w-7 text-muted-foreground hover:text-destructive" aria-label={`Delete ${p.name}`}>
                <Trash2 />
              </Button>
            }
          />
        </div>
      </TableCell>
    </TableRow>
  )
}

// Validity is the operator's verdict on a pipeline: valid, invalid with
// its reason, or none yet (not valid and no message).
function Validity({ pipeline: p }: { pipeline: PipelineView }) {
  if (p.valid) return <span className="text-emerald-700 dark:text-emerald-300">Valid</span>
  if (!p.message) return <span className="text-muted-foreground">Not checked yet</span>
  return <span className="whitespace-pre-wrap break-words text-destructive">{`invalid: ${p.message}`}</span>
}
