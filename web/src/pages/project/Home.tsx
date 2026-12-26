import { History } from 'lucide-react'
import type { ReactNode } from 'react'
import { EnvGraph } from '../../components/canvas/EnvGraph'
import { DegradedBanner } from '../../components/common/DegradedBanner'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { PhaseBadge } from '../../components/common/PhaseBadge'
import { RunsTable } from '../../components/common/RunsTable'
import { StatTiles } from '../../components/common/StatTiles'
import { cn } from '../../components/ui/cn'
import { useRuns, useRunStats } from '../../lib/queries'
import type { BundleView, Condition } from '../../lib/types'
import { EnvNotReady, isReady, useReadyEnv, type TabProps } from './envState'

// How many of the environment's newest runs Home lists.
const recentRuns = 10

// Home: the environment at a glance (phase, bundle, node class), a map of
// its pipelines and queues, the project's run statistics and the
// environment's newest runs.
export function Home({ project, env }: TabProps) {
  const view = useReadyEnv(project.name, env)
  const stats = useRunStats({ project: project.name })
  const runs = useRuns({ project: project.name, env: env.name, limit: recentRuns })
  const firstPage = runs.data?.pages[0]

  return (
    <div className="space-y-6">
      <section aria-labelledby="home-env" className="rounded-lg border bg-card">
        <div className="flex items-center justify-between border-b px-4 py-3">
          <h2 id="home-env" className="text-sm font-semibold">
            Environment
          </h2>
          <PhaseBadge phase={env.phase || 'Creating'} />
        </div>
        <dl className="grid grid-cols-4 divide-x text-xs">
          <Fact label="Namespace">
            <span className="font-mono">{env.namespace || '—'}</span>
          </Fact>
          <Fact label="Node class">{env.nodeClass ? <span className="font-mono">{env.nodeClass}</span> : <span className="text-muted-foreground">None</span>}</Fact>
          <Fact label="Applied revision">
            {view.data ? <Revision bundle={view.data.bundle} /> : <span className="tabular-nums">{env.appliedRevision || '—'}</span>}
          </Fact>
          <Fact label="Objects">{view.data ? <Objects bundle={view.data.bundle} /> : '—'}</Fact>
        </dl>
        {env.message && isReady(env) && <p className="whitespace-pre-wrap break-words border-t px-4 py-2 text-xs text-muted-foreground">{env.message}</p>}
        <div className="border-t px-4 py-3">
          {!isReady(env) ? (
            <EnvNotReady env={env} className="py-6" />
          ) : view.isPending ? (
            <Loading label="Loading environment…" className="py-4" />
          ) : view.isError ? (
            <ErrorState title="The environment cannot be read" error={view.error} onRetry={() => void view.refetch()} />
          ) : (
            <Conditions conditions={view.data.bundle.conditions} />
          )}
        </div>
      </section>

      {isReady(env) && (
        <section aria-labelledby="home-graph" className="space-y-3">
          <h2 id="home-graph" className="text-sm font-semibold">
            Pipelines and queues
          </h2>
          <EnvGraph project={project.name} env={env.name} />
        </section>
      )}

      <section aria-labelledby="home-stats" className="space-y-3">
        <div className="flex items-baseline justify-between">
          <h2 id="home-stats" className="text-sm font-semibold">
            Runs of project {project.name}
          </h2>
          <span className="text-xs text-muted-foreground">All environments of the project</span>
        </div>
        {stats.isPending ? (
          <Loading label="Loading run statistics…" />
        ) : stats.isError ? (
          <ErrorState title="Run statistics cannot be read" error={stats.error} onRetry={() => void stats.refetch()} />
        ) : (
          <StatTiles stats={stats.data} />
        )}
      </section>

      <section aria-labelledby="home-runs" className="space-y-3">
        <h2 id="home-runs" className="text-sm font-semibold">
          Recent runs of {env.name}
        </h2>
        {firstPage?.degraded && <DegradedBanner what="only live runs are shown" />}
        {runs.isPending ? (
          <Loading label="Loading runs…" />
        ) : runs.isError ? (
          <ErrorState title="Runs cannot be read" error={runs.error} onRetry={() => void runs.refetch()} />
        ) : !firstPage?.runs.length ? (
          firstPage?.degraded ? (
            <EmptyState icon={History} title="No live runs" body="The run history cannot be read; only live runs are shown." />
          ) : (
            <EmptyState icon={History} title="No runs yet" body={`Runs of ${env.name} show here once they start.`} />
          )
        ) : (
          <div className="rounded-lg border bg-card">
            <RunsTable rows={firstPage.runs} />
          </div>
        )}
      </section>
    </div>
  )
}

function Fact({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div className="px-4 py-3">
      <dt className="text-[11px] font-medium uppercase tracking-wide text-muted-foreground">{label}</dt>
      <dd className="mt-1 truncate text-sm">{children}</dd>
    </div>
  )
}

// Revision is the applied revision of the bundle against the written one.
function Revision({ bundle: b }: { bundle: BundleView }) {
  const behind = b.appliedRevision < b.revision
  return (
    <span className="inline-flex items-center gap-2">
      <span className="tabular-nums">{`${b.appliedRevision} of ${b.revision}`}</span>
      {behind && <span className="text-[11px] text-amber-700 dark:text-amber-300">applying</span>}
    </span>
  )
}

function Objects({ bundle: b }: { bundle: BundleView }) {
  const pending = b.objects.filter((o) => !o.applied).length
  return (
    <span className="tabular-nums">
      {b.objects.length}
      {pending > 0 && <span className="ml-2 text-[11px] text-amber-700 dark:text-amber-300">{pending} not applied</span>}
    </span>
  )
}

// Conditions lists the bundle's conditions: type, status, reason and the
// applier's message.
function Conditions({ conditions }: { conditions: Condition[] }) {
  if (conditions.length === 0) return <p className="text-xs text-muted-foreground">The applier has reported no conditions yet.</p>
  return (
    <ul aria-label="Bundle conditions" className="space-y-2">
      {conditions.map((c) => (
        <li key={c.type} className="flex items-start gap-3 text-xs">
          <span
            className={cn(
              'mt-0.5 h-2 w-2 shrink-0 rounded-full',
              c.status === 'True' ? 'bg-emerald-500' : c.status === 'False' ? 'bg-amber-500' : 'bg-muted-foreground/60',
            )}
            aria-hidden
          />
          <span className="w-28 shrink-0 font-medium">{c.type}</span>
          <span className="w-12 shrink-0 text-muted-foreground">{c.status}</span>
          <span className="w-32 shrink-0 truncate font-mono text-[11px] text-muted-foreground">{c.reason || '—'}</span>
          <span className="min-w-0 flex-1 whitespace-pre-wrap break-words">{c.message}</span>
        </li>
      ))}
    </ul>
  )
}
