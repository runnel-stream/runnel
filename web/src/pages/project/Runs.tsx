import { History, SearchX } from 'lucide-react'
import { useMemo } from 'react'
import { useSearchParams } from 'react-router-dom'
import { DegradedBanner } from '../../components/common/DegradedBanner'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import {
  hasRunFilters,
  noRunFilters,
  readRunFilters,
  RunFilterBar,
  toRunFilters,
  writeRunFilters,
  type RunFilterValues,
} from '../../components/common/RunFilters'
import { RunsTable } from '../../components/common/RunsTable'
import { Button } from '../../components/ui/button'
import { useRuns } from '../../lib/queries'
import { EnvNotReady, isReady, useReadyEnv, type TabProps } from './envState'

// Runs is the runs tab: the environment's runs, live and from history,
// filtered by the query string beside ?tab=runs.
export function Runs({ project, env }: TabProps) {
  if (!isReady(env)) return <EnvNotReady env={env} />
  return <RunsList project={project} env={env} />
}

function RunsList({ project, env }: TabProps) {
  const view = useReadyEnv(project.name, env)
  const [search, setSearch] = useSearchParams()
  const filters = useMemo(() => readRunFilters(search), [search])
  // A new filter makes a new query key, so the list starts again from
  // its first page.
  const runs = useRuns({ project: project.name, env: env.name, ...toRunFilters(filters) })

  // A filter change replaces the history entry, so Back leaves the tab
  // rather than undoing one filter at a time.
  const setFilters = (next: RunFilterValues) => setSearch((s) => writeRunFilters(s, next), { replace: true })
  const clear = () => setFilters(noRunFilters)
  const pipelines = view.data?.pipelines.map((p) => p.name) ?? []

  const pages = runs.data?.pages ?? []
  const rows = pages.flatMap((p) => p.runs)
  const degraded = pages.some((p) => p.degraded)
  const filtered = hasRunFilters(filters)

  return (
    <div className="space-y-3">
      <RunFilterBar value={filters} onChange={setFilters} pipelines={pipelines} />
      {degraded && <DegradedBanner what="showing live runs only" />}
      {runs.isPending ? (
        <Loading label="Loading runs…" />
      ) : !runs.data ? (
        <ErrorState title="Runs cannot be read" error={runs.error} onRetry={() => void runs.refetch()} />
      ) : rows.length === 0 ? (
        filtered ? (
          <EmptyState
            icon={SearchX}
            title="No runs match"
            body="No run of this environment passes these filters."
            action={
              <Button variant="outline" size="sm" onClick={clear}>
                Clear filters
              </Button>
            }
          />
        ) : degraded ? (
          <EmptyState icon={History} title="No live runs" body="The run history cannot be read; only live runs are shown." />
        ) : (
          <EmptyState icon={History} title="No runs yet" body={`Runs of ${env.name} show here once they start.`} />
        )
      ) : (
        <>
          <RunsTable rows={rows} virtual />
          <div className="flex items-center justify-between text-xs text-muted-foreground">
            <span>
              {rows.length} {rows.length === 1 ? 'run' : 'runs'}
              {runs.hasNextPage ? ' shown' : ''}
            </span>
            {runs.hasNextPage && (
              <Button variant="outline" size="sm" disabled={runs.isFetchingNextPage} onClick={() => void runs.fetchNextPage()}>
                {runs.isFetchingNextPage ? 'Loading…' : 'Load more'}
              </Button>
            )}
          </div>
          {runs.isFetchNextPageError && <p role="alert" className="text-xs text-destructive">The next page cannot be read: {runs.error?.message}</p>}
        </>
      )}
    </div>
  )
}
