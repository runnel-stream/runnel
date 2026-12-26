import { History } from 'lucide-react'
import { DegradedBanner } from '../components/common/DegradedBanner'
import { EmptyState } from '../components/common/EmptyState'
import { ErrorState } from '../components/common/ErrorState'
import { Loading } from '../components/common/Loading'
import { RunsTable } from '../components/common/RunsTable'
import { StatTiles } from '../components/common/StatTiles'
import { CostCard } from '../components/cost/CostCard'
import { useRuns, useRunStats } from '../lib/queries'

// The newest runs of the install the dashboard lists.
const recent = { limit: 20 }
const wholeInstall = {}
// How often the dashboard reads its stats and runs again.
const refresh = { refetchInterval: 10_000 }

// Dashboard: the install's run stats and its newest runs, read again
// every 10 seconds, and its cost (CostCard, every 30 seconds). Each part
// loads and fails on its own; with the history down the stats and runs
// show what is live under one banner.
export function Dashboard() {
  const stats = useRunStats(wholeInstall, refresh)
  const runs = useRuns(recent, refresh)
  const firstPage = runs.data?.pages[0]
  const degraded = !!stats.data?.degraded || !!firstPage?.degraded

  return (
    <div className="space-y-6">
      <div className="space-y-1">
        <h1 className="text-2xl font-semibold tracking-tight">Dashboard</h1>
        <p className="text-sm text-muted-foreground">Run statistics and recent runs of this install.</p>
      </div>

      {degraded && <DegradedBanner what="only live runs are shown" />}

      {stats.isPending ? (
        <Loading label="Loading run statistics…" />
      ) : stats.isError ? (
        <ErrorState title="Run statistics cannot be read" error={stats.error} onRetry={() => void stats.refetch()} />
      ) : (
        <StatTiles stats={stats.data} />
      )}

      <CostCard />

      <section aria-labelledby="recent-runs" className="space-y-3">
        <h2 id="recent-runs" className="text-sm font-semibold">
          Recent runs
        </h2>
        {runs.isPending ? (
          <Loading label="Loading runs…" />
        ) : runs.isError ? (
          <ErrorState title="Runs cannot be read" error={runs.error} onRetry={() => void runs.refetch()} />
        ) : !firstPage?.runs.length ? (
          degraded ? (
            <EmptyState icon={History} title="No live runs" body="The run history cannot be read; only live runs are shown." />
          ) : (
            <EmptyState icon={History} title="No runs yet" body="Runs of every project show here once they start." />
          )
        ) : (
          <RunsTable rows={firstPage.runs} showPipeline showEnvironment />
        )}
      </section>
    </div>
  )
}
