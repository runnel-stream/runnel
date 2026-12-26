import { CircleDollarSign, DatabaseZap, RotateCw } from 'lucide-react'
import { useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { DegradedBanner } from '../../components/common/DegradedBanner'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { CostChart } from '../../components/cost/CostChart'
import { CostFigures } from '../../components/cost/CostFigures'
import { MachinesTable } from '../../components/cost/MachinesTable'
import { QueueCostTable } from '../../components/cost/QueueCostTable'
import { Segmented } from '../../components/cost/Segmented'
import { Button } from '../../components/ui/button'
import { ApiError } from '../../lib/api'
import { costRangeOf, costRanges, isEmptyCost, type CostRangeValue } from '../../lib/cost'
import { noCostYet } from '../../components/cost/CostCard'
import { formatUnpricedTime } from '../../lib/format'
import { useCost, useCostMachines, useCostQueues } from '../../lib/queries'
import type { CostAnswer } from '../../lib/types'
import type { TabProps } from './envState'

// The tab reads its cost again this often while it is shown.
const poll = { refetchInterval: 30_000 }

const scopes = [
  { value: 'project', label: 'Project' },
  { value: 'env', label: 'This environment' },
] as const

const splits = [
  { value: 'environment', label: 'Environment' },
  { value: 'pipeline', label: 'Pipeline' },
  { value: 'queue', label: 'Queue' },
] as const

type Scope = (typeof scopes)[number]['value']
type Split = (typeof splits)[number]['value']

// How each step reads in the chart's name.
const stepText: Record<string, string> = { '1m': 'minute', '5m': '5 minutes', '1h': 'hour', '1d': 'day' }

// The answer of a console without a run history (history.go noHistory).
const notConfigured = 'this console has no run history configured'

// Cost shows what the project (or this environment) cost over a range:
// the spent, burn rate and today figures, the amounts per step split by
// environment, pipeline or queue, its queues' spending and projections,
// and the machines its pods ran on in the range. Every figure is an
// estimate from the price list.
export function Cost({ project, env }: TabProps) {
  const [scope, setScope] = useState<Scope>('project')
  const [range, setRange] = useState<CostRangeValue>('24h')
  const [split, setSplit] = useState<Split>('pipeline')
  const r = costRangeOf(range)
  // Grouping by environment, pipeline or queue merges equal names of
  // different projects, so the project is always sent.
  const environment = scope === 'env' ? env.name : undefined
  const cost = useCost({ groupBy: split, step: r.step, sinceMs: r.ms, project: project.name, environment }, poll)
  const queues = useCostQueues(project.name, environment, poll)
  const machines = useCostMachines({ sinceMs: r.ms, project: project.name, environment }, poll)

  const controls = (
    <div className="flex flex-wrap items-center gap-x-4 gap-y-2">
      <Segmented label="Scope" value={scope} options={scopes} onChange={setScope} />
      <Segmented label="Range" value={range} options={costRanges} onChange={setRange} />
      <div className="flex items-center gap-2">
        <span className="text-xs text-muted-foreground">Split by</span>
        <Segmented label="Split by" value={split} options={splits} onChange={setSplit} />
      </div>
    </div>
  )

  return (
    <div className="space-y-5">
      {controls}
      <CostBody
        query={cost}
        render={(answer) => (
          <>
            {answer.summary.unpricedSeconds > 0 && <UnpricedNote seconds={answer.summary.unpricedSeconds} />}
            <CostFigures summary={answer.summary} currency={answer.currency} />
            {/* Named from the answer: while the next one loads after a switch, the chart still shows this one. */}
            <CostChart answer={answer} label={`Cost by ${answer.groupBy}, per ${stepText[answer.step] ?? answer.step}`} />
            {queues.isPending ? (
              <Loading label="Loading queues…" />
            ) : queues.isError ? (
              <ErrorState title="The cost of queues cannot be read" error={queues.error} onRetry={() => void queues.refetch()} />
            ) : (
              <QueueCostTable answer={queues.data} />
            )}
            <section aria-labelledby="cost-machines" className="space-y-2">
              <div>
                <h2 id="cost-machines" className="text-sm font-semibold">
                  Machines
                </h2>
                <p className="text-xs text-muted-foreground">
                  The machines this project's pods ran on in this range, with the project's share of their hours and cost.
                </p>
              </div>
              {machines.isPending ? (
                <Loading label="Loading machines…" />
              ) : machines.isError ? (
                <ErrorState title="Machines cannot be read" error={machines.error} onRetry={() => void machines.refetch()} />
              ) : machines.data.groups.length === 0 ? (
                <p className="text-xs text-muted-foreground">No machines recorded in this range.</p>
              ) : (
                <MachinesTable label="Machines" currency={machines.data.currency} groups={machines.data.groups} />
              )}
            </section>
          </>
        )}
      />
    </div>
  )
}

interface CostBodyProps {
  query: ReturnType<typeof useCost>
  render: (answer: CostAnswer) => ReactNode
}

// CostBody shows the cost read's states: loading, a history that is not
// configured or not reachable, another failure, nothing recorded yet, or
// what render makes of the answer.
function CostBody({ query, render }: CostBodyProps) {
  if (query.isPending) return <Loading label="Loading cost…" />
  if (query.isError && !query.data) {
    const e = query.error
    if (e instanceof ApiError && e.status === 503 && e.message === notConfigured) {
      return <EmptyState icon={DatabaseZap} title="Run history is not configured for this install." body="Cost is kept in the run history." />
    }
    if (e instanceof ApiError && e.status === 503) {
      return (
        <div className="space-y-3">
          <DegradedBanner what="cost cannot be shown." />
          <Button variant="outline" size="sm" onClick={() => void query.refetch()}>
            <RotateCw />
            Retry
          </Button>
        </div>
      )
    }
    return <ErrorState title="Cost cannot be read" error={e} onRetry={() => void query.refetch()} />
  }
  const answer = query.data
  if (!answer) return null
  if (isEmptyCost(answer)) {
    return <EmptyState icon={CircleDollarSign} title="No cost recorded yet." body={noCostYet} />
  }
  return <>{render(answer)}</>
}

// UnpricedNote says how much machine time of the range has no price
// (hours, or minutes when under a hundredth of an hour), and where to set
// one; the money figures are then at least.
function UnpricedNote({ seconds }: { seconds: number }) {
  const time = formatUnpricedTime(seconds)
  return (
    <p className="rounded-md border border-amber-500/30 bg-amber-500/10 px-3 py-2 text-xs text-amber-800 dark:text-amber-200">
      {time} {time.endsWith('s') ? 'have' : 'has'} no price: set one in{' '}
      <Link to="/cluster/prices" className="font-medium underline underline-offset-2">
        Cluster settings
      </Link>
    </p>
  )
}
