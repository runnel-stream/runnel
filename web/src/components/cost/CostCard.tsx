import { Link } from 'react-router-dom'
import { ApiError } from '../../lib/api'
import { isEmptyCost, stackBuckets, whollyUnpriced } from '../../lib/cost'
import { useCost } from '../../lib/queries'
import type { CostAnswer } from '../../lib/types'
import { ErrorState } from '../common/ErrorState'
import { Loading } from '../common/Loading'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table'
import { BurnRate, Figure, todayTip } from './CostFigures'
import { Money } from './Money'

// What an install that never recorded a minute is told: the meter may not
// be running at all.
export const noCostYet =
  'The operator records cost once a minute from the moment it may read machines; see Cluster settings → Prices and the cost guide if this stays empty.'

// The card reads the last day by the hour, again every 30 seconds.
const request = { groupBy: 'project', step: '1h' }
const poll = { refetchInterval: 30_000 }

// CostCard is the dashboard's cost: the cluster's burn rate and today's
// amount, and the last day's amount of each project and overhead line.
export function CostCard() {
  const q = useCost(request, poll)
  return (
    <section aria-labelledby="dashboard-cost" className="space-y-3">
      <div className="flex items-center justify-between gap-2">
        <h2 id="dashboard-cost" className="text-sm font-semibold">
          Cost
        </h2>
        <Link to="/cluster/prices" className="text-xs text-muted-foreground underline-offset-2 hover:text-foreground hover:underline">
          Prices
        </Link>
      </div>
      {q.isPending ? (
        <Loading label="Loading cost…" />
      ) : q.isError && !q.data ? (
        q.error instanceof ApiError && q.error.status === 503 ? (
          <p className="text-xs text-muted-foreground">Cost cannot be shown: {q.error.message}.</p>
        ) : (
          <ErrorState title="Cost cannot be read" error={q.error} onRetry={() => void q.refetch()} />
        )
      ) : q.data && isEmptyCost(q.data) ? (
        <p className="text-xs text-muted-foreground">
          No cost recorded yet. {noCostYet}
        </p>
      ) : q.data ? (
        <CostCardBody answer={q.data} />
      ) : null}
    </section>
  )
}

function CostCardBody({ answer }: { answer: CostAnswer }) {
  const stack = stackBuckets(answer)
  const label = 'Cost by project (last 24 hours)'
  return (
    <div className="grid gap-3 md:grid-cols-[auto_minmax(0,1fr)]">
      <div className="grid grid-cols-2 divide-x self-start rounded-lg border bg-card">
        <Figure label="Burn rate" valueClassName="text-xl">
          <BurnRate summary={answer.summary} currency={answer.currency} />
        </Figure>
        <Figure label="Today" tip={todayTip} valueClassName="text-xl">
          <Money amount={answer.summary.today} currency={answer.currency} atLeast={answer.summary.todayAtLeast} />
        </Figure>
      </div>
      <Table aria-label={label} className="text-xs">
        <TableHeader>
          <TableRow>
            <TableHead>Project</TableHead>
            <TableHead className="text-right">Last 24 hours</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {stack.keys.map((k) => (
            <TableRow key={k}>
              <TableCell className="font-mono">{k}</TableCell>
              <TableCell className="text-right">
                <Money
                  amount={stack.totals[k]}
                  currency={answer.currency}
                  atLeast={stack.unpriced[k] > 0}
                  noPrice={whollyUnpriced(stack.totals[k], stack.seconds[k], stack.unpriced[k])}
                />
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </div>
  )
}
