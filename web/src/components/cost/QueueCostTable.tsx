import { whollyUnpriced } from '../../lib/cost'
import type { QueueCostAnswer } from '../../lib/types'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table'
import { Dash, Money } from './Money'

// QueueCostTable lists a project's queues with what each has spent, the
// mean cost of its recent runs, the items waiting, and the projection
// (spent plus waiting items at the mean), which is shown as "about". A
// queue whose time had no price at all says "no price" in each: its
// recent runs are part of what it spent, so their mean had none either.
export function QueueCostTable({ answer }: { answer: QueueCostAnswer }) {
  const { currency, queues } = answer
  return (
    <section aria-labelledby="cost-queues" className="space-y-2">
      <div>
        <h2 id="cost-queues" className="text-sm font-semibold">
          Queues
        </h2>
        <p className="text-xs text-muted-foreground">
          Spent is since the queue's first run. The mean is over runs that ended in the last 24 hours (at least 5); the projection adds the waiting
          items at that mean.
        </p>
      </div>
      {queues.length === 0 ? (
        <p className="text-xs text-muted-foreground">No queues.</p>
      ) : (
        <Table aria-label="Queues" className="text-xs">
          <TableHeader>
            <TableRow>
              <TableHead>Queue</TableHead>
              <TableHead>Environment</TableHead>
              <TableHead className="text-right">Spent</TableHead>
              <TableHead className="text-right">Mean per run</TableHead>
              <TableHead className="text-right">Waiting</TableHead>
              <TableHead className="text-right">Projected</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {queues.map((q) => {
              const noPrice = whollyUnpriced(q.spent, q.machineSeconds, q.unpricedSeconds)
              return (
                <TableRow key={`${q.environment}/${q.queue}`}>
                  <TableCell className="font-mono font-medium">{q.queue}</TableCell>
                  <TableCell className="font-mono text-muted-foreground">{q.environment}</TableCell>
                  <TableCell className="text-right">
                    <Money amount={q.spent} currency={currency} atLeast={q.atLeast} noPrice={noPrice} />
                  </TableCell>
                  <TableCell className="text-right">
                    {q.meanPerRun === null ? <Dash /> : <Money amount={q.meanPerRun} currency={currency} atLeast={q.atLeast} noPrice={noPrice} />}
                  </TableCell>
                  <TableCell className="text-right tabular-nums">{q.waiting === null ? <Dash /> : q.waiting.toLocaleString()}</TableCell>
                  <TableCell className="whitespace-nowrap text-right">
                    {q.projected === null ? (
                      <Dash />
                    ) : noPrice ? (
                      <Money amount={q.projected} currency={currency} noPrice />
                    ) : (
                      <>
                        about <Money amount={q.projected} currency={currency} atLeast={q.atLeast} />
                      </>
                    )}
                  </TableCell>
                </TableRow>
              )
            })}
          </TableBody>
        </Table>
      )}
    </section>
  )
}
