import { addMoney, whollyUnpriced } from '../../lib/cost'
import { formatMachineHours } from '../../lib/format'
import type { CostAnswer } from '../../lib/types'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table'
import { Money } from './Money'

// The lines of GET /api/cost?groupBy=line, in the order shown.
const lines = [
  { key: 'project', label: 'Projects' },
  { key: 'system', label: 'System' },
  { key: 'idle', label: 'Idle' },
] as const

// LineCost shows the cluster's cost by line: the share of projects' pods,
// of Runnel's own pods, and of the machines no Runnel pod ran on (idle).
export function LineCost({ answer, label }: { answer: CostAnswer; label: string }) {
  const buckets = (key: string) => answer.series.filter((s) => s.key === key).flatMap((s) => s.buckets)
  const amount = (key: string) => buckets(key).reduce((n, b) => addMoney(n, b.amount), 0)
  const sum = (key: string, f: 'machineSeconds' | 'unpricedSeconds') => buckets(key).reduce((n, b) => n + b[f], 0)
  return (
    <Table aria-label={label} className="text-xs">
      <TableHeader>
        <TableRow>
          <TableHead>Line</TableHead>
          <TableHead className="text-right">Amount</TableHead>
          <TableHead className="text-right">Machine-hours</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {lines.map((l) => (
          <TableRow key={l.key}>
            <TableCell className="font-medium">{l.label}</TableCell>
            <TableCell className="text-right">
              <Money
                amount={amount(l.key)}
                currency={answer.currency}
                atLeast={sum(l.key, 'unpricedSeconds') > 0}
                noPrice={whollyUnpriced(amount(l.key), sum(l.key, 'machineSeconds'), sum(l.key, 'unpricedSeconds'))}
              />
            </TableCell>
            <TableCell className="text-right tabular-nums">{formatMachineHours(sum(l.key, 'machineSeconds'))}</TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  )
}
