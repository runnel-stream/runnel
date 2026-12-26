import type { ReactNode } from 'react'
import { whollyUnpriced } from '../../lib/cost'
import { formatMachineHours } from '../../lib/format'
import type { MachineGroupCost } from '../../lib/types'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table'
import { Money } from './Money'

interface MachinesTableProps {
  // The table's accessible name.
  label: string
  currency: string
  groups: MachineGroupCost[]
  // An action for a row (Set price), when the table offers one.
  action?: (g: MachineGroupCost) => ReactNode
}

// MachinesTable lists machine groups: instance type, spot or not, zone,
// the price entry that priced them ("no price" for none), how many
// machines, their hours and their amount.
export function MachinesTable({ label, currency, groups, action }: MachinesTableProps) {
  return (
    <Table aria-label={label} className="text-xs">
      <TableHeader>
        <TableRow>
          <TableHead>Type</TableHead>
          <TableHead>Spot</TableHead>
          <TableHead>Zone</TableHead>
          <TableHead>Price group</TableHead>
          <TableHead className="text-right">Machines</TableHead>
          <TableHead className="text-right">Hours</TableHead>
          <TableHead className="text-right">Amount</TableHead>
          {action && (
            <TableHead className="w-0">
              <span className="sr-only">Actions</span>
            </TableHead>
          )}
        </TableRow>
      </TableHeader>
      <TableBody>
        {groups.map((g) => (
          <TableRow key={[g.instanceType, g.spot, g.spotLabel, g.zone, g.machineGroup].join('|')}>
            <TableCell className="font-mono font-medium">{g.instanceType || '—'}</TableCell>
            <TableCell title={g.spotLabel || undefined}>{g.spot ? 'Spot' : <span className="text-muted-foreground">—</span>}</TableCell>
            <TableCell className="font-mono text-muted-foreground">{g.zone || '—'}</TableCell>
            <TableCell className="font-mono">{g.machineGroup || <span className="font-sans text-amber-700 dark:text-amber-300">no price</span>}</TableCell>
            <TableCell className="text-right tabular-nums">{g.machines.toLocaleString()}</TableCell>
            <TableCell className="text-right tabular-nums">{formatMachineHours(g.machineSeconds)}</TableCell>
            <TableCell className="text-right">
              <Money
                amount={g.amount}
                currency={currency}
                atLeast={g.unpricedSeconds > 0}
                noPrice={whollyUnpriced(g.amount, g.machineSeconds, g.unpricedSeconds)}
              />
            </TableCell>
            {action && <TableCell className="text-right">{action(g)}</TableCell>}
          </TableRow>
        ))}
      </TableBody>
    </Table>
  )
}
