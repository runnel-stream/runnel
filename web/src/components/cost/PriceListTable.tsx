import { ArrowDown, ArrowUp, Pencil, Trash2 } from 'lucide-react'
import type { ReactNode } from 'react'
import type { MachinePrice } from '../../lib/types'
import { Button } from '../ui/button'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table'
import { Tooltip } from '../ui/tooltip'

interface PriceListTableProps {
  machines: MachinePrice[]
  // While a write is in flight, the actions wait.
  busy: boolean
  onEdit: (m: MachinePrice) => void
  onRemove: (m: MachinePrice) => void
  // Moves the entry at index i by delta places (-1 up, +1 down).
  onMove: (i: number, delta: -1 | 1) => void
}

// PriceListTable lists the price list's entries in order (a machine takes
// the first that matches), each with its labels, price and whether shared,
// and the buttons that move, edit and remove one.
export function PriceListTable({ machines, busy, onEdit, onRemove, onMove }: PriceListTableProps) {
  const action = (label: string, tip: string, icon: ReactNode, onClick: () => void, disabled = false, className = 'h-7 w-7 text-muted-foreground') => (
    <Tooltip label={tip}>
      {/* A disabled button gets no pointer events: the span keeps the tooltip. */}
      <span>
        <Button variant="ghost" size="icon" className={className} aria-label={label} disabled={busy || disabled} onClick={onClick}>
          {icon}
        </Button>
      </span>
    </Tooltip>
  )
  return (
    <Table aria-label="Price list" className="text-xs">
      <TableHeader>
        <TableRow>
          <TableHead className="w-10 text-right">Order</TableHead>
          <TableHead>Name</TableHead>
          <TableHead>Node labels</TableHead>
          <TableHead className="text-right">Per hour</TableHead>
          <TableHead>Shared</TableHead>
          <TableHead className="w-0">
            <span className="sr-only">Actions</span>
          </TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {machines.map((m, i) => (
          <TableRow key={m.name}>
            <TableCell className="text-right tabular-nums text-muted-foreground">{i + 1}</TableCell>
            <TableCell className="font-mono font-medium">{m.name}</TableCell>
            <TableCell>
              <div className="flex flex-wrap gap-1">
                {Object.entries(m.nodeSelector).map(([k, v]) => (
                  <span key={k} className="rounded border bg-muted/50 px-1.5 py-0.5 font-mono text-[11px]">
                    {k}={v}
                  </span>
                ))}
              </div>
            </TableCell>
            <TableCell className="text-right font-mono tabular-nums">{m.perHour}</TableCell>
            <TableCell>{m.shared ? 'Yes' : <span className="text-muted-foreground">No</span>}</TableCell>
            <TableCell>
              <div className="flex items-center justify-end gap-0.5">
                {action(`Move ${m.name} up`, 'Move up', <ArrowUp />, () => onMove(i, -1), i === 0)}
                {action(`Move ${m.name} down`, 'Move down', <ArrowDown />, () => onMove(i, 1), i === machines.length - 1)}
                {action(`Edit ${m.name}`, 'Edit', <Pencil />, () => onEdit(m))}
                {action(`Remove ${m.name}`, 'Remove', <Trash2 />, () => onRemove(m), false, 'h-7 w-7 text-muted-foreground hover:text-destructive')}
              </div>
            </TableCell>
          </TableRow>
        ))}
      </TableBody>
    </Table>
  )
}
