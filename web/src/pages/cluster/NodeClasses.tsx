import { Cpu } from 'lucide-react'
import { EmptyState } from '../../components/common/EmptyState'
import { ErrorState } from '../../components/common/ErrorState'
import { Loading } from '../../components/common/Loading'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../../components/ui/table'
import { formatAgo } from '../../lib/format'
import { useNodeClasses } from '../../lib/queries'
import type { NodeClassSummary } from '../../lib/types'

function resources(r: Record<string, string> | undefined): string {
  const parts = Object.entries(r ?? {}).map(([k, v]) => `${k} ${v}`)
  return parts.length ? parts.join(', ') : '—'
}

function nodes(c: NodeClassSummary): string {
  if (c.nodes === undefined) return '—'
  return (c.ready ?? 0) < c.nodes ? `${c.nodes} (${c.ready ?? 0} ready)` : String(c.nodes)
}

function gpus(c: NodeClassSummary): string {
  const parts = Object.entries(c.extendedResources ?? {}).map(([k, v]) => `${k} ${v}`)
  if (c.gpus) parts.unshift(String(c.gpus))
  return parts.length ? parts.join(', ') : '—'
}

// idle is since when no run has been on the class's nodes, as of asOf.
function idle(c: NodeClassSummary, asOf: string | undefined): string {
  if (!c.nodes) return '—'
  if (c.busyNodes) return `in use (${c.busyNodes} of ${c.nodes})`
  return c.idleSince ? formatAgo(c.idleSince, asOf ? new Date(asOf) : undefined) : 'unknown'
}

// NodeClasses: the install's node classes, with what each requests and
// is limited to, and the nodes each has in the cluster now.
export function NodeClasses() {
  const q = useNodeClasses()
  if (q.isPending) return <Loading />
  if (q.isError) return <ErrorState title="Node classes cannot be read" error={q.error} onRetry={() => void q.refetch()} />
  const classes = q.data.nodeClasses ?? []
  if (classes.length === 0) return <EmptyState icon={Cpu} title="No node classes" body="This install defines no node classes." />
  const table = (
    <Table>
      <TableHeader>
        <TableRow>
          <TableHead>Name</TableHead>
          <TableHead>Description</TableHead>
          <TableHead>Requests</TableHead>
          <TableHead>Limits</TableHead>
          <TableHead>Nodes</TableHead>
          <TableHead>GPUs</TableHead>
          <TableHead>Idle since</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {classes.map((c) => (
          <TableRow key={c.name}>
            <TableCell className="font-medium">{c.name}</TableCell>
            <TableCell className="text-muted-foreground">{c.description || '—'}</TableCell>
            <TableCell className="font-mono text-xs">{resources(c.resources?.requests)}</TableCell>
            <TableCell className="font-mono text-xs">{resources(c.resources?.limits)}</TableCell>
            <TableCell>{nodes(c)}</TableCell>
            <TableCell>{gpus(c)}</TableCell>
            <TableCell>{idle(c, q.data.nodesAsOf)}</TableCell>
          </TableRow>
        ))}
        {q.data.otherNodes ? (
          <TableRow>
            <TableCell className="text-muted-foreground">(other)</TableCell>
            <TableCell className="text-muted-foreground">Nodes of no class</TableCell>
            <TableCell />
            <TableCell />
            <TableCell>{q.data.otherNodes}</TableCell>
            <TableCell />
            <TableCell />
          </TableRow>
        ) : null}
      </TableBody>
    </Table>
  )
  if (!q.data.nodesMessage) return table
  return (
    <div className="space-y-3">
      {table}
      <p className="text-sm text-muted-foreground">{q.data.nodesMessage}</p>
    </div>
  )
}
