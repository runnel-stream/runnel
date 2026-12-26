import { Handle, Position, type Node, type NodeProps } from '@xyflow/react'
import { TriangleAlert } from 'lucide-react'
import { memo } from 'react'
import { formatBytes } from '../../lib/format'
import { NODE_BASE_HEIGHT, nodeSize, portY, type Port, type StepNodeData } from '../../lib/graph'
import { phaseOf } from '../../lib/phase'
import { cn } from '../ui/cn'

// StepStatus is what run mode knows of a node: its phase in the run, the
// attempt it is on (1-based) and its restarts, the slots of a parallel
// node, the message of its failure, and, for a run followed live, whether
// its bytes moved lately and the bytes waiting for it to read.
export interface StepStatus {
  phase: string
  attempt: number
  restarts: number
  slots?: { ready: number; total: number }
  message?: string
  // undefined: not known (a finished run, edit mode).
  moving?: boolean
  lagBytes?: number
}

// The header strip's colour for each descriptor category; anything else
// (an image node, a missing rill) is neutral.
const categoryHue: Record<string, string> = {
  source: '172 62% 32%',
  transform: '214 64% 50%',
  sink: '266 46% 52%',
}
const neutralHue = '200 8% 50%'

export function categoryColor(category: string): string {
  return `hsl(${categoryHue[category] ?? neutralHue})`
}

// What the header names a node by when its descriptor gives no category.
function kindLabel(d: StepNodeData): string {
  if (d.category) return d.category
  if (d.rill) return 'rill'
  return 'image'
}

// The header and the title block share the base height of a card.
const HEADER = 24
const TITLE_BLOCK = NODE_BASE_HEIGHT - HEADER

const statusText: Record<string, string> = {
  pending: 'Pending',
  running: 'Running',
  backoff: 'Backing off',
  succeeded: 'Succeeded',
  failed: 'Failed',
  cancelled: 'Cancelled',
  cascaded: 'Cascaded',
}

const statusDot: Record<string, string> = {
  pending: 'bg-muted-foreground/60',
  running: 'bg-sky-500 animate-pulse',
  backoff: 'bg-sky-500/50',
  succeeded: 'bg-emerald-500',
  failed: 'bg-destructive',
  cancelled: 'bg-amber-500',
  cascaded: 'bg-muted-foreground/40',
}

interface StepCardProps {
  data: StepNodeData
  status?: StepStatus
  selected?: boolean
  // Edit mode: the operator's complaint about this node, drawn as a
  // failure is.
  problem?: string
  // Edit mode: the ports take connections.
  connectable?: boolean
}

// StepCard is the step card itself: the category strip with the node's
// id and the rill's title (or image name); a handle for each port sits on
// the card's edge, the input on the left and outputs on the right, at
// the middle of the edge when a side has one port, with the port's name
// beside it outside the card.
export function StepCard({ data, status, selected, problem, connectable = false }: StepCardProps) {
  const { height } = nodeSize(data)
  const phase = status ? phaseOf(status.phase) : undefined
  const failed = phase === 'failed' || !!problem
  const message = problem || (phase === 'failed' ? status?.message : undefined)
  const colour = categoryColor(data.category)
  const subtitle = data.rill ?? data.image ?? ''
  const ports: { port: Port; side: 'in' | 'out'; y: number }[] = [
    ...(data.input ? [{ port: data.input, side: 'in' as const, y: portY(height, 0, 1) }] : []),
    ...data.outputs.map((port, i) => ({ port, side: 'out' as const, y: portY(height, i, data.outputs.length) })),
  ]

  return (
    <div
      data-testid={`step-${data.id}`}
      data-invalid={problem ? 'true' : undefined}
      aria-label={`Node ${data.id}`}
      style={{ height }}
      className={cn(
        'relative w-[240px] rounded-xl border bg-card text-card-foreground transition-shadow',
        selected ? 'shadow-[0_10px_28px_-10px_hsl(var(--foreground)/0.45)] ring-1 ring-foreground/30' : 'shadow-sm',
        failed && 'border-destructive',
        data.missingRill && !failed && 'border-dashed border-amber-500/70',
        phase === 'cascaded' && 'opacity-50',
        phase === 'running' && 'ring-2 ring-sky-500/40',
        phase === 'backoff' && 'ring-2 ring-sky-500/20',
      )}
    >
      <div className={cn('flex h-full flex-col overflow-hidden rounded-[11px]', failed && 'bg-destructive/5')}>
        <div className="flex shrink-0 items-center justify-between gap-2 px-2.5 text-white" style={{ height: HEADER, background: colour }}>
          <span className="truncate text-[10px] font-semibold uppercase tracking-wider">{kindLabel(data)}</span>
          <span className="truncate font-mono text-[10px] opacity-80">{data.id}</span>
        </div>
        <div className="flex min-h-0 flex-1 flex-col justify-center px-2.5" style={{ minHeight: TITLE_BLOCK }}>
          <div className="flex items-center gap-1.5">
            {data.missingRill && <TriangleAlert aria-label="Rill not installed" className="h-3.5 w-3.5 shrink-0 text-amber-600 dark:text-amber-400" />}
            <span className="truncate text-[13px] font-semibold leading-tight">{data.title}</span>
          </div>
          {status ? (
            <StatusLine status={status} />
          ) : (
            <span className="truncate font-mono text-[10px] text-muted-foreground" title={subtitle}>
              {data.missingRill ? `${subtitle} is not installed` : subtitle}
            </span>
          )}
        </div>
      </div>
      {ports.map(({ port, side, y }) => (
        <Handle
          key={`${side}:${port.name}`}
          id={port.name}
          type={side === 'in' ? 'target' : 'source'}
          position={side === 'in' ? Position.Left : Position.Right}
          isConnectable={connectable}
          style={{ top: y, borderColor: colour }}
          className="!h-2.5 !w-2.5 !border-2 !bg-card"
          title={port.mediaType ? `${port.name} (${port.mediaType})` : port.name}
        >
          <span
            className={cn(
              'pointer-events-none absolute -top-[15px] select-none whitespace-nowrap font-mono text-[9px] leading-none text-muted-foreground/70',
              side === 'in' ? 'right-2.5' : 'left-2.5',
            )}
          >
            {port.name}
          </span>
        </Handle>
      ))}
      {message && (
        <p className="absolute left-0 top-full mt-1 line-clamp-2 w-[260px] whitespace-pre-wrap break-words text-[10px] leading-tight text-destructive">{message}</p>
      )}
    </div>
  )
}

function StatusLine({ status }: { status: StepStatus }) {
  const phase = phaseOf(status.phase)
  const parts = [statusText[phase] ?? (status.phase || 'Unknown')]
  if (status.attempt > 1) parts.push(`attempt ${status.attempt}`)
  if (status.restarts > 0) parts.push(`${status.restarts} ${status.restarts === 1 ? 'restart' : 'restarts'}`)
  if (status.slots) parts.push(`${status.slots.ready}/${status.slots.total} slots`)
  if (status.lagBytes !== undefined && status.lagBytes > 0) parts.push(`${formatBytes(status.lagBytes)} waiting`)
  // A running node known not to move keeps its colour without the pulse.
  const dot = phase === 'running' && status.moving === false ? 'bg-sky-500' : statusDot[phase]
  return (
    <span className="flex items-center gap-1.5 truncate text-[10px] text-muted-foreground">
      <span aria-hidden className={cn('h-1.5 w-1.5 shrink-0 rounded-full', dot ?? 'bg-muted-foreground/60')} />
      <span className="truncate">{parts.join(' · ')}</span>
    </span>
  )
}

// StepFlowData is a step card's data as React Flow holds it; run mode
// adds status, edit mode problem.
export type StepFlowData = StepNodeData & { status?: StepStatus; problem?: string } & Record<string, unknown>
export type StepFlowNode = Node<StepFlowData, 'step'>

// StepNode is the React Flow node type of a step card.
export const StepNode = memo(function StepNode({ data, selected, isConnectable }: NodeProps<StepFlowNode>) {
  return <StepCard data={data} status={data.status} selected={selected} problem={data.problem} connectable={isConnectable} />
})
