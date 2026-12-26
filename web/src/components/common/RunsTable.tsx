import { useVirtualizer } from '@tanstack/react-virtual'
import { useRef, type MouseEvent, type ReactNode, type Ref } from 'react'
import { Link } from 'react-router-dom'
import { formatAgo, formatDuration, formatTime } from '../../lib/format'
import type { RunRow } from '../../lib/types'
import { cn } from '../ui/cn'
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from '../ui/table'
import { PhaseBadge } from './PhaseBadge'

interface RunsTableProps {
  rows: RunRow[]
  // Show the Pipeline column (off on one pipeline's runs).
  showPipeline?: boolean
  // Show the Environment column (project / environment).
  showEnvironment?: boolean
  // When given, a plain click on a row calls it instead of following the
  // link; a modified click (new tab) still follows the link.
  onOpen?: (row: RunRow) => void
  // Virtualise a long list: past virtualRowThreshold rows the table
  // scrolls in a box of its own and renders only the rows in view.
  virtual?: boolean
}

// How many rows a virtual table renders in full before it virtualises.
export const virtualRowThreshold = 100

// A row's height before it is measured (text-xs, one line, py-2).
const rowEstimate = 33

// runPath is the route of a run (the hash part).
export function runPath(r: Pick<RunRow, 'project' | 'environment' | 'uid'>): string {
  const s = encodeURIComponent
  return `/projects/${s(r.project)}/${s(r.environment)}/runs/${s(r.uid)}`
}

// RunsTable lists runs, newest first as given. Every cell is a link to
// the run, so that a row opens in a new tab too; only the run's name is
// in the tab order.
export function RunsTable(props: RunsTableProps) {
  if (props.virtual && props.rows.length > virtualRowThreshold) return <VirtualRunsTable {...props} />
  const { rows, showPipeline = true, showEnvironment = false, onOpen } = props
  return (
    <Table className="text-xs">
      <Header showPipeline={showPipeline} showEnvironment={showEnvironment} />
      <TableBody>
        {rows.map((r) => (
          <Row key={r.uid} row={r} showPipeline={showPipeline} showEnvironment={showEnvironment} onOpen={onOpen} />
        ))}
      </TableBody>
    </Table>
  )
}

// VirtualRunsTable renders the rows in view of its scroll box, with a
// spacer row above and below for the rest; the header stays on top.
function VirtualRunsTable({ rows, showPipeline = true, showEnvironment = false, onOpen }: RunsTableProps) {
  const box = useRef<HTMLDivElement>(null)
  const virtualizer = useVirtualizer({
    count: rows.length,
    getScrollElement: () => box.current,
    estimateSize: () => rowEstimate,
    getItemKey: (i) => rows[i].uid,
    overscan: 12,
  })
  const items = virtualizer.getVirtualItems()
  const above = items.length ? items[0].start : 0
  const below = items.length ? virtualizer.getTotalSize() - items[items.length - 1].end : 0
  const columns = 7 + (showPipeline ? 1 : 0) + (showEnvironment ? 1 : 0)

  return (
    <Table className="text-xs" containerRef={box} containerClassName="max-h-[70vh]">
      <Header showPipeline={showPipeline} showEnvironment={showEnvironment} sticky />
      <TableBody>
        {above > 0 && <Spacer height={above} columns={columns} />}
        {items.map((item) => (
          <Row
            key={item.key}
            row={rows[item.index]}
            showPipeline={showPipeline}
            showEnvironment={showEnvironment}
            onOpen={onOpen}
            index={item.index}
            measureRef={virtualizer.measureElement}
          />
        ))}
        {below > 0 && <Spacer height={below} columns={columns} />}
      </TableBody>
    </Table>
  )
}

function Spacer({ height, columns }: { height: number; columns: number }) {
  return (
    <tr aria-hidden style={{ height }}>
      <td colSpan={columns} className="p-0" />
    </tr>
  )
}

function Header({ showPipeline, showEnvironment, sticky = false }: { showPipeline: boolean; showEnvironment: boolean; sticky?: boolean }) {
  return (
    <TableHeader className={cn(sticky && 'sticky top-0 z-10 bg-muted')}>
      <TableRow>
        <TableHead>Status</TableHead>
        <TableHead>Run</TableHead>
        {showPipeline && <TableHead>Pipeline</TableHead>}
        {showEnvironment && <TableHead>Environment</TableHead>}
        <TableHead>Started by</TableHead>
        <TableHead className="text-right">Nodes</TableHead>
        <TableHead>Message</TableHead>
        <TableHead>Started</TableHead>
        <TableHead className="text-right">Duration</TableHead>
      </TableRow>
    </TableHeader>
  )
}

interface RowProps {
  row: RunRow
  showPipeline: boolean
  showEnvironment: boolean
  onOpen?: (row: RunRow) => void
  // Set in a virtual table: the row's index, and the ref that measures it.
  index?: number
  measureRef?: Ref<HTMLTableRowElement>
}

function Row({ row: r, showPipeline, showEnvironment, onOpen, index, measureRef }: RowProps) {
  const to = runPath(r)
  const onClick = (e: MouseEvent) => {
    if (!onOpen || e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return
    e.preventDefault()
    onOpen(r)
  }
  const cell = (children: ReactNode, className?: string, first = false) => (
    <TableCell className={cn('p-0', className)}>
      <Link
        to={to}
        onClick={onClick}
        tabIndex={first ? undefined : -1}
        className={cn('block truncate px-3 py-2', first && 'rounded-sm focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring')}
      >
        {children}
      </Link>
    </TableCell>
  )
  const started = r.startedAt ?? r.createdAt
  const detail = [r.startedBy.queue, r.startedBy.item, r.startedBy.schedule].filter(Boolean).join(' / ')

  return (
    <TableRow ref={measureRef} data-index={index} className="cursor-pointer">
      {cell(<PhaseBadge phase={r.phase} />, 'w-28')}
      {cell(
        <span className="inline-flex items-center gap-1.5 font-mono">
          {r.name}
          {r.live && <span aria-label="Live" title="Live" className="h-1.5 w-1.5 shrink-0 animate-pulse rounded-full bg-sky-500" />}
        </span>,
        'max-w-[16rem]',
        true,
      )}
      {showPipeline && cell(r.pipeline, 'max-w-[12rem]')}
      {showEnvironment && cell(<span className="text-muted-foreground">{`${r.project} / ${r.environment}`}</span>, 'max-w-[14rem]')}
      {cell(
        <span className="inline-flex items-center gap-1.5">
          <span>{r.startedBy.via || '—'}</span>
          {detail && <span className="truncate font-mono text-[11px] text-muted-foreground">{detail}</span>}
        </span>,
        'max-w-[14rem]',
      )}
      {cell(<span className="tabular-nums">{r.nodes ? `${r.nodesDone}/${r.nodes}` : '—'}</span>, 'text-right')}
      <TableCell className="max-w-[24rem] p-0">
        <Link to={to} onClick={onClick} tabIndex={-1} title={r.message || undefined} className="block truncate px-3 py-2 text-muted-foreground">
          {r.message ? oneLine(r.message) : '—'}
        </Link>
      </TableCell>
      {cell(<span title={formatTime(started)}>{formatAgo(started)}</span>, 'whitespace-nowrap')}
      {cell(<span className="tabular-nums">{r.startedAt ? formatDuration(r.startedAt, r.endedAt) : '—'}</span>, 'whitespace-nowrap text-right')}
    </TableRow>
  )
}

// oneLine is the first line of s.
function oneLine(s: string): string {
  const i = s.indexOf('\n')
  return i < 0 ? s : s.slice(0, i)
}
