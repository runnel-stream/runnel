import { ArrowLeft, RotateCcw, Square } from 'lucide-react'
import { useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { formatDuration, formatTime } from '../../lib/format'
import { useNow } from '../../lib/now'
import { isLive, phaseFill, phaseLabel, phaseOf, type Phase } from '../../lib/phase'
import { ApiError } from '../../lib/api'
import { usePipeline, useStopRun } from '../../lib/queries'
import type { RunDetail, StartedBy } from '../../lib/types'
import type { StepStatus } from '../canvas/StepNode'
import { ConfirmDialog } from '../common/ConfirmDialog'
import { DegradedBanner } from '../common/DegradedBanner'
import { Money } from '../cost/Money'
import { PhaseBadge } from '../common/PhaseBadge'
import { RunDialog } from '../common/RunDialog'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'

interface RunHeaderProps {
  project: string
  env: string
  record: RunDetail
  // Each node's status (nodeStatus), for the node counts.
  status: Record<string, StepStatus>
  // The run's pipeline could be read: "Run again" needs it (its params
  // schema). "Back to pipeline" is hidden only when the pipeline is gone
  // (a 404), which the header reads itself from the same query.
  pipelineExists: boolean
}

const seg = encodeURIComponent

// startedByText says what started a run: "console", "queue jobs / item-7",
// "run from parent-run", "cron nightly".
export function startedByText(s: StartedBy): string {
  const parts = [s.via || 'unknown']
  const queued = [s.queue, s.item].filter(Boolean).join(' / ')
  if (queued) parts.push(queued)
  if (s.parentRun) parts.push(`from ${s.parentRun}`)
  if (s.schedule) parts.push(s.schedule)
  return parts.join(' ')
}

// The node phases counted beside "n/m nodes done", in this order.
const counted: Phase[] = ['running', 'backoff', 'pending', 'failed', 'cascaded', 'cancelled']

// RunHeader is the bar over a run's canvas: its phase (a stripe in the
// phase's colour on the left, a shimmer while it runs), its summary or
// message, who started it, its times and duration (ticking while live),
// its node counts and its cost (when the history has it); and Stop
// (while live), Run again and Back to pipeline.
export function RunHeader({ project, env, record, status, pipelineExists }: RunHeaderProps) {
  const live = record.live && isLive(record.phase)
  const running = live && phaseOf(record.phase) === 'running'
  const now = useNow(live)
  const [rerun, setRerun] = useState(false)
  const [stopNote, setStopNote] = useState('')
  const stop = useStopRun()
  const pipeline = usePipeline(project, env, record.pipeline)
  const pipelineGone = pipeline.error instanceof ApiError && pipeline.error.status === 404

  const end = record.endedAt ?? (live ? now : record.recordedAt)
  const nodes = Object.values(status)
  const by = (p: Phase) => nodes.filter((n) => phaseOf(n.phase) === p).length
  const text = record.summary || record.message

  return (
    <section aria-label={`Run ${record.name}`} className="relative shrink-0 overflow-hidden border-b bg-card">
      <span aria-hidden className={cn('absolute inset-y-0 left-0 w-1', phaseFill(record.phase))} />
      {running && <span aria-hidden className="run-shimmer pointer-events-none absolute inset-0" />}
      <div className="relative flex min-h-11 flex-wrap items-center gap-x-5 gap-y-1.5 py-2 pl-4 pr-3">
        <div className="flex min-w-0 max-w-[40rem] items-center gap-2.5">
          <PhaseBadge phase={record.phase} className="text-xs" />
          {text && (
            <span title={text} className="truncate text-sm">
              {text}
            </span>
          )}
        </div>
        <dl className="flex flex-wrap items-center gap-x-4 gap-y-1 text-xs">
          <Item label="Started by">{startedByText(record.startedBy)}</Item>
          <Item label="Created">{formatTime(record.createdAt)}</Item>
          <Item label="Started">{formatTime(record.startedAt)}</Item>
          <Item label="Ended">{formatTime(record.endedAt)}</Item>
          <Item label="Duration" mono>
            {record.startedAt ? formatDuration(record.startedAt, end) : '—'}
          </Item>
          {record.cost && (
            <Item label="Cost">
              <Money amount={record.cost.amount} currency={record.cost.currency} atLeast={record.cost.atLeast} />
            </Item>
          )}
        </dl>
        {nodes.length > 0 && (
          <p className="flex items-center gap-2 text-xs text-muted-foreground">
            <span className="text-foreground">{`${by('succeeded')}/${nodes.length} nodes done`}</span>
            {counted.map((p) => by(p) > 0 && <span key={p}>{`${by(p)} ${phaseLabel(p).toLowerCase()}`}</span>)}
          </p>
        )}
        <div className="ml-auto flex items-center gap-2">
          {!pipelineGone && (
            <Button asChild variant="ghost" size="sm">
              <Link to={`/projects/${seg(project)}/${seg(env)}/pipelines/${seg(record.pipeline)}`}>
                <ArrowLeft />
                Back to pipeline
              </Link>
            </Button>
          )}
          {pipelineExists && (
            <Button variant="outline" size="sm" onClick={() => setRerun(true)}>
              <RotateCcw />
              Run again
            </Button>
          )}
          {live && (
            <ConfirmDialog
              title="Stop this run?"
              body={`Run ${record.name} is stopped: its nodes are ended and it is marked cancelled.`}
              confirmLabel="Stop run"
              destructive
              onConfirm={async () => {
                const a = await stop.mutateAsync({ project, env, run: record.name })
                setStopNote(a.message || (a.stopped ? 'The run is being stopped.' : `The run was not stopped; it is ${a.phase}.`))
              }}
              trigger={
                <Button variant="destructive" size="sm">
                  <Square />
                  Stop
                </Button>
              }
            />
          )}
        </div>
      </div>
      {stopNote && (
        <p role="status" className="relative border-t px-4 py-1.5 text-xs text-muted-foreground">
          {stopNote}
        </p>
      )}
      {record.degraded && <DegradedBanner what="this run is shown from its Run only." className="relative m-2 mt-0" />}
      {pipelineExists && (
        <RunDialog project={project} env={env} pipeline={record.pipeline} open={rerun} onOpenChange={setRerun} initialParams={record.params} />
      )}
    </section>
  )
}

function Item({ label, mono, children }: { label: string; mono?: boolean; children: ReactNode }) {
  return (
    <div className="flex items-center gap-1.5">
      <dt className="text-muted-foreground">{label}</dt>
      <dd className={cn('whitespace-nowrap', mono && 'tabular-nums')}>{children}</dd>
    </div>
  )
}
