import { History, ScrollText } from 'lucide-react'
import { useState } from 'react'
import { useNavigate } from 'react-router-dom'
import { formatAgo, formatDuration, formatTime } from '../../lib/format'
import { useRuns } from '../../lib/queries'
import type { RunDetail } from '../../lib/types'
import { EmptyState } from '../common/EmptyState'
import { ErrorState } from '../common/ErrorState'
import { Loading } from '../common/Loading'
import { PhaseBadge } from '../common/PhaseBadge'
import { Button } from '../ui/button'
import { cn } from '../ui/cn'
import { Tabs, TabsContent, TabsList, TabsTrigger } from '../ui/tabs'
import { LogsTab } from './LogsTab'
import { Timeline } from './Timeline'

// LogsSlotProps is what the Logs tab gets: the run and the node selected
// on the canvas (null for none).
export interface LogsSlotProps {
  project: string
  env: string
  record: RunDetail
  node: string | null
}

interface BottomPanelProps {
  project: string
  env: string
  record: RunDetail
  // The node selected on the canvas, for the Logs tab.
  selectedNode: string | null
}

const seg = encodeURIComponent

type Tab = 'runs' | 'timeline' | 'logs'

// BottomPanel is the panel under a run's canvas: the pipeline's runs (a
// click opens one), the run's timeline, and the selected node's log.
export function BottomPanel({ project, env, record, selectedNode }: BottomPanelProps) {
  const [tab, setTab] = useState<Tab>('runs')
  return (
    <Tabs value={tab} onValueChange={(v) => setTab(v as Tab)} className="flex h-full flex-col">
      <TabsList className="h-9 shrink-0 gap-0 px-2">
        <TabsTrigger value="runs" className="py-1.5 text-xs">
          Runs
        </TabsTrigger>
        <TabsTrigger value="timeline" className="py-1.5 text-xs">
          Timeline
        </TabsTrigger>
        <TabsTrigger value="logs" className="py-1.5 text-xs">
          Logs
          {selectedNode && <span className="font-mono text-[10px] text-muted-foreground">{selectedNode}</span>}
        </TabsTrigger>
      </TabsList>
      <TabsContent value="runs" className="min-h-0 flex-1 overflow-y-auto pt-0">
        <PipelineRuns project={project} env={env} pipeline={record.pipeline} current={record.uid} />
      </TabsContent>
      <TabsContent value="timeline" className="min-h-0 flex-1 overflow-y-auto pt-0">
        <Timeline project={project} env={env} record={record} />
      </TabsContent>
      <TabsContent value="logs" className="min-h-0 flex-1 overflow-hidden pt-0">
        <LogsSlot project={project} env={env} record={record} node={selectedNode} />
      </TabsContent>
    </Tabs>
  )
}

// LogsSlot is the selected node's log, wide, with each line's time.
function LogsSlot({ project, env, record, node }: LogsSlotProps) {
  if (!node) return <EmptyState icon={ScrollText} title="Select a node to see its log." className="h-full rounded-none border-none py-6" />
  return <LogsTab key={node} project={project} env={env} record={record} nodeId={node} wide />
}

interface PipelineRunsProps {
  project: string
  env: string
  pipeline: string
  // The run shown, marked in the list; none on the pipeline's own canvas.
  current?: string
}

// PipelineRuns lists a pipeline's runs, newest first; a click opens one
// on the pipeline's canvas.
export function PipelineRuns({ project, env, pipeline, current }: PipelineRunsProps) {
  const q = useRuns({ project, env, pipeline, limit: 50 })
  const navigate = useNavigate()

  if (q.isPending) return <Loading label="Loading runs…" className="h-full" />
  if (q.isError) return <ErrorState title="The runs cannot be read" error={q.error} onRetry={() => void q.refetch()} className="m-3" />
  const rows = q.data.pages.flatMap((p) => p.runs)
  if (rows.length === 0) return <EmptyState icon={History} title="No runs of this pipeline" className="h-full rounded-none border-none py-6" />
  const degraded = q.data.pages.some((p) => p.degraded)

  return (
    <div className="text-xs">
      {degraded && <p className="border-b px-3 py-1.5 text-amber-700 dark:text-amber-300">Run history is unavailable; showing live runs only.</p>}
      <ul aria-label={`Runs of ${pipeline}`} className="divide-y">
        {rows.map((r) => {
          const started = r.startedAt ?? r.createdAt
          const here = r.uid === current
          return (
            <li key={r.uid}>
              <button
                type="button"
                aria-current={here ? 'true' : undefined}
                onClick={() => navigate(`/projects/${seg(project)}/${seg(env)}/pipelines/${seg(r.pipeline)}/runs/${seg(r.uid)}`)}
                className={cn(
                  'grid w-full grid-cols-[6.5rem_minmax(0,16rem)_minmax(0,1fr)_6rem_4.5rem] items-center gap-3 px-3 py-1.5 text-left hover:bg-muted/60 focus-visible:bg-muted/60 focus-visible:outline-none',
                  here && 'bg-accent/60',
                )}
              >
                <PhaseBadge phase={r.phase} />
                <span className="truncate font-mono">{r.name}</span>
                <span className="truncate text-muted-foreground" title={r.message || undefined}>
                  {r.message || r.summary || r.startedBy.via}
                </span>
                <span className="whitespace-nowrap text-muted-foreground" title={formatTime(started)}>
                  {formatAgo(started)}
                </span>
                <span className="text-right tabular-nums text-muted-foreground">{r.startedAt ? formatDuration(r.startedAt, r.endedAt) : '—'}</span>
              </button>
            </li>
          )
        })}
      </ul>
      {q.hasNextPage && (
        <div className="flex justify-center py-2">
          <Button variant="ghost" size="sm" onClick={() => void q.fetchNextPage()} disabled={q.isFetchingNextPage}>
            {q.isFetchingNextPage ? 'Loading…' : 'Load more'}
          </Button>
        </div>
      )}
    </div>
  )
}
